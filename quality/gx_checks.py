import json
import os
import random
import sys
import uuid
from datetime import datetime, timezone

import great_expectations as gx
import pandas as pd

OUTPUT_DIR = "quality/output"


def load_sample_data(n: int = 200) -> pd.DataFrame:
    """Jeu de test local aligné sur ingestion/simulator.py (~5% d'anomalies)."""
    vehicles = ["VEH_001", "VEH_002", "VEH_003"]
    zones = ["Casablanca-Maarif", "Casablanca-AinDiab", "Rabat-Agdal"]
    rows = []

    for _ in range(n):
        speed = round(random.uniform(30, 155), 1)
        accel = round(random.uniform(-7.5, 4.5), 2)
        v_id = random.choice(vehicles)

        # Injection d'anomalies volontaires (~5%)
        if random.random() < 0.05:
            anomaly = random.choice(["speed_high", "speed_neg", "null_vehicle"])
            if anomaly == "speed_high":
                speed = 350.0
            elif anomaly == "speed_neg":
                speed = -25.0
            else:
                v_id = None

        rows.append({
            "event_id": f"evt_{uuid.uuid4().hex[:8]}",
            "trip_id": f"trip_{random.randint(100, 120)}",
            "vehicle_id": v_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "speed_kmh": speed,
            "acceleration_ms2": accel,
            "harsh_braking": accel <= -4.5,
            "sharp_turn": random.random() < 0.15,
            "is_night": random.random() < 0.25,
            "zone": random.choice(zones),
        })

    return pd.DataFrame(rows)

def load_bronze_data() -> pd.DataFrame:
    """Lecture directe de Delta Bronze sur MinIO (Tâche 2 de Reyane)."""
    try:
        from deltalake import DeltaTable
    except ImportError:
        print("Installe d'abord deltalake pour le mode --bronze : pip install deltalake")
        sys.exit(1)

    storage_options = {
        "AWS_ENDPOINT_URL": "http://localhost:9000",
        "AWS_ACCESS_KEY_ID": "minioadmin",
        "AWS_SECRET_ACCESS_KEY": "minioadmin",
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
    }
    dt = DeltaTable("s3://bronze/telematics_events", storage_options=storage_options)
    cols = [
        "event_id", "trip_id", "vehicle_id", "timestamp",
        "speed_kmh", "acceleration_ms2", "harsh_braking",
        "sharp_turn", "is_night", "zone",
    ]
    return dt.to_pandas(columns=cols)



def run_gx_validation(df: pd.DataFrame):
    """Exécute la suite de règles qualité Great Expectations."""
    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_pandas("drivesafe_pandas")
    data_asset = data_source.add_dataframe_asset(name="telematics_events")
    batch_def = data_asset.add_batch_definition_whole_dataframe("telematics_batch")

    suite = context.suites.add(gx.ExpectationSuite(name="drivesafe_telematics_suite"))
    expectations = [
        gx.expectations.ExpectColumnValuesToNotBeNull(column="event_id"),
        gx.expectations.ExpectColumnValuesToBeUnique(column="event_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="vehicle_id"),
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="speed_kmh", min_value=0.0, max_value=220.0
        ),
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="acceleration_ms2", min_value=-15.0, max_value=15.0
        ),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="timestamp"),
    ]
    for exp in expectations:
        suite.add_expectation(exp)

    validation_def = context.validation_definitions.add(
        gx.ValidationDefinition(
            name="telematics_validation",
            data=batch_def,
            suite=suite,
        )
    )
    return validation_def.run(batch_parameters={"dataframe": df})


def split_quarantine(df: pd.DataFrame):
    """Sépare les lignes conformes des lignes rejetées (quarantaine)."""
    valid_mask = (
        df["event_id"].notna()
        & ~df["event_id"].duplicated(keep="first")
        & df["vehicle_id"].notna()
        & df["timestamp"].notna()
        & df["speed_kmh"].between(0.0, 220.0)
        & df["acceleration_ms2"].between(-15.0, 15.0)
    )
    return df[valid_mask].copy(), df[~valid_mask].copy()


if __name__ == "__main__":
    use_bronze = "--bronze" in sys.argv
    print(f"Chargement des données ({'Delta Bronze MinIO' if use_bronze else 'Test local'})...")
    df = load_bronze_data() if use_bronze else load_sample_data(200)

    print("Exécution des contrôles Great Expectations...")
    gx_result = run_gx_validation(df)

    valid_df, quarantine_df = split_quarantine(df)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    valid_df.to_parquet(f"{OUTPUT_DIR}/valid_telematics.parquet", index=False)
    quarantine_df.to_parquet(f"{OUTPUT_DIR}/quarantine_telematics.parquet", index=False)

    details = []
    for r in gx_result.results:
        details.append({
            "rule": r.expectation_config.type,
            "column": r.expectation_config.kwargs.get("column"),
            "success": bool(r.success),
            "unexpected_count": int(r.result.get("unexpected_count", 0)),
        })

    total = len(df)
    valid_count = len(valid_df)
    quarantine_count = len(quarantine_df)
    quality_rate = round((valid_count / total) * 100, 2) if total else 0.0

    report = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "source": "bronze" if use_bronze else "local_sample",
        "total_rows": total,
        "valid_rows": valid_count,
        "quarantine_rows": quarantine_count,
        "quality_rate_pct": quality_rate,
        "gx_all_passed": bool(gx_result.success),
        "rules_summary": details,
    }

    with open(f"{OUTPUT_DIR}/quality_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    print("\n=== RAPPORT QUALITÉ (GREAT EXPECTATIONS) ===")
    print(f"Total lignes   : {total}")
    print(f"Valides        : {valid_count} ({quality_rate}%)")
    print(f"Quarantaine    : {quarantine_count}")
    for d in details:
        icon = "OK" if d["success"] else "REJET"
        print(f" - [{icon}] {d['column']} | {d['rule']} | anomalies={d['unexpected_count']}")
    print(f"\nFichiers générés dans : {OUTPUT_DIR}/")
