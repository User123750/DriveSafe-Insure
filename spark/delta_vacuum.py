import argparse

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

DELTA_TABLES = [
    # Couche Bronze (données brutes soumises à purge RGPD)
    "s3a://bronze/telematics_events",
    "s3a://bronze/telematics_events_replayed",
    "s3a://bronze/cdc/conducteurs",
    "s3a://bronze/cdc/vehicules",
    "s3a://bronze/cdc/contrats",
    "s3a://bronze/cdc/sinistres",
    # Couche Silver
    "s3a://silver/conducteurs",
    "s3a://silver/vehicules",
    "s3a://silver/contrats",
    "s3a://silver/sinistres",
    "s3a://silver/telematics_events",
    "s3a://silver/quarantine_telematics",
    "s3a://silver/telematics_enriched",
    # Couche Gold
    "s3a://gold/analytics_cube",
    "s3a://gold/driver_features",
    "s3a://gold/trip_features",
    "s3a://gold/driver_risk_scores",
]


def build_spark_session(disable_retention_check: bool) -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("DriveSafe-Delta-Vacuum")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
    )
    if disable_retention_check:
        builder = builder.config(
            "spark.databricks.delta.retentionDurationCheck.enabled", "false"
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    parser = argparse.ArgumentParser(
        description="Purge Delta Lake (VACUUM) conforme à la politique de rétention RGPD."
    )
    parser.add_argument(
        "--retention-hours",
        type=float,
        default=168.0,
        help="Fenêtre de rétention en heures (168h en prod, 0h en mode démo).",
    )
    parser.add_argument(
        "--bronze-only",
        action="store_true",
        help="Purge uniquement les tables brutes Bronze.",
    )
    args = parser.parse_args()

    demo_mode = args.retention_hours < 168.0
    spark = build_spark_session(disable_retention_check=demo_mode)

    try:
        mode_label = "DEMO (retentionCheck désactivé)" if demo_mode else "PRODUCTION (sécurité 168h)"
        print(f"=== Démarrage Delta VACUUM | rétention={args.retention_hours}h | mode={mode_label} ===")

        targets = [
            p for p in DELTA_TABLES if (not args.bronze_only or p.startswith("s3a://bronze/"))
        ]

        purged = 0
        for path in targets:
            try:
                if not DeltaTable.isDeltaTable(spark, path):
                    print(f"[SKIP] {path} (table Delta non présente)")
                    continue

                dt = DeltaTable.forPath(spark, path)
                versions = dt.history().count()
                dt.vacuum(retentionHours=args.retention_hours)
                purged += 1
                print(f"[VACUUM OK] {path} (versions dans _delta_log : {versions})")
            except Exception as exc:
                print(f"[WARN] Impossible de purger {path} : {exc}")

        print(f"=== Purge terminée : {purged} tables Delta traitées ===")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()