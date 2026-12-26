import json
import os
import time
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "telematics_events")

PG_HOST = os.getenv("PG_HOST", "postgres")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "drivesafe_db")
PG_USER = os.getenv("PG_USER", "drivesafe")
PG_PASS = os.getenv("PG_PASS", "drivesafe_pwd")


def connect_postgres():
    while True:
        try:
            conn = psycopg2.connect(
                host=PG_HOST,
                port=PG_PORT,
                dbname=PG_DB,
                user=PG_USER,
                password=PG_PASS,
            )
            conn.autocommit = True
            return conn
        except Exception as exc:
            print(f"[MONITOR] En attente de PostgreSQL... ({exc})")
            time.sleep(3)


def init_schema(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS monitoring;")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS monitoring.telemetry_events (
                event_id TEXT PRIMARY KEY,
                event_ts TIMESTAMPTZ NOT NULL,
                vehicle_id TEXT,
                zone TEXT,
                speed_kmh DOUBLE PRECISION,
                acceleration_ms2 DOUBLE PRECISION,
                harsh_braking BOOLEAN,
                sharp_turn BOOLEAN,
                is_night BOOLEAN,
                is_rejected BOOLEAN NOT NULL,
                rejection_reason TEXT,
                is_speed_alert BOOLEAN NOT NULL,
                is_braking_alert BOOLEAN NOT NULL,
                ingested_at TIMESTAMPTZ DEFAULT NOW()
            );
            """
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_mon_event_ts ON monitoring.telemetry_events (event_ts DESC);"
        )


def connect_kafka():
    while True:
        try:
            return KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="drivesafe-grafana-monitor",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
        except Exception as exc:
            print(f"[MONITOR] En attente de Kafka ({KAFKA_BOOTSTRAP})... ({exc})")
            time.sleep(3)


def evaluate_event(evt: dict):
    """Applique les mêmes règles qualité (GX) et seuils d'alertes que le Lakehouse."""
    event_id = evt.get("event_id")
    vehicle_id = evt.get("vehicle_id")
    speed = evt.get("speed_kmh")
    accel = evt.get("acceleration_ms2")
    harsh_braking = bool(evt.get("harsh_braking", False))
    sharp_turn = bool(evt.get("sharp_turn", False))
    is_night = bool(evt.get("is_night", False))
    zone = evt.get("zone")

    reasons = []
    if not event_id:
        reasons.append("null_event_id")
        event_id = f"missing_{int(time.time() * 1000)}"
    if not vehicle_id:
        reasons.append("null_vehicle_id")

    raw_ts = evt.get("timestamp")
    try:
        event_ts = datetime.fromisoformat(raw_ts.replace("Z", "+00:00")) if raw_ts else None
        if event_ts is None:
            raise ValueError("null timestamp")
    except Exception:
        reasons.append("invalid_timestamp")
        event_ts = datetime.now(timezone.utc)

    if speed is None or not (0.0 <= float(speed) <= 220.0):
        reasons.append("speed_out_of_range")
    if accel is None or not (-15.0 <= float(accel) <= 15.0):
        reasons.append("accel_out_of_range")

    is_rejected = len(reasons) > 0
    is_speed_alert = (not is_rejected) and (float(speed) > 130.0)
    is_braking_alert = (not is_rejected) and (harsh_braking or float(accel) <= -4.5)

    return (
        event_id,
        event_ts,
        vehicle_id,
        zone,
        float(speed) if speed is not None else None,
        float(accel) if accel is not None else None,
        harsh_braking,
        sharp_turn,
        is_night,
        is_rejected,
        ";".join(reasons) if reasons else None,
        is_speed_alert,
        is_braking_alert,
    )


def main():
    print("=== Démarrage du collecteur temps réel Kafka -> PostgreSQL (Grafana) ===")
    conn = connect_postgres()
    init_schema(conn)
    consumer = connect_kafka()
    print(f"[MONITOR] Connecté à Kafka ({KAFKA_TOPIC}) et PostgreSQL (monitoring.telemetry_events).")

    insert_sql = """
        INSERT INTO monitoring.telemetry_events (
            event_id, event_ts, vehicle_id, zone, speed_kmh, acceleration_ms2,
            harsh_braking, sharp_turn, is_night, is_rejected, rejection_reason,
            is_speed_alert, is_braking_alert
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING;
    """

    processed = 0
    for msg in consumer:
        try:
            row = evaluate_event(msg.value)
            with conn.cursor() as cur:
                cur.execute(insert_sql, row)
            processed += 1
            if processed % 100 == 0:
                print(f"[MONITOR] {processed} événements traités...")
        except psycopg2.OperationalError:
            conn = connect_postgres()
        except Exception as exc:
            print(f"[MONITOR WARN] Événement ignoré : {exc}")


if __name__ == "__main__":
    main()