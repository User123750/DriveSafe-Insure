import argparse
import shutil

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP = "kafka:29092"
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BRONZE_BUCKET = "s3a://bronze"

TELEMATICS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("trip_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("acceleration_ms2", DoubleType(), True),
    StructField("harsh_braking", BooleanType(), True),
    StructField("sharp_turn", BooleanType(), True),
    StructField("is_night", BooleanType(), True),
    StructField("zone", StringType(), True),
])


def build_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("DriveSafe-Kappa-Replay")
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
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    parser = argparse.ArgumentParser(
        description="Rejeu Kappa depuis Kafka avec nouveau seuil de freinage brusque."
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=-3.5,
        help="Nouveau seuil d'accélération (m/s²) pour harsh_braking (original = -4.5).",
    )
    parser.add_argument(
        "--apply-to-bronze",
        action="store_true",
        help="Remplace aussi s3a://bronze/telematics_events avec la règle rejouée.",
    )
    args = parser.parse_args()

    spark = build_spark_session()
    ckpt_dir = "/tmp/kappa_replay_ckpt"
    shutil.rmtree(ckpt_dir, ignore_errors=True)

    target_path = f"{BRONZE_BUCKET}/telematics_events_replayed"

    try:
        print(
            f"=== Démarrage du Rejeu Kappa depuis Kafka (seuil harsh_braking <= {args.threshold} m/s²) ==="
        )

        # Lecture streaming unifiée depuis le tout début du journal Kafka (earliest)
        kafka_stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", "telematics_events")
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )

        replayed_stream = (
            kafka_stream.select(
                col_topic := F.col("topic").alias("kafka_topic"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_timestamp"),
                F.col("value").cast("string").alias("raw_value"),
            )
            .withColumn("data", F.from_json(F.col("raw_value"), TELEMATICS_SCHEMA))
            .select(
                F.col("data.event_id").alias("event_id"),
                F.col("data.trip_id").alias("trip_id"),
                F.col("data.vehicle_id").alias("vehicle_id"),
                F.col("data.timestamp").alias("timestamp"),
                F.col("data.speed_kmh").alias("speed_kmh"),
                F.col("data.acceleration_ms2").alias("acceleration_ms2"),
                F.col("data.harsh_braking").alias("harsh_braking_original"),
                (F.col("data.acceleration_ms2") <= F.lit(args.threshold)).alias("harsh_braking"),
                F.col("data.sharp_turn").alias("sharp_turn"),
                F.col("data.is_night").alias("is_night"),
                F.col("data.zone").alias("zone"),
                F.col("kafka_topic"),
                F.col("kafka_partition"),
                F.col("kafka_offset"),
                F.col("kafka_timestamp"),
                F.col("raw_value"),
                F.current_timestamp().alias("ingestion_ts"),
                F.lit(f"kafka_kappa_replay_{args.threshold}").alias("source"),
            )
        )

        # Réinitialise la table cible de rejeu avant le batch streaming availableNow
        def write_replay_batch(batch_df, batch_id):
            (
                batch_df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(target_path)
            )
            print(f"[KAPPA REPLAY] Batch {batch_id} écrit dans {target_path} ({batch_df.count()} événements).")

        query = (
            replayed_stream.writeStream.foreachBatch(write_replay_batch)
            .option("checkpointLocation", ckpt_dir)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

        # Comparaison Avant / Après règle métier
        replayed_df = spark.read.format("delta").load(target_path)
        total = replayed_df.count()
        print(f"\n=== IMPACT DU REJEU KAPPA ({total} événements rejoués depuis Kafka) ===")
        comparison = (
            replayed_df.filter(F.col("vehicle_id").isNotNull())
            .groupBy("vehicle_id", "zone")
            .agg(
                F.count("*").alias("nb_events"),
                F.sum(F.col("harsh_braking_original").cast("int")).alias("freinages_avant_4_5"),
                F.sum(F.col("harsh_braking").cast("int")).alias("freinages_apres_rejeu"),
            )
            .withColumn(
                "delta_freinages",
                F.col("freinages_apres_rejeu") - F.col("freinages_avant_4_5"),
            )
            .orderBy("vehicle_id")
        )
        comparison.show(truncate=False)

        if args.apply_to_bronze:
            bronze_compatible = replayed_df.drop("harsh_braking_original")
            (
                bronze_compatible.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(f"{BRONZE_BUCKET}/telematics_events")
            )
            print("[KAPPA REPLAY] Nouvelle règle propagée sur s3a://bronze/telematics_events.")
            print("Relance le DAG Airflow pour recalculer Silver, Gold et le modèle MLlib.")

        print("=== Rejeu Kappa terminé avec succès ===")
    finally:
        shutil.rmtree(ckpt_dir, ignore_errors=True)
        spark.stop()


if __name__ == "__main__":
    main()