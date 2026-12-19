from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    get_json_object,
    lit,
)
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

# Schéma exact de simulator.py (aucun filtrage appliqué en Bronze)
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
    return (
        SparkSession.builder
        .appName("DriveSafe-Bronze-Ingestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Configuration MinIO (S3A)
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Optimisation mémoire pour le conteneur 1536m
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def start_telematics_stream(spark: SparkSession):
    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "telematics_events")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_df = (
        raw_df.select(
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("value").cast("string").alias("raw_value"),
        )
        .withColumn("data", from_json(col("raw_value"), TELEMATICS_SCHEMA))
        .select(
            col("data.*"),
            col("kafka_topic"),
            col("kafka_partition"),
            col("kafka_offset"),
            col("kafka_timestamp"),
            col("raw_value"),
            current_timestamp().alias("ingestion_ts"),
            lit("kafka_telematics").alias("source"),
        )
    )

    return (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{BRONZE_BUCKET}/_checkpoints/telematics_events")
        .trigger(processingTime="10 seconds")
        .start(f"{BRONZE_BUCKET}/telematics_events")
    )


def write_cdc_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    batch_df.cache()
    try:
        topics = [
            row["kafka_topic"]
            for row in batch_df.select("kafka_topic").distinct().collect()
        ]
        for topic in topics:
            # Ex: "drivesafe.public.sinistres" -> "sinistres"
            table_name = topic.split(".")[-1]
            target_path = f"{BRONZE_BUCKET}/cdc/{table_name}"
            (
                batch_df.filter(col("kafka_topic") == topic)
                .write.format("delta")
                .mode("append")
                .save(target_path)
            )
            print(f"[CDC batch {batch_id}] Écrit dans {target_path}")
    finally:
        batch_df.unpersist()


def start_cdc_stream(spark: SparkSession):
    raw_cdc_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribePattern", r"drivesafe\.public\..*")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_cdc_df = (
        raw_cdc_df.select(
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("key").cast("string").alias("kafka_key"),
            col("value").cast("string").alias("raw_value"),
        )
        .withColumn("cdc_op", get_json_object(col("raw_value"), "$.payload.op"))
        .withColumn("cdc_ts_ms", get_json_object(col("raw_value"), "$.payload.ts_ms"))
        .withColumn("after_json", get_json_object(col("raw_value"), "$.payload.after"))
        .withColumn("before_json", get_json_object(col("raw_value"), "$.payload.before"))
        .withColumn("ingestion_ts", current_timestamp())
        .withColumn("source", lit("debezium_postgres"))
    )

    return (
        bronze_cdc_df.writeStream.foreachBatch(write_cdc_batch)
        .option("checkpointLocation", f"{BRONZE_BUCKET}/_checkpoints/cdc")
        .trigger(processingTime="10 seconds")
        .start()
    )


if __name__ == "__main__":
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("Démarrage de l'ingestion Bronze (Télématique + CDC Debezium)...")
    q_telematics = start_telematics_stream(spark)
    q_cdc = start_cdc_stream(spark)

    print("Streams actifs. En attente de données (Ctrl+C pour arrêter)...")
    spark.streams.awaitAnyTermination()