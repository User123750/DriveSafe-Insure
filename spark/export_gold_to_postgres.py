from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

PG_URL = "jdbc:postgresql://postgres:5432/drivesafe_db"
PG_USER = "drivesafe"
PG_PASS = "drivesafe_pwd"
PG_DRIVER = "org.postgresql.Driver"
TARGET_SCHEMA = "analytics"


def build_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("DriveSafe-Export-Gold-Postgres")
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


def ensure_analytics_schema(spark: SparkSession) -> None:
    """Crée le schéma analytics dans PostgreSQL via le classloader Spark."""
    jvm = spark._jvm
    cl = jvm.org.apache.spark.util.Utils.getContextOrSparkClassLoader()
    driver = cl.loadClass(PG_DRIVER).newInstance()
    props = jvm.java.util.Properties()
    props.setProperty("user", PG_USER)
    props.setProperty("password", PG_PASS)

    conn = driver.connect(PG_URL, props)
    try:
        stmt = conn.createStatement()
        stmt.execute(f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA}")
        stmt.close()
    finally:
        conn.close()


def write_pg(df, table_name: str) -> None:
    full_table = f"{TARGET_SCHEMA}.{table_name}"
    (
        df.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", full_table)
        .option("user", PG_USER)
        .option("password", PG_PASS)
        .option("driver", PG_DRIVER)
        .mode("overwrite")
        .save()
    )
    print(f"[POSTGRES] {full_table} -> {df.count()} lignes exportées.")


def main():
    spark = build_spark_session()
    try:
        print("=== Export des tables Gold vers PostgreSQL (schéma analytics) ===")
        ensure_analytics_schema(spark)

        # 1. Tables Gold principales
        for tbl in ["analytics_cube", "driver_features", "trip_features", "driver_risk_scores"]:
            df = spark.read.format("delta").load(f"s3a://gold/{tbl}")
            write_pg(df, tbl)

        # 2. Série temporelle par minute (évolution des comportements dangereux dans Superset)
        tel_enr = spark.read.format("delta").load("s3a://silver/telematics_enriched")
        behavior_ts = (
            tel_enr.withColumn("event_minute", F.date_trunc("minute", F.col("event_ts")))
            .groupBy("event_minute", "ville", "zone")
            .agg(
                F.count("event_id").alias("nb_evenements"),
                F.round(F.avg("speed_kmh"), 2).alias("vitesse_moyenne"),
                F.round(F.max("speed_kmh"), 2).alias("vitesse_max"),
                F.sum(F.col("harsh_braking").cast("int")).alias("nb_freinages_brusques"),
                F.sum(F.col("sharp_turn").cast("int")).alias("nb_virages_serres"),
                F.sum(F.col("is_night").cast("int")).alias("nb_conduite_nuit"),
                F.sum(F.when(F.col("speed_kmh") > 130.0, 1).otherwise(0)).alias("nb_exces_vitesse"),
            )
            .orderBy("event_minute")
        )
        write_pg(behavior_ts, "behavior_timeseries")

        # 3. Synthèse qualité / quarantaine (réutilisable dans Superset et Grafana)
        valid_count = spark.read.format("delta").load("s3a://silver/telematics_events").count()
        quar_df = spark.read.format("delta").load("s3a://silver/quarantine_telematics")
        quar_count = quar_df.count()
        total_count = valid_count + quar_count
        rejection_rate = round((quar_count / total_count) * 100.0, 2) if total_count else 0.0

        quality_summary = spark.createDataFrame(
            [(total_count, valid_count, quar_count, rejection_rate)],
            ["total_rows", "valid_rows", "quarantine_rows", "rejection_rate_pct"],
        ).withColumn("updated_at", F.current_timestamp())
        write_pg(quality_summary, "quality_summary")

        print("=== Export Gold -> PostgreSQL terminé avec succès ===")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()