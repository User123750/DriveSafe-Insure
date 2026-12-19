import os
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

BRONZE_BUCKET = "s3a://bronze"
SILVER_BUCKET = "s3a://silver"

# Sel cryptographique configurable par variable d'environnement (documenté pour le catalogue RGPD)
GDPR_SALT = os.getenv("DRIVESAFE_GDPR_SALT", "drivesafe_rgpd_salt_2026")

# Schémas JSON bruts issus des payloads Debezium (after_json / before_json)
CONDUCTEURS_SCHEMA = StructType([
    StructField("driver_id", StringType(), True),
    StructField("nom", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("annees_permis", IntegerType(), True),
    StructField("ville", StringType(), True),
])

VEHICULES_SCHEMA = StructType([
    StructField("vehicle_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("immatriculation", StringType(), True),
    StructField("marque", StringType(), True),
    StructField("puissance_fiscale", IntegerType(), True),
    StructField("annee", IntegerType(), True),
])

# prime_annuelle / date_debut / montant / date_sinistre lus en String pour décoder Base64 & epoch Debezium
CONTRATS_SCHEMA = StructType([
    StructField("contract_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("prime_annuelle", StringType(), True),
    StructField("date_debut", StringType(), True),
    StructField("statut", StringType(), True),
])

SINISTRES_SCHEMA = StructType([
    StructField("claim_id", StringType(), True),
    StructField("contract_id", StringType(), True),
    StructField("date_sinistre", StringType(), True),
    StructField("montant", StringType(), True),
    StructField("gravite", StringType(), True),
])


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("DriveSafe-Silver-Transformation")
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


def salted_sha256(col_name: str):
    """Hachage cryptographique salé SHA-256 pour la pseudonymisation RGPD."""
    c = F.col(col_name)
    return F.when(
        c.isNotNull(),
        F.sha2(F.concat(F.lit(GDPR_SALT), F.lit(":"), F.trim(c.cast("string"))), 256),
    )


def decode_debezium_decimal(col_name: str, scale: int = 2):
    """Décode un NUMERIC(p, s) PostgreSQL envoyé en Base64 par Debezium (ou déjà numérique)."""
    c = F.col(col_name)
    return (
        F.when(c.isNull(), F.lit(None).cast("double"))
        .when(c.rlike(r"^-?[0-9]+(\.[0-9]+)?$"), c.cast("double"))
        .otherwise(
            F.conv(F.hex(F.unbase64(c)), 16, 10).cast("double") / F.lit(float(10 ** scale))
        )
    )


def decode_debezium_date(col_name: str):
    """Décode une DATE PostgreSQL envoyée en jours depuis 1970-01-01 par Debezium (ou ISO)."""
    c = F.col(col_name)
    return (
        F.when(c.isNull(), F.lit(None).cast("date"))
        .when(
            c.rlike(r"^-?[0-9]+$"),
            F.expr(f"date_add(DATE '1970-01-01', CAST(`{col_name}` AS INT))"),
        )
        .otherwise(F.to_date(c))
    )


def decode_debezium_timestamp(col_name: str):
    """Décode un TIMESTAMP PostgreSQL envoyé en microsecondes/ms epoch par Debezium (ou ISO)."""
    c = F.col(col_name)
    return (
        F.when(c.isNull(), F.lit(None).cast("timestamp"))
        .when(c.rlike(r"^[0-9]{15,}$"), (c.cast("double") / F.lit(1_000_000.0)).cast("timestamp"))
        .when(c.rlike(r"^[0-9]{12,14}$"), (c.cast("double") / F.lit(1_000.0)).cast("timestamp"))
        .otherwise(F.to_timestamp(c))
    )


def load_latest_cdc(spark: SparkSession, table_name: str, schema: StructType, pk_col: str) -> DataFrame:
    """Reconstruit l'état courant dédupliqué d'une table CDC Bronze en excluant les DELETE ('d')."""
    bronze_df = spark.read.format("delta").load(f"{BRONZE_BUCKET}/cdc/{table_name}")

    parsed_df = (
        bronze_df.withColumn(
            "record",
            F.from_json(F.coalesce(F.col("after_json"), F.col("before_json")), schema),
        )
        .select(
            F.col("record.*"),
            F.col("cdc_op"),
            F.col("cdc_ts_ms").cast("long").alias("cdc_ts_ms"),
            F.col("kafka_offset"),
            F.col("ingestion_ts"),
        )
        .filter(F.col(pk_col).isNotNull())
    )

    w = Window.partitionBy(pk_col).orderBy(
        F.col("cdc_ts_ms").desc_nulls_last(),
        F.col("kafka_offset").desc_nulls_last(),
    )

    return (
        parsed_df.withColumn("_rn", F.row_number().over(w))
        .filter((F.col("_rn") == 1) & (F.col("cdc_op") != "d"))
        .drop("_rn", "cdc_op", "cdc_ts_ms", "kafka_offset")
        .withColumn("silver_processed_ts", F.current_timestamp())
    )


def write_silver_delta(df: DataFrame, name: str) -> int:
    path = f"{SILVER_BUCKET}/{name}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )
    count = df.count()
    print(f"[SILVER] {path} -> {count} lignes écrites.")
    return count


def process_cdc_tables(spark: SparkSession):
    # 1. Conducteurs (pseudonymisation du nom + suppression de la colonne nominative)
    conducteurs_df = (
        load_latest_cdc(spark, "conducteurs", CONDUCTEURS_SCHEMA, "driver_id")
        .withColumn("nom_hash", salted_sha256("nom"))
        .withColumn("ville", F.trim(F.col("ville")))
        .drop("nom")
    )
    write_silver_delta(conducteurs_df, "conducteurs")

    # 2. Véhicules (pseudonymisation de l'immatriculation + suppression en clair)
    vehicules_df = (
        load_latest_cdc(spark, "vehicules", VEHICULES_SCHEMA, "vehicle_id")
        .withColumn("immatriculation_hash", salted_sha256("immatriculation"))
        .withColumn("marque", F.trim(F.col("marque")))
        .drop("immatriculation")
    )
    write_silver_delta(vehicules_df, "vehicules")

    # 3. Contrats (décodage NUMERIC/DATE Debezium + pseudonymisation du numéro de contrat)
    contrats_df = (
        load_latest_cdc(spark, "contrats", CONTRATS_SCHEMA, "contract_id")
        .withColumn("contract_id_hash", salted_sha256("contract_id"))
        .withColumn("prime_annuelle", F.round(decode_debezium_decimal("prime_annuelle", 2), 2))
        .withColumn("date_debut", decode_debezium_date("date_debut"))
        .withColumn("statut", F.upper(F.trim(F.col("statut"))))
        .drop("contract_id")
    )
    write_silver_delta(contrats_df, "contrats")

    # 4. Sinistres (décodage NUMERIC/TIMESTAMP + même hachage contract_id_hash pour rester joignable)
    sinistres_df = (
        load_latest_cdc(spark, "sinistres", SINISTRES_SCHEMA, "claim_id")
        .withColumn("contract_id_hash", salted_sha256("contract_id"))
        .withColumn("date_sinistre", decode_debezium_timestamp("date_sinistre"))
        .withColumn("montant", F.round(decode_debezium_decimal("montant", 2), 2))
        .withColumn("gravite", F.upper(F.trim(F.col("gravite"))))
        .drop("contract_id")
    )
    write_silver_delta(sinistres_df, "sinistres")

    return conducteurs_df, vehicules_df, contrats_df, sinistres_df


def process_telematics(spark: SparkSession):
    bronze_tel = spark.read.format("delta").load(f"{BRONZE_BUCKET}/telematics_events")

    typed_df = (
        bronze_tel.select(
            F.trim(F.col("event_id")).alias("event_id"),
            F.trim(F.col("trip_id")).alias("trip_id"),
            F.trim(F.col("vehicle_id")).alias("vehicle_id"),
            F.col("timestamp").alias("raw_timestamp"),
            F.to_timestamp(F.col("timestamp")).alias("event_ts"),
            F.col("speed_kmh").cast("double").alias("speed_kmh"),
            F.col("acceleration_ms2").cast("double").alias("acceleration_ms2"),
            F.col("harsh_braking").cast("boolean").alias("harsh_braking"),
            F.col("sharp_turn").cast("boolean").alias("sharp_turn"),
            F.col("is_night").cast("boolean").alias("is_night"),
            F.trim(F.col("zone")).alias("zone"),
            F.col("kafka_offset"),
            F.col("ingestion_ts"),
        )
    )

    # Mêmes règles qualité que quality/gx_checks.py + validation du timestamp
    w_dedup = Window.partitionBy("event_id").orderBy(
        F.col("ingestion_ts").asc_nulls_last(),
        F.col("kafka_offset").asc_nulls_last(),
    )

    checked_df = (
        typed_df.withColumn(
            "_is_duplicate",
            F.when(F.col("event_id").isNotNull(), F.row_number().over(w_dedup) > 1).otherwise(False),
        )
        .withColumn(
            "_reasons",
            F.array_compact(
                F.array(
                    F.when(F.col("event_id").isNull(), F.lit("null_event_id")),
                    F.when(F.col("_is_duplicate"), F.lit("duplicate_event_id")),
                    F.when(F.col("vehicle_id").isNull(), F.lit("null_vehicle_id")),
                    F.when(F.col("event_ts").isNull(), F.lit("invalid_or_null_timestamp")),
                    F.when(
                        F.col("speed_kmh").isNull() | (F.col("speed_kmh") < 0.0) | (F.col("speed_kmh") > 220.0),
                        F.lit("speed_out_of_range"),
                    ),
                    F.when(
                        F.col("acceleration_ms2").isNull()
                        | (F.col("acceleration_ms2") < -15.0)
                        | (F.col("acceleration_ms2") > 15.0),
                        F.lit("accel_out_of_range"),
                    ),
                )
            ),
        )
        .withColumn("rejection_reason", F.array_join(F.col("_reasons"), ";"))
    )

    valid_df = (
        checked_df.filter(F.size(F.col("_reasons")) == 0)
        .drop("_is_duplicate", "_reasons", "rejection_reason", "raw_timestamp", "kafka_offset")
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("silver_processed_ts", F.current_timestamp())
    )

    quarantine_df = (
        checked_df.filter(F.size(F.col("_reasons")) > 0)
        .drop("_is_duplicate", "_reasons")
        .withColumn("quarantined_ts", F.current_timestamp())
    )

    write_silver_delta(valid_df, "telematics_events")
    write_silver_delta(quarantine_df, "quarantine_telematics")
    return valid_df, quarantine_df


def build_enriched_telematics(
    tel_df: DataFrame,
    vehicules_df: DataFrame,
    conducteurs_df: DataFrame,
    contrats_df: DataFrame,
) -> DataFrame:
    """Jointure complète trajets + véhicules + conducteurs + contrat actif (100% pseudonymisée)."""
    # 1 seul contrat par conducteur (priorité au contrat ACTIF le plus récent) pour éviter toute duplication
    w_ctr = Window.partitionBy("driver_id").orderBy(
        F.when(F.col("statut") == "ACTIF", F.lit(0)).otherwise(F.lit(1)).asc(),
        F.col("date_debut").desc_nulls_last(),
    )
    active_contrats = (
        contrats_df.withColumn("_rn", F.row_number().over(w_ctr))
        .filter(F.col("_rn") == 1)
        .select(
            "driver_id",
            "contract_id_hash",
            "prime_annuelle",
            "date_debut",
            "statut",
        )
    )

    veh_clean = vehicules_df.select(
        "vehicle_id",
        "driver_id",
        "immatriculation_hash",
        "marque",
        "puissance_fiscale",
        "annee",
    )

    drv_clean = conducteurs_df.select(
        "driver_id",
        "nom_hash",
        "age",
        "annees_permis",
        "ville",
    )

    enriched_df = (
        tel_df.join(veh_clean, on="vehicle_id", how="left")
        .join(drv_clean, on="driver_id", how="left")
        .join(active_contrats, on="driver_id", how="left")
    )

    write_silver_delta(enriched_df, "telematics_enriched")
    return enriched_df


if __name__ == "__main__":
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("=== Démarrage du job Silver (Nettoyage, Jointures & Pseudonymisation RGPD) ===")
    conducteurs_df, vehicules_df, contrats_df, sinistres_df = process_cdc_tables(spark)
    valid_tel_df, _ = process_telematics(spark)
    build_enriched_telematics(valid_tel_df, vehicules_df, conducteurs_df, contrats_df)
    print("=== Couche Silver générée avec succès ===")
    spark.stop()