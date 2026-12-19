from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("DriveSafe-Verify-Silver")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

FORBIDDEN_PII_COLS = {"nom", "immatriculation", "contract_id"}

tables = [
    "conducteurs",
    "vehicules",
    "contrats",
    "sinistres",
    "telematics_events",
    "quarantine_telematics",
    "telematics_enriched",
]

for name in tables:
    path = f"s3a://silver/{name}"
    print(f"\n=== silver/{name} ===")
    df = spark.read.format("delta").load(path)
    leaked = FORBIDDEN_PII_COLS.intersection(set(df.columns))
    status = "OK (RGPD conforme)" if not leaked else f"ALERTE PII EN CLAIR : {leaked}"
    print(f"Lignes : {df.count()} | Contrôle RGPD : {status}")
    df.show(5, truncate=35)

# Vérifications qualité sur telematics_events Silver
tel = spark.read.format("delta").load("s3a://silver/telematics_events")
quar = spark.read.format("delta").load("s3a://silver/quarantine_telematics")
enr = spark.read.format("delta").load("s3a://silver/telematics_enriched")

bad_rows = tel.filter(
    (F.col("speed_kmh") < 0)
    | (F.col("speed_kmh") > 220)
    | F.col("vehicle_id").isNull()
    | F.col("event_ts").isNull()
).count()
dup_ids = tel.count() - tel.select("event_id").distinct().count()
unmatched_joins = enr.filter(F.col("driver_id").isNull() | F.col("contract_id_hash").isNull()).count()

print("\n=== RÉSUMÉ DES CONTRÔLES SILVER ===")
print(f"Anomalies restantes dans silver/telematics_events : {bad_rows} (attendu: 0)")
print(f"Doublons event_id dans silver/telematics_events   : {dup_ids} (attendu: 0)")
print(f"Jointures orphelines dans telematics_enriched     : {unmatched_joins} (attendu: 0)")
print(f"Lignes isolées en quarantaine                     : {quar.count()}")
print("\nRépartition des motifs de rejet (quarantine_telematics) :")
quar.groupBy("rejection_reason").count().show(truncate=False)

spark.stop()