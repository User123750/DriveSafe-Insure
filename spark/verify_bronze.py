from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("DriveSafe-Verify-Bronze")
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

tables = [
    ("telematics_events", "s3a://bronze/telematics_events"),
    ("cdc_conducteurs", "s3a://bronze/cdc/conducteurs"),
    ("cdc_vehicules", "s3a://bronze/cdc/vehicules"),
    ("cdc_contrats", "s3a://bronze/cdc/contrats"),
    ("cdc_sinistres", "s3a://bronze/cdc/sinistres"),
]

for name, path in tables:
    print(f"\n=== {name} ({path}) ===")
    try:
        df = spark.read.format("delta").load(path)
        print(f"Nombre de lignes : {df.count()}")
        df.show(5, truncate=60)
    except Exception as e:
        print(f"Table non disponible : {e}")

# Vérification rapide que les anomalies sont bien conservées pour Great Expectations
try:
    t_df = spark.read.format("delta").load("s3a://bronze/telematics_events")
    anomalies = t_df.filter(
        (t_df.speed_kmh < 0) | (t_df.speed_kmh > 220) | (t_df.vehicle_id.isNull())
    ).count()
    print(f"\nAnomalies conservées dans Bronze (attendu > 0 après ~20-30s) : {anomalies}")
except Exception:
    pass

spark.stop()