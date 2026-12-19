from pyspark.sql import SparkSession


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("DriveSafe-Gold-Analytics")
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
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    spark = create_spark_session()

    try:
        print("=== Démarrage du job Gold (Cube Spark SQL & Features MLlib) ===")

        # Lecture des tables Silver réelles depuis MinIO
        tel_df = spark.read.format("delta").load("s3a://silver/telematics_enriched")
        contrats_df = spark.read.format("delta").load("s3a://silver/contrats")
        sinistres_df = spark.read.format("delta").load("s3a://silver/sinistres")

        tel_df.createOrReplaceTempView("silver_telematics")
        contrats_df.createOrReplaceTempView("silver_contrats")
        sinistres_df.createOrReplaceTempView("silver_sinistres")

        # 1. Cube analytique agrégé pour Apache Superset (100% anonymisé)
        analytics_cube_df = spark.sql("""
            SELECT
                ville,
                zone,
                CASE
                    WHEN age < 26 THEN '18-25'
                    WHEN age <= 40 THEN '26-40'
                    ELSE '41+'
                END AS tranche_age,
                marque,
                COUNT(event_id) AS nb_evenements,
                COUNT(DISTINCT trip_id) AS nb_trajets,
                ROUND(AVG(speed_kmh), 2) AS vitesse_moyenne,
                ROUND(MAX(speed_kmh), 2) AS vitesse_max,
                ROUND(AVG(CAST(harsh_braking AS INT)) * 100, 2) AS taux_freinage_brusque_pct,
                ROUND(AVG(CAST(sharp_turn AS INT)) * 100, 2) AS taux_virage_serre_pct,
                ROUND(AVG(CAST(is_night AS INT)) * 100, 2) AS taux_conduite_nuit_pct,
                ROUND(AVG(prime_annuelle), 2) AS prime_moyenne
            FROM silver_telematics
            GROUP BY
                ville,
                zone,
                CASE
                    WHEN age < 26 THEN '18-25'
                    WHEN age <= 40 THEN '26-40'
                    ELSE '41+'
                END,
                marque
        """)

        # 2. Table de profils & features par conducteur (jointure sinistres via contract_id_hash)
        driver_features_df = spark.sql("""
            WITH sinistres_par_conducteur AS (
                SELECT
                    c.driver_id,
                    COUNT(s.claim_id) AS nb_sinistres,
                    ROUND(SUM(s.montant), 2) AS montant_total_sinistres,
                    SUM(CASE WHEN s.gravite = 'ELEVEE' THEN 1 ELSE 0 END) AS nb_sinistres_graves
                FROM silver_sinistres s
                INNER JOIN silver_contrats c
                    ON s.contract_id_hash = c.contract_id_hash
                GROUP BY c.driver_id
            )
            SELECT
                t.driver_id,
                FIRST(t.ville) AS ville,
                FIRST(t.marque) AS marque,
                FIRST(t.puissance_fiscale) AS puissance_fiscale,
                FIRST(t.age) AS age,
                FIRST(t.annees_permis) AS annees_permis,
                FIRST(t.prime_annuelle) AS prime_annuelle,
                COUNT(t.event_id) AS nb_evenements,
                COUNT(DISTINCT t.trip_id) AS nb_trajets,
                ROUND(AVG(t.speed_kmh), 2) AS vitesse_moyenne,
                ROUND(MAX(t.speed_kmh), 2) AS vitesse_max,
                ROUND(AVG(ABS(t.acceleration_ms2)), 2) AS accel_abs_moyenne,
                ROUND(AVG(CAST(t.harsh_braking AS INT)), 4) AS taux_freinage_brusque,
                ROUND(AVG(CAST(t.sharp_turn AS INT)), 4) AS taux_virage_serre,
                ROUND(AVG(CAST(t.is_night AS INT)), 4) AS taux_conduite_nuit,
                COALESCE(s.nb_sinistres, 0) AS nb_sinistres,
                COALESCE(s.montant_total_sinistres, 0.0) AS montant_total_sinistres,
                COALESCE(s.nb_sinistres_graves, 0) AS nb_sinistres_graves,
                CASE
                    WHEN COALESCE(s.nb_sinistres, 0) > 0
                      OR AVG(t.speed_kmh) > 100
                      OR AVG(CAST(t.harsh_braking AS INT)) > 0.25
                    THEN 1
                    ELSE 0
                END AS risk_label
            FROM silver_telematics t
            LEFT JOIN sinistres_par_conducteur s
                ON t.driver_id = s.driver_id
            GROUP BY
                t.driver_id,
                s.nb_sinistres,
                s.montant_total_sinistres,
                s.nb_sinistres_graves
        """)

        # 3. Table de features par trajet (dataset d'entraînement MLlib pour la Tâche 6)
        trip_features_df = spark.sql("""
            WITH sinistres_par_conducteur AS (
                SELECT
                    c.driver_id,
                    COUNT(s.claim_id) AS nb_sinistres
                FROM silver_sinistres s
                INNER JOIN silver_contrats c
                    ON s.contract_id_hash = c.contract_id_hash
                GROUP BY c.driver_id
            )
            SELECT
                t.trip_id,
                t.driver_id,
                FIRST(t.event_date) AS event_date,
                FIRST(t.ville) AS ville,
                FIRST(t.zone) AS zone,
                FIRST(t.age) AS age,
                FIRST(t.annees_permis) AS annees_permis,
                FIRST(t.puissance_fiscale) AS puissance_fiscale,
                FIRST(t.prime_annuelle) AS prime_annuelle,
                COUNT(t.event_id) AS nb_evenements,
                ROUND(AVG(t.speed_kmh), 2) AS vitesse_moyenne,
                ROUND(MAX(t.speed_kmh), 2) AS vitesse_max,
                ROUND(AVG(ABS(t.acceleration_ms2)), 2) AS accel_abs_moyenne,
                ROUND(AVG(CAST(t.harsh_braking AS INT)), 4) AS taux_freinage_brusque,
                ROUND(AVG(CAST(t.sharp_turn AS INT)), 4) AS taux_virage_serre,
                ROUND(AVG(CAST(t.is_night AS INT)), 4) AS taux_conduite_nuit,
                COALESCE(s.nb_sinistres, 0) AS nb_sinistres_conducteur,
                CASE
                    WHEN AVG(t.speed_kmh) > 95
                      OR AVG(CAST(t.harsh_braking AS INT)) > 0.25
                      OR COALESCE(s.nb_sinistres, 0) > 0
                    THEN 1
                    ELSE 0
                END AS risk_label
            FROM silver_telematics t
            LEFT JOIN sinistres_par_conducteur s
                ON t.driver_id = s.driver_id
            GROUP BY
                t.trip_id,
                t.driver_id,
                s.nb_sinistres
        """)

        # Écriture Delta Lake dans le bucket gold
        analytics_cube_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("s3a://gold/analytics_cube")
        driver_features_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("s3a://gold/driver_features")
        trip_features_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("s3a://gold/trip_features")

        print(f"\n=== GOLD 1 : analytics_cube ({analytics_cube_df.count()} lignes) ===")
        analytics_cube_df.show(truncate=False)

        print(f"=== GOLD 2 : driver_features ({driver_features_df.count()} lignes) ===")
        driver_features_df.show(truncate=False)

        print(f"=== GOLD 3 : trip_features ({trip_features_df.count()} lignes, aperçu 10) ===")
        trip_features_df.show(10, truncate=False)

        print("Répartition risk_label dans trip_features :")
        trip_features_df.groupBy("risk_label").count().show()

        print("=== Couche Gold générée avec succès dans s3a://gold/ ===")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
