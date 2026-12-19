import json
import os
import tempfile

import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql.types import DoubleType
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
GOLD_BUCKET = "s3a://gold"

MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MLFLOW_EXPERIMENT = "DriveSafe-Risk-Prediction"

FEATURE_COLS = [
    "age",
    "annees_permis",
    "puissance_fiscale",
    "vitesse_moyenne",
    "vitesse_max",
    "accel_abs_moyenne",
    "taux_freinage_brusque",
    "taux_virage_serre",
    "taux_conduite_nuit",
    "nb_sinistres_conducteur",
]


def build_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("DriveSafe-MLlib-Risk-Model")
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


def stratified_split(df: DataFrame, label_col: str = "label", train_ratio: float = 0.8, seed: int = 42):
    """Split stratifié par classe garantissant la présence des deux classes en train et test."""
    w = Window.partitionBy(label_col).orderBy(F.rand(seed=seed))
    ranked = df.withColumn("_pct_rank", F.percent_rank().over(w))
    train_df = ranked.filter(F.col("_pct_rank") < train_ratio).drop("_pct_rank")
    test_df = ranked.filter(F.col("_pct_rank") >= train_ratio).drop("_pct_rank")
    return train_df, test_df


def evaluate_predictions(predictions: DataFrame) -> dict:
    roc_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    pr_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    f1_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1"
    )
    acc_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    )
    prec_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="weightedPrecision"
    )
    rec_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="weightedRecall"
    )

    return {
        "auc_roc": round(float(roc_eval.evaluate(predictions)), 4),
        "auc_pr": round(float(pr_eval.evaluate(predictions)), 4),
        "f1_score": round(float(f1_eval.evaluate(predictions)), 4),
        "accuracy": round(float(acc_eval.evaluate(predictions)), 4),
        "precision": round(float(prec_eval.evaluate(predictions)), 4),
        "recall": round(float(rec_eval.evaluate(predictions)), 4),
    }


def train_and_log_model(
    model_name: str,
    classifier,
    hyperparams: dict,
    train_df: DataFrame,
    test_df: DataFrame,
):
    assembler = VectorAssembler(
        inputCols=FEATURE_COLS,
        outputCol="features_raw",
        handleInvalid="keep",
    )
    scaler = StandardScaler(
        inputCol="features_raw",
        outputCol="features",
        withMean=True,
        withStd=True,
    )
    pipeline = Pipeline(stages=[assembler, scaler, classifier])

    with mlflow.start_run(run_name=model_name) as run:
        model = pipeline.fit(train_df)
        preds = model.transform(test_df)
        metrics = evaluate_predictions(preds)

        # Importance des features du classifieur (dernier stage du pipeline)
        clf_model = model.stages[-1]
        importances = {
            col_name: round(float(val), 4)
            for col_name, val in zip(FEATURE_COLS, clf_model.featureImportances.toArray())
        }
        sorted_importances = dict(
            sorted(importances.items(), key=lambda x: x[1], reverse=True)
        )

        # Logging MLflow
        mlflow.log_params({
            "model_type": model_name,
            "train_rows": train_df.count(),
            "test_rows": test_df.count(),
            "num_features": len(FEATURE_COLS),
            "features": ",".join(FEATURE_COLS),
            **hyperparams,
        })
        mlflow.log_metrics(metrics)

        with tempfile.TemporaryDirectory() as tmpdir:
            fi_path = os.path.join(tmpdir, "feature_importances.json")
            with open(fi_path, "w", encoding="utf-8") as f:
                json.dump(sorted_importances, f, indent=2, ensure_ascii=False)
            mlflow.log_artifact(fi_path, artifact_path="analysis")

            summary_path = os.path.join(tmpdir, "evaluation_summary.json")
            with open(summary_path, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "model_name": model_name,
                        "run_id": run.info.run_id,
                        "metrics": metrics,
                        "hyperparams": hyperparams,
                        "feature_importances": sorted_importances,
                    },
                    f,
                    indent=2,
                    ensure_ascii=False,
                )
            mlflow.log_artifact(summary_path, artifact_path="analysis")

        print(
            f"[MLflow] {model_name} (run={run.info.run_id[:8]}) -> "
            f"AUC-ROC={metrics['auc_roc']} | F1={metrics['f1_score']} | Acc={metrics['accuracy']}"
        )
        return {
            "name": model_name,
            "run_id": run.info.run_id,
            "model": model,
            "metrics": metrics,
            "importances": sorted_importances,
        }


def score_drivers(
    spark: SparkSession,
    best_result: dict,
) -> DataFrame:
    """Applique le meilleur modèle sur gold/driver_features et écrit gold/driver_risk_scores."""
    driver_df = spark.read.format("delta").load(f"{GOLD_BUCKET}/driver_features")

    # Aligne le nom de colonne nb_sinistres avec celui utilisé lors de l'entraînement
    prepared_df = (
        driver_df.withColumn("nb_sinistres_conducteur", F.col("nb_sinistres").cast("double"))
        .na.fill(0.0, subset=FEATURE_COLS)
    )

    scored_raw = best_result["model"].transform(prepared_df)
    extract_prob = F.udf(lambda v: float(v[1]) if v is not None else 0.0, DoubleType())
    scored_df = (
        scored_raw.withColumn(
            "risk_probability",
            F.round(extract_prob(F.col("probability")), 4),
        )
        .withColumn("predicted_risk_label", F.col("prediction").cast("int"))
        .withColumn(
            "risk_class",
            F.when(F.col("risk_probability") >= 0.70, F.lit("ELEVE"))
            .when(F.col("risk_probability") >= 0.35, F.lit("MOYEN"))
            .otherwise(F.lit("FAIBLE")),
        )
        # Tarification ajustée selon le risque prédit (comparaison prime actuelle vs suggérée dans Superset)
        .withColumn(
            "prime_suggeree",
            F.round(
                F.col("prime_annuelle")
                * (
                    F.when(F.col("risk_probability") >= 0.70, F.lit(1.25))
                    .when(F.col("risk_probability") >= 0.35, F.lit(1.05))
                    .otherwise(F.lit(0.90))
                ),
                2,
            ),
        )
        .withColumn("model_name", F.lit(best_result["name"]))
        .withColumn("mlflow_run_id", F.lit(best_result["run_id"]))
        .withColumn("scored_at", F.current_timestamp())
        .drop(
            "nb_sinistres_conducteur",
            "features_raw",
            "features",
            "rawPrediction",
            "probability",
            "prediction",
        )
    )

    output_path = f"{GOLD_BUCKET}/driver_risk_scores"
    (
        scored_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(output_path)
    )
    print(f"\n[GOLD ML] Scoring final écrit dans {output_path} ({scored_df.count()} conducteurs).")
    return scored_df


def main():
    spark = build_spark_session()
    try:
        print("=== Démarrage du pipeline Spark MLlib + MLflow (Tâche 6) ===")
        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        mlflow.set_experiment(MLFLOW_EXPERIMENT)

        # 1. Chargement et préparation de gold/trip_features
        trip_df = spark.read.format("delta").load(f"{GOLD_BUCKET}/trip_features")
        dataset = (
            trip_df.select(
                *[F.col(c).cast("double").alias(c) for c in FEATURE_COLS],
                F.col("risk_label").cast("double").alias("label"),
            )
            .na.fill(0.0, subset=FEATURE_COLS)
        )

        train_df, test_df = stratified_split(dataset, label_col="label", train_ratio=0.8, seed=42)
        train_df.cache()
        test_df.cache()

        print(f"Dataset trip_features : total={dataset.count()} | train={train_df.count()} | test={test_df.count()}")

        # 2. Entraînement et comparaison de 2 modèles Spark MLlib
        candidates = [
            (
                "RandomForestClassifier",
                RandomForestClassifier(
                    labelCol="label",
                    featuresCol="features",
                    numTrees=30,
                    maxDepth=4,
                    seed=42,
                ),
                {"numTrees": 30, "maxDepth": 4, "seed": 42},
            ),
            (
                "GBTClassifier",
                GBTClassifier(
                    labelCol="label",
                    featuresCol="features",
                    maxIter=20,
                    maxDepth=4,
                    seed=42,
                ),
                {"maxIter": 20, "maxDepth": 4, "seed": 42},
            ),
        ]

        results = []
        for name, clf, params in candidates:
            res = train_and_log_model(name, clf, params, train_df, test_df)
            results.append(res)

        # 3. Sélection du meilleur modèle (AUC-ROC puis F1-score)
        best = max(results, key=lambda r: (r["metrics"]["auc_roc"], r["metrics"]["f1_score"]))
        print(
            f"\n>>> Meilleur modèle sélectionné : {best['name']} "
            f"(AUC-ROC={best['metrics']['auc_roc']}, F1={best['metrics']['f1_score']})"
        )
        print("Top features :", best["importances"])

        # 4. Sauvegarde du meilleur PipelineModel dans MinIO (Gold)
        model_path = f"{GOLD_BUCKET}/models/best_risk_model"
        best["model"].write().overwrite().save(model_path)
        print(f"PipelineModel sauvegardé dans : {model_path}")

        # 5. Scoring final des conducteurs
        scored_drivers = score_drivers(spark, best)
        scored_drivers.select(
            "driver_id",
            "ville",
            "vitesse_moyenne",
            "taux_freinage_brusque",
            "nb_sinistres",
            "risk_label",
            "predicted_risk_label",
            "risk_probability",
            "risk_class",
            "prime_annuelle",
            "prime_suggeree",
        ).show(truncate=False)

        print(f"=== Tâche 6 terminée. Interface MLflow disponible sur http://localhost:5000 ===")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()