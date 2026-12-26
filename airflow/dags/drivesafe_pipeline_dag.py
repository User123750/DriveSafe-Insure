from datetime import datetime, timedelta
import docker
from airflow import DAG
from airflow.operators.python import PythonOperator


SPARK_CONTAINER_NAME = "drivesafe-spark"
SPARK_SUBMIT_BASE = [
    "/opt/spark/bin/spark-submit",
    "--master", "local[2]",
    "--driver-memory", "768m",
    "--conf", "spark.jars.ivy=/tmp/.ivy2",
    "--packages",
    "io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.postgresql:postgresql:42.7.3",
]


def run_spark_job(script_path: str, script_args: list[str] | None = None):
    """Exécute un job PySpark dans le conteneur drivesafe-spark via Docker SDK."""
    client = docker.from_env()
    try:
        container = client.containers.get(SPARK_CONTAINER_NAME)
    except docker.errors.NotFound as exc:
        raise RuntimeError(
            f"Conteneur '{SPARK_CONTAINER_NAME}' introuvable. Lance d'abord spark."
        ) from exc

    cmd = SPARK_SUBMIT_BASE + [script_path] + (script_args or [])
    print(f">>> Lancement dans {SPARK_CONTAINER_NAME} : {' '.join(cmd)}")

    exec_result = container.exec_run(cmd, demux=False)
    output = exec_result.output.decode("utf-8", errors="replace") if exec_result.output else ""
    print(output)

    if exec_result.exit_code != 0:
        raise RuntimeError(
            f"Échec du job Spark {script_path} (exit_code={exec_result.exit_code})"
        )
    print(f">>> Job Spark terminé avec succès : {script_path}")


default_args = {
    "owner": "drivesafe-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="drivesafe_medallion_ml_pipeline",
    description="Pipeline Big Data DriveSafe Insure : Bronze -> Silver (RGPD) -> Gold -> MLlib/MLflow -> Superset -> VACUUM",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=True,
    tags=["drivesafe", "medallion", "spark", "mllib", "superset"],
) as dag:

    check_bronze_layer = PythonOperator(
        task_id="check_bronze_layer",
        python_callable=run_spark_job,
        op_kwargs={"script_path": "/opt/spark-apps/verify_bronze.py"},
    )

    silver_transformation = PythonOperator(
        task_id="silver_transformation",
        python_callable=run_spark_job,
        op_kwargs={"script_path": "/opt/spark-apps/silver_transformation.py"},
    )

    verify_silver_quality = PythonOperator(
        task_id="verify_silver_quality",
        python_callable=run_spark_job,
        op_kwargs={"script_path": "/opt/spark-apps/verify_silver.py"},
    )

    gold_analytics = PythonOperator(
        task_id="gold_analytics",
        python_callable=run_spark_job,
        op_kwargs={"script_path": "/opt/spark-apps/gold_analytics.py"},
    )

    train_and_score_ml = PythonOperator(
        task_id="train_and_score_ml",
        python_callable=run_spark_job,
        op_kwargs={"script_path": "/opt/spark-apps/train_risk_model.py"},
    )

    export_gold_to_postgres = PythonOperator(
        task_id="export_gold_to_postgres",
        python_callable=run_spark_job,
        op_kwargs={"script_path": "/opt/spark-apps/export_gold_to_postgres.py"},
    )

    delta_vacuum_retention = PythonOperator(
        task_id="delta_vacuum_retention",
        python_callable=run_spark_job,
        op_kwargs={
            "script_path": "/opt/spark-apps/delta_vacuum.py",
            "script_args": ["--retention-hours", "168"],
        },
    )

    (
        check_bronze_layer
        >> silver_transformation
        >> verify_silver_quality
        >> gold_analytics
        >> train_and_score_ml
        >> export_gold_to_postgres
        >> delta_vacuum_retention
    )