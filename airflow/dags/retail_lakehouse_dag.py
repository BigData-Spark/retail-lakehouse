"""
DAG principal du projet (CDC section 8.1) : orchestre tout le pipeline Lambda + medaillon.

    check_data_availability
        |-- ingest_transactions (Kafka) -- load_bronze_stream --.        (Speed layer)
        '-- load_bronze_batch ------------------------------------+      (Batch layer)
                                                                 v
        bronze_to_silver -> validate_great_expectations -> build_gold_tables -> spark_sql_analytics
        -> prepare_ml_features -> train_models -> evaluate_models -> log_to_mlflow
                                                              '-> export_serving -> build_catalog
        collect_metrics (toujours execute, meme en cas d'echec : alimente Grafana)

Chaque tache lance un conteneur frere via le socket Docker :
  - scripts Spark  -> image retail-spark:3.5.3 (celle de la partie 1, meme commande que run_partie1.ps1)
  - scripts Python -> image retail-tools:1.0   (MLflow, export Postgres, catalogue, producteur Kafka)
Le projet n'est jamais monte en entier : seuls src/, data/, docs/ et governance/ le sont,
donc le fichier .env (secrets) n'est visible dans aucun conteneur de traitement.
"""
import os
import shlex
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

HOST = os.environ.get("HOST_PROJECT_DIR", "").rstrip("/")
SPARK_IMAGE = os.environ.get("SPARK_IMAGE", "retail-spark:3.5.3")
TOOLS_IMAGE = os.environ.get("TOOLS_IMAGE", "retail-tools:1.0")
NETWORK = os.environ.get("DOCKER_NETWORK", "retail-lakehouse_default")
DRIVER_MEMORY = os.environ.get("DRIVER_MEMORY", "4g")
DELTA = os.environ.get("DELTA_PACKAGE", "io.delta:delta-spark_2.12:3.2.1")
KAFKA_PKG = os.environ.get("KAFKA_PACKAGE", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
TOPIC = os.environ.get("KAFKA_TOPIC", "retail_transactions")
LIMIT = os.environ.get("PRODUCER_LIMIT", "5000")
RATE = os.environ.get("PRODUCER_RATE", "0")


def vol(sub, target):
    """Option -v entre guillemets : le chemin du projet peut contenir des espaces ou une apostrophe."""
    return f"-v {shlex.quote(f'{HOST}/{sub}:{target}')} "


def spark_task(task_id, script, packages=DELTA, kafka_network=False, **kwargs):
    """Tache Spark : meme `docker run` que scripts/run_partie1.ps1 (fonction Lancer-Spark)."""
    network = f"--network {NETWORK} " if kafka_network else ""
    cmd = (
        "set -euo pipefail; "
        f"docker run --rm -u root {network}"
        f"{vol('src', '/app/src:ro')}{vol('data', '/app/data')}{vol('docs', '/app/docs')}"
        f"{vol('tests', '/app/tests:ro')}{vol('.ivy', '/tmp/ivy')}"
        f"{SPARK_IMAGE} /opt/spark/bin/spark-submit --driver-memory {DRIVER_MEMORY} "
        f"--conf spark.jars.ivy=/tmp/ivy --packages {packages} /app/{script}"
    )
    return BashOperator(task_id=task_id, bash_command=cmd, pool="spark", **kwargs)


def tools_task(task_id, script, args="", env=(), data_writable=False, **kwargs):
    """Tache Python dans l'image retail-tools (reseau du compose : kafka, postgres, mlflow)."""
    data_mode = "" if data_writable else ":ro"
    env_flags = " ".join(f"-e {e}" for e in env)
    cmd = (
        "set -euo pipefail; "
        f"docker run --rm --network {NETWORK} -w /app "
        f"{vol('src', '/app/src:ro')}{vol('data', '/app/data' + data_mode)}"
        f"{vol('docs', '/app/docs')}{vol('governance', '/app/governance')}"
        f"{env_flags} {TOOLS_IMAGE} python /app/{script} {args}"
    )
    return BashOperator(task_id=task_id, bash_command=cmd, **kwargs)


def check_prerequisites():
    """Tache 1 du CDC : verification de la disponibilite des donnees et de l'environnement."""
    errors = []
    if not HOST:
        errors.append("HOST_PROJECT_DIR est vide : lancer scripts/run_partie3.ps1 (ou renseigner .env).")
    csv = Path("/opt/project/data/raw/online_retail.csv")
    if not csv.exists() or csv.stat().st_size == 0:
        errors.append(f"Dataset introuvable ou vide : data/raw/online_retail.csv ({csv}).")
    for image in (SPARK_IMAGE, TOOLS_IMAGE):
        if subprocess.run(["docker", "image", "inspect", image], capture_output=True).returncode != 0:
            errors.append(f"Image Docker absente : {image}")
    if errors:
        # AirflowFailException : inutile de retenter, il faut corriger l'environnement.
        raise AirflowFailException("\n".join(errors))
    print(f"OK : dataset present ({csv.stat().st_size / 1e6:.1f} Mo), images {SPARK_IMAGE} et {TOOLS_IMAGE} disponibles.")


def log_failure(context):
    ti = context["task_instance"]
    print(f"[ALERTE] echec de {ti.dag_id}.{ti.task_id} (essai {ti.try_number}) - logs : {ti.log_url}")


default_args = {
    "owner": "membre3",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=60),
    "on_failure_callback": log_failure,
}

with DAG(
    dag_id="retail_lakehouse_pipeline",
    description="Pipeline Lambda + medaillon : Kafka/CSV -> Bronze -> Silver -> Gold -> ML -> serving",
    doc_md=__doc__,
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["retail", "lakehouse", "cdc-8.1"],
) as dag:

    check = PythonOperator(task_id="check_data_availability", python_callable=check_prerequisites, retries=0)

    # --- Speed layer : Kafka -> Bronze stream
    ingest = tools_task(
        "ingest_transactions", "src/ingestion/producer.py",
        args=f"--limit {LIMIT} --rate {RATE}",
        env=("KAFKA_BOOTSTRAP=kafka:29092", f"KAFKA_TOPIC={TOPIC}"),
    )
    bronze_stream = spark_task("load_bronze_stream", "src/bronze/stream_to_bronze.py",
                               packages=f"{DELTA},{KAFKA_PKG}", kafka_network=True)

    # --- Batch layer : CSV -> Bronze batch
    bronze_batch = spark_task("load_bronze_batch", "src/bronze/batch_to_bronze.py")

    silver = spark_task("bronze_to_silver", "src/silver/bronze_to_silver.py")

    # Le script sort avec le code 1 si un controle echoue : pas de retry, et le DAG s'arrete ici.
    validate = spark_task("validate_great_expectations", "src/quality/validate_silver.py", retries=0)

    gold = spark_task("build_gold_tables", "src/gold/silver_to_gold.py")
    sql_analytics = spark_task("spark_sql_analytics", "src/sql/analyse_ventes.py")
    features = spark_task("prepare_ml_features", "src/ml/prepare_features.py")
    train = spark_task("train_models", "src/ml/train_models.py", execution_timeout=timedelta(minutes=120))

    evaluate = tools_task("evaluate_models", "src/mlops/evaluate_models.py", retries=0)
    mlflow_log = tools_task("log_to_mlflow", "src/mlops/log_to_mlflow.py",
                            env=("MLFLOW_TRACKING_URI=http://mlflow:5000", "AIRFLOW_RUN_ID={{ run_id }}"))

    # --- Serving layer (Postgres) pour Superset + catalogue de metadonnees
    serving = tools_task("export_serving", "src/serving/export_gold_to_postgres.py",
                         env=("ETL_DB_PASSWORD",))
    catalog = tools_task("build_catalog", "src/governance/build_catalog.py", data_writable=False)

    # Metriques Grafana : executee quoi qu'il arrive pour tracer aussi les echecs
    metrics = tools_task("collect_metrics", "src/monitoring/collect_metrics.py",
                         env=("ETL_DB_PASSWORD", "KAFKA_BOOTSTRAP=kafka:29092", f"KAFKA_TOPIC={TOPIC}"),
                         trigger_rule=TriggerRule.ALL_DONE, retries=0)

    check >> [ingest, bronze_batch]
    ingest >> bronze_stream
    [bronze_batch, bronze_stream] >> silver
    silver >> validate >> gold >> sql_analytics >> features >> train >> evaluate
    evaluate >> [mlflow_log, serving]
    serving >> catalog
    [mlflow_log, catalog] >> metrics

    # Tache finale (ALL_SUCCESS par defaut) : sans elle, collect_metrics (ALL_DONE) est la seule feuille
    # du DAG et, en reussissant, fait passer tout le run en "success" meme si la validation a echoue.
    pipeline_ok = EmptyOperator(task_id="pipeline_succeeded")
    [mlflow_log, catalog, metrics] >> pipeline_ok