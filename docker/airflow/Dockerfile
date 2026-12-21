# Airflow 2.10.3 + client Docker : les taches du DAG lancent les scripts Spark
# via `docker run retail-spark:3.5.3` (meme methode que scripts/run_partie1.ps1).
FROM docker:27-cli AS dockercli
FROM apache/airflow:2.10.3-python3.11
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
