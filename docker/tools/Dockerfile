# Image "outils" du projet (Python 3.11) : serveur MLflow, export Gold -> Postgres,
# journalisation MLflow, collecteur de metriques Grafana, catalogue, producteur Kafka.
# Lit les tables Delta SANS Spark (bibliotheque deltalake) : image legere.
FROM python:3.11-slim
RUN pip install --no-cache-dir \
    mlflow==2.17.2 deltalake==0.22.3 pandas==2.2.3 pyarrow \
    sqlalchemy==2.0.36 psycopg2-binary==2.9.10 kafka-python==2.0.2 \
    pyyaml requests
WORKDIR /app
