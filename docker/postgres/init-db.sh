#!/bin/bash
# Execute une seule fois, a la creation du volume Postgres.
# Cree une base + un proprietaire par application et des roles en lecture seule.
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE ROLE airflow  LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE ROLE mlflow   LOGIN PASSWORD '${MLFLOW_DB_PASSWORD}';
CREATE ROLE superset LOGIN PASSWORD '${SUPERSET_DB_PASSWORD}';
CREATE ROLE retail_etl  LOGIN PASSWORD '${ETL_DB_PASSWORD}';       -- ecrit serving + monitoring
CREATE ROLE superset_ro LOGIN PASSWORD '${SUPERSET_RO_PASSWORD}';  -- lit serving uniquement
CREATE ROLE grafana_ro  LOGIN PASSWORD '${GRAFANA_RO_PASSWORD}';   -- lit monitoring (+ 2 tables Airflow)
CREATE DATABASE airflow  OWNER airflow;
CREATE DATABASE mlflow   OWNER mlflow;
CREATE DATABASE superset OWNER superset;
CREATE DATABASE retail_dwh OWNER retail_etl;
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname retail_dwh <<SQL
REVOKE ALL ON DATABASE retail_dwh FROM PUBLIC;
GRANT CONNECT ON DATABASE retail_dwh TO retail_etl, superset_ro, grafana_ro;
REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA serving    AUTHORIZATION retail_etl;   -- Serving Layer (Gold) pour Superset
CREATE SCHEMA monitoring AUTHORIZATION retail_etl;   -- metriques techniques pour Grafana
GRANT USAGE ON SCHEMA serving    TO superset_ro;
GRANT USAGE ON SCHEMA monitoring TO grafana_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE retail_etl IN SCHEMA serving    GRANT SELECT ON TABLES TO superset_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE retail_etl IN SCHEMA monitoring GRANT SELECT ON TABLES TO grafana_ro;
SQL
echo "init-db.sh : bases et roles crees"
