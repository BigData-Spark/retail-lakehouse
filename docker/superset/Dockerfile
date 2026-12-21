# Superset + pilote PostgreSQL (la base serving est dans Postgres)
FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir psycopg2-binary \
    || uv pip install --python /app/.venv/bin/python psycopg2-binary
USER superset
