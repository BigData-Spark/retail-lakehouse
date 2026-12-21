"""Collecteur de metriques techniques pour Grafana (CDC 9.2).

Mesure l'etat du pipeline (Kafka + tables Delta + rapport Great Expectations) et ecrit
des lignes (ts, metric, label, value) dans monitoring.pipeline_metrics (PostgreSQL).
L'etat et la duree des taches Airflow sont lus directement par Grafana dans la base Airflow.

  python collect_metrics.py            # une mesure
  python collect_metrics.py --loop 30  # une mesure toutes les 30 s (service `collector`)
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.compute as pc
from sqlalchemy import create_engine, text

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.lake import exists, open_table  # noqa: E402

DB_URL = os.getenv("DWH_URL") or (
    f"postgresql+psycopg2://retail_etl:{os.getenv('ETL_DB_PASSWORD', '')}@"
    f"{os.getenv('DWH_HOST', 'postgres')}:5432/retail_dwh")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "retail_transactions")
GE_REPORT = Path(os.getenv("GE_REPORT", "/app/docs/quality/ge_silver_results.json"))
RETENTION_DAYS = 30

DDL = """
CREATE TABLE IF NOT EXISTS monitoring.pipeline_metrics (
    ts timestamptz NOT NULL, metric text NOT NULL, label text NOT NULL DEFAULT '', value double precision);
CREATE INDEX IF NOT EXISTS pipeline_metrics_idx ON monitoring.pipeline_metrics (metric, ts DESC);
"""


def count_rows(rel):
    return open_table(rel).to_pyarrow_dataset().count_rows() if exists(rel) else None


def max_ts(rel, column):
    if not exists(rel):
        return None
    col = open_table(rel).to_pyarrow_dataset().to_table(columns=[column]).column(column)
    return pc.max(col).as_py()


def minutes_since(ts):
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - ts).total_seconds() / 60


def kafka_metrics():
    """Messages produits (offsets de fin du topic) et retard du consommateur Spark."""
    out = []
    try:
        from kafka import KafkaConsumer, TopicPartition
        consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
        parts = consumer.partitions_for_topic(TOPIC) or set()
        tps = [TopicPartition(TOPIC, p) for p in parts]
        ends = consumer.end_offsets(tps) if tps else {}
        consumer.close()
    except Exception as exc:
        print(f"Kafka injoignable : {type(exc).__name__}")
        return [("kafka_up", "", 0.0)]
    consumed = {}
    if exists("bronze/online_retail_stream"):
        df = open_table("bronze/online_retail_stream").to_pyarrow_dataset().to_table(
            columns=["kafka_partition", "kafka_offset"]).to_pandas()
        consumed = (df.groupby("kafka_partition")["kafka_offset"].max() + 1).to_dict()
    out.append(("kafka_up", "", 1.0))
    out.append(("kafka_messages_produced", "", float(sum(ends.values()))))
    total_lag = 0.0
    for tp, end in ends.items():
        lag = max(end - int(consumed.get(tp.partition, 0)), 0)
        total_lag += lag
        out.append(("kafka_consumer_lag_partition", str(tp.partition), float(lag)))
    out.append(("kafka_consumer_lag", "", total_lag))
    return out


def collect():
    m = []
    m += kafka_metrics()
    stream = count_rows("bronze/online_retail_stream")
    batch = count_rows("bronze/online_retail")
    silver = count_rows("silver/online_retail")
    rejects = count_rows("silver/rejects")
    for name, value in [("kafka_messages_consumed", stream), ("bronze_batch_rows", batch),
                        ("bronze_stream_rows", stream), ("silver_rows", silver), ("rejected_rows", rejects)]:
        if value is not None:
            m.append((name, "", float(value)))
    if silver is not None and rejects is not None and (silver + rejects):
        m.append(("reject_rate_pct", "", 100.0 * rejects / (silver + rejects)))
    fresh = minutes_since(max_ts("silver/online_retail", "ingestion_ts"))
    if fresh is not None:
        m.append(("silver_freshness_minutes", "", fresh))
    if exists("gold/daily_sales"):
        last_commit = list(open_table("gold/daily_sales").history(1))[0]["timestamp"] / 1000
        m.append(("gold_freshness_minutes", "", (time.time() - last_commit) / 60))
    if GE_REPORT.exists():
        report = json.loads(GE_REPORT.read_text(encoding="utf-8"))
        stats = report.get("statistics", {})
        m.append(("ge_success", "", 1.0 if report.get("success") else 0.0))
        m.append(("ge_checks_passed", "", float(stats.get("successful_expectations", 0))))
        m.append(("ge_checks_total", "", float(stats.get("evaluated_expectations", 0))))
    return m


def write(engine, metrics):
    now = datetime.now(timezone.utc)
    rows = pd.DataFrame([{"ts": now, "metric": a, "label": b, "value": c} for a, b, c in metrics])
    with engine.begin() as conn:
        for stmt in DDL.strip().split(";"):
            if stmt.strip():
                conn.execute(text(stmt))
        rows.to_sql("pipeline_metrics", conn, schema="monitoring", if_exists="append", index=False)
        conn.execute(text("DELETE FROM monitoring.pipeline_metrics WHERE ts < now() - make_interval(days => :d)"),
                     {"d": RETENTION_DAYS})
    print(f"{now:%H:%M:%S} : {len(rows)} metriques ecrites")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--loop", type=int, default=0, help="intervalle en secondes (0 = une seule mesure)")
    args = p.parse_args()
    engine = create_engine(DB_URL, pool_pre_ping=True)
    while True:
        try:
            write(engine, collect())
        except Exception as exc:
            print(f"Cycle en erreur ({type(exc).__name__}: {exc})")
            if not args.loop:
                return 1
        if not args.loop:
            return 0
        time.sleep(args.loop)


if __name__ == "__main__":
    sys.exit(main())
