"""Tests de la partie 3 (sans Docker ni Spark) : pytest tests/test_partie3.py"""
import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def catalog():
    return yaml.safe_load((ROOT / "governance/catalog/catalog.yml").read_text(encoding="utf-8"))


def test_catalog_lineage_is_consistent():
    tables = catalog()["tables"]
    names = [t["name"] for t in tables]
    assert len(names) == len(set(names)), "noms de tables en double"
    for t in tables:
        assert set(t.get("upstream", [])) <= set(names), t["name"]
        assert t["owner"] in catalog()["owners"]


def test_catalog_scripts_exist():
    for t in catalog()["tables"]:
        assert (ROOT / t["produced_by"]).is_file(), f"{t['name']} : {t['produced_by']} introuvable"


def test_no_personal_data_in_gold_and_serving_catalog():
    for t in catalog()["tables"]:
        if t["layer"] in ("gold", "serving", "monitoring"):
            assert not t["personal_data"]["contains"], t["name"]
            assert not any("customer" in c["name"].lower() for c in t.get("columns", [])), t["name"]


def test_serving_export_refuses_customer_columns():
    from src.serving.export_gold_to_postgres import guard_rgpd, snake
    guard_rgpd("ok", pd.DataFrame({"invoice_day": [1]}))
    with pytest.raises(SystemExit):
        guard_rgpd("ko", pd.DataFrame({"CustomerHash": ["x"]}))
    assert snake("TunedForestPrediction") == "tuned_forest_prediction"
    assert snake("MAE") == "mae" and snake("R2") == "r2" and snake("InvoiceDay") == "invoice_day"


def test_dag_has_the_ten_cdc_steps():
    # "airflow.models" et non "airflow" : le dossier airflow/ du projet masque le vrai paquet
    pytest.importorskip("airflow.models")
    import os
    os.environ.setdefault("HOST_PROJECT_DIR", "C:/x")
    from airflow.models import DagBag
    bag = DagBag(str(ROOT / "airflow/dags"), include_examples=False)
    assert not bag.import_errors
    dag = bag.dags["retail_lakehouse_pipeline"]
    expected = {"check_data_availability", "ingest_transactions", "load_bronze_batch", "load_bronze_stream",
                "bronze_to_silver", "validate_great_expectations", "build_gold_tables", "prepare_ml_features",
                "train_models", "evaluate_models", "log_to_mlflow"}
    assert expected <= set(dag.task_ids)
    # la validation qualite bloque tout ce qui suit (CDC 8.1 : gestion des echecs)
    assert "validate_great_expectations" in dag.get_task("build_gold_tables").upstream_task_ids
    assert dag.get_task("collect_metrics").trigger_rule == "all_done"


def test_failed_task_makes_the_whole_run_fail():
    """Sans tache finale en ALL_SUCCESS, collect_metrics (ALL_DONE) serait la seule feuille du DAG :
    un echec de validation laisserait le run en "success"."""
    pytest.importorskip("airflow.models")
    import os
    os.environ.setdefault("HOST_PROJECT_DIR", "C:/x")
    from airflow.models import DagBag
    dag = DagBag(str(ROOT / "airflow/dags"), include_examples=False).dags["retail_lakehouse_pipeline"]
    leaves = [t.task_id for t in dag.leaves]
    assert leaves == ["pipeline_succeeded"], leaves
    final = dag.get_task("pipeline_succeeded")
    assert final.trigger_rule == "all_success"
    assert {"log_to_mlflow", "build_catalog", "collect_metrics"} <= final.upstream_task_ids