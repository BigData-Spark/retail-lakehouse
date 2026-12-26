"""Tache 10 du DAG (CDC 8.2) : enregistrement des resultats dans MLflow.

Pour chaque execution du pipeline, cree un run parent et un run enfant par modele :
  - parametres  : etapes du Pipeline et hyperparametres MLlib (lus dans data/models/<modele>) + decoupage chronologique
  - metriques   : MAE, RMSE, R2 (gold/model_metrics) + gain de MAE par rapport a la reference J-7
  - artefacts   : PipelineModel MLlib sauvegarde + predictions du jeu de test (CSV)
Le meilleur modele ML (MAE la plus basse, hors reference) est ajoute au Model Registry.
Aucun entrainement ici : on journalise ce que train_models.py a produit (aucun code des binomes modifie).
"""
import json
import os
import sys
import tempfile
import time
from pathlib import Path

import mlflow
from mlflow.tracking import MlflowClient

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.lake import LAKE, exists, read_delta  # noqa: E402

TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
EXPERIMENT = "retail_daily_revenue_forecast"
REGISTERED_NAME = "retail_daily_revenue_forecaster"
MODELS_DIR = Path(os.getenv("MODELS_DIR", str(LAKE.parent / "models")))
# nom dans gold/model_metrics -> (colonne de gold/daily_predictions, dossier du modele MLlib)
MODELS = {
    "J-7": ("BaselinePrediction", None),
    "LinearRegression": ("LinearPrediction", "LinearPrediction"),
    "RandomForest": ("ForestPrediction", "ForestPrediction"),
    "TunedRandomForest": ("TunedForestPrediction", "TunedForestPrediction"),
}


def wait_for_server(client, attempts=20):
    for i in range(attempts):
        try:
            client.search_experiments(max_results=1)
            return
        except Exception as exc:  # serveur pas encore pret
            print(f"MLflow indisponible ({type(exc).__name__}), nouvel essai {i + 1}/{attempts}")
            time.sleep(5)
    raise SystemExit("ECHEC : serveur MLflow injoignable")


def read_metadata(folder: Path) -> dict:
    """Lit le fichier metadata ecrit par Spark (classe, parametres, version)."""
    files = sorted((folder / "metadata").glob("part-*"))
    return json.loads(files[0].read_text(encoding="utf-8").splitlines()[0]) if files else {}


def spark_params(model_dir: Path) -> dict:
    """Etapes du PipelineModel et hyperparametres reels du modele (derniere etape)."""
    # Les dossiers des etapes commencent par leur numero : 0_..., 1_..., 2_...
    stages = sorted((model_dir / "stages").glob("*"), key=lambda p: int(p.name.split("_")[0]))
    meta = read_metadata(stages[-1] if stages else model_dir)
    if not meta:
        return {}
    params = {f"spark.{k}": str(v)[:250] for k, v in meta.get("paramMap", {}).items()}
    params["spark.class"] = meta.get("class", "")
    params["spark.version"] = meta.get("sparkVersion", "")
    if stages:
        names = [read_metadata(stage).get("class", "").split(".")[-1] for stage in stages]
        params["spark.pipeline"] = " -> ".join(names)
    return params


def main() -> int:
    for needed in ("gold/model_metrics", "gold/daily_predictions"):
        if not exists(needed):
            print(f"ECHEC : {needed} introuvable")
            return 1
    metrics = read_delta("gold/model_metrics").set_index("Model")
    preds = read_delta("gold/daily_predictions").sort_values("InvoiceDay")
    total_days = len(read_delta("gold/daily_ml_features", ["InvoiceDay"])) if exists("gold/daily_ml_features") else None
    run_label = os.getenv("AIRFLOW_RUN_ID", "manual")
    base_mae = float(metrics.loc["J-7", "MAE"])

    mlflow.set_tracking_uri(TRACKING_URI)
    client = MlflowClient()
    wait_for_server(client)
    mlflow.set_experiment(EXPERIMENT)

    best_name, best_mae, best_run = None, float("inf"), None
    with mlflow.start_run(run_name=f"pipeline_{run_label}") as parent:
        mlflow.set_tags({"airflow_run_id": run_label, "dataset": "UCI Online Retail",
                         "target": "chiffre d'affaires journalier net (GBP)", "split": "chronologique 80/20",
                         "retraining": "chaque semaine de test, sur le passe seulement"})
        mlflow.log_params({"test_start": str(preds["InvoiceDay"].min()), "test_end": str(preds["InvoiceDay"].max()),
                           "test_days": len(preds), "history_days": total_days if total_days is not None else "n/a"})
        for model, (column, folder) in MODELS.items():
            if model not in metrics.index:
                print(f"Modele {model} absent de model_metrics : ignore")
                continue
            m = metrics.loc[model]
            with mlflow.start_run(run_name=model, nested=True) as run:
                mlflow.set_tags({"model_type": model, "framework": "spark_mllib" if folder else "regle simple",
                                 "airflow_run_id": run_label})
                mlflow.log_param("model", model)
                if folder and (MODELS_DIR / folder).is_dir():
                    mlflow.log_params(spark_params(MODELS_DIR / folder))
                mlflow.log_metrics({"mae": float(m["MAE"]), "rmse": float(m["RMSE"]), "r2": float(m["R2"]),
                                    "mae_gain_vs_baseline_pct": 100 * (base_mae - float(m["MAE"])) / base_mae})
                with tempfile.TemporaryDirectory() as tmp:
                    csv = Path(tmp) / f"predictions_{model}.csv"
                    preds[["InvoiceDay", "NetRevenue", column]].rename(columns={column: "Prediction"}).to_csv(csv, index=False)
                    mlflow.log_artifact(str(csv), artifact_path="predictions")
                if folder and (MODELS_DIR / folder).is_dir():
                    mlflow.log_artifacts(str(MODELS_DIR / folder), artifact_path="spark_model")
                if folder and float(m["MAE"]) < best_mae:
                    best_name, best_mae, best_run = model, float(m["MAE"]), run.info.run_id
                print(f"{model:<18} MAE={m['MAE']:.2f} RMSE={m['RMSE']:.2f} R2={m['R2']:.3f}  -> run {run.info.run_id}")

        if best_run:
            mlflow.set_tag("best_model", best_name)
            mlflow.log_metric("best_mae", best_mae)
            try:
                mv = mlflow.register_model(f"runs:/{best_run}/spark_model", REGISTERED_NAME)
                client.set_registered_model_alias(REGISTERED_NAME, "champion", mv.version)
                print(f"Registry : {REGISTERED_NAME} v{mv.version} (alias champion) = {best_name}")
            except Exception as exc:  # le suivi des experiences reste valide meme sans registry
                print(f"Registry ignore ({type(exc).__name__}: {exc})")
        print(f"MLflow : run parent {parent.info.run_id} dans l'experience '{EXPERIMENT}'")
    return 0


if __name__ == "__main__":
    sys.exit(main())
