"""Tache 9 du DAG (CDC 8.1) : evaluation des modeles et comparaison a la reference.

Lit gold/model_metrics (ecrit par train_models.py), compare chaque modele a la methode
de reference simple (ventes du meme jour la semaine precedente, "J-7") et ecrit
docs/ml/model_evaluation.json (pour le rapport technique).
Code retour 1 si les metriques sont absentes ou invalides ; un modele qui ne bat pas la
reference n'est PAS une erreur technique : il est signale dans le rapport (valeur ajoutee du ML).
"""
import json
import math
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.lake import exists, read_delta  # noqa: E402

OUT = Path(os.getenv("DOCS_DIR", "/app/docs")) / "ml" / "model_evaluation.json"
BASELINE = "J-7"


def main() -> int:
    if not exists("gold/model_metrics"):
        print("ECHEC : gold/model_metrics introuvable (train_models.py a-t-il tourne ?)")
        return 1
    metrics = read_delta("gold/model_metrics")
    if metrics.empty or metrics[["MAE", "RMSE", "R2"]].isna().any().any():
        print("ECHEC : metriques vides ou NaN")
        return 1
    if BASELINE not in set(metrics["Model"]):
        print(f"ECHEC : reference {BASELINE} absente de model_metrics")
        return 1

    base = metrics.loc[metrics["Model"] == BASELINE].iloc[0]
    rows = []
    for _, r in metrics.sort_values("MAE").iterrows():
        gain = 100 * (base["MAE"] - r["MAE"]) / base["MAE"] if base["MAE"] else math.nan
        rows.append({"model": r["Model"], "mae": r["MAE"], "rmse": r["RMSE"], "r2": r["R2"],
                     "mae_gain_vs_baseline_pct": round(gain, 2), "beats_baseline": bool(r["MAE"] < base["MAE"])})
    best = next(r for r in rows if r["model"] != BASELINE)

    print(f"{'Modele':<20}{'MAE':>12}{'RMSE':>12}{'R2':>9}{'Gain MAE vs J-7':>18}")
    for r in rows:
        print(f"{r['model']:<20}{r['mae']:>12.2f}{r['rmse']:>12.2f}{r['r2']:>9.3f}{r['mae_gain_vs_baseline_pct']:>17.1f}%")
    verdict = "bat" if best["beats_baseline"] else "NE BAT PAS"
    print(f"Meilleur modele ML : {best['model']} - il {verdict} la reference {BASELINE} (MAE).")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({"baseline": BASELINE, "best_model": best["model"],
                               "best_beats_baseline": best["beats_baseline"], "models": rows},
                              indent=2, ensure_ascii=False), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
