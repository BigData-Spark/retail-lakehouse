"""Vérifie que les modèles n'utilisent jamais le futur (pas de fuite de données).

Principe : on multiplie par 5 toutes les ventes à partir du 01/11/2011, en mémoire.
Les prévisions faites jusqu'au 01/11 inclus doivent rester exactement les mêmes.
Ce script lit seulement gold/daily_ml_features : il n'écrit rien.
"""
import sys
from datetime import date

sys.dont_write_bytecode = True
sys.path.insert(0, "/app/src/ml")
from pyspark.sql import SparkSession, functions as F
from train_models import GOLD, add_features, build_pipelines, weekly_forecasts

CHANGE = date(2011, 11, 1)


def change_future(daily):
    """Multiplie par 5 les ventes du 01/11 et des jours suivants."""
    changed = daily.withColumn("NetRevenue", F.when(
        F.col("InvoiceDay") >= CHANGE, F.col("NetRevenue") * 5).otherwise(F.col("NetRevenue")))
    # Les ventes passées ne voient le changement qu'à partir du lendemain.
    for name in ("PreviousDaySales", "PreviousWeekSales", "MovingAverage7Days"):
        changed = changed.withColumn(name, F.when(
            F.col("InvoiceDay") > CHANGE, F.col(name) * 5).otherwise(F.col(name)))
    return changed


def main():
    spark = (SparkSession.builder.appName("verifier_fuite_ml")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ok = True
    try:
        daily = spark.read.format("delta").load(f"{GOLD}/daily_ml_features")
        normal = add_features(daily).coalesce(1).cache()
        modified = add_features(change_future(daily)).coalesce(1).cache()
        dates = [r.InvoiceDay for r in normal.select("InvoiceDay").orderBy("InvoiceDay").collect()]
        test_dates = dates[len(dates) * 4 // 5:]
        for column, pipeline, grid, relative in build_pipelines():
            before, _ = weekly_forecasts(pipeline, grid[0], relative, normal, test_dates)
            after, _ = weekly_forecasts(pipeline, grid[0], relative, modified, test_dates)
            old = {r.InvoiceDay: r.forecast for r in before}
            new = {r.InvoiceDay: r.forecast for r in after}
            past = max(abs(old[d] - new[d]) for d in test_dates if d <= CHANGE)
            future = max(abs(old[d] - new[d]) for d in test_dates if d > CHANGE)
            good = past < 0.01 and future > 0.01
            ok = ok and good
            print(f"{'OK' if good else 'ECHEC'} {column} : écart jusqu'au 01/11 = {past:.2f}, "
                  f"écart après = {future:.2f}", flush=True)
        print("RESULTAT : aucune fuite de données" if ok else "RESULTAT : ECHEC")
    finally:
        spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
