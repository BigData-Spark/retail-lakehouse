"""Prévoit le CA du lendemain : deux modèles MLlib comparés à la référence J-7.

Chaque modèle est un Pipeline Spark ML (préparation des variables + modèle).
Les dates restent toujours dans l'ordre : on apprend sur le passé, on prédit la suite.
Chaque semaine, le modèle est réentraîné avec les nouveaux jours connus.
"""
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.tuning import ParamGridBuilder
from pyspark.sql import SparkSession, Window, functions as F

GOLD = "/app/data/lakehouse/gold"
MODELS = "/app/data/models"
WEEK = 7  # nombre de jours prédits avant de réentraîner

# Variables de la forêt initiale (celles de gold/daily_ml_features)
FEATURES = ["DayOfWeek", "Month", "DayOfMonth", "IsWeekend", "PreviousDaySales",
            "PreviousWeekSales", "MovingAverage7Days", "PreviousInvoices"]
# Variables des modèles améliorés : jour de la semaine encodé + ventes passées en proportion
RATIOS = ["PreviousDayRatio", "PreviousWeekRatio", "MovingAverageRatio", "SameDayRatio"]


def add_features(daily):
    """Ajoute le niveau récent des ventes et les ventes exprimées par rapport à ce niveau."""
    days = Window.orderBy("InvoiceDay")
    data = daily
    for name in ("NetRevenue", "PreviousDaySales", "PreviousWeekSales", "MovingAverage7Days"):
        data = data.withColumn(name, F.col(name).cast("double"))

    # level : CA moyen des 28 jours précédents. Le jour à prédire n'est jamais utilisé.
    past_28_days = F.avg("NetRevenue").over(days.rowsBetween(-28, -1))
    data = data.withColumn("level", F.greatest(
        F.coalesce(past_28_days, F.col("MovingAverage7Days")), F.lit(1.0)))

    # same_day : CA moyen du même jour de la semaine sur les 4 dernières semaines.
    lags = [F.coalesce(F.lag("NetRevenue", lag).over(days), F.col("PreviousWeekSales"))
            for lag in (7, 14, 21, 28)]
    data = data.withColumn("same_day", sum(lags) / len(lags))

    # Ventes passées divisées par le niveau récent (1 = jour normal, 2 = deux fois plus).
    sources = ["PreviousDaySales", "PreviousWeekSales", "MovingAverage7Days", "same_day"]
    for ratio, source in zip(RATIOS, sources):
        data = data.withColumn(ratio, F.col(source) / F.col("level"))

    # Cible des modèles améliorés : le CA du jour par rapport au niveau récent.
    return data.withColumn("relative_sales", F.col("NetRevenue") / F.col("level"))


def build_pipelines():
    """Construit les trois Pipelines : étapes de préparation, puis modèle."""
    # Transformer et Estimators de préparation
    encoder = OneHotEncoder(inputCols=["DayOfWeek"], outputCols=["DayOfWeekVec"])
    assembler = VectorAssembler(inputCols=["DayOfWeekVec"] + RATIOS, outputCol="features")
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features")

    # Régression linéaire : elle a besoin de variables à la même échelle (StandardScaler).
    linear = LinearRegression(featuresCol="scaled_features", labelCol="relative_sales")
    linear_pipeline = Pipeline(stages=[encoder, assembler, scaler, linear])
    linear_grid = ParamGridBuilder().addGrid(linear.regParam, [0.0, 0.01, 0.1]).build()

    # Forêt initiale : variables de départ, sans réglage.
    first_forest = RandomForestRegressor(featuresCol="features", labelCol="NetRevenue",
                                         numTrees=100, maxDepth=5, seed=42)
    first_pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURES, outputCol="features"), first_forest])

    # Forêt améliorée : nouvelles variables, cible relative et réglage des paramètres.
    forest = RandomForestRegressor(featuresCol="features", labelCol="relative_sales",
                                   numTrees=100, seed=42)
    forest_pipeline = Pipeline(stages=[encoder, assembler, forest])
    forest_grid = (ParamGridBuilder()
                   .addGrid(forest.maxDepth, [3, 5, 8])
                   .addGrid(forest.minInstancesPerNode, [1, 5]).build())

    # (colonne de prévision, pipeline, grille à tester, cible relative ou non)
    return [("LinearPrediction", linear_pipeline, linear_grid, True),
            ("ForestPrediction", first_pipeline, [{}], False),
            ("TunedForestPrediction", forest_pipeline, forest_grid, True)]


def weekly_forecasts(pipeline, params, relative, data, dates):
    """Prédit les dates semaine par semaine. Avant chaque semaine : fit() sur le passé seulement."""
    rows, model = [], None
    for i in range(0, len(dates), WEEK):
        block = dates[i:i + WEEK]
        past = data.where(F.col("InvoiceDay") < block[0])
        week = data.where(F.col("InvoiceDay").between(block[0], block[-1]))
        model = pipeline.fit(past, params)
        # Une prévision relative est remise en livres sterling avec le niveau récent.
        value = F.col("prediction") * F.col("level") if relative else F.col("prediction")
        rows += model.transform(week).select("InvoiceDay", "NetRevenue",
                                             value.alias("forecast")).collect()
    return rows, model


def score(spark, rows, metric):
    """Calcule une métrique (mae, rmse ou r2) sur une liste de prévisions."""
    frame = spark.createDataFrame(rows, "InvoiceDay date, NetRevenue double, forecast double")
    return RegressionEvaluator(labelCol="NetRevenue", predictionCol="forecast",
                               metricName=metric).evaluate(frame)


def main():
    spark = (SparkSession.builder.appName("train_sales_models")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        # 1. Lire les variables et séparer les dates dans l'ordre : 80 % train, 20 % test
        daily = spark.read.format("delta").load(f"{GOLD}/daily_ml_features")
        data = add_features(daily).coalesce(1).cache()
        dates = [r.InvoiceDay for r in data.select("InvoiceDay").orderBy("InvoiceDay").collect()]
        train_days = len(dates) * 4 // 5
        train_dates, test_dates = dates[:train_days], dates[train_days:]
        if len(train_dates) < 60 or len(test_dates) < 2:
            raise ValueError("Historique insuffisant pour entraîner et évaluer les modèles.")
        # Validation : la fin du train. Le test n'est jamais utilisé pour choisir.
        validation_dates = train_dates[-(train_days // 4):]

        # 2. Pour chaque Pipeline : régler sur la validation, puis prédire le test une seule fois
        forecasts = {}
        for column, pipeline, grid, relative in build_pipelines():
            best_params, best_mae = grid[0], None
            if len(grid) > 1:
                for params in grid:
                    rows, _ = weekly_forecasts(pipeline, params, relative, data, validation_dates)
                    mae = score(spark, rows, "mae")
                    names = {p.name: v for p, v in params.items()}
                    print(f"Validation {column} {names}: MAE {mae:.2f}", flush=True)
                    if best_mae is None or mae < best_mae:
                        best_params, best_mae = params, mae
            rows, model = weekly_forecasts(pipeline, best_params, relative, data, test_dates)
            forecasts[column] = {r.InvoiceDay: r.forecast for r in rows}

            # 3. Sauvegarder le PipelineModel entier et vérifier qu'il se recharge
            model.write().overwrite().save(f"{MODELS}/{column}")
            restored = PipelineModel.load(f"{MODELS}/{column}")
            print(f"{column} : " + " -> ".join(type(s).__name__ for s in restored.stages), flush=True)

        # 4. Réunir le CA réel, la référence J-7 et les prévisions des trois modèles
        columns = ["LinearPrediction", "ForestPrediction", "TunedForestPrediction"]
        table = spark.createDataFrame(
            [(day, *[float(forecasts[c][day]) for c in columns]) for day in test_dates],
            "InvoiceDay date, " + ", ".join(f"{c} double" for c in columns))
        predictions = (daily.join(table, "InvoiceDay")
                       .select("InvoiceDay", "NetRevenue",
                               F.col("PreviousWeekSales").cast("double").alias("BaselinePrediction"),
                               *columns).orderBy("InvoiceDay").coalesce(1).cache())

        # 5. Évaluer chaque modèle sur le test
        results = []
        for name, column in [("J-7", "BaselinePrediction"), ("LinearRegression", "LinearPrediction"),
                             ("RandomForest", "ForestPrediction"),
                             ("TunedRandomForest", "TunedForestPrediction")]:
            evaluator = RegressionEvaluator(labelCol="NetRevenue", predictionCol=column)
            results.append((name, *[evaluator.evaluate(predictions, {evaluator.metricName: metric})
                                    for metric in ("mae", "rmse", "r2")]))
        scores = spark.createDataFrame(results, "Model string, MAE double, RMSE double, R2 double")

        # 6. Écrire les tables Gold (mêmes noms et mêmes colonnes qu'avant)
        predictions.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true").save(f"{GOLD}/daily_predictions")
        scores.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true").save(f"{GOLD}/model_metrics")
        print(f"Entraînement : {train_days} jours jusqu'au {train_dates[-1]}, puis réentraînement "
              f"chaque semaine. Test : {predictions.count()} jours.")
        scores.orderBy("MAE").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
