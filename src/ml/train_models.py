"""Compare deux modèles MLlib et une référence saisonnière à horizon un jour."""
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, Window, functions as F

GOLD = "/app/data/lakehouse/gold"
FEATURES = ["DayOfWeek", "Month", "DayOfMonth", "IsWeekend", "PreviousDaySales",
            "PreviousWeekSales", "MovingAverage7Days", "PreviousInvoices"]


def prepare_candidates(daily):
    # Estimer la part du CA habituellement réalisée ce jour de la semaine,
    # puis l'appliquer au niveau des ventes de la dernière semaine.
    days = Window.orderBy("InvoiceDay")
    enriched = daily
    shares = []
    for lag in (7, 14, 21, 28):
        name = f"share_{lag}"
        past_level = F.lag("MovingAverage7Days", lag).over(days)
        enriched = enriched.withColumn(name, F.when(
            past_level > 0, F.lag("NetRevenue", lag).over(days) / past_level))
        shares.append(F.col(name))
    count = sum(s.isNotNull().cast("int") for s in shares)
    mean_share = sum(F.coalesce(s, F.lit(0)) for s in shares) / F.when(count > 0, count)
    enriched = enriched.withColumn("seasonal", F.coalesce(
        mean_share * F.col("MovingAverage7Days"), F.col("PreviousWeekSales")).cast("double"))
    enriched = enriched.withColumn("residual", F.col("NetRevenue") - F.col("seasonal"))
    # Niveau local disponible avant chaque prévision. La valeur de repli
    # couvre les premières dates et les périodes sans ventes positives.
    level = F.avg("NetRevenue").over(days.rowsBetween(-28, -1))
    enriched = enriched.withColumn("level", F.greatest(
        F.coalesce(level, F.col("MovingAverage7Days")), F.lit(1)).cast("double"))
    enriched = enriched.withColumn("relative_sales", F.col("NetRevenue") / F.col("level"))
    ratios = []
    for field in ("PreviousDaySales", "PreviousWeekSales", "MovingAverage7Days"):
        ratio = f"{field}Ratio"
        enriched = enriched.withColumn(ratio, F.col(field) / F.col("level"))
        ratios.append(ratio)
    enriched = VectorAssembler(inputCols=["DayOfWeek", "DayOfMonth", "Month"] + ratios,
                               outputCol="relative_features").transform(enriched)
    weekdays = [f"weekday_{i}" for i in range(1, 7)]
    for i, name in enumerate(weekdays, start=1):
        enriched = enriched.withColumn(name, (F.col("DayOfWeek") == i).cast("int"))
    enriched = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(enriched)
    cols = [c for c in FEATURES if c not in ("DayOfWeek", "IsWeekend")]
    return VectorAssembler(inputCols=cols + weekdays + ["seasonal"],
                           outputCol="seasonal_features").transform(enriched)


def predict(model, data, column):
    result = model.transform(data)
    if model.getLabelCol() == "relative_sales":
        return result.withColumn(column, F.col(model.getPredictionCol()) * F.col("level"))
    correction = F.col("seasonal") if model.getLabelCol() == "residual" else F.lit(0)
    return result.withColumn(column, F.col(model.getPredictionCol()) + correction)


def select_model(estimator, settings, train, validation):
    evaluator = RegressionEvaluator(labelCol="NetRevenue", predictionCol="forecast", metricName="mae")
    ranked = []
    for params in settings:
        candidate = estimator(**params)
        score = evaluator.evaluate(predict(candidate.fit(train), validation, "forecast"))
        ranked.append((score, candidate))
    score, best = min(ranked, key=lambda pair: pair[0])
    print(f"Validation MAE {score:.2f}: {best.extractParamMap()}", flush=True)
    return best


def select_forest(train, dates):
    """Choisit la forêt au meilleur R² moyen sur trois blocs successifs."""
    folds = []
    for start, end in ((2, 3), (3, 4), (4, 5)):
        first = dates[len(dates) * start // 5]
        last = dates[len(dates) * end // 5 - 1]
        folds.append((train.where(F.col("InvoiceDay") < first),
                      train.where(F.col("InvoiceDay").between(first, last))))
    evaluator = RegressionEvaluator(labelCol="NetRevenue", predictionCol="forecast", metricName="r2")
    best_score = float("-inf")
    for features, target, depth in [
        ("features", "NetRevenue", 5), ("features", "NetRevenue", 3),
        ("seasonal_features", "residual", 3), ("relative_features", "relative_sales", 3),
        ("relative_features", "relative_sales", 5)]:
        candidate = RandomForestRegressor(featuresCol=features, labelCol=target, maxDepth=depth,
                                          numTrees=100, seed=42)
        scores = [evaluator.evaluate(predict(candidate.fit(past), future, "forecast"))
                  for past, future in folds]
        score = sum(scores) / len(scores)
        print(f"Validation R2 {features} profondeur {depth}: {scores}, moyenne {score:.4f}", flush=True)
        if score > best_score:
            best_score, best = score, candidate
    return best


def main():
    spark = (SparkSession.builder.appName("train_sales_models")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        daily = spark.read.format("delta").load(f"{GOLD}/daily_ml_features")
        total_days = daily.count()
        train_days = total_days * 4 // 5
        if train_days < 2 or total_days - train_days < 2:
            raise ValueError("Historique insuffisant pour entraîner et évaluer les modèles.")
        cutoff = daily.orderBy("InvoiceDay").limit(train_days).agg(F.max("InvoiceDay")).first()[0]
        dataset = prepare_candidates(daily).cache()
        train = dataset.where(F.col("InvoiceDay") <= cutoff).cache()
        test = dataset.where(F.col("InvoiceDay") > cutoff)
        split = train.orderBy("InvoiceDay").limit(train_days * 4 // 5).agg(F.max("InvoiceDay")).first()[0]
        fit_days = train.where(F.col("InvoiceDay") <= split)
        validation = train.where(F.col("InvoiceDay") > split)
        original = dict(featuresCol="features", labelCol="NetRevenue")
        seasonal = dict(featuresCol="seasonal_features", labelCol="residual")
        linear = select_model(LinearRegression, [
            dict(original, regParam=0.0), dict(seasonal, regParam=0.0),
            dict(seasonal, regParam=500.0)], fit_days, validation).fit(train)
        dates = [r.InvoiceDay for r in train.select("InvoiceDay").orderBy("InvoiceDay").collect()]
        forest = select_forest(train, dates).fit(train)
        initial_forest = RandomForestRegressor(**original, seed=42, numTrees=100,
                                               maxDepth=5).fit(train)
        forecasts = test
        for column, model in [("LinearPrediction", linear), ("ForestPrediction", initial_forest),
                              ("TunedForestPrediction", forest)]:
            path = f"/app/data/models/{column}"
            model.write().overwrite().save(path)
            restored = type(model).load(path)
            forecasts = predict(restored, forecasts, column).drop("prediction")
        predictions = forecasts.select(
            "InvoiceDay", "NetRevenue", F.col("PreviousWeekSales").cast("double").alias("BaselinePrediction"),
            "LinearPrediction", "ForestPrediction", "TunedForestPrediction").cache()
        results = []
        for model, column in [("J-7", "BaselinePrediction"), ("LinearRegression", "LinearPrediction"),
                              ("RandomForest", "ForestPrediction"),
                              ("TunedRandomForest", "TunedForestPrediction")]:
            evaluator = RegressionEvaluator(labelCol="NetRevenue", predictionCol=column)
            metrics = [evaluator.evaluate(predictions, {evaluator.metricName: metric})
                       for metric in ("mae", "rmse", "r2")]
            results.append((model, *metrics))
        scores = spark.createDataFrame(results, "Model string, MAE double, RMSE double, R2 double")
        predictions.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{GOLD}/daily_predictions")
        scores.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{GOLD}/model_metrics")
        print(f"Entraînement : {train_days} jours jusqu'au {cutoff}. Test : {predictions.count()} jours.")
        scores.orderBy("MAE").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
