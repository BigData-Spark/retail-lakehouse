"""Prépare la cible et les huit variables de prévision du CA quotidien."""
from pyspark.sql import SparkSession, Window, functions as F

GOLD = "/app/data/lakehouse/gold"


def main():
    spark = (SparkSession.builder.appName("prepare_features")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        daily = spark.read.format("delta").load(f"{GOLD}/daily_sales")
        dates = daily.agg(F.min("InvoiceDay").alias("start"), F.max("InvoiceDay").alias("end"))
        calendar = dates.select(F.explode(F.sequence("start", "end")).alias("InvoiceDay"))
        history = calendar.join(daily, "InvoiceDay", "left").fillna(
            0, subset=["NetRevenue", "InvoiceCount"])

        days = Window.orderBy("InvoiceDay")
        features = history.select(
            "InvoiceDay", "NetRevenue",
            (F.weekday("InvoiceDay") + 1).alias("DayOfWeek"),
            F.month("InvoiceDay").alias("Month"),
            F.dayofmonth("InvoiceDay").alias("DayOfMonth"),
            (F.weekday("InvoiceDay") >= 5).cast("int").alias("IsWeekend"),
            F.lag("NetRevenue", 1).over(days).alias("PreviousDaySales"),
            F.lag("NetRevenue", 7).over(days).alias("PreviousWeekSales"),
            F.avg("NetRevenue").over(days.rowsBetween(-7, -1)).alias("MovingAverage7Days"),
            F.lag("InvoiceCount", 1).over(days).alias("PreviousInvoices"),
        ).where(F.col("PreviousWeekSales").isNotNull())
        features.write.format("delta").mode("overwrite").save(f"{GOLD}/daily_ml_features")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
