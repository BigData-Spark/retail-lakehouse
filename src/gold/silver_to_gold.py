"""Construit les agrégats Gold à partir des transactions Silver."""
from pyspark.sql import SparkSession, functions as F

LAKE = "/app/data/lakehouse"


def main():
    spark = (SparkSession.builder.appName("silver_to_gold")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        sales = spark.read.format("delta").load(f"{LAKE}/silver/online_retail")
        # Silver arrondit déjà chaque montant à deux décimales.
        net = F.sum(F.col("TotalAmount").cast("decimal(20,2)")).alias("NetRevenue")
        invoices = F.countDistinct("InvoiceNo").alias("InvoiceCount")
        units = F.sum("Quantity").alias("NetQuantity")
        tables = {
            "daily_sales": sales.groupBy("InvoiceDay").agg(net, invoices),
            "product_revenue": sales.groupBy("StockCode").agg(net, units),
            "country_sales": sales.groupBy("Country").agg(net, units, invoices),
        }
        expected = sales.agg(net).first().NetRevenue
        for name, frame in tables.items():
            path = f"{LAKE}/gold/{name}"
            frame.write.format("delta").mode("overwrite").save(path)
            summary = spark.read.format("delta").load(path).agg(
                F.count("*").alias("groups"), F.sum("NetRevenue").alias("revenue")
            ).first()
            if summary.revenue != expected:
                raise ValueError(f"{name}: CA Gold {summary.revenue} != CA Silver {expected}")
            print(f"{name}: {summary.groups} lignes, CA net {summary.revenue}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
