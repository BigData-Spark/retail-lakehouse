"""
stream_to_bronze.py - Ingestion streaming Kafka -> couche Bronze (Delta).

Role (CDC 4.2) : stocker les evenements tels que recus, sans transformation metier.
Entree : topic Kafka retail_transactions (kafka:29092 dans le reseau Docker)
Sortie : table Delta data/lakehouse/bronze/online_retail_stream
Garanties : checkpoint -> exactly-once, reprise au bon offset apres arret.
Mode : trigger availableNow = traite tout ce qui est disponible puis s'arrete
       (lancable par Airflow) ; mettre STREAM_CONTINU=1 pour un flux permanent.
"""
import os
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = "kafka:29092"
TOPIC = "retail_transactions"
DST = "/app/data/lakehouse/bronze/online_retail_stream"
CHECKPOINT = "/app/data/lakehouse/_checkpoints/bronze_stream"

# Schema du JSON envoye par producer.py : tout en texte (donnees brutes)
COLS = ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate",
        "UnitPrice", "CustomerID", "Country", "event_ts"]
SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in COLS])

spark = (SparkSession.builder.appName("stream_to_bronze")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Lecture du topic depuis le debut (la 1re fois), puis reprise via checkpoint
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .load())

# Decodage JSON + tracabilite (partition/offset Kafka)
bronze = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"),
                     "partition", "offset")
          .select("d.*", F.col("partition").alias("kafka_partition"),
                  F.col("offset").alias("kafka_offset"))
          .withColumn("ingestion_ts", F.current_timestamp())
          .withColumn("source", F.lit("kafka_stream")))

writer = (bronze.writeStream.format("delta")
          .outputMode("append")
          .option("checkpointLocation", CHECKPOINT))
writer = writer.trigger(processingTime="10 seconds") if os.getenv("STREAM_CONTINU") == "1" \
    else writer.trigger(availableNow=True)

writer.start(DST).awaitTermination()

total = spark.read.format("delta").load(DST).count()
print("BRONZE STREAM LIGNES:", total)
spark.stop()