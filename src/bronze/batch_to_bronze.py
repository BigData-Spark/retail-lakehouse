"""
batch_to_bronze.py - Ingestion batch du dataset historique vers la couche Bronze.

Role (CDC 4.2) : conserver les donnees telles qu'elles sont recues, sans
transformation metier, pour permettre leur retraitement ulterieur.

Entree : data/raw/online_retail.csv (UCI Online Retail, 541 909 lignes)
Sortie : table Delta data/lakehouse/bronze/online_retail
Lancement : voir docs (spark-submit dans le conteneur apache/spark:3.5.3).
Rejouable : mode overwrite, relancer le script ne cree pas de doublons.
"""
from pyspark.sql import SparkSession, functions as F

# Chemins vus depuis le conteneur (le projet est monte sur /app)
SRC = "/app/data/raw/online_retail.csv"
DST = "/app/data/lakehouse/bronze/online_retail"

# Session Spark avec le support Delta Lake
spark = (SparkSession.builder.appName("batch_to_bronze")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Lecture brute : inferSchema=False garde toutes les colonnes en texte,
# aucune valeur n'est modifiee ni perdue a cette etape.
df = (spark.read.option("header", True).option("inferSchema", False).csv(SRC)
      # Metadonnees de tracabilite exigees par le CDC
      .withColumn("ingestion_ts", F.current_timestamp())   # moment de l'ingestion
      .withColumn("source", F.lit("batch_csv")))           # origine : batch ou kafka

# Ecriture au format Delta (overwrite = rechargement complet rejouable)
df.write.format("delta").mode("overwrite").save(DST)

# Controle : relecture de la table et affichage du volume et du schema
bronze = spark.read.format("delta").load(DST)
print("BRONZE LIGNES:", bronze.count())
bronze.printSchema()
spark.stop()