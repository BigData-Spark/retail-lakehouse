"""
bronze_to_silver.py - Nettoyage de la couche Bronze vers la couche Silver.

Role (CDC 4.2 et 5.1) : produire des donnees nettoyees, typees et conformes.
Regles detaillees : docs/regles_silver.md (contrat avec la couche Gold).

Entree  : table Delta bronze/online_retail
Sorties : table Delta silver/online_retail (donnees valides)
          table Delta silver/rejects      (donnees rejetees, avec la raison)
"""
from pyspark.sql import SparkSession, functions as F

BRONZE = "/app/data/lakehouse/bronze/online_retail"
SILVER = "/app/data/lakehouse/silver/online_retail"
REJECTS = "/app/data/lakehouse/silver/rejects"

# Cle metier : deux lignes identiques sur ces colonnes sont un doublon
CLE_METIER = ["InvoiceNo", "StockCode", "InvoiceDate", "Quantity", "UnitPrice", "CustomerID"]

spark = (SparkSession.builder.appName("bronze_to_silver")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# --- 1. Conversion des types (dates et valeurs numeriques) ---
# Une valeur impossible a convertir devient NULL, elle sera rejetee a l'etape 2.
df = (spark.read.format("delta").load(BRONZE)
      .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss"))
      .withColumn("Quantity", F.col("Quantity").cast("int"))
      .withColumn("UnitPrice", F.col("UnitPrice").cast("double")))

# --- 2. Detection des transactions invalides ---
# La premiere regle violee donne la raison du rejet ; NULL = ligne valide.
df = df.withColumn("reject_reason",
    F.when(F.col("InvoiceNo").isNull(), "invoice_vide")
     .when(F.col("InvoiceDate").isNull(), "date_invalide")
     .when(F.col("Quantity").isNull(), "quantity_non_numerique")
     .when(F.col("UnitPrice").isNull(), "prix_non_numerique")
     .when(F.col("UnitPrice") <= 0, "prix_non_positif"))

# --- 3. Conservation des rejets pour analyse (exigence CDC 5.1) ---
rejects = df.filter(F.col("reject_reason").isNotNull())
rejects.write.format("delta").mode("overwrite").save(REJECTS)

# --- 4. Suppression des doublons selon la cle metier ---
valid = df.filter(F.col("reject_reason").isNull()).dropDuplicates(CLE_METIER)

# --- 5. Enrichissement et mise en conformite ---
silver = (valid
    # Annulation : numero de facture commencant par "C" (gardee, elle reduit le CA)
    .withColumn("is_cancelled", F.col("InvoiceNo").startswith("C"))
    # Retour : quantite negative
    .withColumn("is_return", F.col("Quantity") < 0)
    # Valeurs manquantes remplacees par UNKNOWN (CDC 5.2 : "identifie comme inconnu")
    .withColumn("Description", F.coalesce(F.col("Description"), F.lit("UNKNOWN")))
    .withColumn("Country", F.coalesce(F.col("Country"), F.lit("UNKNOWN")))
    # RGPD (CDC 10.3) : CustomerID pseudonymise en SHA-256, jamais stocke en clair.
    # "17850.0" -> "17850" avant le hash pour un identifiant stable.
    .withColumn("CustomerHash", F.when(F.col("CustomerID").isNull(), F.lit("UNKNOWN"))
        .otherwise(F.sha2(F.col("CustomerID").cast("double").cast("long").cast("string"), 256)))
    # Colonnes derivees utiles a la couche Gold (CA journalier)
    .withColumn("TotalAmount", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
    .withColumn("InvoiceDay", F.to_date("InvoiceDate"))
    # Schema Silver fige (contrat avec le role 2) : ne pas modifier sans accord
    .select("InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "InvoiceDay",
            "UnitPrice", "TotalAmount", "CustomerHash", "Country", "is_cancelled", "is_return",
            "source", "ingestion_ts"))

silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(SILVER)

# --- 6. Controles de fin de traitement ---
s = spark.read.format("delta").load(SILVER)
print("SILVER LIGNES:", s.count())
print("REJETS:", spark.read.format("delta").load(REJECTS).count())
print("ANNULATIONS:", s.filter("is_cancelled").count(), "| RETOURS:", s.filter("is_return").count())
print("CLIENTS UNKNOWN:", s.filter("CustomerHash = 'UNKNOWN'").count())
s.printSchema()
spark.stop()