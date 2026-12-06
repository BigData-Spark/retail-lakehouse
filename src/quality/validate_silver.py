"""
validate_silver.py - Controle qualite de la couche Silver avec Great Expectations.

Role (CDC 5.2) : executer les regles de validation et mesurer la qualite.
Entree : table Delta silver/online_retail
Sortie : rapport JSON docs/quality/ge_silver_results.json
Code retour : 0 si tous les controles passent, 1 sinon (utilisable par Airflow).
"""
import json, os, sys
from pyspark.sql import SparkSession
from great_expectations.dataset import SparkDFDataset

SILVER = "/app/data/lakehouse/silver/online_retail"
REPORT = "/app/docs/quality/ge_silver_results.json"

spark = (SparkSession.builder.appName("validate_silver")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

ge_df = SparkDFDataset(spark.read.format("delta").load(SILVER))

# Controles du tableau 5.2 du CDC
ge_df.expect_column_values_to_not_be_null("InvoiceNo")                      # InvoiceNo non vide
ge_df.expect_column_values_to_not_be_null("InvoiceDate")                    # date presente
ge_df.expect_column_values_to_be_of_type("InvoiceDate", "TimestampType")    # date valide
ge_df.expect_column_values_to_be_of_type("Quantity", "IntegerType")         # numerique
ge_df.expect_column_values_to_be_of_type("UnitPrice", "DoubleType")         # numerique
ge_df.expect_column_values_to_not_be_null("Country")                        # renseigne ou UNKNOWN
ge_df.expect_compound_columns_to_be_unique(                                 # unicite cle metier
    ["InvoiceNo", "StockCode", "InvoiceDate", "Quantity", "UnitPrice", "CustomerHash"])

# Controles complementaires issus des regles Silver
ge_df.expect_column_values_to_be_between("UnitPrice", min_value=0, strict_min=True)
ge_df.expect_column_values_to_not_be_null("CustomerHash")                   # RGPD : jamais vide

results = ge_df.validate()

# Rapport lisible + JSON archive pour le rapport technique
os.makedirs(os.path.dirname(REPORT), exist_ok=True)
with open(REPORT, "w") as f:
    json.dump(results.to_json_dict(), f, indent=2, default=str)

for r in results.results:
    cfg = r.expectation_config
    print("OK  " if r.success else "KO  ", cfg.expectation_type, cfg.kwargs.get("column", cfg.kwargs.get("column_list", "")))
print("QUALITE GLOBALE:", "SUCCES" if results.success else "ECHEC",
      "| controles reussis:", results.statistics["successful_expectations"], "/", results.statistics["evaluated_expectations"])
spark.stop()
sys.exit(0 if results.success else 1)