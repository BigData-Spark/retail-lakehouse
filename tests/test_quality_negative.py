"""
test_quality_negative.py - Prouve que les controles Great Expectations
detectent bien les anomalies (un controle qui ne peut pas echouer ne prouve rien).

On construit 4 lignes volontairement fausses et on verifie que chaque
controle concerne ECHOUE. Code retour 0 = test reussi.
"""
import sys
from datetime import datetime
from pyspark.sql import SparkSession, types as T
from great_expectations.dataset import SparkDFDataset

spark = SparkSession.builder.appName("test_quality_negative").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = T.StructType([
    T.StructField("InvoiceNo", T.StringType()), T.StructField("StockCode", T.StringType()),
    T.StructField("InvoiceDate", T.TimestampType()), T.StructField("Quantity", T.IntegerType()),
    T.StructField("UnitPrice", T.DoubleType()), T.StructField("Country", T.StringType()),
    T.StructField("CustomerHash", T.StringType())])
d = datetime(2011, 1, 1, 10, 0)
rows = [
    (None,     "A1", d,    1, 2.0, "France", "h1"),    # InvoiceNo vide
    ("536365", "A1", None, 1, 2.0, None,     None),    # date, pays et client manquants
    ("536366", "B2", d,    1, 0.0, "France", "h2"),    # prix nul
    ("536366", "B2", d,    1, 0.0, "France", "h2"),    # doublon de la ligne precedente
]
ge = SparkDFDataset(spark.createDataFrame(rows, schema))

# Chaque controle DOIT echouer sur ces donnees
attendus = {
    "InvoiceNo non vide": ge.expect_column_values_to_not_be_null("InvoiceNo"),
    "InvoiceDate presente": ge.expect_column_values_to_not_be_null("InvoiceDate"),
    "Country renseigne": ge.expect_column_values_to_not_be_null("Country"),
    "UnitPrice > 0": ge.expect_column_values_to_be_between("UnitPrice", min_value=0, strict_min=True),
    "Unicite cle metier": ge.expect_compound_columns_to_be_unique(
        ["InvoiceNo", "StockCode", "InvoiceDate", "Quantity", "UnitPrice", "CustomerHash"]),
    "CustomerHash present": ge.expect_column_values_to_not_be_null("CustomerHash"),
}

ok = True
for nom, res in attendus.items():
    detecte = not res.success
    ok = ok and detecte
    print("DETECTE    " if detecte else "NON DETECTE", nom)
print("TEST NEGATIF:", "REUSSI" if ok else "ECHEC")
spark.stop()
sys.exit(0 if ok else 1)