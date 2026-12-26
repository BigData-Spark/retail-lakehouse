"""Indicateurs commerciaux de la section 6 du cahier des charges."""
from pyspark.sql import SparkSession


def main():
    spark = (SparkSession.builder.appName("analyse_ventes")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        for path in ("silver/online_retail", "gold/daily_sales",
                     "gold/product_revenue", "gold/country_sales"):
            table = spark.read.format("delta").load(f"/app/data/lakehouse/{path}")
            table.createOrReplaceTempView(path.split("/")[-1])

        reports = {
            "Indicateurs globaux": """
                WITH factures AS (
                    SELECT InvoiceNo, SUM(CAST(TotalAmount AS DECIMAL(20,2))) AS montant_net,
                           SUM(Quantity) AS quantite,
                           SUM(CASE WHEN NOT is_cancelled AND Quantity > 0
                                    THEN CAST(TotalAmount AS DECIMAL(20,2)) END) AS montant_vente
                    FROM online_retail GROUP BY InvoiceNo
                )
                SELECT SUM(montant_net) AS ca_net, COUNT(montant_vente) AS commandes,
                       SUM(quantite) AS quantite_nette, ROUND(AVG(montant_vente), 2) AS panier_moyen
                FROM factures
            """,
            "Top 10 produits": """
                SELECT StockCode, NetQuantity, NetRevenue FROM product_revenue
                ORDER BY NetQuantity DESC, StockCode LIMIT 10
            """,
            "Top 10 pays": """
                SELECT Country, NetRevenue FROM country_sales
                ORDER BY NetRevenue DESC, Country LIMIT 10
            """,
            "Ventes quotidiennes": """
                SELECT InvoiceDay, NetRevenue FROM daily_sales ORDER BY InvoiceDay
            """,
            "Ventes mensuelles": """
                SELECT TRUNC(InvoiceDay, 'month') AS mois, SUM(NetRevenue) AS ca_net
                FROM daily_sales GROUP BY mois ORDER BY mois
            """,
            "Retours en unites": """
                SELECT COUNT(DISTINCT CASE WHEN is_return THEN InvoiceNo END) AS factures_retour,
                       SUM(CASE WHEN is_return THEN -Quantity ELSE 0 END) AS unites_retournees,
                       ROUND(100.0 * SUM(CASE WHEN is_return THEN -Quantity ELSE 0 END)
                             / NULLIF(SUM(GREATEST(Quantity, 0)), 0), 2) AS taux_retour_pct
                FROM online_retail
            """,
            "Annulations mensuelles": """
                SELECT TRUNC(InvoiceDay, 'month') AS mois,
                       COUNT(DISTINCT CASE WHEN is_cancelled THEN InvoiceNo END) AS factures_annulees
                FROM online_retail GROUP BY mois ORDER BY mois
            """,
            # Croise pays et mois : utilise par les filtres de l'application Streamlit.
            # 1) un montant par facture, 2) les totaux par mois et par pays.
            "Ventes par pays et par mois": """
                WITH factures AS (
                    SELECT InvoiceNo, Country, TRUNC(InvoiceDay, 'month') AS mois,
                           SUM(CAST(TotalAmount AS DECIMAL(20,2))) AS montant_net,
                           SUM(CASE WHEN NOT is_cancelled AND Quantity > 0
                                    THEN CAST(TotalAmount AS DECIMAL(20,2)) END) AS montant_vente,
                           SUM(GREATEST(Quantity, 0)) AS vendues,
                           SUM(CASE WHEN is_return THEN -Quantity ELSE 0 END) AS retournees
                    FROM online_retail GROUP BY InvoiceNo, Country, TRUNC(InvoiceDay, 'month')
                )
                SELECT mois, Country, SUM(montant_net) AS ca_net,
                       COALESCE(SUM(montant_vente), 0) AS ventes_avant_retours,
                       COUNT(montant_vente) AS commandes,
                       SUM(vendues) AS unites_vendues, SUM(retournees) AS unites_retournees
                FROM factures GROUP BY mois, Country ORDER BY mois, Country
            """,
            # Cube analytique pays x mois. GROUP BY CUBE calcule le detail et tous les totaux :
            # par mois, par pays et general. "niveau" dit de quel total il s'agit.
            # Ne jamais additionner deux niveaux : les ventes seraient comptees plusieurs fois.
            "Cube pays x mois": """
                WITH factures AS (
                    SELECT InvoiceNo, Country, TRUNC(InvoiceDay, 'month') AS mois,
                           SUM(CAST(TotalAmount AS DECIMAL(20,2))) AS montant_net,
                           SUM(CASE WHEN NOT is_cancelled AND Quantity > 0
                                    THEN CAST(TotalAmount AS DECIMAL(20,2)) END) AS montant_vente
                    FROM online_retail GROUP BY InvoiceNo, Country, TRUNC(InvoiceDay, 'month')
                )
                SELECT CASE GROUPING_ID(mois, Country)
                            WHEN 0 THEN 'pays et mois' WHEN 1 THEN 'total du mois'
                            WHEN 2 THEN 'total du pays' ELSE 'total general' END AS niveau,
                       mois, Country, SUM(montant_net) AS ca_net,
                       COUNT(montant_vente) AS commandes,
                       ROUND(AVG(montant_vente), 2) AS panier_moyen
                FROM factures GROUP BY CUBE (mois, Country)
            """,
        }
        # Les classements et la série quotidienne lisent des tables Gold existantes.
        outputs = {
            "Indicateurs globaux": "sales_summary",
            "Ventes mensuelles": "monthly_sales",
            "Retours en unites": "return_summary",
            "Annulations mensuelles": "monthly_cancellations",
            "Ventes par pays et par mois": "country_monthly_sales",
            "Cube pays x mois": "sales_cube",
        }
        for title, query in reports.items():
            print(title, flush=True)
            result = spark.sql(query)
            if title in outputs:
                result.write.format("delta").mode("overwrite").save(
                    f"/app/data/lakehouse/gold/{outputs[title]}")
            if title == "Cube pays x mois":  # 366 lignes : on affiche un resume
                result.groupBy("niveau").count().orderBy("count").show(truncate=False)
                result = result.where("niveau = 'total general'")
            result.show(result.count(), truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
