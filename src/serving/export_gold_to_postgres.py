"""Serving Layer (CDC 4.1) : copie les tables Gold (Delta) dans PostgreSQL, schema `serving`.

Superset ne lit pas Delta : il interroge cette base avec un compte en LECTURE SEULE (superset_ro).
Garde-fous RGPD (CDC 10.3) : seules des tables agregees sont exportees, et le script refuse
d'ecrire toute colonne qui ressemble a un identifiant client (CustomerID / CustomerHash).
Rejouable : chaque table est remplacee dans une transaction (Superset ne voit jamais de table vide).
"""
import os
import re
import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.lake import exists, read_delta  # noqa: E402

DB_URL = os.getenv("DWH_URL") or (
    f"postgresql+psycopg2://retail_etl:{os.getenv('ETL_DB_PASSWORD', '')}@"
    f"{os.getenv('DWH_HOST', 'postgres')}:5432/retail_dwh")
GOLD_TABLES = ["daily_sales", "country_sales", "monthly_sales", "monthly_cancellations",
               "return_summary", "sales_summary", "daily_predictions", "model_metrics"]
FORBIDDEN = re.compile(r"customer", re.IGNORECASE)
PRODUCT_CODE = r"^[0-9]{5}"      # exclut POST, DOT, M, BANK CHARGES... (frais, pas des produits)


def snake(name: str) -> str:
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()


def guard_rgpd(name: str, df: pd.DataFrame):
    bad = [c for c in df.columns if FORBIDDEN.search(c)]
    if bad:
        raise SystemExit(f"REFUS RGPD : la table {name} contient {bad} - export interdit dans serving.")


def product_table() -> pd.DataFrame:
    """CA par produit + libelle le plus frequent (Description n'existe pas dans Gold)."""
    revenue = read_delta("gold/product_revenue")
    silver = read_delta("silver/online_retail", ["StockCode", "Description"])
    silver = silver[silver["Description"] != "UNKNOWN"]
    label = (silver.groupby(["StockCode", "Description"]).size().reset_index(name="n")
             .sort_values(["StockCode", "n"], ascending=[True, False]).drop_duplicates("StockCode"))
    out = revenue.merge(label[["StockCode", "Description"]], on="StockCode", how="left")
    out["Description"] = out["Description"].fillna("UNKNOWN")
    return out


def main() -> int:
    engine = create_engine(DB_URL)
    frames = {}
    for name in GOLD_TABLES:
        if not exists(f"gold/{name}"):
            print(f"Gold/{name} absente : ignoree")
            continue
        frames[name] = read_delta(f"gold/{name}")
    if exists("gold/product_revenue") and exists("silver/online_retail"):
        products = product_table()
        frames["product_revenue"] = products
        ranked = products[products["StockCode"].str.match(PRODUCT_CODE, na=False)]
        top = ranked.sort_values("NetRevenue", ascending=False).head(20).reset_index(drop=True)
        top.insert(0, "Rank", top.index + 1)
        frames["top_products"] = top
    if "country_sales" in frames:
        top_c = frames["country_sales"].sort_values("NetRevenue", ascending=False).head(10).reset_index(drop=True)
        top_c.insert(0, "Rank", top_c.index + 1)
        frames["top_countries"] = top_c
    if not frames:
        print("ECHEC : aucune table Gold a exporter")
        return 1

    log = []
    with engine.begin() as conn:          # tout ou rien
        for name, df in frames.items():
            df = df.rename(columns=snake)
            guard_rgpd(name, df)
            df.to_sql(name, conn, schema="serving", if_exists="replace", index=False,
                      method="multi", chunksize=2000)
            log.append({"table_name": name, "row_count": len(df)})
            print(f"serving.{name}: {len(df)} lignes")
        pd.DataFrame(log).assign(refreshed_at=pd.Timestamp.now(tz="UTC")).to_sql(
            "refresh_log", conn, schema="serving", if_exists="replace", index=False)
    print("Export Gold -> PostgreSQL termine.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
