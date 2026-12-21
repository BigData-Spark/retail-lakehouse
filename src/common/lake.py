"""Lecture des tables Delta du Lakehouse SANS Spark (bibliotheque deltalake).

Utilise par les scripts de la partie 3 (MLflow, serving Postgres, metriques, catalogue)
qui tournent dans l'image legere retail-tools. Lecture seule : aucune ecriture dans le lac.
"""
import os
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable

LAKE = Path(os.getenv("LAKE_PATH", "/app/data/lakehouse"))


def exists(rel: str) -> bool:
    return (LAKE / rel / "_delta_log").is_dir()


def open_table(rel: str) -> DeltaTable:
    return DeltaTable(str(LAKE / rel))


def read_delta(rel: str, columns=None):
    """Retourne un DataFrame pandas ; les colonnes decimal(20,2) deviennent des float64."""
    table = open_table(rel).to_pyarrow_table(columns=columns)
    fields = [pa.field(f.name, pa.float64()) if pa.types.is_decimal(f.type) else f for f in table.schema]
    return table.cast(pa.schema(fields)).to_pandas()
