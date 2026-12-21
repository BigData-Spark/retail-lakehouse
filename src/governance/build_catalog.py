"""Catalogue de metadonnees (CDC 10.1) : croise governance/catalog/catalog.yml avec les tables Delta reelles.

Produit  governance/catalog.md   (lisible, avec schema de lignage Mermaid)
         governance/catalog.json (exploitable par un outil)
et SIGNALE les derives : colonne manquante/en trop, type different, colonne non documentee.
Code retour 0 meme en cas de derive (information, pas blocage) ; 1 seulement si le YAML est invalide.
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.lake import exists, open_table  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "governance" / "catalog" / "catalog.yml"
OUT_MD = ROOT / "governance" / "catalog.md"
OUT_JSON = ROOT / "governance" / "catalog.json"


def spark_type(t: pa.DataType) -> str:
    if pa.types.is_decimal(t):
        return "decimal"
    if pa.types.is_timestamp(t):
        return "timestamp"
    table = {pa.int8(): "int", pa.int16(): "int", pa.int32(): "int", pa.int64(): "long",
             pa.float32(): "double", pa.float64(): "double", pa.bool_(): "boolean",
             pa.date32(): "date", pa.string(): "string", pa.large_string(): "string"}
    return table.get(t, str(t))


def live_info(table: dict):
    """Schema et volume reels si la table Delta existe, sinon None."""
    if not table.get("path") or not exists(table["path"]):
        return None
    dt = open_table(table["path"])
    dataset = dt.to_pyarrow_dataset()
    schema = {f.name: spark_type(f.type) for f in dataset.schema}
    last = list(dt.history(1))[0]["timestamp"] / 1000
    return {"schema": schema, "version": dt.version(),
            "rows": dataset.count_rows(),
            "last_commit": datetime.fromtimestamp(last, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")}


def drift(table: dict, live) -> list:
    if not live:
        return []
    declared = {c["name"]: c["type"] for c in table.get("columns", [])}
    issues = []
    for name, typ in live["schema"].items():
        if name not in declared:
            issues.append(f"colonne non documentee : {name} ({typ})")
        elif declared[name] != typ:
            issues.append(f"type different pour {name} : documente {declared[name]}, reel {typ}")
    issues += [f"colonne documentee mais absente de la table : {n}" for n in declared if n not in live["schema"]]
    return issues


def mermaid(tables: list) -> str:
    ident = lambda n: n.replace(".", "_")  # noqa: E731
    lines = ["```mermaid", "flowchart LR"]
    for t in tables:
        lines.append(f'  {ident(t["name"])}["{t["name"]}"]')
    for t in tables:
        for up in t.get("upstream", []):
            lines.append(f'  {ident(up)} --> {ident(t["name"])}')
    return "\n".join(lines + ["```"])


def main() -> int:
    try:
        spec = yaml.safe_load(SRC.read_text(encoding="utf-8"))
        tables, owners = spec["tables"], spec["owners"]
        names = {t["name"] for t in tables}
        for t in tables:
            for up in t.get("upstream", []):
                if up not in names:
                    raise ValueError(f"{t['name']} : upstream inconnu {up}")
    except Exception as exc:
        print(f"ECHEC : catalog.yml invalide ({exc})")
        return 1

    md = ["# Catalogue de métadonnées du Lakehouse", "",
          f"_Généré le {datetime.now(timezone.utc):%Y-%m-%d %H:%M UTC} à partir de `governance/catalog/catalog.yml` "
          "et des schémas Delta réels. Ne pas éditer à la main : modifier le YAML puis relancer "
          "`src/governance/build_catalog.py` (tâche `build_catalog` du DAG)._", "",
          "## Lignage des données", "", mermaid(tables), "",
          "## Synthèse", "", "| Table | Couche | Responsable | Données personnelles | Conservation |", "|---|---|---|---|---|"]
    for t in tables:
        pd_ = t["personal_data"]
        flag = "oui (" + ", ".join(pd_.get("columns", [])) + ")" if pd_["contains"] else "non"
        md.append(f"| `{t['name']}` | {t['layer']} | {owners[t['owner']].split(' - ')[0]} | {flag} | {t['retention']} |")

    out, all_drift = [], {}
    for t in tables:
        live = live_info(t)
        issues = drift(t, live)
        if issues:
            all_drift[t["name"]] = issues
        out.append({**t, "live": ({k: v for k, v in live.items() if k != "schema"} if live else None), "drift": issues})
        md += ["", f"## `{t['name']}`  ·  couche {t['layer']}", "", t["description"], "",
               f"- **Responsable** : {owners[t['owner']]}",
               f"- **Source / provenance** : {t['source']}",
               f"- **Produit par** : `{t['produced_by']}`" + (f" · **stockage** : {t['store']}" if t.get("store") else
                                                              f" · **chemin** : `data/lakehouse/{t['path']}`"),
               f"- **Dépend de** : {', '.join('`'+u+'`' for u in t['upstream']) or 'aucune (source externe)'}",
               f"- **Données personnelles** : {'OUI - ' + t['personal_data'].get('note', '') if t['personal_data']['contains'] else 'non. ' + t['personal_data'].get('note', '')}",
               f"- **Durée de conservation** : {t['retention']}"]
        if live:
            md.append(f"- **État au build** : {live['rows']:,} lignes, version Delta {live['version']}, dernier commit {live['last_commit']}".replace(",", " "))
        if t["quality_rules"]:
            md += ["- **Règles de qualité** :"] + [f"  - {r}" for r in t["quality_rules"]]
        if t.get("columns"):
            md += ["", "| Colonne | Type | Description |", "|---|---|---|"]
            md += [f"| `{c['name']}` | {c['type']} | {c['description']} |" for c in t["columns"]]
        if issues:
            md += ["", "> ⚠ Dérive de schéma détectée : " + " ; ".join(issues)]

    OUT_MD.write_text("\n".join(md) + "\n", encoding="utf-8")
    OUT_JSON.write_text(json.dumps({"generated_at": datetime.now(timezone.utc).isoformat(), "tables": out},
                                   indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(f"Catalogue : {len(tables)} tables documentees -> governance/catalog.md et catalog.json")
    for name, issues in all_drift.items():
        for i in issues:
            print(f"  DERIVE {name} : {i}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
