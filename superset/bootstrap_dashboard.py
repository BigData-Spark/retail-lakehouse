"""Cree (ou met a jour) dans Superset : connexion a la base serving, datasets, graphiques et dashboard.

Idempotent : relancer ne cree pas de doublons. Tourne dans l'image retail-tools, sur le reseau Docker :
  python /app/superset/bootstrap_dashboard.py
Variables : SUPERSET_URL (defaut http://superset:8088), SUPERSET_ADMIN_PASSWORD, SUPERSET_RO_PASSWORD.
RGPD (CDC 10.3) : aucun jeu de donnees ne contient d'identifiant client ; la connexion est en lecture seule.
Chaque graphique est cree independamment : un echec est affiche mais n'arrete pas les autres
(solution de repli : docs/partie3_orchestration.md, section "Creer un graphique a la main").
"""
import json
import os
import sys
import time
import zlib

import requests

URL = os.getenv("SUPERSET_URL", "http://superset:8088").rstrip("/")
ADMIN_PWD = os.environ["SUPERSET_ADMIN_PASSWORD"]
RO_PWD = os.environ["SUPERSET_RO_PASSWORD"]
DB_NAME = "Retail serving (lecture seule)"
DB_URI = f"postgresql+psycopg2://superset_ro:{RO_PWD}@postgres:5432/retail_dwh"
DASHBOARD = "Retail - Pilotage commercial"
SLUG = "retail-pilotage"

S = requests.Session()


def api(method, path, **kw):
    r = S.request(method, f"{URL}/api/v1/{path}", timeout=60, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"{method} {path} -> {r.status_code} {r.text[:300]}")
    return r.json() if r.content else {}


def login():
    for i in range(60):
        try:
            if requests.get(f"{URL}/health", timeout=5).ok:
                break
        except requests.RequestException:
            pass
        print(f"Superset pas pret, attente ({i + 1}/60)")
        time.sleep(5)
    tok = api("POST", "security/login", json={"username": "admin", "password": ADMIN_PWD,
                                               "provider": "db", "refresh": True})["access_token"]
    S.headers["Authorization"] = f"Bearer {tok}"
    csrf = api("GET", "security/csrf_token/")["result"]
    S.headers.update({"X-CSRFToken": csrf, "Referer": URL})


def listing(resource, key):
    out = api("GET", f"{resource}/", params={"q": "(page_size:500)"})["result"]
    return {row[key]: row for row in out}


def ensure_database():
    found = listing("database", "database_name")
    if DB_NAME in found:
        return found[DB_NAME]["id"]
    return api("POST", "database/", json={"database_name": DB_NAME, "sqlalchemy_uri": DB_URI,
                                           "expose_in_sqllab": True, "allow_dml": False})["id"]


def ensure_dataset(db_id, table):
    found = {d["table_name"]: d for d in api("GET", "dataset/", params={"q": "(page_size:500)"})["result"]
             if d.get("schema") == "serving"}
    if table in found:
        return found[table]["id"]
    return api("POST", "dataset/", json={"database": db_id, "schema": "serving", "table_name": table})["id"]


def metric(expr, label):
    return {"expressionType": "SQL", "sqlExpression": expr, "label": label, "hasCustomLabel": True,
            "optionName": f"metric_{zlib.crc32(label.encode())}"}


COMMON = {"adhoc_filters": [], "extra_form_data": {}, "dashboards": []}


def kpi(expr, label, fmt="SMART_NUMBER"):
    return ("big_number_total", {"metric": metric(expr, label), "y_axis_format": fmt, "header_font_size": 0.4,
                                  "subheader_font_size": 0.15, "subheader": label, "time_range": "No filter"})


def line(x, metrics, grain="P1D"):
    return ("echarts_timeseries_line", {"x_axis": x, "time_grain_sqla": grain, "metrics": metrics, "groupby": [],
                                         "row_limit": 10000, "show_legend": True, "legendType": "scroll",
                                         "legendOrientation": "top", "rich_tooltip": True, "zoomable": True,
                                         "y_axis_format": "SMART_NUMBER", "seriesType": "line",
                                         "x_axis_sort_asc": True, "time_range": "No filter"})


def bars(x, metrics, grain="P1M"):
    return ("echarts_timeseries_bar", {"x_axis": x, "time_grain_sqla": grain, "metrics": metrics, "groupby": [],
                                        "row_limit": 1000, "show_legend": False, "rich_tooltip": True,
                                        "y_axis_format": "SMART_NUMBER", "x_axis_sort_asc": True,
                                        "time_range": "No filter"})


def raw_table(cols, order=None, limit=50):
    p = {"query_mode": "raw", "all_columns": cols, "row_limit": limit, "server_page_length": 25,
         "include_search": False, "time_range": "No filter"}
    if order:
        p["order_by_cols"] = [json.dumps([order, True])]
    return ("table", p)


# (titre, dataset, (viz_type, params), largeur, hauteur) - rangees remplies de gauche a droite (12 colonnes)
CHARTS = [
    ("CA net total (GBP)", "sales_summary", kpi("SUM(ca_net)", "CA net total (GBP)"), 3, 22),
    ("Nombre de commandes", "sales_summary", kpi("SUM(commandes)", "Commandes"), 3, 22),
    ("Panier moyen (GBP)", "sales_summary", kpi("AVG(panier_moyen)", "Panier moyen (GBP)", ",.2f"), 3, 22),
    ("Taux de retour (%)", "return_summary", kpi("AVG(taux_retour_pct)", "Taux de retour (%)", ",.2f"), 3, 22),
    ("Évolution quotidienne du CA", "daily_sales", line("invoice_day", [metric("SUM(net_revenue)", "CA net")]), 12, 50),
    ("Évolution mensuelle du CA", "monthly_sales", bars("mois", [metric("SUM(ca_net)", "CA net")]), 6, 50),
    ("Répartition du CA par pays (top 10)", "country_sales",
     ("pie", {"groupby": ["country"], "metric": metric("SUM(net_revenue)", "CA net"), "row_limit": 10,
              "sort_by_metric": True, "donut": True, "show_labels": True, "label_type": "key_percent",
              "show_legend": True, "legendType": "scroll", "legendOrientation": "right", "time_range": "No filter"}), 6, 50),
    ("Top 20 produits par CA", "top_products",
     raw_table(["rank", "stock_code", "description", "net_revenue", "net_quantity"], "rank", 20), 7, 60),
    ("Annulations de factures par mois", "monthly_cancellations",
     bars("mois", [metric("SUM(factures_annulees)", "Factures annulées")]), 5, 60),
    ("CA réel vs prévu (période de test)", "daily_predictions",
     line("invoice_day", [metric("SUM(net_revenue)", "Réel"), metric("SUM(baseline_prediction)", "Référence J-7"),
                          metric("SUM(linear_prediction)", "Régression linéaire"),
                          metric("SUM(tuned_forest_prediction)", "Forêt aléatoire")]), 12, 55),
    ("Performance des modèles (MAE, RMSE, R²)", "model_metrics", raw_table(["model", "mae", "rmse", "r2"], "mae", 10), 12, 30),
]


def upsert_chart(title, ds_id, viz, params, dash_id, existing):
    params = {**COMMON, **params, "viz_type": viz, "datasource": f"{ds_id}__table"}
    body = {"slice_name": title, "viz_type": viz, "datasource_id": ds_id, "datasource_type": "table",
            "params": json.dumps(params), "dashboards": [dash_id]}
    if title in existing:
        api("PUT", f"chart/{existing[title]['id']}", json=body)
        return existing[title]["id"]
    return api("POST", "chart/", json=body)["id"]


def layout(placed):
    """position_json : grille de 12 colonnes, une rangee des que la largeur depasse 12."""
    comps = {"DASHBOARD_VERSION_KEY": "v2",
             "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
             "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
             "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD}}}
    row, used, n = None, 12, 0
    for chart_id, title, w, h in placed:
        if used + w > 12:
            n += 1
            row = f"ROW-{n}"
            comps[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                          "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            comps["GRID_ID"]["children"].append(row)
            used = 0
        cid = f"CHART-{chart_id}"
        comps[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                      "meta": {"width": w, "height": h, "chartId": chart_id, "sliceName": title}}
        comps[row]["children"].append(cid)
        used += w
    return comps


def main():
    login()
    db_id = ensure_database()
    print(f"Base '{DB_NAME}' : id {db_id}")
    datasets = {}
    for table in sorted({c[1] for c in CHARTS}):
        datasets[table] = ensure_dataset(db_id, table)
        print(f"  dataset serving.{table} : id {datasets[table]}")

    dashboards = listing("dashboard", "dashboard_title")
    dash_id = dashboards[DASHBOARD]["id"] if DASHBOARD in dashboards else api(
        "POST", "dashboard/", json={"dashboard_title": DASHBOARD, "slug": SLUG, "published": True})["id"]
    existing = listing("chart", "slice_name")
    placed, failed = [], []
    for title, table, (viz, params), w, h in CHARTS:
        try:
            placed.append((upsert_chart(title, datasets[table], viz, params, dash_id, existing), title, w, h))
            print(f"  graphique OK : {title}")
        except Exception as exc:
            failed.append(title)
            print(f"  graphique ECHEC : {title} -> {exc}")
    if placed:
        api("PUT", f"dashboard/{dash_id}", json={"position_json": json.dumps(layout(placed)),
                                                 "json_metadata": json.dumps({"refresh_frequency": 0}),
                                                 "published": True})
    print(f"Dashboard '{DASHBOARD}' : {URL}/superset/dashboard/{SLUG}/  ({len(placed)} graphiques, {len(failed)} echecs)")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
