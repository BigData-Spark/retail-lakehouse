"""
Retail Lakehouse - pilotage des ventes (application Streamlit).

Lit directement les tables Delta Lake du projet (couche Gold + quelques
compteurs Silver), le resultat Great Expectations (docs/quality) et, si Docker
est ouvert, l'etat reel du pipeline Airflow. Aucune colonne client n'est lue.

Lancement (depuis la racine du projet, .venv actif) :
    python -m streamlit run streamlit_app\\app.py --server.address 127.0.0.1
"""
from __future__ import annotations

import html
import json
import os
import re
import subprocess
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import pyarrow as pa
import pyarrow.dataset as pads
import streamlit as st
from deltalake import DeltaTable

st.set_page_config(
    page_title="Retail Lakehouse",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# --------------------------------------------------------------------------
# 1. Parametres
# --------------------------------------------------------------------------
ROOT = Path(__file__).resolve().parent.parent
LAKE = Path(os.environ.get("LAKE_PATH", ROOT / "data" / "lakehouse"))
GE_JSON = Path(os.environ.get("GE_JSON", ROOT / "docs" / "quality" / "ge_silver_results.json"))
PG_CONTAINER = os.environ.get("PG_CONTAINER", "postgres")
DAG_ID = os.environ.get("DAG_ID", "retail_lakehouse_pipeline")
REFRESH_S = 30  # relecture automatique de la page

# Seule valeur qui n'est stockee nulle part : 6 anomalies injectees puis detectees
# par tests/test_quality_negative.py (releve dans les logs de la Partie 1).
TEST_NEGATIF = (6, 6)

CONTROLES_GE = [
    "InvoiceNo jamais vide",
    "InvoiceDate jamais vide",
    "InvoiceDate de type date",
    "Quantity numérique",
    "UnitPrice numérique",
    "UnitPrice dans l'intervalle attendu",
    "Country renseigné",
    "Unicité de la clé métier",
    "CustomerHash jamais vide",
]

CODES_FRAIS = {"POST", "DOT", "M"}  # frais de port / manuels : exclus du classement produits

BLEU, BLEU_FONCE, BLEU_CLAIR = "#2579E0", "#1B5FBF", "#B9D4F5"
ORANGE, ORANGE_FONCE, ORANGE_CLAIR = "#F27A30", "#D45A16", "#F8BFA0"
VERT, GRIS = "#14B88A", "#8A93A3"
COULEUR_MODELE = {
    "RandomForest": ORANGE,
    "TunedRandomForest": VERT,
    "LinearRegression": "#E8A810",
    "J-7": GRIS,
}
COL_PREVISION = {
    "RandomForest": "ForestPrediction",
    "TunedRandomForest": "TunedForestPrediction",
    "LinearRegression": "LinearPrediction",
    "J-7": "BaselinePrediction",
}

MOIS_ABBR = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."]
MOIS_FULL = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
             "septembre", "octobre", "novembre", "décembre"]
PAYS_FR = {
    "United Kingdom": "Royaume-Uni", "Netherlands": "Pays-Bas", "EIRE": "Irlande",
    "Germany": "Allemagne", "France": "France", "Australia": "Australie",
    "Switzerland": "Suisse", "Spain": "Espagne", "Belgium": "Belgique", "Sweden": "Suède",
    "Japan": "Japon", "Norway": "Norvège", "Portugal": "Portugal", "Finland": "Finlande",
    "Channel Islands": "Îles Anglo-Normandes", "Denmark": "Danemark", "Italy": "Italie",
    "Cyprus": "Chypre", "Austria": "Autriche", "Singapore": "Singapour", "Poland": "Pologne",
    "Israel": "Israël", "Greece": "Grèce", "Canada": "Canada", "Iceland": "Islande",
    "Unspecified": "Non précisé", "Malta": "Malte", "USA": "États-Unis",
    "United Arab Emirates": "Émirats arabes unis", "Lebanon": "Liban", "Lithuania": "Lituanie",
    "European Community": "Communauté européenne", "Brazil": "Brésil", "RSA": "Afrique du Sud",
    "Czech Republic": "Tchéquie", "Bahrain": "Bahreïn", "Saudi Arabia": "Arabie saoudite",
}
PAGES = ["Vue d'ensemble", "Ventes & produits", "Prévisions ML", "Qualité & pipeline"]


# --------------------------------------------------------------------------
# 2. Lecture des tables Delta (le cache suit la version Delta : un nouveau run
#    du pipeline est relu automatiquement)
# --------------------------------------------------------------------------
def _path(layer: str, name: str) -> Path:
    p = LAKE / layer / name
    if not (p / "_delta_log").is_dir():
        raise FileNotFoundError(f"Table Delta introuvable : {p}")
    return p


def _version(layer: str, name: str) -> int:
    return int(DeltaTable(str(_path(layer, name))).version())


def _read(layer: str, name: str, columns: list[str] | None = None) -> pd.DataFrame:
    tbl = DeltaTable(str(_path(layer, name))).to_pyarrow_dataset().to_table(columns=columns)
    for i, field in enumerate(tbl.schema):
        if pa.types.is_decimal(field.type):  # decimal -> float pour pandas et plotly
            tbl = tbl.set_column(i, field.name, tbl.column(i).cast(pa.float64()))
    return tbl.to_pandas(date_as_object=False)


@st.cache_data(show_spinner=False, max_entries=64)
def _lire(layer: str, name: str, version: int) -> pd.DataFrame:
    return _read(layer, name)


def gold(name: str) -> pd.DataFrame:
    return _lire("gold", name, _version("gold", name))


@st.cache_data(show_spinner=False)
def _maj(version: int) -> str | None:
    try:
        hist = DeltaTable(str(_path("gold", "sales_summary"))).history(1)
        ts = max(int(h["timestamp"]) for h in hist)
        return datetime.fromtimestamp(ts / 1000).strftime("%d/%m/%Y à %H:%M")
    except Exception:
        return None


def derniere_maj() -> str | None:
    return _maj(_version("gold", "sales_summary"))


@st.cache_data(show_spinner=False)
def _nb_lignes(layer: str, name: str, version: int) -> int:
    return int(DeltaTable(str(_path(layer, name))).to_pyarrow_dataset().count_rows())


def nb_lignes(layer: str, name: str) -> int:
    return _nb_lignes(layer, name, _version(layer, name))


@st.cache_data(show_spinner=False)
def _noms_produits(version: int) -> pd.DataFrame:
    df = _read("silver", "online_retail", ["StockCode", "Description"]).dropna()
    df["Description"] = df["Description"].astype(str).str.strip()
    cnt = df.groupby(["StockCode", "Description"]).size().reset_index(name="n")
    cnt = cnt.sort_values("n", ascending=False).drop_duplicates("StockCode")
    return cnt[["StockCode", "Description"]]


def noms_produits() -> pd.DataFrame:
    return _noms_produits(_version("silver", "online_retail"))


@st.cache_data(show_spinner=False)
def _compteurs_silver(version: int) -> dict:
    """Comptages faits par Arrow, sans charger de donnees client en memoire."""
    ds = DeltaTable(str(_path("silver", "online_retail"))).to_pyarrow_dataset()
    return {
        "lignes": int(ds.count_rows()),
        "inconnus": int(ds.count_rows(filter=pads.field("CustomerHash") == "UNKNOWN")),
        "annulations": int(ds.count_rows(filter=pads.field("is_cancelled") | pads.field("is_return"))),
    }


def compteurs_silver() -> dict:
    return _compteurs_silver(_version("silver", "online_retail"))


@st.cache_data(show_spinner=False)
def _motifs(version: int) -> pd.Series:
    """Rejets : on ne lit QUE le motif (la table contient l'identifiant client en clair)."""
    df = _read("silver", "rejects", ["reject_reason"])
    return df["reject_reason"].fillna("non renseigné").value_counts()


def motifs_rejets() -> pd.Series:
    return _motifs(_version("silver", "rejects"))


# --------------------------------------------------------------------------
# 2 bis. Great Expectations (fichier JSON du projet) et Airflow (via Docker)
# --------------------------------------------------------------------------
@st.cache_data(show_spinner=False)
def _ge(path: str, mtime: float) -> dict | None:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        res = data.get("results", [])
        return {
            "ok": [bool(r.get("success")) for r in res],
            "noms": [
                f'{r["expectation_config"]["expectation_type"]} · '
                f'{r["expectation_config"].get("kwargs", {}).get("column", "")}'
                for r in res
            ],
        }
    except Exception:
        return None


def ge_resultats() -> dict | None:
    if not GE_JSON.is_file():
        return None
    return _ge(str(GE_JSON), GE_JSON.stat().st_mtime)


def _psql(db: str, sql: str) -> list[list[str]] | None:
    """Requete SQL dans le conteneur Postgres (docker exec) : aucun mot de passe, aucun port ouvert."""
    try:
        r = subprocess.run(
            ["docker", "exec", "-i", PG_CONTAINER, "sh", "-c",
             f'psql -U "$POSTGRES_USER" -d {db} -A -t -q -F "|"'],
            input=sql, capture_output=True, text=True, timeout=8,
            creationflags=0x08000000 if os.name == "nt" else 0,  # pas de fenetre noire
        )
    except Exception:
        return None
    if r.returncode != 0:
        return None
    return [ln.split("|") for ln in r.stdout.strip().splitlines() if ln.strip()]


@st.cache_data(ttl=20, show_spinner=False)
def airflow_status() -> dict | None:
    rows = _psql("airflow", f"""
        with r as (select run_id, state from dag_run
                   where dag_id = '{DAG_ID}' order by start_date desc nulls last limit 1)
        select r.state, ti.state, count(ti.task_id)
        from r left join task_instance ti on ti.dag_id = '{DAG_ID}' and ti.run_id = r.run_id
        group by 1, 2;
    """)
    if not rows:
        return None
    total = ok = 0
    for r in rows:
        if len(r) >= 3 and r[1]:
            total += int(r[2])
            ok += int(r[2]) if r[1] == "success" else 0
    return {"run": rows[0][0], "ok": ok, "total": total}


@st.cache_data(ttl=20, show_spinner=False)
def ge_postgres() -> tuple[int, int] | None:
    rows = _psql("retail_dwh", """
        select distinct on (metric) metric, value from monitoring.pipeline_metrics
        where metric in ('ge_checks_passed', 'ge_checks_total') and coalesce(label, '') = ''
        order by metric, ts desc;
    """)
    if not rows:
        return None
    d = {r[0]: int(float(r[1])) for r in rows if len(r) >= 2}
    if "ge_checks_passed" in d and "ge_checks_total" in d:
        return d["ge_checks_passed"], d["ge_checks_total"]
    return None

@st.cache_data(ttl=20, show_spinner=False)
def kafka_metrics() -> dict | None:
    """Dernieres mesures du streaming Kafka ecrites par collect_metrics dans Postgres."""
    rows = _psql("retail_dwh", """
        select distinct on (metric) metric, value from monitoring.pipeline_metrics
        where metric in ('kafka_up', 'kafka_messages_produced', 'kafka_messages_consumed',
                         'kafka_consumer_lag', 'bronze_stream_rows') and coalesce(label, '') = ''
        order by metric, ts desc;
    """)
    if not rows:
        return None
    return {r[0]: float(r[1]) for r in rows if len(r) >= 2}

# --------------------------------------------------------------------------
# 3. Mise en forme
# --------------------------------------------------------------------------
def fr(x: float, dec: int = 0) -> str:
    s = f"{x:,.{dec}f}"
    return s.replace(",", "\u00a0").replace(".", ",")


def d_fr(d) -> str:
    return f"{d.day} {MOIS_ABBR[d.month - 1]} {d.year}"


def pays_fr(c: str) -> str:
    return PAYS_FR.get(c, c)


def nom_produit(desc) -> str:
    """'WHITE HANGING HEART T-LIGHT HOLDER' -> 'White hanging heart T-light holder'."""
    if not isinstance(desc, str) or not desc.strip():
        return "Libellé inconnu"
    s = desc.strip().lower()
    s = s[0].upper() + s[1:]
    for motif, rempl in ((r"\bt-light\b", "T-light"), (r"\bchristmas\b", "Christmas")):
        s = re.sub(motif, rempl, s)
    return s


def md(s: str) -> None:
    st.markdown(s, unsafe_allow_html=True)


def esc(s) -> str:
    return html.escape(str(s))


CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
:root { color-scheme: light; }
html, body, .stApp, [class*="css"] { font-family: 'Inter', sans-serif; }
.stApp { background: #F3F5F9; color: #28323F; }
header[data-testid="stHeader"] { background: transparent; }
.block-container { padding-top: 2.2rem; max-width: 1240px; }

/* ---- barre laterale ---- */
[data-testid="stSidebar"] { background: #0F1B2D; }
[data-testid="stSidebar"] * { color: #C9D3E3; }
[data-testid="stSidebar"] input { color: #FFFFFF !important; }
[data-testid="stSidebar"] div[data-baseweb="select"] > div,
[data-testid="stSidebar"] div[data-baseweb="input"] > div { background: #16263F; border-color: #2A3B57; }
[data-testid="stSidebar"] [data-testid="stSelectbox"] [role="group"],
[data-testid="stSidebar"] [data-testid="stDateInputField"] { background: #16263F !important; border: 1px solid #2A3B57 !important; border-radius: 8px; }
[data-testid="stSidebar"] [data-testid="stSelectbox"] input { color: #FFFFFF !important; -webkit-text-fill-color: #FFFFFF; background: transparent !important; }
[data-testid="stSidebar"] [data-testid="stSelectbox"] [data-baseweb="select"] * { color: #FFFFFF !important; }
[data-testid="stSidebar"] [data-testid="stDateInputField"] * { color: #FFFFFF !important; background: transparent !important; }
.brand { display: flex; align-items: center; gap: 12px; margin-bottom: 18px; }
.brand .t { color: #FFFFFF !important; font-weight: 700; font-size: 1.1rem; line-height: 1.1; }
.brand .s { color: #8FA0BA !important; font-size: .8rem; }
.logo { display: inline-flex; align-items: flex-end; gap: 3px; height: 26px; }
.logo i { display: block; width: 6px; border-radius: 2px; background: #2579E0; }
.side-h { color: #8FA0BA !important; font-size: .72rem; letter-spacing: .08em; font-weight: 600; margin: 18px 0 4px; border-top: 1px solid #22334D; padding-top: 18px; }

/* navigation : vrais boutons, sans rond de selection */
.st-key-nav button { width: 100%; justify-content: flex-start; border: none !important; border-radius: 10px !important; padding: .55rem .85rem; box-shadow: none !important; }
.st-key-nav button p { color: inherit !important; font-size: 1rem; text-align: left; }
.st-key-nav [data-testid="stBaseButton-secondary"] { background: transparent !important; color: #C9D3E3 !important; }
.st-key-nav [data-testid="stBaseButton-secondary"]:hover { background: #16263F !important; color: #FFFFFF !important; }
.st-key-nav [data-testid="stBaseButton-primary"] { background: #1E3556 !important; color: #FFFFFF !important; font-weight: 600; }

.st-key-side_foot { position: fixed; bottom: 18px; left: 24px; width: 270px; }
.side-note { color: #8FA0BA !important; font-size: .78rem; line-height: 1.4; }

/* ---- boutons de choix de la zone principale (lisibles sur fond clair) ---- */
[class*="st-key-tg_"] { background: #E8ECF3; border-radius: 10px; padding: 4px; width: fit-content; }
.st-key-tg_sort { margin-left: auto; }
[class*="st-key-tg_"] [data-testid="stHorizontalBlock"] { gap: 4px; flex-wrap: nowrap; }
[class*="st-key-tg_"] [data-testid="stColumn"] { width: auto !important; flex: 0 0 auto !important; min-width: 0; }
[class*="st-key-tg_"] button { border: none !important; border-radius: 8px !important; min-height: 2rem; padding: .2rem .95rem !important; box-shadow: none !important; }
[class*="st-key-tg_"] button p { color: inherit !important; font-size: .9rem; white-space: nowrap; }
[class*="st-key-tg_"] [data-testid="stBaseButton-secondary"] { background: transparent !important; color: #4A5568 !important; }
[class*="st-key-tg_"] [data-testid="stBaseButton-secondary"]:hover { background: #DDE3EE !important; color: #0F1B2D !important; }
[class*="st-key-tg_"] [data-testid="stBaseButton-primary"] { background: #FFFFFF !important; color: #0F1B2D !important; font-weight: 600; box-shadow: 0 1px 2px rgba(15,27,45,.15) !important; }

/* ---- contenu ---- */
.page-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 16px; margin-bottom: 18px; }
.ph-title { font-size: 1.9rem; font-weight: 700; color: #0F1B2D; line-height: 1.2; }
.ph-sub { color: #5B6678; font-size: .95rem; margin-top: 2px; }
.pill { background: #E3F4E8; color: #1E7F3F; border-radius: 999px; padding: 7px 14px; font-weight: 600; font-size: .85rem; white-space: nowrap; }
.pill.info { background: #E3EEFB; color: #1B5FBF; }
.pill.bad { background: #FDE7E7; color: #B42318; }

.kpi-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 16px; margin-bottom: 16px; }
.kpi { background: #fff; border: 1px solid #E7EBF1; border-radius: 14px; padding: 18px 20px; box-shadow: 0 1px 2px rgba(15,27,45,.04); }
.kpi .l { color: #5B6678; font-size: .9rem; }
.kpi .v { font-size: 2rem; font-weight: 700; color: #0F1B2D; line-height: 1.25; margin: 2px 0; }
.kpi .v.good { color: #1E7F3F; }
.kpi .s { color: #6B7586; font-size: .82rem; }
.kpi .s.ok { color: #1E7F3F; font-weight: 600; }
.kpi .s.bad { color: #B42318; font-weight: 600; }

[class*="st-key-card"] { background: #fff; border: 1px solid #E7EBF1; border-radius: 14px; padding: 20px 24px; box-shadow: 0 1px 2px rgba(15,27,45,.04); }
.ct { font-weight: 600; font-size: 1.1rem; color: #0F1B2D; }
.cs { color: #6B7586; font-size: .88rem; margin-top: 2px; }
.note { color: #6B7586; font-size: .82rem; margin-top: 6px; }

.hbar { display: grid; grid-template-columns: 110px 1fr 72px; align-items: center; gap: 12px; margin: 9px 0; font-size: .92rem; color: #28323F; }
.hbar .v { text-align: right; color: #28323F; }
.track { background: #EEF1F6; border-radius: 999px; height: 10px; overflow: hidden; }
.fill { height: 10px; border-radius: 999px; }
.bv { display: flex; align-items: center; gap: 12px; }
.bv .track { flex: 1; }
.bv .v { width: 92px; text-align: right; }

.ptable { width: 100%; margin-top: 10px; }
.prow { display: grid; grid-template-columns: 30px 1.6fr 2fr 84px; align-items: center; gap: 12px; padding: 9px 0; border-top: 1px solid #EEF1F6; font-size: .9rem; color: #28323F; }
.prow.h { border-top: none; color: #6B7586; font-size: .8rem; padding-bottom: 4px; }
.prow .code { color: #8A93A3; }
.prow .num { text-align: right; }

.mrow { display: grid; grid-template-columns: 200px 1fr 80px 60px 80px; align-items: center; gap: 12px; padding: 10px 8px; border-top: 1px solid #EEF1F6; font-size: .9rem; color: #28323F; }
.mrow.h { border-top: none; color: #6B7586; font-size: .8rem; }
.mrow.best { background: #EEF4FD; border-radius: 8px; }
.mrow .num { text-align: right; }
.badge { background: #DCEAFB; color: #1B5FBF; border-radius: 6px; padding: 1px 8px; font-size: .72rem; font-weight: 600; margin-left: 6px; }

.lrow { display: grid; grid-template-columns: 130px 1fr 110px; align-items: center; gap: 14px; margin: 10px 0; font-size: .95rem; color: #28323F; }
.lrow .n { text-align: right; }
.chk { margin: 7px 0; color: #28323F; font-size: .92rem; }
.chk b { color: #1E7F3F; margin-right: 8px; }
.chk b.ko { color: #B42318; }
.stat { display: flex; justify-content: space-between; padding: 8px 0; border-top: 1px solid #EEF1F6; color: #28323F; }
.stat span:first-child { color: #6B7586; }
</style>
"""


def head(title_: str, sub: str, pill: str | None = None, pill_cls: str = "") -> None:
    p = f'<span class="pill {pill_cls}">{esc(pill)}</span>' if pill else ""
    md(f'<div class="page-head"><div><div class="ph-title">{esc(title_)}</div>'
       f'<div class="ph-sub">{esc(sub)}</div></div>{p}</div>')


def kpis(items: list[tuple]) -> None:
    """items : (libelle, valeur, sous-titre, style) avec style in {'', 'ok', 'good', 'bad'}."""
    cells = ""
    for label, value, sub, style in items:
        vcls = " good" if style == "good" else ""
        scls = {"ok": " ok", "bad": " bad"}.get(style, "")
        cells += (f'<div class="kpi"><div class="l">{esc(label)}</div>'
                  f'<div class="v{vcls}">{esc(value)}</div><div class="s{scls}">{esc(sub)}</div></div>')
    md(f'<div class="kpi-grid">{cells}</div>')


def title(t: str, sub: str | None = None) -> None:
    s = f'<div class="cs">{esc(sub)}</div>' if sub else ""
    md(f'<div class="ct">{esc(t)}</div>{s}')


def _choisir(cle: str, valeur) -> None:
    st.session_state[cle] = valeur


def toggle(groupe: str, options: list[tuple[str, str]], cle_etat: str) -> None:
    """Boutons de choix (style onglets du PDF), lisibles sur fond clair."""
    actuel = st.session_state[cle_etat]
    with st.container(key=f"tg_{groupe}"):
        cols = st.columns(len(options))
        for col, (val, lab) in zip(cols, options):
            col.button(lab, key=f"{groupe}_{val}", type="primary" if val == actuel else "secondary",
                       on_click=_choisir, args=(cle_etat, val))


def show(fig: go.Figure) -> None:
    cfg = {"displayModeBar": False}
    # Couleurs fixes : le texte des axes et de la legende reste fonce,
    # meme si le navigateur est en mode sombre (theme=None).
    texte = dict(color="#28323F", size=13)
    fig.update_xaxes(tickfont=texte, automargin=True)
    fig.update_yaxes(tickfont=texte, automargin=True)
    fig.update_layout(legend_font=texte)
    try:
        st.plotly_chart(fig, width="stretch", config=cfg, theme=None)
    except TypeError:  # anciennes versions de Streamlit
        st.plotly_chart(fig, use_container_width=True, config=cfg, theme=None)


def base_layout(fig: go.Figure, height: int) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=0, r=0, t=24, b=0),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Inter, sans-serif", size=13, color="#28323F"),
        separators=",\u00a0",
    )
    return fig


# --------------------------------------------------------------------------
# 4. Graphiques
# --------------------------------------------------------------------------
def month_figure(df, col, base, peak, partial, dmax, peak_fmt=None):
    """Barres mensuelles : pic fonce, mois partiel (dernier mois des donnees) clair."""
    df = df.reset_index(drop=True)
    imax = int(df[col].idxmax())
    partiel_label = None
    labels, colors, texts, hover = [], [], [], []
    for i, row in df.iterrows():
        m = row["mois"]
        is_partial = (m.year, m.month) == (dmax.year, dmax.month) and dmax.day < pd.Timestamp(dmax).days_in_month
        if is_partial:
            partiel_label = f"{MOIS_FULL[m.month - 1]} {m.year}"
        labels.append(MOIS_ABBR[m.month - 1] + ("*" if is_partial else ""))
        colors.append(partial if is_partial else (peak if i == imax else base))
        texts.append(peak_fmt(row[col]) if (peak_fmt and i == imax) else "")
        hover.append(f"{MOIS_FULL[m.month - 1]} {m.year}")
    x = list(range(len(df)))
    fig = go.Figure(go.Bar(
        x=x, y=df[col], marker_color=colors, text=texts, textposition="outside",
        cliponaxis=False, customdata=hover,
        hovertemplate="%{customdata}<br>%{y:,.0f}<extra></extra>",
    ))
    base_layout(fig, 340)
    fig.update_layout(
        showlegend=False, bargap=0.25,
        xaxis=dict(tickmode="array", tickvals=x, ticktext=labels, showgrid=False,
                   zeroline=False, fixedrange=True),
        yaxis=dict(visible=False, fixedrange=True),
    )
    return fig, imax, partiel_label


def barres_h(rows: list[tuple[str, float]], color: str, suffix_fmt) -> str:
    mx = max(v for _, v in rows) or 1
    out = ""
    for label, v in rows:
        w = max(v / mx * 100, 1.5)
        out += (f'<div class="hbar"><span>{esc(label)}</span>'
                f'<div class="track"><div class="fill" style="width:{w:.1f}%;background:{color}"></div></div>'
                f'<span class="v">{suffix_fmt(v)}</span></div>')
    return out


# --------------------------------------------------------------------------
# 5. Pages
# --------------------------------------------------------------------------
def montant(v: float) -> str:
    """1 455 608 -> '1,46 M £' ; 52 218 -> '52 k£'."""
    return f"{fr(v / 1e6, 2)} M £" if abs(v) >= 1e6 else f"{fr(v / 1000)} k£"


def page_overview(ctx: dict) -> None:
    af = airflow_status()
    if af:
        etat = {"success": ("✓ Pipeline Airflow : succès", ""),
                "failed": ("✗ Pipeline Airflow : échec", "bad"),
                "running": ("Pipeline Airflow : en cours", "info"),
                "queued": ("Pipeline Airflow : en attente", "info")}
        pill, pcls = etat.get(af["run"], (f"Pipeline Airflow : {af['run']}", "info"))
    elif derniere_maj():
        pill, pcls = f"Données Gold du {derniere_maj()}", "info"
    else:
        pill, pcls = None, ""

    # Mois entiers couverts par la periode choisie
    mois = pd.date_range(pd.Timestamp(ctx["start"].replace(day=1)), pd.Timestamp(ctx["end"]), freq="MS")
    debut, fin = mois[0], mois[-1]
    choix_mois = f"{MOIS_FULL[debut.month - 1]} {debut.year}"
    if len(mois) > 1:
        choix_mois += f" → {MOIS_FULL[fin.month - 1]} {fin.year}"
    nom_pays = "Tous les pays" if ctx["pays"] is None else pays_fr(ctx["pays"])
    head("Vue d'ensemble", f"Online Retail · {nom_pays} · {choix_mois}", pill, pcls)

    # Table Gold pays x mois : d'abord la periode, puis le pays
    cm = gold("country_monthly_sales")
    periode = cm[cm["mois"].isin(mois)]
    vue = periode if ctx["pays"] is None else periode[periode["Country"] == ctx["pays"]]
    commandes = int(vue["commandes"].sum())
    vendues, retournees = int(vue["unites_vendues"].sum()), int(vue["unites_retournees"].sum())
    panier = f"{fr(vue['ventes_avant_retours'].sum() / commandes, 2)} £" if commandes else "—"
    taux = f"{fr(retournees / vendues * 100, 2)} %" if vendues else "—"
    kpis([
        ("CA net", f"{fr(vue['ca_net'].sum())} £", "retours et annulations déduits", ""),
        ("Commandes", fr(commandes), "factures avec au moins une vente", ""),
        ("Panier moyen", panier, "par commande, avant retours", ""),
        ("Taux de retour", taux, f"{fr(retournees)} unités retournées", ""),
    ])

    c1, c2 = st.columns([1.55, 1])
    with c1, st.container(key="card_monthly"):
        titre = "Chiffre d'affaires mensuel" + ("" if ctx["pays"] is None else f" · {nom_pays}")
        if vue.empty:
            title(titre)
            st.info("Aucune vente pour ce pays dans la période choisie.")
        else:
            # Un mois sans vente est affiche a zero
            ms = vue.groupby("mois")["ca_net"].sum().reindex(mois, fill_value=0.0)
            ms = ms.rename_axis("mois").reset_index()
            fig, imax, partiel = month_figure(
                ms, "ca_net", BLEU, BLEU_FONCE, BLEU_CLAIR, ctx["dmax"], peak_fmt=montant)
            pic = ms.iloc[imax]
            noel = " (préparation de Noël)" if ctx["pays"] is None and pic["mois"].month == 11 else ""
            title(titre, f"Pic en {MOIS_FULL[pic['mois'].month - 1]} {pic['mois'].year} : {montant(pic['ca_net'])}{noel}")
            show(fig)
            if partiel:
                md(f'<div class="note">* {esc(partiel)} partiel (jusqu\'au {ctx["dmax"].day}).</div>')

    with c2, st.container(key="card_country"):
        title("CA par pays")
        cs = periode.groupby("Country")[["ca_net", "commandes", "unites_vendues", "unites_retournees"]].sum()
        cs = cs.sort_values("ca_net", ascending=False)
        total = float(cs["ca_net"].sum())
        if ctx["pays"] is None:
            if "United Kingdom" in cs.index:
                v = float(cs.loc["United Kingdom", "ca_net"])
                md(f'<div style="margin:4px 0 2px"><b>Royaume-Uni : {fr(v / total * 100, 1)} %</b> '
                   f'<span class="cs">du CA de la période ({montant(v)})</span></div>')
            autres = cs[cs.index != "United Kingdom"].head(9)
            md(f'<div class="cs" style="margin-top:10px">Les {len(autres)} pays suivants</div>')
            md(barres_h([(pays_fr(c), float(v)) for c, v in autres["ca_net"].items()],
                        ORANGE, lambda v: f"{fr(v / 1000)} k£"))
        elif ctx["pays"] not in cs.index:
            st.info("Aucune vente pour ce pays dans la période choisie.")
        else:
            row = cs.loc[ctx["pays"]]
            rang = int(cs["ca_net"].rank(ascending=False, method="min")[ctx["pays"]])
            md(f'<div class="cs" style="margin-bottom:6px">{esc(nom_pays)}</div>')
            for lab, val in [
                ("CA net", f"{fr(row.ca_net)} £"),
                ("Part du CA de la période", f"{fr(row.ca_net / total * 100, 1)} %"),
                ("Commandes", fr(row.commandes)),
                ("Unités nettes", fr(row.unites_vendues - row.unites_retournees)),
                ("Rang", f"{rang} sur {len(cs)}"),
            ]:
                md(f'<div class="stat"><span>{lab}</span><b>{esc(val)}</b></div>')


def page_ventes(ctx: dict) -> None:
    head("Ventes & produits",
         "Classements, retours et annulations · codes de frais (POST, DOT, M) exclus")
    _, tog = st.columns([2.2, 1])
    with tog:
        toggle("sort", [("ca", "Classer par CA"), ("qte", "par quantité")], "sort")
    col = "NetRevenue" if st.session_state["sort"] == "ca" else "NetQuantity"
    autre = "NetQuantity" if col == "NetRevenue" else "NetRevenue"
    lab = {"NetRevenue": "CA net", "NetQuantity": "Unités"}

    def fmt(c: str, x: float) -> str:
        return f"{fr(x)} £" if c == "NetRevenue" else fr(x)

    prod = gold("product_revenue")
    prod = prod[~prod["StockCode"].isin(CODES_FRAIS)].merge(noms_produits(), on="StockCode", how="left")
    top = prod.sort_values(col, ascending=False).head(10)
    mx = float(top[col].max()) or 1

    with st.container(key="card_top"):
        title("Top 10 produits par chiffre d'affaires" if col == "NetRevenue"
              else "Top 10 produits par quantité vendue")
        rows = (f'<div class="prow h"><span>#</span><span>Produit</span><span>{lab[col]}</span>'
                f'<span class="num">{lab[autre]}</span></div>')
        for i, r in enumerate(top.to_dict("records"), 1):
            w = max(float(r[col]) / mx * 100, 1.5)
            rows += (f'<div class="prow"><span>{i}</span>'
                     f'<span>{esc(nom_produit(r.get("Description")))} <span class="code">· {esc(r["StockCode"])}</span></span>'
                     f'<div class="bv"><div class="track"><div class="fill" style="width:{w:.1f}%;background:{BLEU}"></div></div>'
                     f'<span class="v">{fmt(col, r[col])}</span></div>'
                     f'<span class="num">{fmt(autre, r[autre])}</span></div>')
        md(f'<div class="ptable">{rows}</div>')

    c1, c2 = st.columns([1.7, 1])
    with c1, st.container(key="card_cancel"):
        mc = gold("monthly_cancellations").sort_values("mois")
        mc = mc[(mc["mois"] >= pd.Timestamp(ctx["start"].replace(day=1))) & (mc["mois"] <= pd.Timestamp(ctx["end"]))]
        title("Factures annulées par mois")
        if mc.empty:
            st.info("Aucun mois dans la période choisie.")
        else:
            fig, imax, partiel = month_figure(
                mc, "factures_annulees", ORANGE, ORANGE_FONCE, ORANGE_CLAIR, ctx["dmax"])
            pic = mc.reset_index(drop=True).iloc[imax]
            md(f'<div class="cs">{fr(mc["factures_annulees"].sum())} annulations au total · '
               f'pic de {fr(pic["factures_annulees"])} en {MOIS_FULL[pic["mois"].month - 1]} {pic["mois"].year}</div>')
            fig.update_layout(height=280)
            show(fig)
            if partiel:
                md(f'<div class="note">* {esc(partiel)} partiel (jusqu\'au {ctx["dmax"].day}).</div>')
    with c2, st.container(key="card_returns"):
        r = gold("return_summary").iloc[0]
        title("Retours")
        for lab_, val, sub in [
            ("Factures de retour", fr(r.factures_retour), None),
            ("Unités retournées", fr(r.unites_retournees), None),
            ("Taux de retour", f"{fr(float(r.taux_retour_pct), 2)} %", "unités retournées / unités vendues"),
        ]:
            s = f'<div class="cs">{sub}</div>' if sub else ""
            md(f'<div style="margin-top:14px"><div class="cs">{lab_}</div>'
               f'<div style="font-size:1.6rem;font-weight:700;color:#0F1B2D">{val}</div>{s}</div>')


def page_ml(ctx: dict) -> None:
    feats = gold("daily_ml_features")
    preds = gold("daily_predictions").sort_values("InvoiceDay")
    mt = gold("model_metrics").set_index("Model")
    base_mae = float(mt.loc["J-7", "MAE"])
    ml_models = [m for m in ["RandomForest", "TunedRandomForest", "LinearRegression"] if m in mt.index]
    champion = mt.loc[ml_models, "MAE"].idxmin()
    if st.session_state.get("model") not in ml_models:
        st.session_state["model"] = champion

    t0, t1 = preds["InvoiceDay"].min(), preds["InvoiceDay"].max()
    n_test = len(preds)
    n_train = len(feats) - n_test
    train_end = feats.loc[feats["InvoiceDay"] < t0, "InvoiceDay"].max()
    head("Prévisions du CA journalier",
         f"Spark MLlib · entraînement {n_train} jours (→ {train_end:%d/%m/%Y}) · "
         f"test {n_test} jours ({t0:%d/%m} → {t1:%d/%m/%Y}), réentraînement chaque semaine")

    toggle("model", [(m, m) for m in ml_models], "model")
    modele = st.session_state["model"]
    m = mt.loc[modele]
    gain = (base_mae - float(m["MAE"])) / base_mae * 100
    kpis([
        ("MAE", f"{fr(m['MAE'])} £", "erreur absolue moyenne par jour", ""),
        ("RMSE", f"{fr(m['RMSE'])} £", "pénalise les gros écarts", ""),
        ("R²", fr(m["R2"], 2), "part de variance expliquée", ""),
        ("Gain vs référence J-7",
         f"{'−' if gain >= 0 else '+'}{fr(abs(gain), 1)} %",
         "de MAE · modèle « champion » MLflow" if modele == champion else "de MAE par rapport à J-7",
         "good" if gain > 0 else ""),
    ])

    with st.container(key="card_pred"):
        title("CA réel vs prévu (période de test)")
        p = preds[(preds["InvoiceDay"] >= pd.Timestamp(ctx["start"])) & (preds["InvoiceDay"] <= pd.Timestamp(ctx["end"]))]
        if p.empty:
            st.info("Aucun jour de test dans la période choisie.")
        else:
            fig = go.Figure()
            fig.add_scatter(x=p["InvoiceDay"], y=p["NetRevenue"], name="Réel", mode="lines",
                            line=dict(color=BLEU, width=2.5))
            fig.add_scatter(x=p["InvoiceDay"], y=p[COL_PREVISION[modele]], name=modele, mode="lines",
                            line=dict(color=COULEUR_MODELE[modele], width=2))
            fig.add_scatter(x=p["InvoiceDay"], y=p[COL_PREVISION["J-7"]], name="Référence J-7", mode="lines",
                            line=dict(color=GRIS, width=1.5, dash="dash"))
            base_layout(fig, 330)
            fig.update_layout(
                hovermode="x unified",
                legend=dict(orientation="h", y=1.12, x=1, xanchor="right"),
                xaxis=dict(showgrid=False, fixedrange=True, tickformat="%d/%m"),
                yaxis=dict(gridcolor="#EEF1F6", zerolinecolor="#EEF1F6", ticksuffix=" £", fixedrange=True),
            )
            show(fig)

    with st.container(key="card_models"):
        # R² sans les jours sans vente : ces zeros sont faciles a prevoir.
        ouverts = preds[preds["NetRevenue"] != 0]
        reel, prevu = ouverts["NetRevenue"], ouverts[COL_PREVISION[champion]]
        r2_ouverts = 1 - ((reel - prevu) ** 2).sum() / ((reel - reel.mean()) ** 2).sum()
        title("Comparaison des modèles",
              f"R² du champion sans les {n_test - len(ouverts)} jours sans vente : {fr(r2_ouverts, 2)}")
        mx = float(mt["MAE"].max())
        rows = ('<div class="mrow h"><span>Modèle</span><span>MAE (£)</span>'
                '<span class="num">RMSE (£)</span><span class="num">R²</span><span class="num">Gain vs J-7</span></div>')
        for nom in ml_models + ["J-7"]:
            r = mt.loc[nom]
            g = (base_mae - float(r["MAE"])) / base_mae * 100
            best = " best" if nom == champion else ""
            badge = '<span class="badge">champion</span>' if nom == champion else ""
            label = "J-7 (référence)" if nom == "J-7" else nom
            w = float(r["MAE"]) / mx * 100
            gtxt = "—" if nom == "J-7" else f"{fr(g, 1)} %"
            fw = "font-weight:600;" if nom == champion else ""
            rows += (f'<div class="mrow{best}"><span style="{fw}">{esc(label)}{badge}</span>'
                     f'<div class="bv"><div class="track" style="height:9px"><div class="fill" style="height:9px;width:{w:.1f}%;'
                     f'background:{COULEUR_MODELE[nom]}"></div></div><span class="v" style="width:56px">{fr(r["MAE"])}</span></div>'
                     f'<span class="num">{fr(r["RMSE"])}</span>'
                     f'<span class="num">{fr(r["R2"], 3)}</span><span class="num">{gtxt}</span></div>')
        md(rows)


def page_qualite(ctx: dict) -> None:
    bronze_n = nb_lignes("bronze", "online_retail")
    silver = compteurs_silver()
    motifs = motifs_rejets()
    rej_n = int(motifs.sum())
    taux = rej_n / (silver["lignes"] + rej_n) * 100

    # Great Expectations : fichier JSON ecrit par le pipeline (secours : Postgres)
    ge = ge_resultats()
    if ge and ge["ok"]:
        ge_ok, ge_tot = sum(ge["ok"]), len(ge["ok"])
    else:
        pg = ge_postgres()
        ge_ok, ge_tot = pg if pg else (None, None)
    if len(CONTROLES_GE) == (len(ge["ok"]) if ge else -1):
        noms_ge = CONTROLES_GE
    else:
        noms_ge = ge["noms"] if ge else CONTROLES_GE

    af = airflow_status()

    head("Qualité & pipeline",
         "Contrôles Great Expectations sur Silver · volumes du médaillon · protection des données")
    if ge_tot:
        ge_kpi = ("Great Expectations", f"{ge_ok} / {ge_tot}",
                  "✓ Réussi" if ge_ok == ge_tot else f"✗ {ge_tot - ge_ok} contrôle(s) en échec",
                  "ok" if ge_ok == ge_tot else "bad")
    else:
        ge_kpi = ("Great Expectations", "—", "résultat indisponible", "")
    if af and af["total"]:
        if af["ok"] == af["total"]:
            af_kpi = ("Pipeline Airflow", f"{af['ok']} / {af['total']}", "✓ tâches en succès", "ok")
        else:
            af_kpi = ("Pipeline Airflow", f"{af['ok']} / {af['total']}",
                      "tâches en succès" if af["run"] == "running" else f"✗ {af['total'] - af['ok']} tâche(s) non réussie(s)",
                      "" if af["run"] == "running" else "bad")
    else:
        af_kpi = ("Pipeline Airflow", "—", "Docker éteint ou Airflow injoignable", "")
    kpis([
        ge_kpi,
        ("Test négatif", f"{TEST_NEGATIF[0]} / {TEST_NEGATIF[1]}", "résultat du test lancé en Partie 1", ""),
        ("Lignes rejetées", fr(rej_n), f"{fr(taux, 2)} % · conservées pour analyse", ""),
        af_kpi,
    ])

    with st.container(key="card_layers"):
        title("Du brut au propre : volumes par couche")
        layers = [("Bronze batch", bronze_n, BLEU_CLAIR), ("Silver", silver["lignes"], BLEU), ("Rejets", rej_n, ORANGE)]
        rows = ""
        for lab, n, color in layers:
            w = max(n / bronze_n * 100, 0.6)
            rows += (f'<div class="lrow"><b>{lab}</b><div class="track" style="height:14px">'
                     f'<div class="fill" style="height:14px;width:{w:.2f}%;background:{color}"></div></div>'
                     f'<span class="n">{fr(n)} lignes</span></div>')
        md(rows)
        md(f'<div class="note">Silver : {fr(silver["annulations"])} annulations ou retours identifiés · '
           f'{fr(silver["inconnus"])} lignes sans client connu (UNKNOWN), gardées pour le CA.</div>')

    with st.container(key="card_kafka"):
        title("Streaming Kafka", "Flux simulé à partir du CSV · source : monitoring.pipeline_metrics")
        k = kafka_metrics()
        if not k:
            st.info("Mesures Kafka indisponibles (Docker éteint ou collecteur arrêté).")
        else:
            lag = int(k.get("kafka_consumer_lag", 0))
            for lab, val in [
                ("État de Kafka", "Actif" if k.get("kafka_up") == 1 else "Arrêté"),
                ("Messages produits", fr(k.get("kafka_messages_produced", 0))),
                ("Messages consommés", fr(k.get("kafka_messages_consumed", 0))),
                ("Retard de consommation", "0 (à jour)" if lag == 0 else f"{fr(lag)} messages"),
                ("Lignes Bronze stream", fr(k.get("bronze_stream_rows", 0))),
            ]:
                md(f'<div class="stat"><span>{lab}</span><b>{esc(val)}</b></div>')

    c1, c2 = st.columns(2)
    with c1, st.container(key="card_checks"):
        title(f"Les {len(noms_ge)} contrôles")
        lignes = ""
        for i, nom in enumerate(noms_ge):
            if ge and i < len(ge["ok"]):
                ok = ge["ok"][i]
                lignes += f'<div class="chk"><b class="{"" if ok else "ko"}">{"✓" if ok else "✗"}</b>{esc(nom)}</div>'
            else:
                lignes += f'<div class="chk"><b>•</b>{esc(nom)}</div>'
        md(lignes)
    with c2, st.container(key="card_rgpd"):
        title("Protection des données (RGPD)")
        liste = ", ".join(motifs.index)
        md('<div class="cs" style="margin:8px 0">L\'application affiche les tables Gold, agrégées, et de simples comptages sur Bronze et Silver. '
           'Aucun identifiant client n\'est affiché.</div>'
           '<div class="cs" style="margin:8px 0">Les rejets contiennent encore l\'identifiant client en clair : '
           f'l\'application n\'en montre que le <b>nombre par motif</b> ({esc(liste)}).</div>')
        md('<div style="margin-top:12px"><span class="pill info">Lecture seule · données agrégées</span></div>')


PAGE_FUNCS = {
    "Vue d'ensemble": page_overview,
    "Ventes & produits": page_ventes,
    "Prévisions ML": page_ml,
    "Qualité & pipeline": page_qualite,
}


@st.fragment(run_every=REFRESH_S)
def rendre(page: str, ctx: dict) -> None:
    """Affiche la page et la relit toutes les 30 s : un nouveau run du pipeline apparait tout seul."""
    try:
        PAGE_FUNCS[page](ctx)
    except FileNotFoundError as e:
        st.error("Une table Gold manque : lance src/sql/analyse_ventes.py ou le DAG Airflow.")
        st.caption(str(e))
    except Exception as e:  # table en cours d'ecriture par le pipeline, par exemple
        st.warning("Lecture des tables en cours, nouvelle tentative dans quelques secondes.")
        st.caption(f"Détail technique : {e}")


# --------------------------------------------------------------------------
# 6. Application
# --------------------------------------------------------------------------
def main() -> None:
    md(CSS)
    st.session_state.setdefault("page", PAGES[0])
    st.session_state.setdefault("sort", "ca")
    if not LAKE.is_dir():
        st.error(f"Dossier du lakehouse introuvable : {LAKE}")
        st.info("Lance l'application depuis le projet qui contient data\\lakehouse, ou définis la variable "
                "d'environnement LAKE_PATH.")
        st.stop()
    try:
        daily = gold("daily_sales")
        country = gold("country_sales")
    except FileNotFoundError as e:
        st.error(str(e))
        st.info("Les tables Gold n'existent pas encore : lance d'abord le pipeline.")
        st.stop()

    dmin, dmax = daily["InvoiceDay"].min().date(), daily["InvoiceDay"].max().date()
    liste_pays = country.sort_values("NetRevenue", ascending=False)["Country"].tolist()

    with st.sidebar:
        md('<div class="brand"><span class="logo"><i style="height:10px"></i><i style="height:17px"></i>'
           '<i style="height:24px"></i></span><div><div class="t">Retail Lakehouse</div>'
           '<div class="s">Pilotage des ventes</div></div></div>')
        with st.container(key="nav"):
            for i, p in enumerate(PAGES):
                st.button(p, key=f"nav_{i}", type="primary" if st.session_state["page"] == p else "secondary",
                          on_click=_choisir, args=("page", p))
        md('<div class="side-h">FILTRES</div>')
        # Chaque filtre apparait seulement sur les pages ou il change quelque chose.
        page = st.session_state["page"]
        rng, choix = (dmin, dmax), "Tous les pays"
        if page != "Qualité & pipeline":
            rng = st.date_input("Période", value=(dmin, dmax),
                                min_value=dmin, max_value=dmax, format="DD/MM/YYYY")
        if page == "Vue d'ensemble":
            choix = st.selectbox("Pays",
                                 [f"Tous les pays ({len(liste_pays)})"] + liste_pays,
                                 format_func=lambda c: pays_fr(c))
        if page == "Qualité & pipeline":
            md('<div class="side-note">Aucun filtre sur cette page.</div>')
        # Dire clairement ce que les filtres changent sur la page affichee
        notes = {
            "Vue d'ensemble": "La période et le pays filtrent toute la page, par mois entiers.",
            "Ventes & produits": "La période filtre les factures annulées. Le top 10 et les retours couvrent tout l'historique.",
            "Prévisions ML": "La période filtre la courbe. Les scores couvrent toute la période de test.",
            "Qualité & pipeline": "État du dernier traitement.",
        }
        with st.container(key="side_foot"):
            md(f'<div class="side-note">{notes[page]}<br>Source : tables Delta Lake.</div>')

    start, end = (rng[0], rng[1]) if isinstance(rng, (tuple, list)) and len(rng) == 2 else (dmin, dmax)
    ctx = {
        "dmin": dmin, "dmax": dmax, "n_jours": len(daily), "start": start, "end": end,
        "pays": None if choix.startswith("Tous les pays") else choix,
    }
    rendre(st.session_state["page"], ctx)


main()