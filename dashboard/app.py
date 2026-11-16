"""Dashboard de détection de fraude bancaire.

Lancement (depuis la racine du projet) :
    streamlit run dashboard/app.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

st.set_page_config(page_title="Détection de fraude bancaire", page_icon="🛡️", layout="wide")

from fraud_dashboard import config, data, demo, theme, views  # noqa: E402

WINDOWS = {"15 dernières minutes": 15, "1 dernière heure": 60, "6 dernières heures": 360,
           "24 dernières heures": 1440, "Tout l'historique": None}
TIMEZONES = ["Africa/Casablanca", "UTC", "Europe/Paris"]
SOURCE_REAL, SOURCE_DEMO = "Delta Lake (données réelles)", "Démonstration"


@st.cache_resource
def get_repository(path: str) -> data.DeltaRepository:
    return data.DeltaRepository(path)


@st.cache_resource
def get_demo(seed: int) -> data.Dataset:
    tables = data.prepare_tables(demo.make_demo(seed=seed))
    return data.Dataset(tables, "demo", demo.demo_inventory(tables))


def sidebar() -> dict:
    st.sidebar.markdown("## 🛡️ Fraude bancaire")
    st.sidebar.caption("Kafka · Spark Streaming · Isolation Forest · Delta Lake")
    delta_dir = st.sidebar.text_input("Dossier Delta", str(config.DELTA_DIR), help="Contient clean_transactions/, fraud_alerts/, ...")
    repo = get_repository(delta_dir)
    # Tant que l'utilisateur n'a pas choisi lui-même, la source suit la disponibilité des données :
    # démonstration au départ, puis bascule automatique sur Delta dès que le pipeline écrit.
    if not st.session_state.get("source_manual"):
        st.session_state["source"] = SOURCE_REAL if repo.available() else SOURCE_DEMO
    source = st.sidebar.radio("Source des données", [SOURCE_REAL, SOURCE_DEMO], key="source",
                              on_change=lambda: st.session_state.__setitem__("source_manual", True))
    if source == SOURCE_DEMO and st.sidebar.button("🔄 Régénérer la démonstration"):
        st.session_state["demo_seed"] = st.session_state.get("demo_seed", 7) + 1

    st.sidebar.markdown("---")
    tz = st.sidebar.selectbox("Fuseau horaire d'affichage", TIMEZONES, key="tz")
    window = st.sidebar.selectbox("Fenêtre d'analyse", list(WINDOWS), index=1, key="window",
                                  help="Mesurée à partir du dernier événement reçu.")
    with st.sidebar.expander("Filtres", expanded=False):
        levels = st.multiselect("Niveaux de risque", config.LEVEL_ORDER, default=config.LEVEL_ORDER, key="levels")
        tags = st.multiselect("Règles", config.RULE_TAGS + ["AUCUNE"], default=config.RULE_TAGS + ["AUCUNE"], key="tags",
                              format_func=lambda t: config.RULE_LABELS.get(t, "Aucune règle"))
        user_query = st.text_input("Utilisateur (ex. USR-001)", key="user_query")

    st.sidebar.markdown("---")
    auto = st.sidebar.toggle("Rafraîchissement automatique", value=source == SOURCE_REAL, key="auto")
    every = st.sidebar.slider("Intervalle (s)", 2, 60, 5, key="every", disabled=not auto)
    return {"repo": repo, "source": source, "tz": tz, "window": WINDOWS[window], "levels": levels, "tags": tags,
            "user_query": user_query, "run_every": f"{every}s" if auto else None, "delta_dir": delta_dir}


def check_timezone(tz: str) -> str:
    try:
        pd.Timestamp.now(tz=tz)
        return tz
    except Exception:  # tzdata absent (Windows) : repli sur UTC
        st.sidebar.warning("Fuseau indisponible (pip install tzdata) : affichage en UTC.")
        return "UTC"


theme.inject_css()
settings = sidebar()
settings["tz"] = check_timezone(settings["tz"])


@st.fragment(run_every=settings["run_every"])
def dashboard(s: dict) -> None:
    st.session_state["_repo"] = s["repo"]
    try:
        ds = s["repo"].dataset() if s["source"] == SOURCE_REAL else get_demo(st.session_state.get("demo_seed", 7))
    except Exception as exc:  # lecture Delta impossible : on l'affiche au lieu de planter
        st.error(f"Lecture des tables Delta impossible : {exc}")
        return

    state, detail = data.pipeline_status(ds)
    st.markdown('<p class="fd-title">Détection de fraude bancaire en temps réel</p>', unsafe_allow_html=True)
    st.markdown(theme.status_badge(state, detail) + f' <span style="opacity:.5;font-size:.8rem;margin-left:.6rem">actualisé à '
                f'{pd.Timestamp.now(tz=s["tz"]):%H:%M:%S}</span>', unsafe_allow_html=True)

    if s["source"] == SOURCE_REAL and ds.clean.empty and ds.alerts.empty:
        theme.note("Aucune donnée dans <code>" + s["delta_dir"] + "</code> pour l'instant. Démarrez Kafka, le streaming "
                   "(<code>python -m scripts.spark_fraud_detection_stream</code>) puis le producteur ; ou choisissez <b>Démonstration</b> dans la barre latérale.", warn=True)
    elif s["source"] == SOURCE_DEMO:
        theme.note("Vous visualisez des <b>données synthétiques de démonstration</b> (aucune n'a transité par votre pipeline). "
                   "Passez sur <b>Delta Lake</b> pour voir vos vraies transactions.")

    view = data.apply_filters(ds, s["window"], s["levels"], s["tags"], s["user_query"])
    tabs = st.tabs(["📊 Vue d'ensemble", "🚨 Alertes & latence", "💳 Transactions", "🤖 Modèle ML", "🧾 Audit & qualité", "🧩 Pipeline & règles"])
    with tabs[0]:
        views.overview(view, ds, s["tz"])
    with tabs[1]:
        views.alerts_latency(view, ds, s["tz"])
    with tabs[2]:
        views.transactions(view, s["tz"])
    with tabs[3]:
        views.model(view)
    with tabs[4]:
        views.audit(view, ds, s["tz"])
    with tabs[5]:
        views.pipeline(ds)


dashboard(settings)
