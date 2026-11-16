"""Les six onglets du dashboard."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

from . import charts, config, data, theme
from .compat import chart, table


def _fmt_int(value: int) -> str:
    return f"{value:,}".replace(",", " ")


def _fmt_money(value: float) -> str:
    """Montant compact pour les cartes : 381 k DH, 1,2 M DH."""
    if value >= 1_000_000:
        return f"{value / 1_000_000:.1f} M DH".replace(".", ",")
    if value >= 100_000:
        return f"{value / 1_000:.0f} k DH"
    return f"{value:,.0f} DH".replace(",", " ")


def _estimated(alerts: pd.DataFrame) -> bool:
    """Vrai si la latence des alertes affichées est surtout estimée (écriture Delta) et non exacte."""
    return len(alerts) > 0 and "latency_source" in alerts and (alerts["latency_source"] != "Alerte Kafka (exact)").mean() > 0.5


def _fmt_s(value: float | None) -> str:
    return "—" if value is None else (f"{value * 1000:.0f} ms" if value < 1 else f"{value:.1f} s")


# ======================================================================= 1. Vue d'ensemble
def overview(view: data.View, ds: data.Dataset, tz: str) -> None:
    k = data.kpis(view)
    lat = k["latency"]
    over_target = lat["median"] is not None and lat["median"] > config.LATENCY_TARGET_S
    theme.cards([
        ("Transactions", _fmt_int(k["transactions"]), "dans la fenêtre", "info"),
        ("Alertes", _fmt_int(k["alerts"]), f"blocage simulé · {k['alert_rate']:.1%}", "bad" if k["alerts"] else "ok"),
        ("Critiques", _fmt_int(k["critical"]), "niveau CRITICAL", "bad" if k["critical"] else "ok"),
        ("Risque moyen", f"{k['avg_risk']:.2f}", "0 = sûr · 1 = fraude", ""),
        ("Montant bloqué", _fmt_money(k["blocked_amount"]), "transactions alertées", "warn"),
        ("Latence médiane", _fmt_s(lat["median"]), f"P95 : {_fmt_s(lat['p95'])}" + (" · estimée" if _estimated(view.alerts) else ""), "warn" if over_target else "ok"),
        ("Rejetés", _fmt_int(k["invalid"]), "invalides / hors watermark", "warn" if k["invalid"] else "ok"),
    ])
    st.write("")
    left, right = st.columns([2.1, 1])
    with left:
        st.subheader("Transactions dans le temps")
        chart(charts.timeline(view.clean, tz))
    with right:
        st.subheader("Répartition des niveaux")
        chart(charts.donut(view.clean))

    left, right = st.columns(2)
    with left:
        st.subheader("Règles déclenchées")
        counts = view.clean[view.clean["rule_tags"].map(bool)].explode("rule_tags")["rule_tags"].value_counts()
        frame = pd.DataFrame({"Règle": [config.RULE_LABELS.get(r, r) for r in counts.index], "Transactions": counts.values})
        chart(charts.hbar(frame, "Règle", "Transactions", "Transactions", color="#C81E3C"))
    with right:
        st.subheader("Alertes par ville")
        by_city = view.clean[view.clean["is_alert"]].groupby("lieu").size().rename("Alertes").reset_index().rename(columns={"lieu": "Ville"})
        chart(charts.hbar(by_city, "Ville", "Alertes", "Alertes", color="#F2711C"))

    st.subheader("Dernières alertes")
    recent = view.alerts.sort_values("alert_timestamp", ascending=False).head(12)
    _alerts_table(recent, tz)


def _alerts_table(alerts: pd.DataFrame, tz: str, height: int | None = None) -> None:
    if alerts.empty:
        st.caption("Aucune alerte pour cette sélection.")
        return
    shown = pd.DataFrame({
        "Heure d'alerte": data.to_local(alerts["alert_timestamp"], tz), "Niveau": alerts["niveau"], "Score": alerts["risk_score"],
        "Règles": alerts["rules_text"], "Utilisateur": alerts["user_id"], "Latence (s)": alerts["latency_s"].round(1),
        "Mesure": alerts["latency_source"].str.replace(" (exact)", "", regex=False).str.replace(" (estimée)", " ≈", regex=False), "Alerte": alerts["alert_id"],
    })
    config_cols = {"Heure d'alerte": st.column_config.DatetimeColumn(format="DD/MM HH:mm:ss"),
                   "Score": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.2f")}
    table(shown, column_config=config_cols, **({"height": height} if height else {}))


# ======================================================================= 2. Alertes & latence
def _alerts_sync_notice(ds: data.Dataset) -> None:
    """Explique pourquoi certaines alertes sont reconstituées quand fraud_alerts est incomplète."""
    d = ds.diagnostics
    if not d["out_of_sync"] and not d["read_errors"]:
        return
    if d["out_of_sync"]:
        theme.note(
            f"La table Delta <code>fraud_alerts</code> contient <b>{d['table_alerts']}</b> alerte(s) alors que <code>clean_transactions</code> "
            f"en compte <b>{d['clean_alerts']}</b> (décision <code>BLOCK_SIMULATION</code>). Les <b>{d['reconstituted']}</b> alertes manquantes sont "
            f"<b>reconstituées</b> depuis <code>clean_transactions</code> : ce sont de vraies alertes, mais leur latence est <b>estimée</b> "
            f"à l'écriture Delta (colonne « Mesure ≈ ») au lieu de l'émission exacte de l'alerte.", warn=True)
        with st.expander("Pourquoi fraud_alerts est-elle incomplète ?"):
            st.markdown(
                f"- Dernier numéro de batch écrit — `clean_transactions` : **{d['clean_last_batch']}** · `fraud_alerts` : **{d['alerts_last_batch']}**.\n"
                "- Delta **ignore silencieusement** une écriture dont le numéro de batch (`txnVersion`) est inférieur ou égal au dernier "
                "enregistré pour cette table. Cela arrive quand le dossier `checkpoints/` est supprimé **sans** supprimer `delta/` : "
                "Spark repart du batch 0 alors que les tables Delta se souviennent d'un numéro plus élevé.\n"
                "- Autres causes : une écriture qui a échoué, ou une table alimentée par une ancienne version du pipeline.\n\n"
                "**Remise à zéro propre** : arrêter le streaming, puis `Remove-Item -Recurse -Force checkpoints, delta`, relancer le streaming et le producteur.")
    if d["read_errors"]:
        st.error(f"{len(d['read_errors'])} fichier(s) de `fraud_alerts` illisible(s) : " + " · ".join(d["read_errors"][:3]))


def _latency_cards(lat: dict, count_label: str, count_sub: str) -> None:
    theme.cards([
        (count_label, _fmt_int(lat["count"]), count_sub, "info"),
        ("Minimum", _fmt_s(lat["min"]), "", ""), ("Médiane", _fmt_s(lat["median"]), "", "warn"),
        ("P95", _fmt_s(lat["p95"]), "95 % en dessous", "warn"), ("Maximum", _fmt_s(lat["max"]), "", ""),
    ])


BACKDATED_S = 120  # au-delà, l'événement a été antidaté (le watermark du pipeline est de 120 s)


def alerts_latency(view: data.View, ds: data.Dataset, tz: str) -> None:
    _alerts_sync_notice(ds)
    ignore = st.toggle(f"Ignorer les événements antidatés (latence > {BACKDATED_S} s)", key="ignore_backdated",
                       help="Les scénarios velocity, geographic et late du producteur datent les transactions dans le passé "
                            "(jusqu'à 10 min) : leur latence inclut ce décalage artificiel. Le mode mixed et normal --count 1 "
                            "datent les transactions à l'instant de l'envoi.")
    if ignore:
        view = data.View(view.clean[(view.clean["latency_write_s"].isna()) | (view.clean["latency_write_s"] <= BACKDATED_S)],
                         view.alerts[(view.alerts["latency_s"].isna()) | (view.alerts["latency_s"] <= BACKDATED_S)],
                         view.invalid, view.aux, view.reference_time)
    lat = data.latency_stats(view.alerts)
    _latency_cards(lat, "Alertes mesurées", "estimée à l'écriture Delta" if _estimated(view.alerts) else "émission exacte de l'alerte")
    theme.note("La latence est le délai entre l'heure de la transaction (<code>event_timestamp</code>) et l'émission de l'alerte "
               "(<code>alert_timestamp</code>). La ligne rouge rappelle l'objectif du sujet (scoring sous la seconde) : "
               "ce graphique montre où se situe réellement le pipeline.", warn=lat["median"] is not None and lat["median"] > config.LATENCY_TARGET_S)
    left, right = st.columns([2, 1])
    with left:
        st.subheader("Latence des alertes dans le temps")
        chart(charts.latency_timeline(view.alerts, tz))
    with right:
        st.subheader("Distribution")
        chart(charts.latency_hist(view.alerts))

    st.subheader("Alertes")
    _alerts_table(view.alerts.sort_values("alert_timestamp", ascending=False), tz, height=360)
    if not view.alerts.empty:
        export = view.alerts.drop(columns=["triggered_rules", "rule_tags", "niveau"], errors="ignore")
        st.download_button("⬇️ Exporter les alertes (CSV)", export.to_csv(index=False).encode("utf-8"), "alertes.csv", "text/csv")

        st.subheader("Détail d'une alerte")
        latest = view.alerts.sort_values("alert_timestamp", ascending=False).head(300)
        chosen = st.selectbox("Alerte", latest["alert_id"], key="alert_pick")
        alert = view.alerts[view.alerts["alert_id"] == chosen].iloc[0]
        txs = view.clean[view.clean["transaction_id"] == alert["transaction_id"]]
        a, b = st.columns(2)
        with a:
            st.markdown(f"**{alert['niveau']}** · score **{alert['risk_score']:.2f}** (modèle : {alert['ml_score']:.2f}) · décision `{alert['decision']}`")
            st.markdown(f"**Règles :** {alert['rules_text']}")
            stamp = "" if pd.isna(alert["alert_timestamp"]) else f" → alerte `{alert['alert_timestamp']:%H:%M:%S}`"
            st.markdown(f"**Latence :** {_fmt_s(alert['latency_s'])} — transaction `{alert['event_timestamp']:%H:%M:%S}`{stamp} (UTC)  \n"
                        f"*Mesure : {alert['latency_source']}*")
        with b:
            if not txs.empty:
                tx = txs.iloc[0]
                st.json({"transaction_id": tx["transaction_id"], "utilisateur": tx["user_id"], "montant": f"{tx['montant']:,.2f} {tx['devise']}",
                         "lieu": tx["lieu"], "zone_habituelle": None if pd.isna(tx["profile_zone"]) else tx["profile_zone"], "terminal": tx["terminal_type"], "ip": tx["ip_address"],
                         "transactions_5min": int(tx["nombre_transactions_5min"]), "changement_zone": bool(tx["changement_zone"]), "ip_suspecte": bool(tx["ip_suspecte"])}, expanded=True)

    # ---- latence calculée pour CHAQUE transaction traitée
    st.divider()
    st.subheader("Latence de chaque transaction")
    every = view.clean.dropna(subset=["latency_write_s"])
    theme.note("Pour <b>chaque transaction</b> (alertée ou non), la latence est le délai entre <code>event_timestamp</code> et l'heure d'écriture "
               "du fichier Delta qui la contient (fin du micro-batch). C'est une mesure de bout en bout de la persistance : elle est "
               "légèrement supérieure à l'émission de l'alerte, qui part avant l'écriture Delta.")
    if every.empty:
        st.caption("Aucune heure d'écriture disponible pour ces transactions.")
        return
    _latency_cards(data.latency_stats(every.rename(columns={"latency_write_s": "latency_s"})), "Transactions mesurées", "événement → écriture Delta")
    left, right = st.columns([2, 1])
    with left:
        chart(charts.latency_timeline(every, tz, time_col="_written_at", id_col="transaction_id", title="Heure d'écriture", latency_col="latency_write_s"))
    with right:
        chart(charts.latency_hist(every, latency_col="latency_write_s", y_title="Transactions"))


# ======================================================================= 3. Transactions
def transactions(view: data.View, tz: str) -> None:
    clean = view.clean
    st.subheader("Montant et score de risque")
    chart(charts.amount_risk_scatter(clean))
    left, right = st.columns(2)
    with left:
        st.subheader("Distribution des montants")
        cutoff = clean["montant"].quantile(0.90) if len(clean) > 20 else float("inf")
        chart(charts.hist(clean[clean["montant"] <= cutoff], "montant", "Montant (MAD, 90 % des transactions les plus faibles)"))
        above = int((clean["montant"] > cutoff).sum())
        if above:
            st.caption(f"{above} transactions au-dessus de {cutoff:,.0f} DH ne sont pas représentées ici (voir le nuage de points ci-dessus).".replace(",", " "))
    with right:
        st.subheader("Transactions sur 5 minutes (vélocité)")
        velocity = clean["nombre_transactions_5min"].dropna().astype(int).value_counts().sort_index().rename("n").reset_index()
        velocity["Seuil"] = velocity["nombre_transactions_5min"].map(lambda v: f"> {config.VELOCITY_THRESHOLD} (règle)" if v > config.VELOCITY_THRESHOLD else "normal")
        if velocity.empty:
            chart(None)
        else:
            import altair as alt
            chart(alt.Chart(velocity).mark_bar().encode(
                x=alt.X("nombre_transactions_5min:O", title="Transactions de l'utilisateur sur 5 min"), y=alt.Y("n:Q", title="Transactions"),
                color=alt.Color("Seuil:N", scale=alt.Scale(domain=[f"> {config.VELOCITY_THRESHOLD} (règle)", "normal"], range=["#C81E3C", "#94A3B8"]), legend=alt.Legend(orient="bottom", title=None)),
            ).properties(height=260))
    left, right = st.columns(2)
    with left:
        st.subheader("Canal de paiement")
        by_term = clean.groupby("terminal_type").agg(Transactions=("transaction_id", "size"), Alertes=("is_alert", "sum")).reset_index()
        if not by_term.empty:
            by_term["Taux d'alerte"] = (by_term["Alertes"] / by_term["Transactions"]).map("{:.1%}".format)
            table(by_term.rename(columns={"terminal_type": "Canal"}))
    with right:
        st.subheader("Utilisateurs les plus signalés")
        top = clean[clean["is_alert"]].groupby("user_id").size().rename("Alertes").reset_index().sort_values("Alertes", ascending=False).head(8)
        chart(charts.hbar(top.rename(columns={"user_id": "Utilisateur"}), "Utilisateur", "Alertes", "Alertes", color="#C81E3C"))

    st.subheader("Explorateur de transactions")
    latest = clean.sort_values("event_timestamp", ascending=False).head(1000)
    shown = pd.DataFrame({
        "Heure": data.to_local(latest["event_timestamp"], tz), "Niveau": latest["niveau"], "Score": latest["risk_score"],
        "Modèle": latest["ml_score"], "Règles": latest["rules_text"], "Utilisateur": latest["user_id"], "Montant": latest["montant"],
        "Lieu": latest["lieu"], "Canal": latest["terminal_type"], "IP": latest["ip_address"], "Tx 5 min": latest["nombre_transactions_5min"],
        "Latence (s)": latest["latency_write_s"].round(1), "ID": latest["transaction_id"],
    })
    table(shown, height=380, column_config={"Heure": st.column_config.DatetimeColumn(format="DD/MM HH:mm:ss"),
          "Score": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.2f"),
          "Modèle": st.column_config.NumberColumn(format="%.2f"), "Montant": st.column_config.NumberColumn(format="%.0f"),
          "Latence (s)": st.column_config.NumberColumn(format="%.1f")})
    st.caption(f"{len(latest)} transactions les plus récentes affichées sur {len(clean)}.")


# ======================================================================= 4. Modèle ML
def model(view: data.View) -> None:
    path = config.MODEL_METRICS_PATH
    if not path.is_file():
        theme.note(f"Métriques introuvables (<code>{path}</code>). Lancez <code>python -m scripts.fraud_ml_pipeline</code> pour entraîner le modèle.", warn=True)
        metrics = None
    else:
        metrics = json.loads(path.read_text(encoding="utf-8"))
    if metrics:
        theme.cards([
            ("Précision", f"{metrics['precision']:.3f}", "alertes réellement frauduleuses", "info"), ("Rappel", f"{metrics['recall']:.3f}", "fraudes détectées", "ok"),
            ("F1", f"{metrics['f1']:.3f}", "compromis précision / rappel", "info"), ("ROC-AUC", f"{metrics['roc_auc']:.3f}", "", ""),
            ("PR-AUC", f"{metrics['pr_auc']:.3f}", "", ""), ("Seuil d'anomalie", f"{metrics['threshold']:.3f}", "choisi sur la validation", "warn"),
        ])
        theme.note("Ces métriques portent sur des <b>données synthétiques</b> : les fraudes d'entraînement sont construites avec les mêmes critères que les règles métier. "
                   "Elles décrivent le générateur du projet, pas une performance en conditions bancaires réelles.", warn=True)
        left, right = st.columns([1, 1.5])
        with left:
            st.subheader("Matrice de confusion (test)")
            chart(charts.confusion(metrics["true_negatives"], metrics["false_positives"], metrics["false_negatives"], metrics["true_positives"]))
            st.caption(f"{metrics['false_positives']} faux positifs · {metrics['false_negatives']} fraudes manquées")
        with right:
            st.subheader("Règles seules · modèle seul · règles + modèle")
            comparison = metrics.get("comparison", {})
            names = {"rules_only": "Règles seules", "model_only": "Modèle seul", "rules_plus_model": "Règles + modèle"}
            long = pd.DataFrame([{"Métrique": m.capitalize() if m != "f1" else "F1", "Approche": names[a], "Valeur": comparison[a][m]}
                                 for a in names if a in comparison for m in ("precision", "recall", "f1")]).replace({"Precision": "Précision", "Recall": "Rappel"})
            chart(charts.grouped_bars(long, "Métrique", "Approche", "Valeur", "Score", order=["Précision", "Rappel", "F1"]))
        left, right = st.columns(2)
        with left:
            st.subheader("Rappel par scénario de fraude")
            scen = metrics.get("recall_by_scenario", {})
            labels = {"amount": "Montant", "velocity": "Vélocité", "geo": "Géographie", "ip": "IP suspecte", "mixed": "Mixte"}
            long = pd.DataFrame([{"Scénario": f"{labels.get(s, s)} (n={v['count']})", "Approche": names[a], "Rappel": v[a]}
                                 for s, v in scen.items() for a in ("rules_only", "model_only", "rules_plus_model") if a in v])
            chart(charts.grouped_bars(long, "Scénario", "Approche", "Rappel", "Rappel", height=300) if not long.empty else None)
        with right:
            st.subheader("Stabilité sur plusieurs graines")
            stab = metrics.get("stability", {})
            rows = [{"Métrique": {"precision": "Précision", "recall": "Rappel", "f1": "F1", "roc_auc": "ROC-AUC", "pr_auc": "PR-AUC"}[m],
                     "Moyenne": f"{stab[m]['mean']:.3f}", "Écart-type": f"{stab[m]['std']:.3f}"} for m in ("precision", "recall", "f1", "roc_auc", "pr_auc") if m in stab]
            if rows:
                table(pd.DataFrame(rows))
                st.caption(f"{stab.get('runs', '?')} entraînements avec des graines différentes · "
                           f"hyperparamètres : {metrics['hyperparameters']['n_estimators']} arbres, max_samples = {metrics['hyperparameters']['max_samples']} · "
                           f"split : {metrics['split']['train_normal']} train / {metrics['split']['validation']} validation / {metrics['split']['test']} test")

    st.subheader("Scores du modèle sur les transactions traitées")
    threshold = metrics["threshold"] if metrics else 0.674
    chart(charts.hist(view.clean, "ml_score", "Score d'anomalie (ml_score)", color="#7C3AED", threshold=threshold, label=f"seuil {threshold:.3f}"))
    clean = view.clean
    if len(clean):
        share = clean["ml_only"].sum()
        st.caption(f"{int(clean['ml_anomaly'].sum())} transactions au-dessus du seuil, dont {int(share)} signalées par le **modèle seul** (aucune règle déclenchée) "
                   f"— politique du projet : une anomalie du modèle atteint au moins le niveau HIGH.")


# ======================================================================= 5. Audit & qualité
def audit(view: data.View, ds: data.Dataset, tz: str) -> None:
    theme.cards([
        ("Événements rejetés", _fmt_int(len(view.invalid)), "table invalid_events", "warn" if len(view.invalid) else "ok"),
        ("Indicateurs de menace", _fmt_int(len(ds.threats)), "table threat_indicators", "info"),
        ("Flux réseau archivés", _fmt_int(int((view.aux["topic"] == config.TOPICS["network"]).sum())), config.TOPICS["network"], ""),
        ("Journaux sécurité archivés", _fmt_int(int((view.aux["topic"] == config.TOPICS["security"]).sum())), config.TOPICS["security"], ""),
    ])
    st.write("")
    left, right = st.columns([1, 1.4])
    with left:
        st.subheader("Motifs de rejet")
        reasons = view.invalid["error_reason"].value_counts().rename("n").reset_index()
        reasons["Motif"] = reasons["error_reason"].map({
            "missing_required_field_or_invalid_amount_or_timestamp": "Champ manquant / montant ou date invalide",
            "event_time_older_than_2_minute_watermark": f"Hors watermark ({config.WATERMARK_S} s)"}).fillna(reasons["error_reason"])
        chart(charts.hbar(reasons.rename(columns={"n": "Événements"}), "Motif", "Événements", "Événements", color="#E3A008"))
    with right:
        st.subheader("Événements rejetés (échantillon)")
        if view.invalid.empty:
            st.caption("Aucun événement rejeté.")
        else:
            recent = view.invalid.sort_values("received_at", ascending=False).head(50)
            table(pd.DataFrame({"Reçu": data.to_local(recent["received_at"], tz), "Motif": recent["error_reason"],
                                "Message brut": recent["raw_value"].astype(str).str.slice(0, 110)}), height=260,
                  column_config={"Reçu": st.column_config.DatetimeColumn(format="DD/MM HH:mm:ss")})
    st.subheader("Indicateurs de menace (Threat Intelligence)")
    table(ds.threats.drop(columns=["dt"], errors="ignore").rename(columns={"ip_address": "IP", "threat_type": "Type", "severity": "Gravité", "source": "Source", "observed_at": "Observé"}))

    st.subheader("Tables Delta Lake")
    inv = pd.DataFrame([{"Table": name, "Partitionnement": " / ".join(config.TABLE_PARTITIONS[name]), "Version": i.get("version"),
                         "Lignes": i.get("rows"), "Fichiers": i.get("files"), "Dernier batch": i.get("last_batch"), "Taille (Ko)": round(i.get("bytes", 0) / 1024, 1),
                         "Dernière écriture": data.to_local(pd.Series([i["last_write"]]), tz).iloc[0] if pd.notna(i.get("last_write")) else None}
                        for name, i in ds.inventory.items()])
    table(inv, column_config={"Dernière écriture": st.column_config.DatetimeColumn(format="DD/MM HH:mm:ss")})
    if ds.source == "delta":
        pick = st.selectbox("Partitions d'une table", list(config.TABLE_COLUMNS), index=0, key="partition_pick")
        repo = st.session_state.get("_repo")
        summary = repo.readers[pick].partition_summary() if repo else pd.DataFrame()
        if summary.empty:
            st.caption("Table vide.")
        else:
            table(summary.sort_values(list(summary.columns[:1]), ascending=False).head(60), height=260)
    else:
        st.caption("En mode démonstration, les partitions Delta ne sont pas disponibles.")


# ======================================================================= 6. Pipeline & règles
def pipeline(ds: data.Dataset) -> None:
    t = config.TOPICS
    dot = f'''digraph G {{
      rankdir=LR; bgcolor="transparent"; nodesep=0.35; ranksep=0.55;
      node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=14, margin="0.18,0.1", color="#6366F1", fillcolor="#EEF2FF", fontcolor="#1F2937"];
      edge [color="#94A3B8", fontcolor="#94A3B8", fontname="Helvetica", fontsize=12];
      producer [label="Producteur Python\\nfraud_event_producer.py", fillcolor="#FEF3C7", color="#D97706"];
      kafka_in [label="Kafka\\n{t['transactions']}\\n{t['network']} · {t['security']}\\n{t['threat']}", fillcolor="#DBEAFE", color="#2563EB"];
      spark [label="Spark Structured Streaming\\nvalidation · watermark · doublons\\nprofils + Threat Intel\\nfenêtres glissantes · règles", fillcolor="#E0E7FF"];
      ml [label="Isolation Forest\\n(mapInPandas, broadcast)", fillcolor="#EDE9FE", color="#7C3AED"];
      alerts [label="Kafka {t['alerts']}\\nHIGH / CRITICAL", fillcolor="#FEE2E2", color="#C81E3C"];
      block [label="Blocage carte / compte\\n(simulé)", fillcolor="#FEE2E2", color="#C81E3C"];
      delta [label="Delta Lake\\nrisk_level / dt\\naudit · réentraînement", fillcolor="#DCFCE7", color="#16A34A"];
      dash [label="Ce dashboard", fillcolor="#FEF3C7", color="#D97706"];
      producer -> kafka_in; kafka_in -> spark; spark -> ml [label="caractéristiques"]; ml -> spark [label="ml_score"];
      spark -> alerts [label="alertes"]; alerts -> block; spark -> delta [label="écritures\\nparallèles"]; delta -> dash [label="lecture"];
    }}'''
    st.subheader("Architecture")
    st.graphviz_chart(dot)

    st.subheader("Règles métier et politique de décision")
    rules = pd.DataFrame([
        {"Règle": "Montant critique", "Condition": f"montant > {config.AMOUNT_THRESHOLD:,.0f} DH".replace(",", " "), "Score plancher": f"{config.RULE_FLOORS['HIGH_AMOUNT']:.2f}", "Niveau": "CRITICAL"},
        {"Règle": "Vélocité", "Condition": f"> {config.VELOCITY_THRESHOLD} transactions / {config.VELOCITY_WINDOW_S // 60} min (glissement {config.VELOCITY_SLIDE_S} s)", "Score plancher": f"{config.RULE_FLOORS['VELOCITY']:.2f}", "Niveau": "HIGH"},
        {"Règle": "Incohérence géographique", "Condition": f"changement de zone en < {config.GEO_WINDOW_S // 60} min", "Score plancher": f"{config.RULE_FLOORS['GEO_INCONSISTENCY']:.2f}", "Niveau": "HIGH"},
        {"Règle": "IP suspecte", "Condition": "IP présente dans la Threat Intelligence", "Score plancher": f"{config.RULE_FLOORS['SUSPICIOUS_IP']:.2f}", "Niveau": "HIGH"},
        {"Règle": "Modèle seul", "Condition": "ml_score ≥ seuil d'anomalie", "Score plancher": f"{config.HIGH_RISK:.2f}", "Niveau": "HIGH"},
    ])
    table(rules)
    st.caption(f"Score final = max(score du modèle, plancher de la règle). Niveaux : CRITICAL ≥ {config.CRITICAL_RISK} · HIGH ≥ {config.HIGH_RISK} · MEDIUM ≥ 0,50 · sinon LOW. "
               f"HIGH et CRITICAL → BLOCK_SIMULATION + alerte Kafka. Watermark : {config.WATERMARK_S} s.")

    st.subheader("État des composants")
    checks = [("Tables Delta", config.DELTA_DIR, config.DELTA_DIR.is_dir()), ("Modèle (model.joblib)", config.MODEL_PATH, config.MODEL_PATH.is_file()),
              ("Métriques du modèle", config.MODEL_METRICS_PATH, config.MODEL_METRICS_PATH.is_file()),
              ("Checkpoint Spark", config.CHECKPOINT_DIR, config.CHECKPOINT_DIR.is_dir())]
    table(pd.DataFrame([{"Composant": n, "Présent": "✅" if ok else "❌", "Chemin": str(p)} for n, p, ok in checks]))
