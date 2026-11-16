"""Graphiques Altair. Chaque fonction retourne un graphique, ou None si les données sont vides."""

from __future__ import annotations

import altair as alt
import pandas as pd

from . import config
from .data import to_local

alt.data_transformers.disable_max_rows()
_DOMAIN = config.LEVEL_ORDER
_RANGE = [config.LEVEL_COLORS[level] for level in _DOMAIN]


def _level(title: str = "Niveau de risque", field: str = "risk_level") -> alt.Color:
    return alt.Color(f"{field}:N", scale=alt.Scale(domain=_DOMAIN, range=_RANGE), legend=alt.Legend(title=title, orient="bottom"))


def _time_axis(title: str, span: pd.Timedelta) -> alt.Axis:
    """Axe du temps en 24 h ; avec les secondes quand la période est courte (sinon les repères se répètent)."""
    return alt.Axis(title=title, format="%H:%M:%S" if span < pd.Timedelta(minutes=10) else "%H:%M", formatType="time")


def _bucket(span: pd.Timedelta) -> str:
    minutes = span.total_seconds() / 60
    return "30s" if minutes <= 15 else "1min" if minutes <= 60 else "5min" if minutes <= 360 else "15min" if minutes <= 1440 else "1h"


def _rule(value: float, label: str, color: str = "#C81E3C", axis: str = "y"):
    frame = pd.DataFrame({"v": [value], "label": [label]})
    line = alt.Chart(frame).mark_rule(strokeDash=[6, 4], color=color, size=2).encode(**{axis: "v:Q"})
    anchor = {"x": alt.value(4)} if axis == "y" else {"y": alt.value(10)}  # position fixe du libellé
    text = alt.Chart(frame).mark_text(align="left", dx=6, dy=-8, color=color, fontWeight="bold").encode(
        **{axis: "v:Q", "text": "label:N"}, **anchor)
    return line + text


def timeline(df: pd.DataFrame, tz: str):
    if df.empty:
        return None
    t = to_local(df["event_timestamp"], tz)
    freq = _bucket(t.max() - t.min() if len(t) > 1 else pd.Timedelta(minutes=1))
    grouped = df.assign(t=t.dt.floor(freq)).groupby(["t", "risk_level"]).size().rename("n").reset_index()
    return alt.Chart(grouped).mark_bar().encode(
        x=alt.X("t:T", axis=_time_axis(f"Heure ({tz})", t.max() - t.min())), y=alt.Y("n:Q", title=f"Transactions / {freq}"), color=_level(),
        order=alt.Order("risk_level:N"), tooltip=[alt.Tooltip("t:T", title="Heure"), "risk_level:N", alt.Tooltip("n:Q", title="Transactions")],
    ).properties(height=290)


def donut(df: pd.DataFrame, column: str = "risk_level"):
    if df.empty:
        return None
    grouped = df.groupby(column).size().rename("n").reset_index()
    return alt.Chart(grouped).mark_arc(innerRadius=62, stroke="white", strokeWidth=1).encode(
        theta="n:Q", color=_level(field=column), tooltip=[column + ":N", "n:Q"]).properties(height=290)


def hbar(df: pd.DataFrame, label: str, value: str, title: str, color: str = "#2563EB", fmt: str = ",d", height: int | None = None):
    if df.empty:
        return None
    base = alt.Chart(df).encode(y=alt.Y(f"{label}:N", sort="-x", title=None, axis=alt.Axis(labelLimit=260)), x=alt.X(f"{value}:Q", title=title))
    chart = base.mark_bar(color=color, cornerRadiusEnd=3) + base.mark_text(align="left", dx=4).encode(text=alt.Text(f"{value}:Q", format=fmt))
    return chart.properties(height=height or max(120, 34 * len(df) + 30))


def latency_timeline(df: pd.DataFrame, tz: str, time_col: str = "alert_timestamp", id_col: str = "alert_id",
                     title: str = "Heure de l'alerte", latency_col: str = "latency_s", max_points: int = 5000):
    """Latence de chaque ligne (alerte ou transaction) dans le temps, avec l'objectif du sujet."""
    data = df.dropna(subset=[latency_col, time_col])
    if data.empty:
        return None
    if len(data) > max_points:
        data = data.sample(max_points, random_state=1)
    shown = pd.DataFrame({"t": to_local(data[time_col], tz), "latence": data[latency_col], "risk_level": data["risk_level"],
                          "id": data[id_col], "regles": data["rules_text"]})
    points = alt.Chart(shown).mark_circle(size=60, opacity=0.7).encode(
        x=alt.X("t:T", axis=_time_axis(f"{title} ({tz})", shown["t"].max() - shown["t"].min())),
        y=alt.Y("latence:Q", title="Latence (s)", scale=alt.Scale(zero=True)), color=_level(),
        tooltip=["id:N", alt.Tooltip("latence:Q", format=".1f", title="Latence (s)"), "risk_level:N", "regles:N"])
    return (points + _rule(config.LATENCY_TARGET_S, "Objectif du sujet : < 1 s")).properties(height=300)


def latency_hist(df: pd.DataFrame, latency_col: str = "latency_s", y_title: str = "Alertes"):
    data = df.dropna(subset=[latency_col])
    if data.empty:
        return None
    return alt.Chart(data[[latency_col]]).mark_bar(color="#2563EB", opacity=0.85).encode(
        x=alt.X(f"{latency_col}:Q", bin=alt.Bin(maxbins=30), title="Latence (s)"), y=alt.Y("count():Q", title=y_title),
        tooltip=[alt.Tooltip("count():Q", title=y_title)]).properties(height=300)


def amount_risk_scatter(df: pd.DataFrame, max_points: int = 4000):
    data = df.dropna(subset=["montant", "risk_score"])
    if data.empty:
        return None
    data = data.sample(min(len(data), max_points), random_state=1)[["transaction_id", "user_id", "montant", "risk_score", "risk_level", "rules_text", "lieu"]]
    points = alt.Chart(data).mark_circle(size=55, opacity=0.65).encode(
        x=alt.X("montant:Q", scale=alt.Scale(type="log"), title="Montant (MAD, échelle log)"),
        y=alt.Y("risk_score:Q", title="Score de risque", scale=alt.Scale(domain=[0, 1])), color=_level(),
        tooltip=["transaction_id:N", "user_id:N", alt.Tooltip("montant:Q", format=",.0f"), alt.Tooltip("risk_score:Q", format=".2f"), "rules_text:N", "lieu:N"])
    return (points + _rule(config.AMOUNT_THRESHOLD, f"{config.AMOUNT_THRESHOLD:,.0f} DH".replace(",", " "), axis="x")).properties(height=340).interactive()


def hist(df: pd.DataFrame, column: str, title: str, color: str = "#2563EB", maxbins: int = 30, threshold: float | None = None, label: str = ""):
    data = df.dropna(subset=[column])
    if data.empty:
        return None
    chart = alt.Chart(data[[column]]).mark_bar(color=color, opacity=0.85).encode(
        x=alt.X(f"{column}:Q", bin=alt.Bin(maxbins=maxbins), title=title), y=alt.Y("count():Q", title="Transactions"))
    if threshold is not None:
        chart = chart + _rule(threshold, label, axis="x")
    return chart.properties(height=260)


def confusion(tn: int, fp: int, fn: int, tp: int):
    frame = pd.DataFrame({"réel": ["Normal", "Normal", "Fraude", "Fraude"], "prédit": ["Normal", "Fraude", "Normal", "Fraude"], "n": [tn, fp, fn, tp]})
    base = alt.Chart(frame).encode(x=alt.X("prédit:N", title="Prédit", sort=["Normal", "Fraude"], axis=alt.Axis(labelAngle=0)), y=alt.Y("réel:N", title="Réel", sort=["Normal", "Fraude"], axis=alt.Axis(labelAngle=-90, labelPadding=6)))
    return (base.mark_rect(cornerRadius=4).encode(color=alt.Color("n:Q", scale=alt.Scale(scheme="blues"), legend=None))
            + base.mark_text(fontSize=22, fontWeight="bold").encode(text="n:Q", color=alt.condition("datum.n > 400", alt.value("white"), alt.value("#1f2937")))
            ).properties(height=250, width=300)


APPROACHES = ["Règles seules", "Modèle seul", "Règles + modèle"]
APPROACH_COLORS = ["#94A3B8", "#7C3AED", "#2563EB"]


def grouped_bars(frame: pd.DataFrame, category: str, series: str, value: str, y_title: str, height: int = 300, order: list[str] | None = None):
    return alt.Chart(frame).mark_bar(cornerRadiusEnd=3).encode(
        x=alt.X(f"{category}:N", title=None, sort=order, axis=alt.Axis(labelAngle=-25, labelOverlap=False, labelLimit=150)), xOffset=alt.XOffset(f"{series}:N", sort=APPROACHES),
        y=alt.Y(f"{value}:Q", title=y_title, scale=alt.Scale(domain=[0, 1.05])),
        color=alt.Color(f"{series}:N", scale=alt.Scale(domain=APPROACHES, range=APPROACH_COLORS), legend=alt.Legend(orient="bottom", title=None)),
        tooltip=[f"{category}:N", f"{series}:N", alt.Tooltip(f"{value}:Q", format=".3f")]).properties(height=height)
