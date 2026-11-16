"""Style (CSS léger, compatible thème clair et sombre) et petits composants HTML."""

from __future__ import annotations

import html

import streamlit as st

CSS = """
<style>
.block-container {padding-top: 3.6rem; padding-bottom: 2rem; max-width: 1500px;}
.fd-title {font-size: 1.75rem; font-weight: 700; letter-spacing: -0.02em; margin: 0;}
.fd-sub {opacity: .65; font-size: .92rem; margin: .15rem 0 .6rem 0;}
.fd-badge {display:inline-block; padding: .22rem .7rem; border-radius: 999px; font-size: .8rem; font-weight: 600; vertical-align: middle;}
.fd-live {background: rgba(46,158,107,.16); color: #2E9E6B; border: 1px solid rgba(46,158,107,.45);}
.fd-idle {background: rgba(227,160,8,.16); color: #C98A00; border: 1px solid rgba(227,160,8,.45);}
.fd-empty {background: rgba(128,128,128,.16); color: inherit; border: 1px solid rgba(128,128,128,.4);}
.fd-demo {background: rgba(37,99,235,.14); color: #3B82F6; border: 1px solid rgba(37,99,235,.45);}
.fd-card {border: 1px solid rgba(128,128,128,.28); border-radius: 12px; padding: .75rem .9rem; background: rgba(128,128,128,.07); min-height: 108px; box-sizing: border-box;}
.fd-card .l {font-size: .68rem; text-transform: uppercase; letter-spacing: .05em; opacity: .65; font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;}
.fd-card .v {font-size: 1.55rem; font-weight: 700; line-height: 1.25; margin-top: .15rem; white-space: nowrap;}
.fd-card .s {font-size: .75rem; opacity: .65; margin-top: .1rem; line-height: 1.25;}
.fd-card.ok {border-left: 4px solid #2E9E6B;} .fd-card.warn {border-left: 4px solid #E3A008;}
.fd-card.bad {border-left: 4px solid #C81E3C;} .fd-card.info {border-left: 4px solid #2563EB;}
.fd-note {border-left: 3px solid #2563EB; background: rgba(37,99,235,.08); padding: .6rem .9rem; border-radius: 6px; font-size: .88rem; margin: .4rem 0 .8rem 0;}
.fd-note.warn {border-left-color: #E3A008; background: rgba(227,160,8,.10);}
div[data-testid="stTabs"] button {font-weight: 600;}
</style>
"""


def inject_css() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def card(label: str, value: str, sub: str = "", tone: str = "") -> str:
    sub_html = f'<div class="s">{html.escape(sub)}</div>' if sub else ""
    return f'<div class="fd-card {tone}"><div class="l">{html.escape(label)}</div><div class="v">{html.escape(value)}</div>{sub_html}</div>'


def cards(items: list[tuple]) -> None:
    """items : (label, valeur, sous-titre, tonalité) ; affichés sur une ligne de colonnes égales."""
    for column, item in zip(st.columns(len(items)), items):
        column.markdown(card(*item), unsafe_allow_html=True)


def note(text: str, warn: bool = False) -> None:
    st.markdown(f'<div class="fd-note {"warn" if warn else ""}">{text}</div>', unsafe_allow_html=True)


def status_badge(state: str, detail: str) -> str:
    label = {"live": "● Pipeline actif", "idle": "● Pipeline à l'arrêt", "empty": "● En attente de données", "demo": "● Mode démonstration"}[state]
    css = {"live": "fd-live", "idle": "fd-idle", "empty": "fd-empty", "demo": "fd-demo"}[state]
    return f'<span class="fd-badge {css}">{label}</span> <span style="opacity:.65;font-size:.85rem;margin-left:.4rem">{html.escape(detail)}</span>'
