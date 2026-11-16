"""Appels Streamlit compatibles avec les anciennes et nouvelles versions (width / use_container_width)."""

from __future__ import annotations

import streamlit as st


def chart(figure, **kwargs) -> None:
    if figure is None:
        st.caption("Pas de données à afficher pour cette sélection.")
        return
    try:
        st.altair_chart(figure, width="stretch", **kwargs)
    except TypeError:  # Streamlit < 1.50
        st.altair_chart(figure, use_container_width=True, **kwargs)


def table(frame, **kwargs) -> None:
    try:
        st.dataframe(frame, width="stretch", hide_index=True, **kwargs)
    except TypeError:
        st.dataframe(frame, use_container_width=True, hide_index=True, **kwargs)
