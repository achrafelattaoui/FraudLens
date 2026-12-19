"""Page Mon activité (Analyste)."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import altair as alt
import pandas as pd
import streamlit as st

from src.ui.client import ensure_analyst_role
from src.ui.metrics import avg_handling_minutes, confirmation_rate_pct, format_int
from src.ui.theme import COLORS, empty_state


def render_analyst_activity_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    ok, msg = ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Mon activité")
    st.caption("Suivi de vos indicateurs personnels et de vos décisions récentes.")

    stats = call_api_fn("GET", "/stats/me")
    hist_data = call_api_fn("GET", "/history/me")
    if not stats:
        return

    history = (hist_data or {}).get("history") or []
    conf = int(stats.get("confirmees") or 0)
    rej = int(stats.get("rejetees") or 0)
    treated = conf + rej
    conf_rate = confirmation_rate_pct(conf, rej)
    avg_min = avg_handling_minutes(history)

    c1, c2, c3 = st.columns(3)
    c1.metric("Alertes traitées", format_int(treated))
    c2.metric("Taux de confirmation", f"{conf_rate:.1f} %")
    c3.metric("Délai moyen", f"{avg_min:.1f} min")

    if not history:
        empty_state("Aucune décision récente", "Vos décisions apparaîtront ici dès le traitement d'alertes.")
        return

    df_h = pd.DataFrame(history).copy()
    ts_col = "created_at" if "created_at" in df_h.columns else ("verdict_at" if "verdict_at" in df_h.columns else None)
    if ts_col:
        df_h["jour"] = df_h[ts_col].astype(str).str.slice(0, 10)
        by_day = df_h.groupby("jour", as_index=False).size().rename(columns={"size": "nb"})
        with st.container(border=True):
            st.subheader("Mes décisions par jour")
            chart = (
                alt.Chart(by_day)
                .mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5, color=COLORS["accent"], size=32)
                .encode(
                    x=alt.X("jour:N", title="Date", axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("nb:Q", title="Décisions"),
                    tooltip=[alt.Tooltip("jour:N", title="Date"), alt.Tooltip("nb:Q", title="Décisions")],
                )
                .properties(height=240)
            )
            st.altair_chart(chart, use_container_width=True)

    st.subheader("Mes dernières décisions")
    st.dataframe(df_h.head(15), use_container_width=True, hide_index=True)
