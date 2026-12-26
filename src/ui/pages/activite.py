"""Page Mon activité (Analyste)."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import altair as alt
import pandas as pd
import streamlit as st

from src.ui.client import ensure_analyst_role
from src.ui.metrics import confirmation_rate_pct, format_int, format_um, handling_minutes_from_stats
from src.ui.theme import COLORS, empty_state


def _format_decision_timestamp(raw_ts: Any) -> str:
    txt = str(raw_ts or "").strip()
    if not txt:
        return "—"
    return txt.replace("T", " ")[:16]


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

    user_login = str((st.session_state.get("auth_user") or {}).get("login") or "").strip()
    raw_events = (hist_data or {}).get("events") or (hist_data or {}).get("history") or []

    # Ne conserve que les décisions clôturées (confirmée / rejetée) de l'analyste connecté.
    decisions = [
        ev
        for ev in raw_events
        if str(ev.get("new_status") or "") in ("confirmée", "rejetée")
        and (not user_login or not ev.get("analyst") or str(ev.get("analyst")) == user_login)
    ]
    decisions.sort(
        key=lambda ev: str(ev.get("verdict_at") or ev.get("created_at") or ""),
        reverse=True,
    )

    conf = int(stats.get("confirmees") or 0)
    rej = int(stats.get("rejetees") or 0)
    treated = conf + rej
    conf_rate = confirmation_rate_pct(conf, rej)
    avg_min = handling_minutes_from_stats(stats, decisions)

    c1, c2, c3 = st.columns(3)
    c1.metric("Alertes traitées", format_int(treated))
    c2.metric("Taux de confirmation", f"{conf_rate:.1f} %")
    c3.metric("Délai moyen", f"{avg_min:.1f} min")

    if not decisions:
        if treated == 0:
            empty_state("Vous n'avez pas encore clôturé d'alerte.", "Aucune décision récente à afficher.")
        else:
            empty_state("Aucune décision récente à afficher.", "Vos alertes clôturées apparaîtront ici.")
        return

    df_dec = pd.DataFrame(decisions).copy()
    ts_col = "verdict_at" if "verdict_at" in df_dec.columns and df_dec["verdict_at"].notna().any() else (
        "created_at" if "created_at" in df_dec.columns else None
    )
    if ts_col:
        df_dec["jour"] = df_dec[ts_col].astype(str).str.slice(0, 10)
        by_day = df_dec.groupby("jour", as_index=False).size().rename(columns={"size": "nb"})
        with st.container(border=True):
            st.subheader("Mes décisions par jour")
            chart = (
                alt.Chart(by_day)
                .mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5, color=COLORS["accent"], size=38)
                .encode(
                    x=alt.X("jour:N", title="Date", axis=alt.Axis(labelAngle=0)),
                    y=alt.Y("nb:Q", title="Décisions"),
                    tooltip=[alt.Tooltip("jour:N", title="Date"), alt.Tooltip("nb:Q", title="Décisions")],
                )
                .properties(height=340)
                .configure_axis(labelFontSize=13, titleFontSize=13, titleFontWeight="bold")
            )
            st.altair_chart(chart, use_container_width=True)

    st.subheader("Mes dernières décisions")
    display_rows = []
    for ev in decisions[:20]:
        ts_val = ev.get("verdict_at") or ev.get("created_at")
        verdict = "Confirmée" if str(ev.get("new_status") or "") == "confirmée" else "Rejetée"
        amt = ev.get("amount")
        amt_txt = format_um(float(amt), decimals=2) if amt is not None else "—"
        risk_txt = str(ev.get("risk_decision") or ev.get("decision") or "—")
        hm = ev.get("handling_minutes")
        delay_txt = f"{float(hm):.1f} min" if hm is not None else "—"
        display_rows.append(
            {
                "Date et heure": _format_decision_timestamp(ts_val),
                "Alerte": f"#{ev.get('alert_id', '—')}",
                "Verdict": verdict,
                "Montant": amt_txt,
                "Niveau de risque": risk_txt,
                "Délai": delay_txt,
            }
        )
    st.dataframe(pd.DataFrame(display_rows), use_container_width=True, hide_index=True)
