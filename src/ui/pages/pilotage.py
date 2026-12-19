"""Page Pilotage (Accueil Administrateur — synthèse épurée)."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import pandas as pd
import streamlit as st

from src.ui.charts import (
    render_alerts_by_day_chart,
    render_analyst_workload_chart,
    render_fraud_rate_by_type_chart,
)
from src.ui.client import ensure_admin_role
from src.ui.metrics import format_int, format_um


def render_admin_pilotage_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    platform_page: Optional[Any] = None,
) -> None:
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Pilotage")
    st.caption("Synthèse globale de l'activité, de la charge équipe et des alertes.")

    dash = call_api_fn("GET", "/admin/dashboard")
    notifs = call_api_fn("GET", "/admin/notifications", params={"unread_only": True})
    bi = call_api_fn("GET", "/admin/bi/overview") or {}
    if not dash:
        return

    k = dash.get("kpis") or {}
    gt = bi.get("global_totals") or {}
    unread = int((notifs or {}).get("unread_count", 0) or 0)
    exposed_um = float(gt.get("fraud_amount", 0.0) or 0.0)

    # 6 indicateurs au plus (2 rangées de 3 colonnes pour éviter toute troncature)
    r1c1, r1c2, r1c3 = st.columns(3)
    r1c1.metric("Transactions", format_int(k.get("total_transactions", 0)))
    r1c2.metric("Taux de fraude", f"{float(k.get('fraud_rate_pct', 0.0)):.4f} %")
    r1c3.metric("Montant exposé", format_um(exposed_um))

    r2c1, r2c2, r2c3 = st.columns(3)
    r2c1.metric("Alertes à prendre", format_int(k.get("alerts_to_take", 0)))
    r2c2.metric("Signalements non lus", format_int(unread))
    r2c3.metric("Délai moyen", f"{float(k.get('avg_handling_minutes', 0.0)):.1f} min")

    # 2 graphiques
    g1, g2 = st.columns(2)
    with g1:
        with st.container(border=True):
            st.subheader("Taux de fraude par type d'opération")
            render_fraud_rate_by_type_chart(pd.DataFrame(bi.get("fraud_by_type") or []))
    with g2:
        with st.container(border=True):
            st.subheader("Volume quotidien des alertes par niveau de risque")
            render_alerts_by_day_chart(dash.get("alerts_by_day_decision") or [])

    # 1 bloc équipe (charge)
    workload = dash.get("analyst_workload") or []
    with st.container(border=True):
        st.subheader("Charge de l'équipe")
        if workload:
            render_analyst_workload_chart(workload)
        else:
            st.info("Aucune activité analyste enregistrée.")

    # 2 pastilles d'état (Modèle, Système) renvoyant vers Plateforme
    m = dash.get("model") or {}
    p1, p2 = st.columns(2)
    with p1:
        if st.button(
            f"🟢 Modèle : {m.get('algo', 'xgboost')} v{m.get('model_version', '—')} → Plateforme",
            key="pill_go_model",
            use_container_width=True,
        ):
            st.session_state["admin_platform_section"] = "Modèle et dérive"
            if platform_page is not None:
                st.switch_page(platform_page)
    with p2:
        if st.button(
            "🟢 Système & services → Plateforme",
            key="pill_go_system",
            use_container_width=True,
        ):
            st.session_state["admin_platform_section"] = "État du système"
            if platform_page is not None:
                st.switch_page(platform_page)
