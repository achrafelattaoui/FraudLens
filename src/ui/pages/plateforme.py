"""Page Plateforme (Administrateur) — une seule section calculée à la fois."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import pandas as pd
import streamlit as st

from src.ui.charts import render_precision_recall_chart
from src.ui.client import ensure_admin_role
from src.ui.pages.common import render_section_selector
from src.ui.theme import empty_state, render_key_value_cards, render_service_cards

PLATFORM_SECTIONS = [
    "État du système",
    "Modèle et dérive",
    "Sécurité et journaux",
    "Catalogue des données",
    "Gouvernance RGPD",
]


def _render_system_section(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    data = call_api_fn("GET", "/admin/system-status")
    if not data:
        return
    st.subheader("Micro-services")
    render_service_cards(data.get("services") or [])

    fp = data.get("fast_path_metric") or {}
    disk = data.get("disk") or {}
    render_key_value_cards([
        ("Voie rapide (débit)", f"{float(fp.get('throughput_tps') or 0.0):.2f} tx/s", f"Retard Kafka : {fp.get('kafka_lag', 0)}"),
        ("Disque libre", f"{float(disk.get('free_gb') or 0.0):.2f} Go", f"Total : {float(disk.get('total_gb') or 0.0):.1f} Go"),
    ])

    links = data.get("links") or {}
    l1, l2 = st.columns(2)
    if links.get("grafana_url"):
        l1.link_button("Ouvrir Grafana", links["grafana_url"], use_container_width=True)
    if links.get("airflow_url"):
        l2.link_button("Ouvrir Airflow", links["airflow_url"], use_container_width=True)

    runs = data.get("latest_batch_runs") or []
    if runs:
        st.subheader("Dernières exécutions batch / DAG")
        st.dataframe(pd.DataFrame(runs), use_container_width=True, hide_index=True)


def _render_model_drift_section(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    info = call_api_fn("GET", "/model/info")
    drift_data = call_api_fn("GET", "/admin/drift")
    perf_data = call_api_fn("GET", "/admin/performance")

    if info:
        m = info.get("metrics") or {}
        st.subheader("Modèle en production (lecture seule)")
        render_key_value_cards([
            ("Algorithme", f"{info.get('algo', 'xgboost')} (@{info.get('model_alias', 'production')} v{info.get('model_version', '—')})", f"{info.get('features_count', 13)} variables"),
            ("PR-AUC Val / Test", f"{float(m.get('val_pr_auc') or 0.0):.4f} / {float(m.get('test_pr_auc') or 0.0):.4f}", "Modèle unique verrouillé"),
            ("Seuils actifs", f"{float(info.get('low_threshold') or 0.0):.6f} / {float(info.get('high_threshold') or 0.0):.6f}", f"v{info.get('settings_version', '—')}"),
        ])

    reports = (drift_data or {}).get("reports") or []
    st.subheader("Rapports de dérive (Evidently)")
    if reports:
        st.dataframe(pd.DataFrame(reports), use_container_width=True, hide_index=True)
    else:
        empty_state("Aucun rapport de dérive", "Exécutez le rapport de dérive Evidently.")

    perf_rows = (perf_data or {}).get("performance") or []
    if perf_rows:
        with st.container(border=True):
            st.subheader("Évolution Précision / Rappel (étiquettes simulées)")
            render_precision_recall_chart(pd.DataFrame(perf_rows))


def _render_security_section(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
) -> None:
    sec_users = call_auth_fn("GET", "/admin/security/users")
    sec = call_api_fn("GET", "/admin/security/overview")
    audit = call_api_fn("GET", "/audit/alert-events", params={"limit": 100})

    accounts = (sec_users or {}).get("accounts") or []
    locked = (sec_users or {}).get("locked_accounts") or []
    failed = (sec_users or {}).get("failed_attempts_accounts") or []

    s1, s2, s3, s4 = st.columns(4)
    s1.metric("Comptes enregistrés", len(accounts))
    s2.metric("Comptes verrouillés", len(locked))
    s3.metric("Comptes avec échecs", len(failed))
    s4.metric("Jetons révoqués actifs", int((sec_users or {}).get("active_revocations", 0)))

    logs = (sec or {}).get("access_logs") or []
    st.subheader("Journal d'accès RGPD (`access_log`)")
    if logs:
        st.dataframe(pd.DataFrame(logs), use_container_width=True, hide_index=True)
    else:
        empty_state("Aucune entrée", "Le journal access_log est vide.")

    if locked:
        st.subheader("Comptes verrouillés")
        st.dataframe(pd.DataFrame(locked), use_container_width=True, hide_index=True)

    events = (audit or {}).get("events") or []
    if events:
        st.subheader("Journal immuable des alertes (`alert_events`)")
        st.dataframe(pd.DataFrame(events), use_container_width=True, hide_index=True)


def _render_catalog_section(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    if st.button("Actualiser le catalogue", key="btn_refresh_cat"):
        res = call_api_fn("POST", "/admin/catalog/refresh")
        if res:
            st.success(f"Catalogue actualisé ({res.get('tables_count', 0)} tables).")
            st.rerun()

    data = call_api_fn("GET", "/admin/catalog")
    if not data:
        return
    tables = data.get("tables") or []
    if tables:
        st.dataframe(pd.DataFrame(tables), use_container_width=True, hide_index=True)
    else:
        empty_state("Catalogue vide", "Cliquez sur Actualiser le catalogue.")


def _render_governance_section(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    reauth_box_fn("governance")
    data = call_api_fn("GET", "/admin/governance")
    if data:
        ev = data.get("governance_events") or []
        if ev:
            st.subheader("Journal de gouvernance RGPD")
            st.dataframe(pd.DataFrame(ev), use_container_width=True, hide_index=True)

    c1, c2 = st.columns(2)
    with c1:
        with st.container(border=True):
            st.subheader("Rétention des données")
            apply_ret = st.checkbox("Appliquer réellement (sinon DRY-RUN)", value=False, key="gov_ret_apply")
            if st.button("Exécuter la rétention", key="btn_run_ret", type="primary"):
                res = call_api_fn("POST", "/admin/governance/retention", json_body={"apply": apply_ret})
                if res:
                    st.json(res)
    with c2:
        with st.container(border=True):
            st.subheader("Effacement RGPD (pseudonyme)")
            with st.form("erase_rgpd_form"):
                cid = st.text_input("Identifiant client ou pseudonyme")
                reason = st.text_input("Motif (obligatoire)")
                if st.form_submit_button("Effacer", type="primary"):
                    res = call_api_fn("POST", "/admin/governance/erase", json_body={"customer_id": cid, "reason": reason})
                    if res:
                        st.json(res)


def render_admin_platform_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Plateforme")
    section = render_section_selector(PLATFORM_SECTIONS, session_key="admin_platform_section")
    if section == "État du système":
        _render_system_section(call_api_fn=call_api_fn)
    elif section == "Modèle et dérive":
        _render_model_drift_section(call_api_fn=call_api_fn)
    elif section == "Sécurité et journaux":
        _render_security_section(call_api_fn=call_api_fn, call_auth_fn=call_auth_fn)
    elif section == "Catalogue des données":
        _render_catalog_section(call_api_fn=call_api_fn)
    else:
        _render_governance_section(call_api_fn=call_api_fn, reauth_box_fn=reauth_box_fn)


def render_admin_system_status_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page État du système (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("État du système")
    st.caption("Supervision technique des micro-services, du stockage et des tâches batch.")
    _render_system_section(call_api_fn=call_api_fn)


def render_admin_model_drift_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Modèle et dérive (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Modèle et dérive")
    st.caption("Suivi en lecture seule du modèle en production et de la dérive Evidently.")
    _render_model_drift_section(call_api_fn=call_api_fn)


def render_admin_security_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
) -> None:
    """Page Sécurité et journaux (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Sécurité et journaux")
    st.caption("Surveillance des connexions, verrouillages, jetons révoqués et journal d'accès.")
    _render_security_section(call_api_fn=call_api_fn, call_auth_fn=call_auth_fn)


def render_admin_catalog_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Catalogue des données (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Catalogue des données")
    st.caption("Inventaire des tables Delta Lake et PostgreSQL avec classification RGPD.")
    _render_catalog_section(call_api_fn=call_api_fn)


def render_admin_governance_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    """Page Conformité RGPD (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Conformité RGPD")
    st.caption("Politique de rétention, effacement pseudonymisé et registre de gouvernance.")
    _render_governance_section(call_api_fn=call_api_fn, reauth_box_fn=reauth_box_fn)
