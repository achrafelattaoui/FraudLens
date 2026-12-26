"""Page Transactions partagée entre Analyste et Administrateur."""

from __future__ import annotations

import os
from typing import Any, Callable, Dict, Optional

import pandas as pd
import streamlit as st

from src.ui.charts import (
    render_fraud_rate_by_type_chart,
    render_precision_recall_chart,
    render_shap_importance_chart,
)
from src.ui.client import BANC_ESSAI_SCENARIOS, ensure_admin_role, ensure_analyst_role
from src.ui.metrics import format_int, format_um, fraud_rate_pct
from src.ui.pages.common import render_section_selector
from src.ui.theme import empty_state, render_key_value_cards, risk_badge

TRANSACTION_SECTIONS = [
    "Explorer",
    "Tendances",
    "Tester",
    "Comprendre le modèle",
]


def _load_bi_payload(role: str, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> Dict[str, Any]:
    if role == "analyst":
        payload = call_api_fn("GET", "/analyst/analytics") or {}
        return payload.get("bi") or {}
    return call_api_fn("GET", "/admin/bi/overview") or {}


def _render_explorer_section(role: str, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    bi = _load_bi_payload(role, call_api_fn)
    tx_rows = bi.get("fact_sample_preview") or []
    df_tx = pd.DataFrame(tx_rows)
    if df_tx.empty:
        empty_state("Aucune transaction disponible", "L'échantillon analytique est vide.")
        return

    f1, f2, f3, f4 = st.columns(4)
    types = sorted(df_tx["type"].dropna().unique().tolist()) if "type" in df_tx.columns else []
    sel_types = f1.multiselect("Type d'opération", options=types, default=types, key=f"{role}_tx_types")
    decs = sorted(df_tx["decision"].dropna().unique().tolist()) if "decision" in df_tx.columns else []
    sel_decs = f2.multiselect("Décision", options=decs, default=decs, key=f"{role}_tx_decs") if decs else []
    min_amt = f3.number_input("Montant min. (u.m.)", min_value=0.0, value=0.0, key=f"{role}_tx_min_amt")
    search_q = f4.text_input("Rechercher (ID tx ou pseudonyme)", key=f"{role}_tx_search").strip().lower()

    df_f = df_tx.copy()
    if "step" in df_f.columns and len(df_f) > 1:
        s_min, s_max = int(df_f["step"].min()), int(df_f["step"].max())
        if s_max > s_min:
            step_range = st.slider("Période (step)", min_value=s_min, max_value=s_max, value=(s_min, s_max), key=f"{role}_tx_step")
            df_f = df_f[(df_f["step"].astype(int) >= step_range[0]) & (df_f["step"].astype(int) <= step_range[1])]

    if sel_types and "type" in df_f.columns:
        df_f = df_f[df_f["type"].isin(sel_types)]
    if sel_decs and "decision" in df_f.columns:
        df_f = df_f[df_f["decision"].isin(sel_decs)]
    if "amount" in df_f.columns:
        df_f = df_f[df_f["amount"].astype(float) >= float(min_amt)]
    if search_q:
        mask = pd.Series(False, index=df_f.index)
        for col in ("transaction_id", "customer_pseudo_id"):
            if col in df_f.columns:
                mask = mask | df_f[col].astype(str).str.lower().str.contains(search_q, na=False)
        df_f = df_f[mask]

    if df_f.empty:
        empty_state("Aucun résultat", "Aucune transaction ne correspond à ces filtres.")
        return

    page_size = 20
    total_rows = len(df_f)
    total_pages = max(1, (total_rows + page_size - 1) // page_size)
    page_num = st.number_input("Page", min_value=1, max_value=total_pages, value=1, key=f"{role}_tx_page")
    start_i = (int(page_num) - 1) * page_size
    df_page = df_f.iloc[start_i : start_i + page_size]

    col_cfg = {}
    if "score" in df_page.columns:
        col_cfg["score"] = st.column_config.ProgressColumn("Score risque", min_value=0.0, max_value=1.0, format="%.4f")
    st.caption(f"{format_int(total_rows)} transaction(s) filtrée(s) · Page {page_num}/{total_pages}")
    st.dataframe(df_page, use_container_width=True, hide_index=True, column_config=col_cfg)

    if "transaction_id" in df_page.columns:
        tids = df_page["transaction_id"].tolist()
        sel_tid = st.selectbox("Inspecter une transaction", tids, key=f"{role}_tx_sel_id")
        row = df_page[df_page["transaction_id"] == sel_tid].iloc[0].to_dict()
        with st.container(border=True):
            st.markdown(f"**Transaction `{sel_tid}`**")
            if row.get("decision"):
                risk_badge(str(row["decision"]))
            st.caption(
                f"Type : {row.get('type', '—')} · Montant : {format_um(row.get('amount', 0))} · "
                f"Score : {float(row.get('score', 0.0)):.4f} · Pseudonyme : `{row.get('customer_pseudo_id', '—')}`"
            )
            alerts_res = call_api_fn("GET", "/alerts", params={"limit": 100})
            linked = next(
                (a for a in ((alerts_res or {}).get("alerts") or []) if str(a.get("transaction_id")) == str(sel_tid)),
                None,
            )
            if linked:
                st.info(f"Alerte liée : #{linked['alert_id']} (statut : {linked['status']}) — consultable dans Fraudes.")
                if linked.get("explanation_text"):
                    st.caption(linked["explanation_text"])


def _render_trends_section(role: str, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    bi = _load_bi_payload(role, call_api_fn)
    gt = bi.get("global_totals") or {}
    nb_tx = int(gt.get("nb_transactions", 0) or 0)
    nb_frauds = int(gt.get("nb_frauds", 0) or 0)
    total_amount = float(gt.get("total_amount", 0.0) or 0.0)

    k1, k2, k3, k4 = st.columns([1, 0.8, 1, 1.8])
    k1.metric("Transactions", format_int(nb_tx))
    k2.metric("Fraudes", format_int(nb_frauds))
    k3.metric("Taux de fraude", f"{fraud_rate_pct(nb_frauds, nb_tx):.4f} %")
    k4.metric("Montant total", format_um(total_amount))

    f_type = pd.DataFrame(bi.get("fraud_by_type") or [])
    perf = pd.DataFrame(bi.get("model_performance") or [])

    with st.container(border=True):
        st.subheader("Taux de fraude par type d'opération")
        st.caption("Comparaison de la proportion de transactions frauduleuses selon le type d'opération.")
        render_fraud_rate_by_type_chart(f_type)

    with st.container(border=True):
        st.subheader("Évolution Précision / Rappel par jour")
        st.caption("Suivi journalier de la précision et du rappel du modèle sur les données simulées.")
        render_precision_recall_chart(perf)

    if not f_type.empty:
        st.download_button(
            "Exporter CSV pour Power BI",
            data=f_type.to_csv(index=False).encode("utf-8"),
            file_name="fraudlens_powerbi_export.csv",
            mime="text/csv",
            key=f"{role}_dl_pbi_csv",
        )
    pbi_url = os.getenv("POWERBI_EMBED_URL", "").strip()
    if pbi_url:
        st.link_button("Ouvrir le rapport Power BI", pbi_url)


_FEATURE_LABELS_FR: Dict[str, str] = {
    "amount": "Montant de la transaction",
    "oldbalanceOrg": "Ancien solde émetteur",
    "newbalanceOrig": "Nouveau solde émetteur",
    "oldbalanceDest": "Ancien solde destinataire",
    "newbalanceDest": "Nouveau solde destinataire",
    "orig_balance_error": "Écart de solde émetteur",
    "dest_balance_error": "Écart de solde destinataire",
    "orig_emptied": "Compte émetteur vidé",
    "dest_unchanged": "Solde destinataire inchangé",
    "amount_over_oldbalanceOrg": "Ratio montant / solde émetteur",
    "is_transfer_or_cashout": "Type à risque (TRANSFER / CASH_OUT)",
    "hour_of_day": "Heure simulée (0–23h)",
    "type_code": "Code type d'opération",
}


def _format_feature_value(feat_name: str, val: Any) -> str:
    if feat_name in {"orig_emptied", "dest_unchanged", "is_transfer_or_cashout"}:
        try:
            return "Oui" if float(val) >= 0.5 else "Non"
        except (TypeError, ValueError):
            return str(val)
    if feat_name in {"amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest", "orig_balance_error", "dest_balance_error"}:
        try:
            return format_um(float(val), decimals=2)
        except (TypeError, ValueError):
            return str(val)
    try:
        num = float(val)
        return f"{num:.2f}" if abs(num - round(num)) > 1e-6 else str(int(round(num)))
    except (TypeError, ValueError):
        return str(val)


def _render_tester_section(role: str, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    if role != "analyst":
        st.info("Le banc d'essai interactif est réservé aux analystes (`POST /analyst/models/try`).")
        return
    st.caption("Testez le scoring XGBoost et l'explicabilité TreeSHAP sur 6 scénarios sans écrire en base.")
    scenario_name = st.selectbox("Scénario prédéfini (modifiable)", list(BANC_ESSAI_SCENARIOS.keys()))
    sc = BANC_ESSAI_SCENARIOS[scenario_name]

    with st.form("model_try_form"):
        f1, f2, f3 = st.columns(3)
        step = f1.number_input("Step (heure simulée)", min_value=0, value=int(sc["step"]))
        tx_type = f2.selectbox(
            "Type d'opération",
            ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"],
            index=["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"].index(sc["type"]),
        )
        amount = f3.number_input("Montant (unités monétaires)", min_value=0.0, value=float(sc["amount"]))

        b1, b2, b3, b4 = st.columns(4)
        old_org = b1.number_input("Ancien solde émetteur", min_value=0.0, value=float(sc["oldbalanceOrg"]))
        new_org = b2.number_input("Nouveau solde émetteur", min_value=0.0, value=float(sc["newbalanceOrig"]))
        old_dest = b3.number_input("Ancien solde destinataire", min_value=0.0, value=float(sc["oldbalanceDest"]))
        new_dest = b4.number_input("Nouveau solde destinataire", min_value=0.0, value=float(sc["newbalanceDest"]))
        run_try = st.form_submit_button("Évaluer la transaction", type="primary")

    if run_try:
        res = call_api_fn(
            "POST",
            "/analyst/models/try",
            json_body={
                "step": int(step),
                "type": tx_type,
                "amount": float(amount),
                "oldbalanceOrg": float(old_org),
                "newbalanceOrig": float(new_org),
                "oldbalanceDest": float(old_dest),
                "newbalanceDest": float(new_dest),
            },
        )
        if res:
            score = float(res.get("score") or 0.0)
            decision = str(res.get("decision") or "laisser passer")
            dec_low = decision.lower()

            with st.container(border=True):
                st.subheader("Résultat de la simulation")
                if "bloquer" in dec_low:
                    st.error("🚨 Risque élevé — Transaction recommandée pour blocage (simulé).")
                elif "vérifier" in dec_low or "verifier" in dec_low:
                    st.warning("⚠️ Risque modéré — Transaction à vérifier par un analyste.")
                else:
                    st.success("✅ Risque faible — Transaction jugée normale (laisser passer).")

                st.progress(
                    min(max(score, 0.0), 1.0),
                    text=f"Probabilité de fraude estimée : {score * 100:.2f} % (score brut : {score:.6f})",
                )

                c1, c2, c3 = st.columns(3)
                c1.metric("Probabilité de fraude", f"{score * 100:.2f} %", delta=f"score {score:.6f}", delta_color="off")
                with c2:
                    st.caption("Décision recommandée")
                    risk_badge(decision)
                c3.metric("Modèle utilisé", f"{res['model_alias']} v{res['model_version']}", delta="simulation sans écriture", delta_color="off")

                if res.get("explanation_text"):
                    st.info(res["explanation_text"])

                top_feats = (res.get("explanation") or {}).get("top_features") or []
                if top_feats:
                    st.markdown("**Principaux facteurs ayant influencé la décision**")
                    rows = []
                    for item in top_feats:
                        fname = str(item.get("feature") or "")
                        shap_val = float(item.get("shap_value") or 0.0)
                        impact_txt = (
                            f"🔴 Augmente le risque (+{shap_val:.2f})"
                            if shap_val > 0
                            else f"🟢 Réduit le risque ({shap_val:.2f})"
                        )
                        rows.append(
                            {
                                "Critère analysé": _FEATURE_LABELS_FR.get(fname, fname),
                                "Valeur observée": _format_feature_value(fname, item.get("value")),
                                "Effet sur le score": impact_txt,
                            }
                        )
                    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
                    st.caption("Ces valeurs représentent les contributions locales du modèle XGBoost, pas une preuve de fraude.")


def _render_model_section(role: str, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    info_path = "/analyst/models/info" if role == "analyst" else "/model/info"
    bench_path = "/analyst/models/benchmark" if role == "analyst" else "/admin/models/benchmark"

    info = call_api_fn("GET", info_path)
    bench = call_api_fn("GET", bench_path)

    if info:
        m = info.get("metrics") or {}
        st.subheader("Fiche modèle en production (lecture seule)")
        render_key_value_cards([
            (
                "Modèle unique",
                f"{info.get('algo', 'xgboost')} (@{info.get('model_alias', 'production')} v{info.get('model_version', '—')})",
                f"{info.get('features_count', 13)} variables",
            ),
            (
                "PR-AUC Validation / Test",
                f"{float(m.get('val_pr_auc') or 0.0):.4f} / {float(m.get('test_pr_auc') or 0.0):.4f}",
                "PaySim simulé · 117 fraudes test",
            ),
            (
                "Seuils actifs",
                f"{float(info.get('low_threshold') or 0.0):.6f} / {float(info.get('high_threshold') or 0.0):.6f}",
                f"v{info.get('settings_version', '—')}",
            ),
        ])
        st.caption(
            "Limites : données issues du simulateur PaySim, étiquettes simulées et prévalence test faible (117 fraudes)."
        )

    shap_rows = (bench or {}).get("shap_importance_xgb") or []
    if shap_rows:
        with st.container(border=True):
            st.subheader("Importance globale des variables (TreeSHAP)")
            render_shap_importance_chart(shap_rows)

    with st.container(border=True):
        st.markdown("**Exemple d'explication produite pour une alerte**")
        st.info(
            "Facteurs de risque : transfert de 150 000 unités monétaires vidant le solde émetteur "
            "(contributions du modèle, pas une preuve de fraude)."
        )


def render_transactions_page(
    *,
    role: str,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
) -> None:
    ok, msg = ensure_admin_role(st.session_state.get("auth_user")) if role == "admin" else ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Transactions")
    section = render_section_selector(TRANSACTION_SECTIONS, session_key=f"{role}_transactions_section")
    if section == "Explorer":
        _render_explorer_section(role, call_api_fn)
    elif section == "Tendances":
        _render_trends_section(role, call_api_fn)
    elif section == "Tester":
        _render_tester_section(role, call_api_fn)
    else:
        _render_model_section(role, call_api_fn)


def render_explore_transactions_page(
    *,
    role: str,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
) -> None:
    """Page Explorer les transactions (partagée Analyste et Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user")) if role == "admin" else ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Explorer les transactions")
    st.caption("Recherchez et filtrez l'échantillon de transactions scorées avec détail et explication.")
    _render_explorer_section(role, call_api_fn)


def render_fraud_trends_page(
    *,
    role: str,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
) -> None:
    """Page Tendances de fraude (analyse détaillée partagée Analyste et Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user")) if role == "admin" else ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Tendances de fraude")
    st.caption("Analyse détaillée des taux de fraude par type d'opération et par heure.")
    _render_trends_section(role, call_api_fn)


def render_understand_model_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Comprendre le modèle (Analyste)."""
    ok, msg = ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Comprendre le modèle")
    st.caption("Fiche en lecture seule du modèle actif, de ses variables et de ses limites.")
    _render_model_section("analyst", call_api_fn)


def render_test_bench_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Banc d'essai (Analyste) — simulation sans aucune écriture en base."""
    ok, msg = ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Banc d'essai")
    st.caption("Testez le modèle sur des scénarios modifiables sans écriture en base ni dans Delta Lake.")
    _render_tester_section("analyst", call_api_fn)


def render_admin_data_management_page(
    *,
    call_api_fn: Optional[Callable[..., Optional[Dict[str, Any]]]] = None,
) -> None:
    """Page Gestion des données (Administrateur) — état réel des sources, couches Delta et batch."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Gestion des données")
    st.caption("État des sources de données, couches Delta Lake, tables PostgreSQL et imports batch.")

    if call_api_fn is None:
        empty_state(
            "Sources configurées",
            "PaySim (flux production Kafka / Delta Lake) et CardHistory-Fraud (benchmark technique isolé).",
        )
        return

    with st.spinner("Chargement de l'inventaire des données…"):
        bi = call_api_fn("GET", "/admin/bi/overview") or {}
        cat = call_api_fn("GET", "/admin/catalog") or {}
        sys_st = call_api_fn("GET", "/admin/system-status") or {}

    gt = bi.get("global_totals") or {}
    ss = bi.get("sample_stats") or {}
    k1, k2, k3 = st.columns([1, 1, 1.5])
    k1.metric("Transactions PaySim (Gold)", format_int(gt.get("nb_transactions", 0)))
    k2.metric("Échantillon Mart (PG)", format_int(ss.get("fact_sample_count", 0)))
    k3.metric("Clients pseudonymisés", format_int(ss.get("dim_customer_count", 0)))

    with st.container(border=True):
        st.subheader("Sources de données actives")
        sources_df = pd.DataFrame(
            [
                {
                    "Source": "PaySim (production)",
                    "Topic Kafka": "transactions_live",
                    "Destination Delta": "lakehouse/gold/scores",
                    "Rôle": "Détection temps réel XGBoost v3 + alertes PostgreSQL",
                },
                {
                    "Source": "CardHistory-Fraud (benchmark)",
                    "Topic Kafka": "transactions_bench_cardhistory",
                    "Destination Delta": "lakehouse/benchmarks/cardhistory_scores",
                    "Rôle": "Tests de charge techniques isolés (--benchmark-mode)",
                },
            ]
        )
        st.dataframe(sources_df, use_container_width=True, hide_index=True)

    datasets = cat.get("datasets") or []
    if datasets:
        st.subheader("Jeux de données (Delta Lake & PostgreSQL)")
        st.dataframe(pd.DataFrame(datasets), use_container_width=True, hide_index=True)

    runs = sys_st.get("latest_batch_runs") or []
    if runs:
        st.subheader("Dernières exécutions batch / DAG")
        st.dataframe(pd.DataFrame(runs), use_container_width=True, hide_index=True)
