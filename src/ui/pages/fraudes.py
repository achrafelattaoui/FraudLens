"""Pages Fraudes (Analyste et Administrateur)."""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

import pandas as pd
import streamlit as st

from src.ui.client import ensure_admin_role, ensure_analyst_role
from src.ui.metrics import (
    format_um,
    in_progress_alerts_count,
    pending_alerts_count,
    treated_today_count,
)
from src.ui.pages.common import render_section_selector
from src.ui.theme import alert_card, empty_state, factor_bars

ANALYST_FRAUD_SECTIONS = [
    "À prendre",
    "En cours",
    "Signalées à l'administrateur",
    "Terminées",
]

ADMIN_FRAUD_SECTIONS = [
    "Signalées",
    "Toutes les alertes",
    "Seuils d'alerte",
]

_ALERTS_API_PAGE_LIMIT = 200
_ALERTS_UI_PAGE_SIZE = 20


def _fetch_all_alerts(
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    *,
    max_pages: int = 5,
) -> Optional[List[Dict[str, Any]]]:
    """Récupère les alertes par pages successives de 200 (au-delà de la limite API par requête)."""
    all_rows: List[Dict[str, Any]] = []
    for page_idx in range(max_pages):
        offset = page_idx * _ALERTS_API_PAGE_LIMIT
        params: Dict[str, Any] = {"limit": _ALERTS_API_PAGE_LIMIT}
        if offset > 0:
            params["offset"] = offset
        data = call_api_fn("GET", "/alerts", params=params)
        if data is None:
            return None if page_idx == 0 else all_rows
        chunk = data.get("alerts") or []
        all_rows.extend(chunk)
        if len(chunk) < _ALERTS_API_PAGE_LIMIT:
            break
    return all_rows


def _render_alert_detail_panel(
    detail: Dict[str, Any],
    *,
    user_login: str,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
) -> None:
    selected_id = int(detail["alert_id"])
    st.subheader(f"Détail de l'alerte #{selected_id} (transaction {detail['transaction_id']})")
    alert_card(detail)

    expl = detail.get("explanation") or {}
    top_feats = expl.get("top_features") or []
    if top_feats or detail.get("explanation_text"):
        st.markdown("**3 principaux facteurs de risque :**")
        if top_feats:
            factor_bars(top_feats[:3])
        if detail.get("explanation_text"):
            st.info(detail["explanation_text"])

    col_a, col_b = st.columns(2)
    with col_a:
        if detail["status"] == "nouvelle" and detail.get("analyst") is None:
            with st.container(border=True):
                st.markdown("**Prise en charge**")
                st.caption("Attribuez-vous cette alerte pour démarrer l'investigation.")
                if st.button("Prendre en charge cette alerte", type="primary", use_container_width=True, key=f"take_{selected_id}"):
                    res = call_api_fn("POST", f"/alerts/{selected_id}/take", json_body={})
                    if res:
                        st.success("Alerte prise en charge.")
                        st.rerun()

        if detail["status"] == "en_cours" and detail.get("analyst") == user_login:
            with st.container(border=True):
                st.markdown("**Confirmer la fraude**")
                st.warning("Confirmer une fraude notifiera automatiquement l'administrateur (l'administrateur sera notifié).")
                st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                confirm_comment = st.text_input("Commentaire de confirmation (optionnel)", key=f"conf_c_{selected_id}")
                if st.button("Confirmer la fraude", type="primary", use_container_width=True, key=f"btn_conf_{selected_id}"):
                    res = call_api_fn(
                        "POST",
                        f"/alerts/{selected_id}/confirm",
                        json_body={"comment": confirm_comment or None},
                    )
                    if res:
                        st.success("Fraude confirmée et administrateur notifié.")
                        st.rerun()

    with col_b:
        if detail["status"] == "en_cours" and detail.get("analyst") == user_login:
            with st.container(border=True):
                st.markdown("**Rejeter ou signaler**")
                st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                rej_comment = st.text_input("Motif de rejet (obligatoire)", key=f"rej_c_{selected_id}")
                if st.button("Rejeter (fausse alerte)", use_container_width=True, key=f"btn_rej_{selected_id}"):
                    if not rej_comment.strip():
                        st.error("Un motif est obligatoire pour rejeter.")
                    else:
                        res = call_api_fn(
                            "POST",
                            f"/alerts/{selected_id}/reject",
                            json_body={"comment": rej_comment},
                        )
                        if res:
                            st.success("Alerte rejetée.")
                            st.rerun()

                st.divider()
                esc_comment = st.text_input("Motif du signalement manuel (obligatoire)", key=f"esc_c_{selected_id}")
                if st.button("Signaler à l'administrateur", use_container_width=True, key=f"btn_esc_{selected_id}"):
                    if not esc_comment.strip():
                        st.error("Un commentaire est obligatoire pour signaler.")
                    else:
                        res = call_api_fn(
                            "POST",
                            f"/alerts/{selected_id}/escalate",
                            json_body={"comment": esc_comment},
                        )
                        if res:
                            st.success("Signalement envoyé à l'administrateur.")
                            st.rerun()


def render_analyst_frauds_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    ok, msg = ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    user = st.session_state["auth_user"]
    st.header("Fraudes")

    section = render_section_selector(ANALYST_FRAUD_SECTIONS, session_key="analyst_frauds_section")

    if section in ("À prendre", "En cours"):
        target_status = "nouvelle" if section == "À prendre" else "en_cours"

        @st.fragment(run_every=5)
        def _alerts_queue_fragment() -> None:
            all_alerts = _fetch_all_alerts(call_api_fn)
            if all_alerts is None:
                return

            k1, k2, k3 = st.columns(3)
            k1.metric("À prendre", pending_alerts_count(all_alerts))
            k2.metric("En cours", in_progress_alerts_count(all_alerts))
            k3.metric("Traitées aujourd'hui", treated_today_count(all_alerts))

            filtered = [a for a in all_alerts if a.get("status") == target_status]
            if not filtered:
                empty_state("Aucune alerte dans cette file", f"Aucune alerte au statut « {target_status} ».")
                return

            total_filtered = len(filtered)
            total_pages = max(1, (total_filtered + _ALERTS_UI_PAGE_SIZE - 1) // _ALERTS_UI_PAGE_SIZE)
            page_key = f"alerts_page_{target_status}"
            cur_page = min(max(1, int(st.session_state.get(page_key, 1))), total_pages)
            st.session_state[page_key] = cur_page

            if total_pages > 1:
                p_prev, p_info, p_next = st.columns([1, 2, 1], vertical_alignment="center")
                if p_prev.button("◀ Précédent", key=f"prev_{page_key}", disabled=(cur_page <= 1), use_container_width=True):
                    st.session_state[page_key] = cur_page - 1
                    st.rerun()
                p_info.caption(f"Page {cur_page} / {total_pages} — {total_filtered} alerte(s)")
                if p_next.button("Suivant ▶", key=f"next_{page_key}", disabled=(cur_page >= total_pages), use_container_width=True):
                    st.session_state[page_key] = cur_page + 1
                    st.rerun()

            start = (cur_page - 1) * _ALERTS_UI_PAGE_SIZE
            page_items = filtered[start : start + _ALERTS_UI_PAGE_SIZE]

            for item in page_items:
                alert_card(item)

            alert_ids = [a["alert_id"] for a in page_items]
            selected_id = st.selectbox(
                "Sélectionner une alerte",
                alert_ids,
                key=f"sel_alert_{target_status}",
                format_func=lambda aid: next(
                    (
                        f"Alerte #{a['alert_id']} — {a['type']} ({format_um(a['amount'])}, score {float(a['score']):.3f})"
                        for a in page_items
                        if a["alert_id"] == aid
                    ),
                    str(aid),
                ),
            )
            detail = call_api_fn("GET", f"/alerts/{selected_id}")
            if detail:
                _render_alert_detail_panel(detail, user_login=user["login"], call_api_fn=call_api_fn)

        _alerts_queue_fragment()

    elif section == "Signalées à l'administrateur":
        data = call_api_fn("GET", "/escalations/mine")
        if not data:
            return
        rows = data.get("escalations") or []
        if not rows:
            empty_state("Aucun signalement", "Vous n'avez aucun signalement transmis à l'administrateur.")
            return
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    else:
        data = call_api_fn("GET", "/history/me")
        if not data:
            return
        rows = data.get("history") or []
        if not rows:
            empty_state("Aucune décision terminée", "Votre historique personnel est vide.")
            return
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)


def render_admin_frauds_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Fraudes")
    section = render_section_selector(ADMIN_FRAUD_SECTIONS, session_key="admin_frauds_section")

    if section == "Signalées":
        data = call_api_fn("GET", "/admin/escalations")
        notifs = call_api_fn("GET", "/admin/notifications", params={"unread_only": True})
        if not data:
            return
        rows = data.get("escalations") or []
        unread = int((notifs or {}).get("unread_count", 0) or 0)
        st.caption(f"Notifications non lues : {unread} · Signalements en attente : {sum(1 for r in rows if r.get('status') != 'traitée')}")
        if not rows:
            empty_state("Aucun signalement reçu", "La boîte de réception des signalements est vide.")
            return
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

        esc_ids = [r["escalation_id"] for r in rows]
        sel_id = st.selectbox("Signalement à traiter", esc_ids, key="adm_esc_sel")
        sel_row = next(r for r in rows if r["escalation_id"] == sel_id)

        c1, c2 = st.columns(2)
        with c1:
            if sel_row["status"] == "reçue":
                with st.container(border=True):
                    st.markdown(f"**Prise en charge du signalement #{sel_id}**")
                    st.caption(f"Alerte #{sel_row.get('alert_id')} · Signalé par {sel_row.get('reported_by_login', '—')}")
                    if st.button("Prendre en charge (en_traitement)", type="primary", use_container_width=True):
                        res = call_api_fn("POST", f"/admin/escalations/{sel_id}/take")
                        if res:
                            st.success("Signalement pris en charge.")
                            st.rerun()
        with c2:
            if sel_row["status"] != "traitée":
                with st.form("handle_esc_form"):
                    st.markdown(f"**Clôturer le signalement #{sel_id}**")
                    decision = st.selectbox("Décision administrateur", ["blocage_confirmé", "classée_sans_suite", "à_investiguer"])
                    st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                    comment = st.text_input("Commentaire administrateur (obligatoire)")
                    submit = st.form_submit_button("Clôturer le signalement", type="primary", use_container_width=True)
                if submit:
                    res = call_api_fn(
                        "POST",
                        f"/admin/escalations/{sel_id}/handle",
                        json_body={"admin_decision": decision, "admin_comment": comment},
                    )
                    if res:
                        st.success("Signalement traité.")
                        st.rerun()

    elif section == "Toutes les alertes":
        alerts = _fetch_all_alerts(call_api_fn)
        users_data = call_auth_fn("GET", "/admin/users")
        if alerts is None:
            return
        f1, f2 = st.columns(2)
        st_filter = f1.selectbox("Filtrer par statut", ["tous", "nouvelle", "en_cours", "confirmée", "rejetée"], key="adm_al_st")
        dec_filter = f2.selectbox("Filtrer par décision", ["toutes", "bloquer simulé", "vérifier"], key="adm_al_dec")
        rows = [
            a
            for a in alerts
            if (st_filter == "tous" or a.get("status") == st_filter)
            and (dec_filter == "toutes" or a.get("decision") == dec_filter)
        ]
        if rows:
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        else:
            empty_state("Aucune alerte", "Aucune alerte ne correspond à ces filtres.")

        if alerts and users_data:
            active_analysts = [u["login"] for u in (users_data.get("users") or []) if u.get("active") and u.get("role") == "analyst"]
            if active_analysts:
                with st.form("reassign_form"):
                    st.subheader("Réaffecter une alerte")
                    r1, r2 = st.columns(2)
                    aid = r1.selectbox("Alerte à réaffecter", [a["alert_id"] for a in alerts])
                    target = r2.selectbox("Nouvel analyste", active_analysts)
                    st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                    comment = st.text_input("Motif (optionnel)")
                    if st.form_submit_button("Réaffecter", type="primary"):
                        res = call_api_fn("POST", f"/alerts/{aid}/reassign", json_body={"analyst": target, "comment": comment or None})
                        if res:
                            st.success("Alerte réaffectée.")
                            st.rerun()

    else:
        reauth_box_fn("settings")
        current = call_api_fn("GET", "/admin/settings")
        if current:
            c1, c2, c3 = st.columns(3)
            c1.metric("Version active", f"v{current['version']}")
            c2.metric("Seuil bas (vérifier)", f"{float(current['low_threshold']):.6f}")
            c3.metric("Seuil haut (bloquer)", f"{float(current['high_threshold']):.6f}")

        st.subheader("Simuler l'impact sur la capacité de l'équipe")
        with st.form("sim_thresh_form"):
            s1, s2 = st.columns(2)
            low_s = s1.number_input("Seuil bas simulé", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("low_threshold", 0.0004)), format="%.6f")
            high_s = s2.number_input("Seuil haut simulé", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("high_threshold", 0.8005)), format="%.6f")
            s3, s4 = st.columns(2)
            n_analysts = s3.number_input("Nombre d'analystes", min_value=1, value=2)
            cap_day = s4.number_input("Alertes / analyste / jour", min_value=1, value=30)
            if st.form_submit_button("Simuler"):
                sim = call_api_fn(
                    "POST",
                    "/admin/settings/simulate",
                    json_body={
                        "low_threshold": low_s,
                        "high_threshold": high_s,
                        "analyst_count": int(n_analysts),
                        "alerts_per_analyst_day": int(cap_day),
                    },
                )
                if sim:
                    st.json(sim)

        st.subheader("Appliquer de nouveaux seuils (réauthentification requise)")
        with st.form("apply_thresh_form"):
            a1, a2 = st.columns(2)
            low_a = a1.number_input("Nouveau seuil bas", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("low_threshold", 0.0004)), format="%.6f")
            high_a = a2.number_input("Nouveau seuil haut", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("high_threshold", 0.8005)), format="%.6f")
            reason = st.text_input("Motif de modification (obligatoire)")
            if st.form_submit_button("Appliquer les seuils", type="primary"):
                if not reason.strip():
                    st.error("Un motif est obligatoire.")
                else:
                    res = call_api_fn(
                        "POST",
                        "/admin/settings",
                        json_body={"low_threshold": low_a, "high_threshold": high_a, "reason": reason},
                    )
                    if res:
                        st.success(f"Seuils enregistrés (v{res['version']}).")
                        st.rerun()


def render_analyst_alerts_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Mes alertes (Analyste) : 2 vues (À prendre / En cours), seule la vue choisie est calculée."""
    user = st.session_state.get("auth_user")
    ok, msg = ensure_analyst_role(user)
    if not ok:
        st.error(msg)
        return
    assert user is not None

    st.header("Mes alertes")
    st.caption("Traitez les alertes prioritaires par ordre de score et consultez leurs explications TreeSHAP.")
    section = render_section_selector(["À prendre", "En cours"], session_key="analyst_frauds_section")
    target_status = "nouvelle" if section == "À prendre" else "en_cours"

    @st.fragment(run_every=5)
    def _alerts_queue_fragment() -> None:
        all_alerts = _fetch_all_alerts(call_api_fn)
        if all_alerts is None:
            return

        k1, k2, k3 = st.columns(3)
        k1.metric("À prendre", pending_alerts_count(all_alerts))
        k2.metric("En cours", in_progress_alerts_count(all_alerts))
        k3.metric("Traitées aujourd'hui", treated_today_count(all_alerts))

        filtered = [a for a in all_alerts if a.get("status") == target_status]
        if not filtered:
            empty_state("Aucune alerte dans cette file", f"Aucune alerte au statut « {target_status} ».")
            return

        total_filtered = len(filtered)
        total_pages = max(1, (total_filtered + _ALERTS_UI_PAGE_SIZE - 1) // _ALERTS_UI_PAGE_SIZE)
        page_key = f"alerts_page_{target_status}"
        cur_page = min(max(1, int(st.session_state.get(page_key, 1))), total_pages)
        st.session_state[page_key] = cur_page

        if total_pages > 1:
            p_prev, p_info, p_next = st.columns([1, 2, 1], vertical_alignment="center")
            if p_prev.button("◀ Précédent", key=f"prev_{page_key}", disabled=(cur_page <= 1), use_container_width=True):
                st.session_state[page_key] = cur_page - 1
                st.rerun()
            p_info.caption(f"Page {cur_page} / {total_pages} — {total_filtered} alerte(s)")
            if p_next.button("Suivant ▶", key=f"next_{page_key}", disabled=(cur_page >= total_pages), use_container_width=True):
                st.session_state[page_key] = cur_page + 1
                st.rerun()

        start = (cur_page - 1) * _ALERTS_UI_PAGE_SIZE
        page_items = filtered[start : start + _ALERTS_UI_PAGE_SIZE]
        for item in page_items:
            alert_card(item)

        alert_ids = [a["alert_id"] for a in page_items]
        selected_id = st.selectbox(
            "Sélectionner une alerte",
            alert_ids,
            key=f"sel_alert_{target_status}",
            format_func=lambda aid: next(
                (
                    f"Alerte #{a['alert_id']} — {a['type']} ({format_um(a['amount'])}, score {float(a['score']):.3f})"
                    for a in page_items
                    if a["alert_id"] == aid
                ),
                str(aid),
            ),
        )
        detail = call_api_fn("GET", f"/alerts/{selected_id}")
        if detail:
            _render_alert_detail_panel(detail, user_login=user["login"], call_api_fn=call_api_fn)

    _alerts_queue_fragment()


def render_analyst_escalations_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Mes signalements (Analyste)."""
    ok, msg = ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Mes signalements")
    st.caption("Suivez le statut et la décision de l'administrateur sur vos alertes signalées.")
    data = call_api_fn("GET", "/escalations/mine")
    if not data:
        return
    rows = data.get("escalations") or []
    if not rows:
        empty_state("Aucun signalement", "Vous n'avez aucun signalement transmis à l'administrateur.")
        return
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)


def render_analyst_history_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Mon historique (Analyste)."""
    ok, msg = ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Mon historique")
    st.caption("Historique personnel de vos alertes confirmées ou rejetées.")
    data = call_api_fn("GET", "/history/me")
    if not data:
        return
    rows = data.get("history") or []
    if not rows:
        empty_state("Aucune décision terminée", "Votre historique personnel est vide.")
        return
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)


def render_admin_escalations_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Fraudes signalées (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Fraudes signalées")
    st.caption("Traitez les signalements transmis par les analystes et clôturez-les avec décision motivée.")
    st.session_state["admin_frauds_section"] = "Signalées"
    notifs = call_api_fn("GET", "/admin/notifications", params={"unread_only": True})
    if notifs and int(notifs.get("unread_count", 0) or 0) > 0:
        st.info(f"{notifs['unread_count']} notification(s) de signalement non lue(s).")
    esc_data = call_api_fn("GET", "/admin/escalations")
    if not esc_data:
        return
    escalations = esc_data.get("escalations") or []
    if not escalations:
        empty_state("Aucun signalement", "Aucune fraude signalée par les analystes.")
        return
    st.dataframe(pd.DataFrame(escalations), use_container_width=True, hide_index=True)
    open_escs = [e for e in escalations if e.get("status") != "traitée"]
    if open_escs:
        esc_id = st.selectbox(
            "Signalement à traiter",
            [e["escalation_id"] for e in open_escs],
            format_func=lambda eid: next(
                (f"#{e['escalation_id']} — alerte #{e['alert_id']} ({e['reason']}, {e['status']})" for e in open_escs if e["escalation_id"] == eid),
                str(eid),
            ),
        )
        decision = st.selectbox("Décision finale", ["blocage_confirmé", "classée_sans_suite", "à_investiguer"])
        comment = st.text_input("Commentaire administratif (obligatoire)")
        c1, c2 = st.columns(2)
        if c1.button("Prendre en charge le signalement", use_container_width=True):
            res = call_api_fn("POST", f"/admin/escalations/{esc_id}/handle", json_body={"action": "take"})
            if res:
                st.success("Signalement pris en charge.")
                st.rerun()
        if c2.button("Clôturer le signalement", type="primary", use_container_width=True):
            if not comment.strip():
                st.error("Un commentaire administratif est obligatoire pour clôturer.")
            else:
                res = call_api_fn(
                    "POST",
                    f"/admin/escalations/{esc_id}/handle",
                    json_body={"action": "close", "admin_decision": decision, "admin_comment": comment},
                )
                if res:
                    st.success("Signalement clôturé.")
                    st.rerun()


def render_admin_all_alerts_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
) -> None:
    """Page Toutes les alertes (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Toutes les alertes")
    st.caption("Vue globale des alertes, filtrage par statut/décision et réaffectation.")
    alerts = _fetch_all_alerts(call_api_fn)
    users_data = call_auth_fn("GET", "/admin/users")
    if alerts is None:
        return
    f1, f2 = st.columns(2)
    st_filter = f1.selectbox("Filtrer par statut", ["tous", "nouvelle", "en_cours", "confirmée", "rejetée"], key="adm_all_al_st")
    dec_filter = f2.selectbox("Filtrer par décision", ["toutes", "bloquer simulé", "vérifier"], key="adm_all_al_dec")
    rows = [
        a for a in alerts
        if (st_filter == "tous" or a.get("status") == st_filter)
        and (dec_filter == "toutes" or a.get("decision") == dec_filter)
    ]
    if rows:
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    else:
        empty_state("Aucune alerte", "Aucune alerte ne correspond à ces filtres.")
    if alerts and users_data:
        active_analysts = [u["login"] for u in (users_data.get("users") or []) if u.get("active") and u.get("role") == "analyst"]
        if active_analysts:
            with st.form("reassign_all_form"):
                st.subheader("Réaffecter une alerte")
                r1, r2 = st.columns(2)
                aid = r1.selectbox("Alerte à réaffecter", [a["alert_id"] for a in alerts])
                target = r2.selectbox("Nouvel analyste", active_analysts)
                st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                comment = st.text_input("Motif (optionnel)")
                if st.form_submit_button("Réaffecter", type="primary"):
                    res = call_api_fn("POST", f"/alerts/{aid}/reassign", json_body={"analyst": target, "comment": comment or None})
                    if res:
                        st.success("Alerte réaffectée.")
                        st.rerun()


def render_admin_thresholds_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    """Page Seuils opérationnels (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Seuils opérationnels")
    st.caption("Simulez l'impact des seuils sur la charge équipe et appliquez une nouvelle version.")
    reauth_box_fn("settings")
    current = call_api_fn("GET", "/admin/settings")
    if current:
        c1, c2, c3 = st.columns(3)
        c1.metric("Version active", f"v{current['version']}")
        c2.metric("Seuil bas (vérifier)", f"{float(current['low_threshold']):.6f}")
        c3.metric("Seuil haut (bloquer)", f"{float(current['high_threshold']):.6f}")
    st.subheader("Simuler l'impact sur la capacité de l'équipe")
    with st.form("sim_thresh_page_form"):
        s1, s2 = st.columns(2)
        low_s = s1.number_input("Seuil bas simulé", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("low_threshold", 0.0004)), format="%.6f")
        high_s = s2.number_input("Seuil haut simulé", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("high_threshold", 0.8005)), format="%.6f")
        s3, s4 = st.columns(2)
        n_analysts = s3.number_input("Nombre d'analystes", min_value=1, value=2)
        cap_day = s4.number_input("Alertes / analyste / jour", min_value=1, value=30)
        if st.form_submit_button("Simuler"):
            sim = call_api_fn(
                "POST",
                "/admin/settings/simulate",
                json_body={"low_threshold": low_s, "high_threshold": high_s, "analyst_count": int(n_analysts), "alerts_per_analyst_day": int(cap_day)},
            )
            if sim:
                st.json(sim)
    st.subheader("Appliquer de nouveaux seuils (réauthentification requise)")
    with st.form("apply_thresh_page_form"):
        a1, a2 = st.columns(2)
        low_a = a1.number_input("Nouveau seuil bas", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("low_threshold", 0.0004)), format="%.6f")
        high_a = a2.number_input("Nouveau seuil haut", min_value=0.0001, max_value=0.9999, value=float((current or {}).get("high_threshold", 0.8005)), format="%.6f")
        reason = st.text_input("Motif de modification (obligatoire)")
        if st.form_submit_button("Appliquer les seuils", type="primary"):
            if not reason.strip():
                st.error("Un motif est obligatoire.")
            else:
                res = call_api_fn("POST", "/admin/settings", json_body={"low_threshold": low_a, "high_threshold": high_a, "reason": reason})
                if res:
                    st.success(f"Seuils enregistrés (v{res['version']}).")
                    st.rerun()
