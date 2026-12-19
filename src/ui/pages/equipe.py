"""Page Équipe (Administrateur) : Membres, Demandes d'inscription et Activité."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import pandas as pd
import streamlit as st

from src.ui.charts import render_analyst_workload_chart
from src.ui.client import ensure_admin_role
from src.ui.metrics import confirmation_rate_pct
from src.ui.pages.common import render_section_selector
from src.ui.theme import empty_state, status_chip

TEAM_SECTIONS = [
    "Membres",
    "Demandes d'inscription",
    "Activité",
]


def _render_members_section(
    *,
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    h_left, h_right = st.columns([3, 1], vertical_alignment="center")
    with h_left:
        st.caption("Table unique des utilisateurs : créez un analyste, activez/désactivez ou réinitialisez un mot de passe.")
    with h_right:
        if st.button("➕ Ajouter un utilisateur", type="primary", use_container_width=True, key="btn_open_add_user"):
            st.session_state["show_add_user_panel"] = not st.session_state.get("show_add_user_panel", False)

    reauth_box_fn("users")

    if st.session_state.get("show_add_user_panel"):
        with st.container(border=True):
            st.subheader("Nouvel analyste")
            with st.form("add_user_unified_form"):
                c1, c2 = st.columns(2)
                new_login = c1.text_input("Identifiant", placeholder="ex. prenom.nom")
                new_name = c2.text_input("Nom affiché", placeholder="ex. Prénom Nom")
                new_pw = st.text_input("Mot de passe initial (12 caractères min.)", type="password")
                must_chg = st.checkbox("Exiger le changement de mot de passe à la première connexion", value=True)
                b_save, b_cancel = st.columns(2)
                do_create = b_save.form_submit_button("Créer l'analyste", type="primary", use_container_width=True)
                do_cancel = b_cancel.form_submit_button("Annuler", use_container_width=True)
            if do_cancel:
                st.session_state["show_add_user_panel"] = False
                st.rerun()
            if do_create:
                res = call_auth_fn(
                    "POST",
                    "/admin/users",
                    json_body={
                        "login": new_login,
                        "display_name": new_name or None,
                        "password": new_pw,
                        "role": "analyst",
                        "must_change_password": must_chg,
                    },
                )
                if res:
                    st.session_state["show_add_user_panel"] = False
                    st.success(f"Analyste '{res['login']}' créé.")
                    st.rerun()

    data = call_auth_fn("GET", "/admin/users")
    all_users = (data or {}).get("users") or []
    users = [u for u in all_users if u.get("role") != "admin"]
    if not users:
        empty_state("Aucun utilisateur", "Aucun compte analyste trouvé.")
        return

    with st.container(border=True):
        hdr = st.columns([0.6, 1.8, 2.0, 1.2, 2.8])
        hdr[0].markdown("**ID**")
        hdr[1].markdown("**Identifiant**")
        hdr[2].markdown("**Nom affiché**")
        hdr[3].markdown("**Statut**")
        hdr[4].markdown("**Actions**")
        st.divider()

        for u in users:
            uid = int(u["analyst_id"])
            row = st.columns([0.6, 1.8, 2.0, 1.2, 2.8], vertical_alignment="center")
            row[0].write(uid)
            row[1].markdown(f"`{u['login']}`")
            row[2].write(u.get("display_name") or "—")
            with row[3]:
                status_chip(str(u.get("status") or ("active" if u.get("active") else "disabled")))
            with row[4]:
                a1, a2 = st.columns(2)
                if a1.button("Modifier", key=f"btn_edit_u_{uid}", use_container_width=True):
                    st.session_state["editing_user_id"] = uid
                    st.session_state.pop("deleting_user_id", None)
                if a2.button("Supprimer", key=f"btn_del_u_{uid}", use_container_width=True):
                    st.session_state["deleting_user_id"] = uid
                    st.session_state.pop("editing_user_id", None)

    edit_id = st.session_state.get("editing_user_id")
    if edit_id is not None:
        target = next((u for u in users if int(u["analyst_id"]) == int(edit_id)), None)
        if target:
            with st.container(border=True):
                st.subheader(f"Modifier : `{target['login']}` (#{edit_id})")
                with st.form(f"edit_row_form_{edit_id}"):
                    active_opt = st.selectbox("Statut actif", ["inchangé", "activer", "désactiver"], key=f"edit_act_{edit_id}")
                    reset_pw = st.text_input("Nouveau mot de passe (optionnel, 12 car. min.)", type="password", key=f"edit_pw_{edit_id}")
                    s1, s2 = st.columns(2)
                    save_edit = s1.form_submit_button("Enregistrer", type="primary", use_container_width=True)
                    cancel_edit = s2.form_submit_button("Annuler", use_container_width=True)
                if cancel_edit:
                    st.session_state.pop("editing_user_id", None)
                    st.rerun()
                if save_edit:
                    payload: Dict[str, Any] = {}
                    if active_opt != "inchangé":
                        payload["active"] = active_opt == "activer"
                    if reset_pw:
                        payload["reset_password"] = reset_pw
                    if payload:
                        res = call_auth_fn("PATCH", f"/admin/users/{edit_id}", json_body=payload)
                        if res:
                            st.session_state.pop("editing_user_id", None)
                            st.success("Compte mis à jour.")
                            st.rerun()

    del_id = st.session_state.get("deleting_user_id")
    if del_id is not None:
        target_del = next((u for u in users if int(u["analyst_id"]) == int(del_id)), None)
        if target_del:
            with st.container(border=True):
                st.warning(f"Confirmer la suppression définitive de `{target_del['login']}` (#{del_id}) ? (Réauthentification requise).")
                d1, d2 = st.columns(2)
                if d1.button("Confirmer la suppression", type="primary", key=f"confirm_del_{del_id}", use_container_width=True):
                    res = call_auth_fn("DELETE", f"/admin/users/{del_id}")
                    if res:
                        st.session_state.pop("deleting_user_id", None)
                        st.success("Compte supprimé.")
                        st.rerun()
                if d2.button("Annuler", key=f"cancel_del_{del_id}", use_container_width=True):
                    st.session_state.pop("deleting_user_id", None)
                    st.rerun()


def _render_registrations_section(
    *,
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    reauth_box_fn("registrations")
    status_filter = st.selectbox("Statut", ["pending", "rejected", "active", "all"], key="reg_status_filter")
    data = call_auth_fn("GET", "/admin/registrations", params={"status": status_filter})
    regs = (data or {}).get("registrations") or []
    if regs:
        st.dataframe(pd.DataFrame(regs), use_container_width=True, hide_index=True)
    else:
        empty_state("Aucune demande", "Aucune demande d'inscription pour ce filtre.")

    pending_rows = [r for r in regs if r.get("status") == "pending"]
    if pending_rows:
        selected_id = st.selectbox(
            "Demande à traiter",
            [r["analyst_id"] for r in pending_rows],
            format_func=lambda aid: next(
                (f"#{r['analyst_id']} — {r['login']} ({r.get('display_name') or '—'})" for r in pending_rows if r["analyst_id"] == aid),
                str(aid),
            ),
            key="reg_target_id",
        )
        c_app, c_rej = st.columns(2)
        with c_app:
            with st.container(border=True):
                st.markdown("**Validation**")
                st.caption("Active le compte avec le rôle strictement limité à `analyst`.")
                if st.button("Approuver au rôle analyste", type="primary", use_container_width=True):
                    res = call_auth_fn("POST", f"/admin/registrations/{selected_id}/approve")
                    if res:
                        st.success(f"Compte '{res['login']}' approuvé ({res['role']}).")
                        st.rerun()
        with c_rej:
            with st.form("reject_reg_form"):
                st.markdown("**Rejet motivé**")
                rej_reason = st.text_input("Motif de rejet (obligatoire)", key="rej_reg_reason")
                if st.form_submit_button("Rejeter la demande", use_container_width=True):
                    if not rej_reason.strip():
                        st.error("Un motif est obligatoire pour rejeter.")
                    else:
                        res = call_auth_fn(
                            "POST",
                            f"/admin/registrations/{selected_id}/reject",
                            json_body={"reason": rej_reason},
                        )
                        if res:
                            st.success("Demande rejetée.")
                            st.rerun()


def _render_activity_section(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    dash = call_api_fn("GET", "/admin/dashboard")
    workload = (dash or {}).get("analyst_workload") or []
    if not workload:
        empty_state("Aucune activité", "Aucune alerte n'est encore attribuée ou traitée par l'équipe.")
        return

    enriched = []
    for row in workload:
        conf = int(row.get("confirmed") or 0)
        rej = int(row.get("rejected") or 0)
        enriched.append(
            {
                "analyst": row.get("analyst"),
                "total_assigned": int(row.get("total_assigned") or 0),
                "confirmed": conf,
                "rejected": rej,
                "confirmation_rate_pct": confirmation_rate_pct(conf, rej),
                "avg_handling_minutes": float(row.get("avg_handling_minutes") or 0.0),
            }
        )

    with st.container(border=True):
        st.subheader("Charge de travail et décisions par analyste")
        render_analyst_workload_chart(workload)
    st.dataframe(pd.DataFrame(enriched), use_container_width=True, hide_index=True)


def render_admin_team_page(
    *,
    call_api_fn: Callable[..., Optional[Dict[str, Any]]],
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Équipe")
    section = render_section_selector(TEAM_SECTIONS, session_key="admin_team_section")
    if section == "Membres":
        _render_members_section(call_auth_fn=call_auth_fn, reauth_box_fn=reauth_box_fn)
    elif section == "Demandes d'inscription":
        _render_registrations_section(call_auth_fn=call_auth_fn, reauth_box_fn=reauth_box_fn)
    else:
        _render_activity_section(call_api_fn=call_api_fn)


def render_admin_users_page(
    *,
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    """Page Utilisateurs (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Utilisateurs")
    _render_members_section(call_auth_fn=call_auth_fn, reauth_box_fn=reauth_box_fn)


def render_admin_registrations_page(
    *,
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    """Page Demandes d'inscription (Administrateur)."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Demandes d'inscription")
    st.caption("Approuvez ou rejetez les demandes de création de compte analyste.")
    _render_registrations_section(call_auth_fn=call_auth_fn, reauth_box_fn=reauth_box_fn)


def render_admin_team_activity_page(*, call_api_fn: Callable[..., Optional[Dict[str, Any]]]) -> None:
    """Page Activité de l'équipe (Administrateur) — chiffres par analyste."""
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return
    st.header("Activité de l'équipe")
    st.caption("Suivi comparatif des décisions et délais par analyste.")
    _render_activity_section(call_api_fn=call_api_fn)
