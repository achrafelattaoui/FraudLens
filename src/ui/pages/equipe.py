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
    del reauth_box_fn  # Gestion directe des analystes sans réauthentification
    flash_msg = st.session_state.pop("users_flash_msg", None)
    if flash_msg:
        st.success(flash_msg)
    warn_msg = st.session_state.pop("users_warn_msg", None)
    if warn_msg:
        st.warning(warn_msg)

    h_left, h_right = st.columns([3, 1], vertical_alignment="center")
    with h_left:
        st.caption("Table unique des utilisateurs : créez un analyste, modifiez ses informations ou supprimez un compte.")
    with h_right:
        if st.button("➕ Ajouter un utilisateur", type="primary", use_container_width=True, key="btn_open_add_user"):
            st.session_state["show_add_user_panel"] = not st.session_state.get("show_add_user_panel", False)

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
                    st.session_state["users_flash_msg"] = f"Analyste '{res['login']}' créé avec succès."
                    st.rerun()

    data = call_auth_fn("GET", "/admin/users")
    all_users = (data or {}).get("users") or []
    users = [
        u
        for u in all_users
        if u.get("role") != "admin"
        and str(u.get("status") or "") != "rejected"
        and not str(u.get("login") or "").startswith("supprime_")
    ]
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
            is_active_now = bool(u.get("active", True)) and str(u.get("status") or "active") == "active"
            row = st.columns([0.6, 1.8, 2.0, 1.2, 2.8], vertical_alignment="center")
            row[0].write(uid)
            row[1].markdown(f"`{u['login']}`")
            row[2].write(u.get("display_name") or "—")
            with row[3]:
                status_chip(str(u.get("status") or ("active" if u.get("active") else "disabled")))
            with row[4]:
                a1, a2 = st.columns(2)
                if a1.button("Modifier", key=f"btn_edit_u_{uid}", use_container_width=True):
                    st.session_state["editing_user_id"] = None if st.session_state.get("editing_user_id") == uid else uid
                    st.session_state.pop("confirm_delete_uid", None)
                    st.rerun()
                if a2.button("Supprimer", key=f"btn_del_u_{uid}", use_container_width=True):
                    st.session_state.pop("editing_user_id", None)
                    if is_active_now:
                        st.session_state["users_warn_msg"] = (
                            f"Le compte '{u['login']}' est actif : désactivez-le d'abord via « Modifier » avant de le supprimer."
                        )
                    else:
                        st.session_state["confirm_delete_uid"] = uid
                    st.rerun()

            if st.session_state.get("confirm_delete_uid") == uid:
                with st.container(border=True):
                    st.warning(f"Est-ce que vous êtes sûr de supprimer le compte `{u['login']}` ?")
                    c_yes, c_no, _ = st.columns([1, 1, 2])
                    if c_yes.button("Oui", type="primary", key=f"btn_del_yes_{uid}", use_container_width=True):
                        res = call_auth_fn("DELETE", f"/admin/users/{uid}")
                        if res:
                            st.session_state.pop("confirm_delete_uid", None)
                            st.session_state["users_flash_msg"] = f"Compte '{u['login']}' supprimé avec succès."
                            st.rerun()
                    if c_no.button("Non", key=f"btn_del_no_{uid}", use_container_width=True):
                        st.session_state.pop("confirm_delete_uid", None)
                        st.rerun()

            if st.session_state.get("editing_user_id") == uid:
                with st.container(border=True):
                    st.markdown(f"**Modifier `{u['login']}`**")
                    with st.form(f"edit_row_form_{uid}", border=False):
                        e1, e2, e3 = st.columns([1.4, 1, 1.4])
                        cur_name = str(u.get("display_name") or "")
                        new_display = e1.text_input("Nom affiché", value=cur_name, key=f"edit_name_{uid}")
                        is_active_now = bool(u.get("active", True))
                        status_lbl = e2.selectbox(
                            "Statut",
                            ["Actif", "Désactivé"],
                            index=0 if is_active_now else 1,
                            key=f"edit_act_{uid}",
                        )
                        reset_pw = e3.text_input(
                            "Nouveau mot de passe (optionnel)",
                            type="password",
                            placeholder="12 car. min.",
                            key=f"edit_pw_{uid}",
                        )
                        s1, s2, _ = st.columns([1, 1, 2])
                        save_edit = s1.form_submit_button("Enregistrer", type="primary", use_container_width=True)
                        cancel_edit = s2.form_submit_button("Fermer", use_container_width=True)
                    if cancel_edit:
                        st.session_state.pop("editing_user_id", None)
                        st.rerun()
                    if save_edit:
                        payload: Dict[str, Any] = {}
                        if new_display.strip() != cur_name.strip():
                            payload["display_name"] = new_display.strip()
                        want_active = status_lbl == "Actif"
                        if want_active != is_active_now:
                            payload["active"] = want_active
                        if reset_pw:
                            payload["reset_password"] = reset_pw
                        if not payload:
                            st.info("Aucune modification détectée.")
                        else:
                            res = call_auth_fn("PATCH", f"/admin/users/{uid}", json_body=payload)
                            if res:
                                st.session_state.pop("editing_user_id", None)
                                st.session_state["users_flash_msg"] = f"Utilisateur '{u['login']}' modifié avec succès."
                                st.rerun()


def _render_registrations_section(
    *,
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    reauth_box_fn: Callable[[str], None],
) -> None:
    reg_flash = st.session_state.pop("reg_flash_msg", None)
    if reg_flash:
        st.success(reg_flash)

    reauth_box_fn("registrations")
    status_filter = st.selectbox("Statut", ["pending", "rejected", "active", "all"], key="reg_status_filter")
    data = call_auth_fn("GET", "/admin/registrations", params={"status": status_filter})
    regs = (data or {}).get("registrations") or []
    if regs:
        clean_regs = [
            {
                "ID": r.get("analyst_id"),
                "Identifiant": r.get("login"),
                "Nom affiché": r.get("display_name") or "—",
                "Statut": r.get("status"),
                "Note": r.get("registration_note") or "—",
                "Demandé le": str(r.get("requested_at") or "—").replace("T", " ")[:16],
            }
            for r in regs
        ]
        st.dataframe(pd.DataFrame(clean_regs), use_container_width=True, hide_index=True)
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
                st.caption("Active le compte avec le rôle analyste (réauthentification ci-dessus requise).")
                if st.button("Approuver et activer le compte", type="primary", use_container_width=True):
                    res = call_auth_fn("POST", f"/admin/registrations/{selected_id}/approve")
                    if res:
                        st.session_state["reg_flash_msg"] = f"Compte '{res['login']}' approuvé et activé ({res['role']})."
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
                            st.session_state["reg_flash_msg"] = "Demande rejetée."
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
