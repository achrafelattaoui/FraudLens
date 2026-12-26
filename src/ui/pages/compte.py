"""Page Mon compte (partagée entre Analyste et Administrateur)."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import streamlit as st

from src.ui.client import ensure_admin_role, ensure_analyst_role
from src.ui.theme import status_chip


def _fmt_ts(raw: Any) -> str:
    txt = str(raw or "").strip()
    if not txt or txt == "None":
        return "—"
    return txt.replace("T", " ")[:16]


def render_account_page(
    *,
    role: str,
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    logout_fn: Callable[[str], None],
) -> None:
    """Affiche les informations du compte, le changement de mot de passe et la déconnexion."""
    user = st.session_state.get("auth_user")
    ok, msg = ensure_admin_role(user) if role == "admin" else ensure_analyst_role(user)
    if not ok:
        st.error(msg)
        return
    assert user is not None

    st.header("Mon compte")
    st.caption("Profil utilisateur, sécurité du mot de passe et gestion de votre session.")
    me_info = call_auth_fn("GET", "/auth/me") or user
    login_val = str(me_info.get("login", user["login"]))
    display_val = str(me_info.get("display_name") or login_val)
    role_val = str(me_info.get("role", user["role"]))
    status_val = str(me_info.get("status") or "active")

    with st.container(border=True):
        h_left, h_right = st.columns([3, 1], vertical_alignment="center")
        with h_left:
            st.subheader(display_val)
            st.caption(f"Identifiant : `{login_val}`")
        with h_right:
            status_chip(role_val)
            status_chip(status_val)

        st.divider()
        i1, i2, i3 = st.columns(3)
        i1.metric("Rôle attribué", "Administrateur" if role_val == "admin" else "Analyste")
        i2.metric("Dernière connexion", _fmt_ts(me_info.get("last_login_at")))
        i3.metric("Mot de passe modifié", _fmt_ts(me_info.get("password_changed_at")))

    col_sec, col_sess = st.columns([1.4, 1], gap="large")

    with col_sec:
        with st.container(border=True):
            st.subheader("Sécurité du mot de passe")
            st.caption("12 caractères minimum, différent de votre identifiant.")
            with st.form(f"account_change_pw_{role}", border=False):
                cur_pw = st.text_input("Mot de passe actuel", type="password")
                new_pw = st.text_input("Nouveau mot de passe", type="password")
                confirm_pw = st.text_input("Confirmer le nouveau mot de passe", type="password")
                if st.form_submit_button("Mettre à jour le mot de passe", type="primary", use_container_width=True):
                    if not cur_pw or not new_pw:
                        st.error("Veuillez remplir tous les champs.")
                    elif len(new_pw) < 12:
                        st.error("Le nouveau mot de passe doit contenir au moins 12 caractères.")
                    elif new_pw != confirm_pw:
                        st.error("Les deux mots de passe ne correspondent pas.")
                    else:
                        res = call_auth_fn(
                            "POST",
                            "/auth/change-password",
                            json_body={"current_password": cur_pw, "new_password": new_pw},
                        )
                        if res:
                            st.session_state["auth_user"] = res["user"]
                            st.success("Mot de passe modifié avec succès.")

    with col_sess:
        with st.container(border=True):
            st.subheader("Session active")
            st.info("Votre session est protégée par un jeton JWT révocable à tout moment.")
            scope_txt = (
                "Accès complet au pilotage, à l'équipe et à la gouvernance."
                if role_val == "admin"
                else "Accès à vos alertes, aux transactions et au modèle."
            )
            st.caption(scope_txt)
            if st.button(
                "Se déconnecter (révoquer le jeton)",
                key=f"account_logout_{role}",
                use_container_width=True,
            ):
                logout_fn("Session révoquée et fermée.")
                st.rerun()
