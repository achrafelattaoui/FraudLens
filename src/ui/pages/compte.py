"""Page Mon compte (partagée entre Analyste et Administrateur)."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import streamlit as st

from src.ui.client import ensure_admin_role, ensure_analyst_role
from src.ui.theme import render_key_value_cards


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
    st.caption("Informations personnelles, sécurité du mot de passe et gestion de session.")
    me_info = call_auth_fn("GET", "/auth/me") or user
    render_key_value_cards([
        ("Identifiant", str(me_info.get("login", user["login"])), str(me_info.get("display_name") or "—")),
        ("Rôle", str(me_info.get("role", user["role"])), "Attribution gérée côté serveur"),
        ("Dernière connexion", str(me_info.get("last_login_at") or "—")[:19], None),
        ("Mot de passe modifié", str(me_info.get("password_changed_at") or "—")[:19], None),
    ])

    with st.form(f"account_change_pw_{role}"):
        st.subheader("Modifier mon mot de passe")
        cur_pw = st.text_input("Mot de passe actuel", type="password")
        new_pw = st.text_input("Nouveau mot de passe (12 caractères min.)", type="password")
        confirm_pw = st.text_input("Confirmation", type="password")
        if st.form_submit_button("Changer le mot de passe", type="primary"):
            if new_pw != confirm_pw:
                st.error("Les deux mots de passe ne correspondent pas.")
            else:
                res = call_auth_fn(
                    "POST",
                    "/auth/change-password",
                    json_body={"current_password": cur_pw, "new_password": new_pw},
                )
                if res:
                    st.session_state["auth_user"] = res["user"]
                    st.success("Mot de passe modifié.")

    if st.button("Se déconnecter (révoquer le jeton)", key=f"account_logout_{role}"):
        logout_fn("Session révoquée et fermée.")
        st.rerun()
