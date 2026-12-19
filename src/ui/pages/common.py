"""Composants partagés d'en-tête, de sélecteur de section et de compte utilisateur."""

from __future__ import annotations

import hashlib
from typing import Any, Callable, Dict, List, Optional, Tuple

import streamlit as st

from src.ui import client as ui_client
from src.ui.theme import status_chip


@st.cache_data(ttl=10, show_spinner=False)
def _cached_badge_counts(
    token_digest: str,
    api_base: str,
    auth_base: str,
    _api_fn_id: int,
) -> Tuple[int, int]:
    """Récupère et met en cache 10 s les compteurs non nominatifs des badges admin."""
    del token_digest, api_base, auth_base, _api_fn_id
    token = st.session_state.get("auth_token")
    unread = 0
    pending = 0
    try:
        notifs = ui_client.api_request(
            "GET",
            "/admin/notifications",
            token=token,
            params={"unread_only": True},
        )
        unread = int((notifs or {}).get("unread_count", 0) or 0)
    except Exception:
        unread = 0
    try:
        regs = ui_client.api_request(
            "GET",
            "/admin/registrations",
            token=token,
            params={"status": "pending"},
            base_url=ui_client.get_auth_base_url(),
        )
        pending = int((regs or {}).get("count", 0) or 0)
    except Exception:
        pending = 0
    return unread, pending


def get_admin_badge_counts(token: str) -> Tuple[int, int]:
    """Retourne (signalements_non_lus, inscriptions_en_attente) mis en cache 10 secondes."""
    digest = hashlib.sha256((token or "").encode("utf-8")).hexdigest()[:16]
    return _cached_badge_counts(
        digest,
        ui_client.get_api_base_url(),
        ui_client.get_auth_base_url(),
        id(ui_client.api_request),
    )


def render_section_selector(
    options: List[str],
    *,
    session_key: str,
    default: Optional[str] = None,
) -> str:
    """Sélecteur de section sans `st.tabs`, conservant le choix actif en session."""
    if session_key not in st.session_state or st.session_state[session_key] not in options:
        st.session_state[session_key] = default if default in options else options[0]
    selected = st.segmented_control(
        "Section",
        options,
        default=st.session_state[session_key],
        key=f"_seg_{session_key}",
        label_visibility="collapsed",
    )
    if selected in options:
        st.session_state[session_key] = selected
    return str(st.session_state[session_key])


def render_top_bar(
    user: Dict[str, Any],
    *,
    call_auth_fn: Callable[..., Optional[Dict[str, Any]]],
    logout_fn: Callable[[str], None],
) -> None:
    """En-tête léger : témoin d'état discret (vert/orange/rouge) + menu utilisateur en popover."""
    health = ui_client.probe_services_health()
    overall = str(health.get("overall") or "down")
    dot_map = {
        "ok": ("🟢 Services opérationnels", "Auth et API prêts (/health/ready)"),
        "degraded": ("🟠 Mode dégradé", "Un des services Auth/API répond en mode dégradé"),
        "down": ("🔴 Services indisponibles", "Auth et API momentanément injoignables"),
    }
    status_label, status_help = dot_map.get(overall, dot_map["down"])

    c_spacer, c_status, c_user = st.columns([6, 2.2, 1.8], vertical_alignment="center")
    with c_spacer:
        if ui_client.probe_demo_status() and not st.session_state.get("demo_banner_dismissed", False):
            b_msg, b_close = st.columns([5, 1], vertical_alignment="center")
            b_msg.info("Environnement de démonstration actif (comptes fictifs uniquement).", icon=":material/science:")
            if b_close.button("Masquer", key="dismiss_demo_banner_btn"):
                st.session_state["demo_banner_dismissed"] = True
                st.rerun()
    with c_status:
        st.caption(status_label, help=status_help)
    with c_user:
        with st.popover(f"👤 {user.get('login', 'Compte')}", use_container_width=True):
            st.markdown(f"**{user.get('display_name') or user.get('login')}**")
            status_chip(str(user.get("role") or "analyst"))
            st.caption(f"Identifiant : `{user.get('login')}`")
            with st.expander("Changer mon mot de passe"):
                with st.form("popover_change_pw_form"):
                    cur_pw = st.text_input("Mot de passe actuel", type="password")
                    new_pw = st.text_input("Nouveau mot de passe (12 car. min.)", type="password")
                    conf_pw = st.text_input("Confirmation", type="password")
                    if st.form_submit_button("Mettre à jour", type="primary", use_container_width=True):
                        if new_pw != conf_pw:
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
            if st.button("Se déconnecter", key="popover_logout_btn", type="primary", use_container_width=True):
                logout_fn("Déconnexion effectuée.")
                st.rerun()
