"""Interface utilisateur Streamlit FraudLens (`python -m streamlit run src/ui/app.py`).

Aucune logique métier ni accès direct à la base : l'authentification passe par
`FRAUDLENS_AUTH_URL` et les appels métier par `FRAUDLENS_API_URL`.
Le jeton JWT est conservé uniquement en session (`st.session_state`), jamais dans l'URL.
"""

import os
from typing import Any, Dict, List, Optional

import pandas as pd
import streamlit as st

from src.ui import client as ui_client
from src.ui.client import (
    BANC_ESSAI_SCENARIOS,
    ApiPermissionDeniedError,
    ApiRequestError,
    ApiServiceUnavailableError,
    ApiSessionExpiredError,
    ensure_admin_role,
    ensure_analyst_role,
)
from src.ui.charts import (
    render_alerts_by_day_chart,
    render_analyst_workload_chart,
    render_escalation_funnel_chart,
    render_fraud_rate_by_type_chart,
    render_precision_recall_chart,
    render_shap_importance_chart,
)
from src.ui.pages.activite import render_analyst_activity_page
from src.ui.pages.common import get_admin_badge_counts, render_top_bar
from src.ui.pages.compte import render_account_page
from src.ui.pages.equipe import (
    render_admin_registrations_page,
    render_admin_team_activity_page,
    render_admin_team_page,
    render_admin_users_page,
)
from src.ui.pages.fraudes import (
    render_admin_all_alerts_page,
    render_admin_escalations_page,
    render_admin_frauds_page,
    render_analyst_alerts_page,
    render_analyst_escalations_page,
    render_analyst_frauds_page,
)
from src.ui.pages.pilotage import render_admin_pilotage_page
from src.ui.pages.plateforme import (
    render_admin_catalog_page,
    render_admin_governance_page,
    render_admin_platform_page,
    render_admin_security_page,
    render_admin_system_status_page,
)
from src.ui.pages.transactions import (
    render_admin_data_management_page,
    render_explore_transactions_page,
    render_fraud_trends_page,
    render_test_bench_page,
    render_transactions_page,
    render_understand_model_page,
)
from src.ui.theme import (
    LOGO_PATH,
    alert_card,
    factor_bars,
    inject_theme,
    render_health_indicator,
    render_key_value_cards,
    render_service_cards,
    render_service_error_card,
    status_chip,
)

_auth_user = st.session_state.get("auth_user") or {}
_is_authenticated = bool(
    st.session_state.get("auth_token")
    and _auth_user
    and not _auth_user.get("must_change_password")
)
st.set_page_config(
    page_title="FraudLens",
    page_icon=str(LOGO_PATH) if LOGO_PATH.exists() else "🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)
inject_theme(authenticated=_is_authenticated)


def _sync_session_cookie(token: Optional[str]) -> None:
    """Synchronise le jeton JWT dans un cookie navigateur (SameSite=Lax) pour survivre au rafraîchissement F5."""
    try:
        import json as _json
        import streamlit.components.v1 as components

        if token:
            js_tok = _json.dumps(str(token))
            components.html(
                f"<script>try{{window.parent.document.cookie='fraudlens_jwt='+encodeURIComponent({js_tok})+'; path=/; SameSite=Lax';}}catch(e){{}}</script>",
                height=0,
            )
        else:
            components.html(
                "<script>try{window.parent.document.cookie='fraudlens_jwt=; path=/; max-age=0; SameSite=Lax';if(window.parent.location.pathname!=='/'){window.parent.history.replaceState(null,'','/');}}catch(e){}</script>",
                height=0,
            )
    except Exception:
        pass


def _restore_session_from_cookie() -> bool:
    """Restaure la session depuis le cookie navigateur via /auth/me si la session Streamlit est vide."""
    if st.session_state.get("auth_token") and st.session_state.get("auth_user"):
        return False
    if st.session_state.get("_skip_cookie_restore"):
        return False
    try:
        cookies = getattr(st.context, "cookies", None) or {}
        cookie_tok = cookies.get("fraudlens_jwt")
    except Exception:
        cookie_tok = None
    if not cookie_tok:
        return False
    try:
        me = ui_client.api_request(
            "GET",
            "/auth/me",
            token=str(cookie_tok),
            base_url=ui_client.get_auth_base_url(),
        )
        if isinstance(me, dict) and me.get("login") and me.get("role"):
            st.session_state["auth_token"] = str(cookie_tok)
            st.session_state["auth_user"] = me
            st.session_state["_cookie_synced_tok"] = str(cookie_tok)
            return True
    except (ApiSessionExpiredError, ApiPermissionDeniedError):
        st.session_state["_pending_clear_cookie"] = True
    except Exception:
        pass
    return False


def _clear_session(message: Optional[str] = None) -> None:
    st.session_state.pop("auth_token", None)
    st.session_state.pop("auth_user", None)
    st.session_state.pop("last_temp_admin_pw", None)
    st.session_state.pop("_cookie_synced_tok", None)
    st.session_state["_pending_clear_cookie"] = True
    st.session_state["_skip_cookie_restore"] = True
    if message:
        st.session_state["auth_notice"] = message


def _logout_and_clear(message: str = "Déconnexion effectuée.") -> None:
    token = st.session_state.get("auth_token")
    if token:
        try:
            ui_client.api_request(
                "POST",
                "/auth/logout",
                token=token,
                base_url=ui_client.get_auth_base_url(),
            )
        except Exception:
            pass
    _clear_session(message)


def _render_reauth_box(key_prefix: str) -> None:
    with st.expander("Réauthentification récente (requise pour les actions sensibles — 5 min)"):
        with st.form(f"reauth_form_{key_prefix}"):
            pw = st.text_input("Confirmez votre mot de passe administrateur", type="password", key=f"reauth_pw_{key_prefix}")
            if st.form_submit_button("Valider la réauthentification"):
                res = _call_auth("POST", "/auth/reauth", json_body={"password": pw})
                if res and res.get("reauthenticated"):
                    st.success(f"Réauthentification valide ({res.get('ttl_minutes', 5)} minutes).")


def _call_api(
    method: str,
    path: str,
    *,
    json_body: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, Any]] = None,
    base_url: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    token = st.session_state.get("auth_token")
    try:
        kwargs: Dict[str, Any] = {"token": token, "json_body": json_body, "params": params}
        if base_url is not None:
            kwargs["base_url"] = base_url
        return ui_client.api_request(method, path, **kwargs)
    except ApiSessionExpiredError as exc:
        _clear_session(f"Session expirée : {exc}")
        st.rerun()
    except ApiPermissionDeniedError as exc:
        st.error(f"Accès refusé (403) : {exc}")
        return None
    except ApiServiceUnavailableError as exc:
        render_service_error_card(
            str(exc),
            request_id=exc.request_id,
            retry_key=f"retry_cached_GET_{abs(hash(path)) % 100000}",
        )
        return None
    except ApiRequestError as exc:
        st.error(str(exc))
        if exc.request_id:
            st.caption(f"Référence support : `{exc.request_id}`")
        return None
    except Exception:
        render_service_error_card(
            "Le service est momentanément indisponible. Nouvelle tentative automatique…",
            retry_key=f"retry_cached_gen_GET_{abs(hash(path)) % 100000}",
        )
        return None


@st.cache_data(ttl=15, show_spinner=False)
def _cached_shared_admin_get(
    path: str,
    api_fn_id: int,
    base_url: str,
    _token: Optional[str],
) -> Dict[str, Any]:
    """Cache court (15 s) pour vues globales non nominatives (jamais par utilisateur)."""
    del api_fn_id
    return ui_client.api_request("GET", path, token=_token, base_url=base_url)


def _call_cached_admin_api(path: str) -> Optional[Dict[str, Any]]:
    token = st.session_state.get("auth_token")
    try:
        return _cached_shared_admin_get(
            path,
            id(ui_client.api_request),
            ui_client.get_api_base_url(),
            token,
        )
    except ApiSessionExpiredError as exc:
        _clear_session(f"Session expirée : {exc}")
        st.rerun()
    except ApiPermissionDeniedError as exc:
        st.error(f"Accès refusé (403) : {exc}")
        return None
    except ApiServiceUnavailableError as exc:
        render_service_error_card(
            str(exc),
            request_id=exc.request_id,
            retry_key=f"retry_cached_GET_{abs(hash(path)) % 100000}",
        )
        return None
    except ApiRequestError as exc:
        st.error(str(exc))
        if exc.request_id:
            st.caption(f"Référence support : `{exc.request_id}`")
        return None
    except Exception:
        render_service_error_card(
            "Le service est momentanément indisponible. Nouvelle tentative automatique…",
            retry_key=f"retry_cached_gen_GET_{abs(hash(path)) % 100000}",
        )
        return None


def _call_auth(
    method: str,
    path: str,
    *,
    json_body: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    return _call_api(method, path, json_body=json_body, params=params, base_url=ui_client.get_auth_base_url())


def _render_login_page() -> None:
    _, center_col, _ = st.columns([0.8, 2.4, 0.8])

    with center_col:
        with st.container(border=True, key="fl_login_auth_card"):
            h_logo, h_title = st.columns([0.16, 0.84], vertical_alignment="center")
            with h_logo:
                if LOGO_PATH.exists():
                    st.image(str(LOGO_PATH), width=44)
            with h_title:
                st.title("Connexion à FraudLens")
            st.caption("Sélectionnez votre espace et saisissez vos identifiants.")
            render_health_indicator(ui_client.probe_services_health())
            if ui_client.probe_demo_status():
                st.badge("Environnement de démonstration", icon=":material/science:", color="blue")
            if st.session_state.get("auth_notice"):
                st.warning(st.session_state.pop("auth_notice"))

            tab_an, tab_adm = st.tabs(["Espace analyste", "Espace administrateur"])

            with tab_an:
                show_pw_an = st.session_state.get("show_pw_analyst", False)
                with st.form("login_form"):
                    login = st.text_input("Identifiant", key="login_analyst", placeholder="Votre identifiant")
                    password = st.text_input(
                        "Mot de passe",
                        type="default" if show_pw_an else "password",
                        key="pw_analyst",
                        placeholder="Saisissez votre mot de passe",
                    )
                    submitted = st.form_submit_button("Se connecter", type="primary", use_container_width=True)
                st.toggle("Afficher le mot de passe", key="show_pw_analyst")

                if submitted:
                    if not login.strip() or not password:
                        st.error("Veuillez renseigner votre identifiant et votre mot de passe.")
                    else:
                        login_ok = False
                        with st.spinner("Connexion sécurisée en cours..."):
                            try:
                                data = ui_client.api_request(
                                    "POST",
                                    "/auth/login",
                                    json_body={"login": login, "password": password, "actor_type": "analyst"},
                                    base_url=ui_client.get_auth_base_url(),
                                )
                                st.session_state["auth_token"] = data["access_token"]
                                st.session_state["auth_user"] = data["user"]
                                st.session_state["_reset_to_home"] = True
                                login_ok = True
                            except ApiServiceUnavailableError as exc:
                                render_service_error_card(
                                    str(exc),
                                    request_id=exc.request_id,
                                    retry_key="retry_login_analyst",
                                )
                            except (ApiSessionExpiredError, ApiPermissionDeniedError, ApiRequestError) as exc:
                                st.error(str(exc))
                                if getattr(exc, "request_id", None):
                                    st.caption(f"Référence support : `{exc.request_id}`")
                            except Exception:
                                render_service_error_card(
                                    "Le service est momentanément indisponible. Nouvelle tentative automatique…",
                                    retry_key="retry_login_analyst_gen",
                                )
                        if login_ok:
                            st.rerun()

                with st.expander("Demander un compte"):
                    st.caption(
                        "Politique mot de passe : 12 caractères minimum, aucun mot de passe courant, "
                        "ne doit pas contenir votre identifiant."
                    )
                    st.warning("Avertissement : aucune donnée personnelle sensible ne doit être saisie dans la note.")
                    with st.form("register_analyst_form"):
                        reg_login = st.text_input("Identifiant souhaité (3 à 32 car.)", key="reg_login")
                        reg_name = st.text_input("Nom affiché", key="reg_name")
                        reg_pw = st.text_input("Mot de passe (12 car. min.)", type="password", key="reg_pw")
                        reg_pw2 = st.text_input("Confirmation du mot de passe", type="password", key="reg_pw2")
                        reg_note = st.text_area("Note facultative (équipe / contexte, max 200 car.)", max_chars=200, key="reg_note")
                        reg_submit = st.form_submit_button("Envoyer la demande", use_container_width=True)
                    if reg_submit:
                        if reg_pw != reg_pw2:
                            st.error("Les deux mots de passe ne correspondent pas.")
                        else:
                            try:
                                res = ui_client.api_request(
                                    "POST",
                                    "/auth/register",
                                    json_body={
                                        "login": reg_login,
                                        "display_name": reg_name,
                                        "password": reg_pw,
                                        "registration_note": reg_note or None,
                                    },
                                    base_url=ui_client.get_auth_base_url(),
                                )
                                st.success(res.get("message", "Si les informations sont valides, votre demande sera examinée."))
                            except ApiServiceUnavailableError as exc:
                                render_service_error_card(
                                    str(exc),
                                    request_id=exc.request_id,
                                    retry_key="retry_register_analyst",
                                )
                            except ApiRequestError as exc:
                                st.error(str(exc))
                                if exc.request_id:
                                    st.caption(f"Référence support : `{exc.request_id}`")
                            except Exception:
                                render_service_error_card(
                                    "Le service est momentanément indisponible. Nouvelle tentative automatique…",
                                    retry_key="retry_register_analyst_gen",
                                )

            with tab_adm:
                show_pw_adm = st.session_state.get("show_pw_admin", False)
                with st.form("login_form_admin"):
                    adm_login = st.text_input("Identifiant administrateur", key="login_admin", placeholder="Identifiant administrateur")
                    adm_password = st.text_input(
                        "Mot de passe",
                        type="default" if show_pw_adm else "password",
                        key="pw_admin",
                        placeholder="Saisissez votre mot de passe",
                    )
                    adm_submitted = st.form_submit_button(
                        "Se connecter (administrateur)",
                        type="primary",
                        use_container_width=True,
                    )
                st.toggle("Afficher le mot de passe", key="show_pw_admin")

                if adm_submitted:
                    if not adm_login.strip() or not adm_password:
                        st.error("Veuillez renseigner votre identifiant et votre mot de passe.")
                    else:
                        adm_ok = False
                        with st.spinner("Vérification administrateur en cours..."):
                            try:
                                data = ui_client.api_request(
                                    "POST",
                                    "/auth/login",
                                    json_body={"login": adm_login, "password": adm_password, "actor_type": "admin"},
                                    base_url=ui_client.get_auth_base_url(),
                                )
                                st.session_state["auth_token"] = data["access_token"]
                                st.session_state["auth_user"] = data["user"]
                                st.session_state["_reset_to_home"] = True
                                adm_ok = True
                            except ApiServiceUnavailableError as exc:
                                render_service_error_card(
                                    str(exc),
                                    request_id=exc.request_id,
                                    retry_key="retry_login_admin",
                                )
                            except (ApiSessionExpiredError, ApiPermissionDeniedError, ApiRequestError) as exc:
                                st.error(str(exc))
                                if getattr(exc, "request_id", None):
                                    st.caption(f"Référence support : `{exc.request_id}`")
                            except Exception:
                                render_service_error_card(
                                    "Le service est momentanément indisponible. Nouvelle tentative automatique…",
                                    retry_key="retry_login_admin_gen",
                                )
                        if adm_ok:
                            st.rerun()


def _render_force_password_change() -> None:
    user = st.session_state["auth_user"]
    _, center_col, _ = st.columns([1, 1.4, 1])
    with center_col:
        with st.container(border=True, key="fl_login_auth_card"):
            if LOGO_PATH.exists():
                st.image(str(LOGO_PATH), width=48)
            st.title("Changement de mot de passe obligatoire")
            st.info(
                f"Bonjour {user['login']}. Votre mot de passe doit être modifié avant d'accéder à la plateforme (12 caractères minimum)."
            )
            with st.form("force_pw_form"):
                new_pw = st.text_input("Nouveau mot de passe (12 caractères min.)", type="password")
                confirm_pw = st.text_input("Confirmation du nouveau mot de passe", type="password")
                submitted = st.form_submit_button("Mettre à jour le mot de passe", type="primary", use_container_width=True)
            if submitted:
                if new_pw != confirm_pw:
                    st.error("Les deux mots de passe ne correspondent pas.")
                    return
                res = _call_auth("POST", "/auth/change-password", json_body={"new_password": new_pw})
                if res:
                    st.session_state["auth_user"] = res["user"]
                    st.success("Mot de passe mis à jour.")
                    st.rerun()


def _render_auth_gate() -> None:
    """Point d'entrée unique hors session (connexion ou changement de mot de passe obligatoire)."""
    token = st.session_state.get("auth_token")
    user = st.session_state.get("auth_user")
    if not token or not user:
        _render_login_page()
    else:
        _render_force_password_change()


# --- Pages Analyste ----------------------------------------------------------
def _guard_analyst() -> bool:
    ok, msg = ensure_analyst_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return False
    return True


def page_analyst_alerts() -> None:
    if not _guard_analyst():
        return
    st.header("Mes alertes")
    st.caption("Analyse des transactions suspectes, scores de risque, explications SHAP et traitement des alertes.")
    user = st.session_state["auth_user"]

    f_col1, f_col2 = st.columns([1, 2])
    with f_col1:
        status_opt = st.selectbox("Filtrer par statut", ["tous", "nouvelle", "en_cours", "confirmée", "rejetée"])
    params = {} if status_opt == "tous" else {"status": status_opt}
    data = _call_api("GET", "/alerts", params=params)
    if not data:
        return
    alerts = data.get("alerts", [])
    if not alerts:
        st.info("Aucune alerte à afficher.")
        return

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Alertes affichées", len(alerts))
    k2.metric("Nouvelles", sum(1 for a in alerts if a.get("status") == "nouvelle"))
    k3.metric("En cours", sum(1 for a in alerts if a.get("status") == "en_cours"))
    k4.metric("Signalées admin", sum(1 for a in alerts if a.get("escalated")))

    df_view = pd.DataFrame([
        {
            "alert_id": a["alert_id"],
            "transaction_id": a["transaction_id"],
            "pseudonyme_client": a["customer_pseudo_id"],
            "type": a["type"],
            "montant (unités monétaires)": round(float(a["amount"]), 2),
            "score": round(float(a["score"]), 4),
            "décision": a["decision"],
            "statut": a["status"],
            "analyste": a.get("analyst") or "non attribuée",
            "signalée": "oui" if a.get("escalated") else "non",
        }
        for a in alerts
    ])
    st.dataframe(
        df_view,
        use_container_width=True,
        hide_index=True,
        column_config={
            "score": st.column_config.ProgressColumn("Score risque", min_value=0.0, max_value=1.0, format="%.4f"),
            "montant (unités monétaires)": st.column_config.NumberColumn("Montant", format="%.2f"),
        },
    )

    alert_ids = [a["alert_id"] for a in alerts]
    with f_col2:
        selected_id = st.selectbox(
            "Sélectionner une alerte",
            alert_ids,
            format_func=lambda aid: next(
                (f"Alerte #{a['alert_id']} — {a['type']} ({float(a['amount']):,.0f} u.m., score {float(a['score']):.3f})" for a in alerts if a["alert_id"] == aid),
                str(aid),
            ),
        )
    detail = _call_api("GET", f"/alerts/{selected_id}")
    if not detail:
        return

    st.subheader(f"Détail de l'alerte #{detail['alert_id']} (transaction {detail['transaction_id']})")
    alert_card(detail)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Score", f"{float(detail['score']):.4f}")
    c2.metric("Montant", f"{float(detail['amount']):,.2f} unités monétaires")
    c3.metric("Décision modèle", detail["decision"])
    c4.metric("Statut", detail["status"])

    expl = detail.get("explanation") or {}
    top_feats = expl.get("top_features") or []
    if top_feats or detail.get("explanation_text"):
        st.markdown("**3 principaux facteurs de risque :**")
        if top_feats:
            factor_bars(top_feats)
        if detail.get("explanation_text"):
            st.info(detail["explanation_text"])

    col_a, col_b = st.columns(2)
    with col_a:
        if detail["status"] == "nouvelle" and detail.get("analyst") is None:
            with st.container(border=True):
                st.markdown("**Prise en charge**")
                st.caption("Attribuez-vous cette alerte pour démarrer l'investigation.")
                if st.button("Prendre en charge cette alerte", type="primary", use_container_width=True):
                    res = _call_api("POST", f"/alerts/{selected_id}/take", json_body={})
                    if res:
                        st.success("Alerte prise en charge.")
                        st.rerun()

        if detail["status"] == "en_cours" and detail.get("analyst") == user["login"]:
            with st.container(border=True):
                st.markdown("**Confirmer la fraude**")
                st.warning("Confirmer une fraude notifiera automatiquement l'administrateur.")
                st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                confirm_comment = st.text_input("Commentaire de confirmation (optionnel)", key="conf_c")
                if st.button("Confirmer la fraude", type="primary", use_container_width=True):
                    res = _call_api("POST", f"/alerts/{selected_id}/confirm", json_body={"comment": confirm_comment or None})
                    if res:
                        st.success("Fraude confirmée et administrateur notifié.")
                        st.rerun()

    with col_b:
        if detail["status"] == "en_cours" and detail.get("analyst") == user["login"]:
            with st.container(border=True):
                st.markdown("**Rejeter ou signaler**")
                st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                rej_comment = st.text_input("Motif de rejet (obligatoire)", key="rej_c")
                if st.button("Rejeter (fausse alerte)", use_container_width=True):
                    if not rej_comment.strip():
                        st.error("Un motif est obligatoire pour rejeter.")
                    else:
                        res = _call_api("POST", f"/alerts/{selected_id}/reject", json_body={"comment": rej_comment})
                        if res:
                            st.success("Alerte rejetée.")
                            st.rerun()

                st.divider()
                esc_comment = st.text_input("Motif du signalement manuel (obligatoire)", key="esc_c")
                if st.button("Signaler à l'administrateur", use_container_width=True):
                    if not esc_comment.strip():
                        st.error("Un commentaire est obligatoire pour signaler.")
                    else:
                        res = _call_api("POST", f"/alerts/{selected_id}/escalate", json_body={"comment": esc_comment})
                        if res:
                            st.success("Signalement envoyé à l'administrateur.")
                            st.rerun()


def page_analyst_escalations() -> None:
    if not _guard_analyst():
        return
    st.header("Mes signalements")
    st.caption("Suivi des alertes confirmées ou escaladées vers l'équipe d'administration.")
    data = _call_api("GET", "/escalations/mine")
    if not data:
        return
    rows = data.get("escalations", [])
    if not rows:
        st.info("Vous n'avez aucun signalement.")
        return
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)


def page_analyst_stats() -> None:
    if not _guard_analyst():
        return
    st.header("Mes statistiques")
    st.caption("Synthèse de votre activité personnelle de traitement des alertes.")
    stats = _call_api("GET", "/stats/me")
    if not stats:
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total attribuées", stats["total"])
    c2.metric("En cours", stats["en_cours"])
    c3.metric("Fraudes confirmées", stats["confirmees"])
    c4.metric("Rejetées", stats["rejetees"])


def page_analyst_history() -> None:
    if not _guard_analyst():
        return
    st.header("Mon historique")
    st.caption("Journal chronologique de vos actions sur les alertes.")
    data = _call_api("GET", "/history/me")
    if not data:
        return
    events = data.get("events", [])
    if not events:
        st.info("Aucun événement enregistré.")
        return
    st.dataframe(pd.DataFrame(events), use_container_width=True, hide_index=True)


def page_analyst_dashboard() -> None:
    if not _guard_analyst():
        return
    st.header("Dashboard analytique")
    st.caption("Vue globale des transactions, tendances de fraude, performances du modèle XGBoost et export Power BI (en unités monétaires).")
    payload = _call_api("GET", "/analyst/analytics")
    if not payload:
        return
    bi = payload.get("bi") or {}
    gt = bi.get("global_totals") or {}
    nb_tx = int(gt.get("nb_transactions", 0))
    nb_frauds = int(gt.get("nb_frauds", 0))
    nb_legit = max(0, nb_tx - nb_frauds)
    fraud_rate = (nb_frauds / nb_tx) if nb_tx > 0 else 0.0
    total_amount = float(gt.get("total_amount", 0.0))

    al_sum = bi.get("alerts_summary") or []
    nb_suspects = sum(int(r.get("nb_alertes", r.get("count", 0))) for r in al_sum)

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Total transactions", f"{nb_tx:,}")
    k2.metric("Transactions frauduleuses", f"{nb_frauds:,}", delta=f"Légitimes : {nb_legit:,}", delta_color="off")
    k3.metric("Taux de fraude", f"{fraud_rate:.3%}")
    k4.metric("Montant total", f"{total_amount:,.0f} unités monétaires")
    k5.metric("Transactions suspectes", f"{nb_suspects:,}")

    mod = payload.get("model") or {}
    metrics = mod.get("metrics") or {}
    st.subheader("Performances du modèle actif (XGBoost)")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Modèle actif", f"{mod.get('algo', 'xgboost')} ({mod.get('model_alias', 'production')} v{mod.get('model_version', '—')})")
    m2.metric("PR-AUC Test", f"{float(metrics.get('test_pr_auc') or 0.0):.4f}")
    m3.metric("Rappel Test", f"{float(metrics.get('test_recall') or 0.0):.4f}")
    m4.metric("Précision Test", f"{float(metrics.get('test_precision') or 0.0):.4f}")

    pbi_url = os.getenv("POWERBI_EMBED_URL", "").strip()
    if pbi_url:
        st.link_button("Ouvrir le rapport Power BI", pbi_url, type="primary")

    f_type = pd.DataFrame(bi.get("fraud_by_type") or [])
    if not f_type.empty:
        types = sorted(f_type["type"].unique().tolist())
        sel = st.multiselect("Filtrer par type d'opération", options=types, default=types, key="an_bi_types")
        f_view = f_type[f_type["type"].isin(sel)] if sel else f_type
        c1, c2 = st.columns(2)
        with c1:
            with st.container(border=True):
                st.subheader("Taux de fraude par type d'opération")
                render_fraud_rate_by_type_chart(f_view)
        with c2:
            with st.container(border=True):
                st.subheader("Agrégats complets & export Power BI")
                st.dataframe(f_view, use_container_width=True, hide_index=True)
                st.download_button(
                    "Exporter CSV pour Power BI",
                    data=f_view.to_csv(index=False).encode("utf-8"),
                    file_name="fraudlens_powerbi_export.csv",
                    mime="text/csv",
                )

    perf = pd.DataFrame(bi.get("model_performance") or [])
    if not perf.empty:
        with st.container(border=True):
            st.subheader("Évolution de la précision et du rappel (étiquettes simulées)")
            render_precision_recall_chart(perf)
            st.dataframe(perf, use_container_width=True, hide_index=True)


def page_analyst_models() -> None:
    if not _guard_analyst():
        return
    st.header("Analyse des modèles ML & SHAP")
    st.caption("Modèle unique utilisé en production : XGBoost (@production), métriques détaillées et explications TreeSHAP.")
    info = _call_api("GET", "/analyst/models/info")
    bench = _call_api("GET", "/analyst/models/benchmark")

    if info:
        m = info.get("metrics") or {}
        st.subheader("Modèle retenu en production : XGBoost")
        render_key_value_cards([
            ("Algorithme", f"{info.get('algo', 'xgboost')} ({info.get('model_alias', 'production')} v{info.get('model_version', '—')})", f"{info.get('features_count', 13)} variables"),
            ("PR-AUC Validation / Test", f"{float(m.get('val_pr_auc') or 0.0):.4f} / {float(m.get('test_pr_auc') or 0.0):.4f}", "Modèle unique de production + SHAP"),
            ("Seuils actifs", f"{float(info.get('low_threshold') or 0.0):.6f} / {float(info.get('high_threshold') or 0.0):.6f}", f"v{info.get('settings_version', '—')}"),
        ])

    if not bench or not bench.get("available"):
        return

    df_all = pd.DataFrame(bench.get("models") or [])
    if not df_all.empty and "model" in df_all.columns:
        df_xgb = df_all[df_all["model"].astype(str).str.lower().str.contains("xgboost", na=False)]
        if not df_xgb.empty:
            st.subheader("Métriques détaillées de XGBoost")
            cols_show = ["model", "family", "precision", "recall", "f1_score", "roc_auc", "pr_auc", "fpr", "fnr", "train_time_s", "inference_time_ms"]
            st.dataframe(df_xgb[[c for c in cols_show if c in df_xgb.columns]], use_container_width=True, hide_index=True)

    shap_rows = bench.get("shap_importance_xgb") or []
    if shap_rows:
        with st.container(border=True):
            st.subheader("Visualisation SHAP globale (XGBoost)")
            render_shap_importance_chart(shap_rows)

    fig_files = [
        p for p in (bench.get("figures") or [])
        if os.path.exists(p) and ("shap" in os.path.basename(p).lower() or "xgb" in os.path.basename(p).lower())
    ]
    if fig_files:
        with st.expander("Graphiques SHAP (XGBoost)"):
            for fp in fig_files:
                st.image(fp, use_container_width=True)


def page_analyst_transactions() -> None:
    if not _guard_analyst():
        return
    st.header("Analyse des transactions")
    st.caption("Recherche, filtrage des transactions suspectes, scores de risque et simulation XGBoost.")
    payload = _call_api("GET", "/analyst/analytics")
    bi = (payload or {}).get("bi") or {}
    tx_rows = bi.get("fact_sample_preview") or []
    df_tx = pd.DataFrame(tx_rows)

    if not df_tx.empty:
        c1, c2, c3 = st.columns(3)
        types = sorted(df_tx["type"].dropna().unique().tolist()) if "type" in df_tx.columns else []
        sel_types = c1.multiselect("Type d'opération", options=types, default=types, key="an_tx_types")
        min_amt = c2.number_input("Montant minimum (unités monétaires)", min_value=0.0, value=0.0, key="an_tx_min_amt")
        only_fraud = c3.checkbox("Fraudes / suspectes uniquement", value=False, key="an_tx_fraud_only")

        df_f = df_tx.copy()
        if sel_types and "type" in df_f.columns:
            df_f = df_f[df_f["type"].isin(sel_types)]
        if "amount" in df_f.columns:
            df_f = df_f[df_f["amount"].astype(float) >= float(min_amt)]
        if only_fraud and "isFraud" in df_f.columns:
            df_f = df_f[df_f["isFraud"].astype(int) == 1]
        st.dataframe(df_f, use_container_width=True, hide_index=True)
    else:
        st.info("Aucun échantillon de transactions disponible.")

    st.subheader("Prédiction et explication SHAP sur une transaction")
    scenario_name = st.selectbox("Scénario prédéfini", list(BANC_ESSAI_SCENARIOS.keys()), key="an_try_scenario")
    sc = BANC_ESSAI_SCENARIOS[scenario_name]
    with st.form("analyst_model_try_form"):
        f1, f2, f3 = st.columns(3)
        step = f1.number_input("Step (heure simulée)", min_value=0, value=int(sc["step"]))
        tx_type = f2.selectbox("Type d'opération", ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"], index=["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"].index(sc["type"]))
        amount = f3.number_input("Montant (unités monétaires)", min_value=0.0, value=float(sc["amount"]))
        b1, b2, b3, b4 = st.columns(4)
        old_org = b1.number_input("Ancien solde émetteur", min_value=0.0, value=float(sc["oldbalanceOrg"]))
        new_org = b2.number_input("Nouveau solde émetteur", min_value=0.0, value=float(sc["newbalanceOrig"]))
        old_dest = b3.number_input("Ancien solde destinataire", min_value=0.0, value=float(sc["oldbalanceDest"]))
        new_dest = b4.number_input("Nouveau solde destinataire", min_value=0.0, value=float(sc["newbalanceDest"]))
        run_try = st.form_submit_button("Analyser le risque", type="primary")
    if run_try:
        res = _call_api(
            "POST",
            "/analyst/models/try",
            json_body={"step": int(step), "type": tx_type, "amount": float(amount), "oldbalanceOrg": float(old_org), "newbalanceOrig": float(new_org), "oldbalanceDest": float(old_dest), "newbalanceDest": float(new_dest)},
        )
        if res:
            r1, r2, r3 = st.columns(3)
            r1.metric("Score fraude", f"{float(res['score']):.6f}")
            r2.metric("Décision", res["decision"])
            r3.metric("Modèle", f"{res['model_alias']} v{res['model_version']}")
            if res.get("explanation_text"):
                st.info(res["explanation_text"])
            top_feats = (res.get("explanation") or {}).get("top_features") or []
            if top_feats:
                factor_bars(top_feats)


# --- Pages Administrateur ----------------------------------------------------
def _guard_admin() -> bool:
    ok, msg = ensure_admin_role(st.session_state.get("auth_user"))
    if not ok:
        st.error(msg)
        return False
    return True


def page_admin_dashboard() -> None:
    if not _guard_admin():
        return
    st.header("Tableau de bord administrateur")
    st.caption("Supervision administrative : comptes utilisateurs, sécurité et état de la plateforme.")
    sec_users = _call_auth("GET", "/admin/security/users")
    sec = _call_api("GET", "/admin/security/overview")
    sys_st = _call_api("GET", "/admin/system-status")
    notifs = _call_api("GET", "/admin/notifications", params={"unread_only": True})
    regs = _call_auth("GET", "/admin/registrations", params={"status": "pending"})

    accounts = (sec_users or {}).get("accounts") or []
    locked = (sec_users or {}).get("locked_accounts") or []
    svcs = (sys_st or {}).get("services") or []
    ok_svcs = sum(1 for s in svcs if s.get("status") == "ok")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Comptes actifs", sum(1 for u in accounts if u.get("active")))
    c2.metric("Inscriptions en attente", int((regs or {}).get("count", 0)))
    c3.metric("Comptes verrouillés", len(locked))
    c4.metric("Services opérationnels", f"{ok_svcs}/{len(svcs)}" if svcs else "—", delta=f"{(notifs or {}).get('unread_count', 0)} notif(s) non lue(s)", delta_color="off")

    if svcs:
        st.subheader("État des microservices")
        render_service_cards(svcs)

    dash = _call_api("GET", "/admin/dashboard")
    if dash:
        k = dash.get("kpis") or {}
        st.subheader("Indicateurs de supervision fraude et équipe")
        k1, k2, k3 = st.columns(3)
        k1.metric("Transactions analysées", f"{int(k.get('total_transactions', 0)):,}".replace(",", " "))
        k2.metric("Taux de fraude (échantillon)", f"{float(k.get('fraud_rate_pct', 0.0)):.4f} %")
        k3.metric("Alertes à prendre", int(k.get("alerts_to_take", 0)))
        k4, k5, k6 = st.columns(3)
        k4.metric("Fraudes signalées en attente", int(k.get("escalations_pending", 0)))
        k5.metric("Taux de confirmation des alertes", f"{float(k.get('confirmation_rate_pct', 0.0)):.1f} %")
        k6.metric("Délai moyen de traitement", f"{float(k.get('avg_handling_minutes', 0.0)):.1f} min")

        col_l, col_r = st.columns(2)
        with col_l:
            by_day = dash.get("alerts_by_day_decision") or []
            if by_day:
                with st.container(border=True):
                    st.markdown("**Volume quotidien des alertes par niveau de risque**")
                    render_alerts_by_day_chart(by_day)
        with col_r:
            funnel = dash.get("escalation_funnel") or []
            if funnel:
                with st.container(border=True):
                    st.markdown("**Entonnoir de traitement des signalements**")
                    render_escalation_funnel_chart(funnel)

        workload = dash.get("analyst_workload") or []
        if workload:
            with st.container(border=True):
                st.markdown("**Charge et délai moyen de traitement par analyste**")
                render_analyst_workload_chart(workload)
                st.dataframe(pd.DataFrame(workload), use_container_width=True, hide_index=True)

        m_col, d_col = st.columns(2)
        with m_col:
            m = dash.get("model") or {}
            with st.container(border=True):
                st.markdown("**Modèle en production**")
                st.caption(
                    f"Alias : @{m.get('model_alias', 'production')} (v{m.get('model_version', '—')}) · "
                    f"Seuils : {m.get('low_threshold', '—')} / {m.get('high_threshold', '—')}"
                )
        with d_col:
            dr = dash.get("latest_drift")
            with st.container(border=True):
                st.markdown("**Dernier rapport de dérive (Evidently)**")
                if dr:
                    st.caption(
                        f"Fenêtre : {dr.get('window_label')} · Part dérivée : {float(dr.get('drifted_share', 0.0)) * 100:.1f} % · "
                        f"Dérive jeu : {'Oui' if dr.get('dataset_drift') else 'Non'}"
                    )
                else:
                    st.caption("Aucun rapport de dérive enregistré.")

    logs = ((sec or {}).get("access_logs") or [])[:15]
    if logs:
        st.subheader("Derniers événements d'accès et de sécurité")
        st.dataframe(pd.DataFrame(logs), use_container_width=True, hide_index=True)


def page_admin_escalations() -> None:
    if not _guard_admin():
        return
    st.header("Fraudes signalées (boîte de réception)")
    st.caption("Traitement des fraudes confirmées et des signalements manuels envoyés par les analystes.")
    data = _call_api("GET", "/admin/escalations")
    if not data:
        return
    rows = data.get("escalations", [])
    if not rows:
        st.info("Aucun signalement reçu.")
        return

    e1, e2, e3 = st.columns(3)
    e1.metric("Total signalements", len(rows))
    e2.metric("À traiter", sum(1 for r in rows if r.get("status") != "traitée"))
    e3.metric("Clôturés", sum(1 for r in rows if r.get("status") == "traitée"))

    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    esc_ids = [r["escalation_id"] for r in rows]
    sel_id = st.selectbox("Signalement à traiter", esc_ids)
    sel_row = next(r for r in rows if r["escalation_id"] == sel_id)

    c1, c2 = st.columns(2)
    with c1:
        if sel_row["status"] == "reçue":
            with st.container(border=True):
                st.markdown(f"**Prise en charge du signalement #{sel_id}**")
                st.caption(f"Alerte #{sel_row.get('alert_id')} · Signalé par {sel_row.get('reported_by_login', '—')}")
                if st.button("Prendre en charge (en_traitement)", type="primary", use_container_width=True):
                    res = _call_api("POST", f"/admin/escalations/{sel_id}/take")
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
                res = _call_api(
                    "POST",
                    f"/admin/escalations/{sel_id}/handle",
                    json_body={"admin_decision": decision, "admin_comment": comment},
                )
                if res:
                    st.success("Signalement traité.")
                    st.rerun()


def page_admin_alerts() -> None:
    if not _guard_admin():
        return
    st.header("Toutes les alertes et réaffectation")
    st.caption("Supervision globale de la file d'alertes et réattribution entre analystes actifs.")
    data = _call_api("GET", "/alerts", params={"limit": 200})
    users_data = _call_api("GET", "/admin/users")
    if not data:
        return
    alerts = data.get("alerts", [])
    st.dataframe(pd.DataFrame(alerts), use_container_width=True, hide_index=True)
    if alerts and users_data:
        active_analysts = [u["login"] for u in users_data.get("users", []) if u["active"]]
        with st.form("reassign_form"):
            st.subheader("Réaffecter une alerte")
            r1, r2 = st.columns(2)
            aid = r1.selectbox("Alerte à réaffecter", [a["alert_id"] for a in alerts])
            target = r2.selectbox("Nouvel analyste", active_analysts)
            st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
            comment = st.text_input("Motif (optionnel)")
            if st.form_submit_button("Réaffecter", type="primary"):
                res = _call_api("POST", f"/alerts/{aid}/reassign", json_body={"analyst": target, "comment": comment or None})
                if res:
                    st.success("Alerte réaffectée.")
                    st.rerun()


def page_admin_registrations() -> None:
    if not _guard_admin():
        return
    st.header("Demandes d'inscription (analystes)")
    st.caption("Validation ou rejet des demandes de création de comptes analyste.")
    _render_reauth_box("registrations")

    status_filter = st.selectbox("Statut", ["pending", "rejected", "active", "all"], key="reg_status_filter")
    data = _call_auth("GET", "/admin/registrations", params={"status": status_filter})
    regs = (data or {}).get("registrations") or []
    if regs:
        st.dataframe(pd.DataFrame(regs), use_container_width=True, hide_index=True)
    else:
        st.info("Aucune demande pour ce filtre.")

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
                    res = _call_auth("POST", f"/admin/registrations/{selected_id}/approve")
                    if res:
                        st.success(f"Compte '{res['login']}' approuvé ({res['role']}).")
                        st.rerun()
        with c_rej:
            with st.form("reject_reg_form"):
                st.markdown("**Rejet motivé**")
                reason = st.text_input("Motif de rejet obligatoire (3 car. min.)")
                if st.form_submit_button("Rejeter la demande", use_container_width=True):
                    res = _call_auth("POST", f"/admin/registrations/{selected_id}/reject", json_body={"reason": reason})
                    if res:
                        st.warning(f"Demande #{selected_id} rejetée.")
                        st.rerun()


def page_admin_users() -> None:
    if not _guard_admin():
        return
    h_left, h_right = st.columns([3, 1], vertical_alignment="center")
    with h_left:
        st.header("Gestion des utilisateurs")
        st.caption("Table unique des comptes : ajoutez via le bouton en haut, modifiez ou supprimez directement par ligne.")
    with h_right:
        if st.button("➕ Ajouter un utilisateur", type="primary", use_container_width=True, key="btn_open_add_user"):
            st.session_state["show_add_user_panel"] = not st.session_state.get("show_add_user_panel", False)

    _render_reauth_box("users")

    if st.session_state.get("last_temp_admin_pw"):
        tmp_info = st.session_state.pop("last_temp_admin_pw")
        st.warning(
            f"Mot de passe temporaire généré une seule fois pour `{tmp_info['login']}` "
            f"(changement obligatoire à la 1re connexion) : `{tmp_info['password']}`"
        )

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
                res = _call_auth(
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

    data = _call_auth("GET", "/admin/users")
    all_users = (data or {}).get("users") or []
    users = [u for u in all_users if u.get("role") != "admin"]
    if not users:
        st.info("Aucun utilisateur trouvé.")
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
                    active_opt = st.selectbox(
                        "Statut actif",
                        ["inchangé", "activer", "désactiver"],
                        key=f"edit_act_{edit_id}",
                    )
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
                        res = _call_auth("PATCH", f"/admin/users/{edit_id}", json_body=payload)
                        if res:
                            st.session_state.pop("editing_user_id", None)
                            st.success("Compte mis à jour.")
                            st.rerun()

    del_id = st.session_state.get("deleting_user_id")
    if del_id is not None:
        target_del = next((u for u in users if int(u["analyst_id"]) == int(del_id)), None)
        if target_del:
            with st.container(border=True):
                st.warning(f"Confirmer la suppression définitive de `{target_del['login']}` (#{del_id}) ? (Impossible sur le dernier admin, réauth requise).")
                d1, d2 = st.columns(2)
                if d1.button("Confirmer la suppression", type="primary", key=f"confirm_del_{del_id}", use_container_width=True):
                    res = _call_auth("DELETE", f"/admin/users/{del_id}")
                    if res:
                        st.session_state.pop("deleting_user_id", None)
                        st.success("Compte supprimé.")
                        st.rerun()
                if d2.button("Annuler", key=f"cancel_del_{del_id}", use_container_width=True):
                    st.session_state.pop("deleting_user_id", None)
                    st.rerun()


def page_admin_security() -> None:
    if not _guard_admin():
        return
    st.header("Gestion de la sécurité")
    st.caption("Supervision des connexions, tentatives échouées, comptes verrouillés, sessions révoquées et journaux d'activité.")
    sec_users = _call_auth("GET", "/admin/security/users")
    sec = _call_api("GET", "/admin/security/overview")
    if not sec_users and not sec:
        return
    accounts = (sec_users or {}).get("accounts") or []
    locked = (sec_users or {}).get("locked_accounts") or []
    failed = (sec_users or {}).get("failed_attempts_accounts") or []

    s1, s2, s3, s4 = st.columns(4)
    s1.metric("Comptes enregistrés", len(accounts))
    s2.metric("Comptes verrouillés", len(locked))
    s3.metric("Comptes avec échecs", len(failed))
    s4.metric("Jetons révoqués actifs", int((sec_users or {}).get("active_revocations", 0)))

    t1, t2, t3 = st.tabs(["Journal d'accès & sécurité (access_log)", "Comptes verrouillés & échecs", "Journal d'audit alertes (alert_events)"])
    with t1:
        logs = (sec or {}).get("access_logs") or []
        if logs:
            st.dataframe(pd.DataFrame(logs), use_container_width=True, hide_index=True)
        else:
            st.info("Aucune entrée dans access_log.")
    with t2:
        if locked:
            st.subheader("Comptes actuellement verrouillés")
            st.dataframe(pd.DataFrame(locked), use_container_width=True, hide_index=True)
        if failed:
            st.subheader("Comptes avec tentatives échouées")
            st.dataframe(pd.DataFrame(failed), use_container_width=True, hide_index=True)
        if not locked and not failed:
            st.info("Aucun compte verrouillé ni tentative échouée en cours.")
    with t3:
        ev = _call_api("GET", "/audit/alert-events")
        if ev:
            st.dataframe(pd.DataFrame(ev.get("events", [])), use_container_width=True, hide_index=True)


def page_admin_audit() -> None:
    if not _guard_admin():
        return
    st.header("Journaux d'audit et d'accès RGPD")
    st.caption("Traçabilité immuable des transitions d'alertes et des accès aux ressources sensibles.")
    t1, t2 = st.tabs(["Journal d'audit alertes (alert_events)", "Journal d'accès RGPD (access_log)"])
    with t1:
        ev = _call_api("GET", "/audit/alert-events")
        if ev:
            st.dataframe(pd.DataFrame(ev.get("events", [])), use_container_width=True, hide_index=True)
    with t2:
        logs = _call_api("GET", "/audit/access-log")
        if logs:
            st.dataframe(pd.DataFrame(logs.get("logs", [])), use_container_width=True, hide_index=True)


def page_admin_settings() -> None:
    if not _guard_admin():
        return
    st.header("Seuils et capacité de l'équipe")
    st.caption("Calibrage opérationnel des seuils de décision sans effet rétroactif sur les alertes passées.")
    _render_reauth_box("settings")
    cur = _call_api("GET", "/admin/settings")
    active = (cur or {}).get("active_settings") or {}
    low_cur = float(active.get("low_threshold", 0.98))
    high_cur = float(active.get("high_threshold", 0.99))

    render_key_value_cards([
        ("Configuration active", f"v{active.get('version', '—')}", str(active.get("reason") or "Seuils en vigueur")),
        ("Seuil bas (vérifier)", f"{low_cur:.6f}", "Déclenche une alerte à vérifier"),
        ("Seuil haut (bloquer)", f"{high_cur:.6f}", "Déclenche un blocage simulé"),
    ])

    col_sim, col_app = st.columns(2)
    with col_sim:
        with st.form("sim_settings_form"):
            st.subheader("Simuler la capacité")
            low_val = st.number_input("Seuil bas (vérifier)", min_value=0.0001, max_value=0.9999, value=low_cur, format="%.6f")
            high_val = st.number_input("Seuil haut (bloquer)", min_value=0.0001, max_value=0.9999, value=high_cur, format="%.6f")
            n_analysts = st.number_input("Nombre d'analystes", min_value=1, value=2)
            per_day = st.number_input("Alertes / analyste / jour", min_value=1, value=30)
            sim_btn = st.form_submit_button("Simuler la capacité", use_container_width=True)
        if sim_btn:
            sim = _call_api(
                "POST",
                "/admin/settings/simulate",
                json_body={
                    "low_threshold": low_val,
                    "high_threshold": high_val,
                    "analyst_count": int(n_analysts),
                    "alerts_per_analyst_day": int(per_day),
                },
            )
            if sim:
                render_key_value_cards([
                    ("Seuil bas proposé", f"{float(sim.get('proposed_low_threshold', low_val)):.6f}", None),
                    ("Alertes / jour estimées", f"{float(sim.get('expected_alerts_per_day', 0.0)):.1f}", f"Capacité équipe : {int(n_analysts) * int(per_day)} / jour"),
                    ("Précision validation", f"{float(sim.get('val_precision', 0.0)):.2%}" if sim.get("val_precision") is not None else "—", "Estimée sur validation"),
                    ("Rappel validation", f"{float(sim.get('val_recall', 0.0)):.2%}" if sim.get("val_recall") is not None else "—", "Estimé sur validation"),
                ])
                with st.expander("Détails JSON de la simulation"):
                    st.json(sim)

    with col_app:
        with st.form("apply_settings_form"):
            st.subheader("Appliquer de nouveaux seuils")
            apply_low = st.number_input("Nouveau seuil bas", min_value=0.0001, max_value=0.9999, value=low_cur, format="%.6f")
            apply_high = st.number_input("Nouveau seuil haut", min_value=0.0001, max_value=0.9999, value=high_cur, format="%.6f")
            reason = st.text_input("Motif obligatoire")
            if st.form_submit_button("Appliquer les seuils", type="primary", use_container_width=True):
                res = _call_api(
                    "POST",
                    "/admin/settings",
                    json_body={"low_threshold": apply_low, "high_threshold": apply_high, "reason": reason},
                )
                if res:
                    st.success(f"Seuils appliqués (version {res['version']}).")
                    st.rerun()


def page_admin_model() -> None:
    if not _guard_admin():
        return
    st.header("Modèle en production")
    st.caption("Modèle unique verrouillé automatiquement sur la meilleure performance de validation (lecture seule).")
    info = _call_api("GET", "/model/info")
    if not info:
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Algorithme", f"{info.get('algo', '—')} ({info.get('feature_config') or '—'})")
    c2.metric("Version active", f"{info.get('model_alias', '—')} v{info.get('model_version', '—')}")
    c3.metric("Variables", str(info.get("features_count", len(info.get("active_features") or []))))
    c4.metric("Seuils actifs", f"v{info.get('settings_version', '—')}")

    t1, t2 = st.columns(2)
    t1.metric("Seuil bas (vérifier)", f"{float(info.get('low_threshold', 0.0)):.6f}")
    t2.metric("Seuil haut (bloquer)", f"{float(info.get('high_threshold', 0.0)):.6f}")

    metrics = info.get("metrics") or {}
    if any(v is not None for v in metrics.values()):
        st.subheader("Métriques d'évaluation (validation & test)")
        m1, m2, m3, m4 = st.columns(4)
        if metrics.get("val_pr_auc") is not None:
            m1.metric("PR-AUC Validation", f"{float(metrics['val_pr_auc']):.4f}")
        if metrics.get("test_pr_auc") is not None:
            ci_lo = metrics.get("test_pr_auc_ci_low")
            ci_hi = metrics.get("test_pr_auc_ci_high")
            delta_ci = f"IC 95 % [{float(ci_lo):.4f}, {float(ci_hi):.4f}]" if ci_lo is not None and ci_hi is not None else None
            m2.metric("PR-AUC Test", f"{float(metrics['test_pr_auc']):.4f}", delta=delta_ci, delta_color="off")
        if metrics.get("test_recall") is not None:
            m3.metric("Rappel Test", f"{float(metrics['test_recall']):.4f}")
        if metrics.get("test_precision") is not None:
            m4.metric("Précision Test", f"{float(metrics['test_precision']):.4f}")
        if metrics.get("test_business_cost") is not None:
            st.caption(
                f"Coût métier test : {float(metrics['test_business_cost']):,.2f} unités monétaires | "
                f"Source seuils : {info.get('thresholds_source', '—')} | "
                f"Run MLflow : `{info.get('run_id', '—')}`"
            )

    with st.expander("Variables d'entrée du modèle"):
        feats = info.get("active_features") or []
        st.dataframe(pd.DataFrame({"variable": feats}), use_container_width=True, hide_index=True)

    latest_dec = info.get("latest_decision")
    if latest_dec:
        st.subheader("Décision de sélection automatique (journal immuable)")
        d1, d2, d3, d4 = st.columns(4)
        d1.metric("Action", str(latest_dec.get("action", "—")))
        d2.metric("Faux positifs val", str(latest_dec.get("val_fp", "—")))
        d3.metric("Inférence val", f"{float(latest_dec.get('inference_ms', 0.0)):.1f} ms")
        d4.metric("TreeSHAP exact", "Oui" if latest_dec.get("exact_explainability") else "Non")
        st.caption(
            f"Décision #{latest_dec.get('decision_id')} ({latest_dec.get('decided_at')}) — {latest_dec.get('reason')}"
        )


def page_admin_benchmark() -> None:
    if not _guard_admin():
        return
    st.header("Comparaison expérimentale des modèles")
    st.caption(
        "Benchmark sur le même découpage temporel (train <= 400, validation 401..550, test > 550) "
        "avec les 13 variables officielles et optimisation XGBoost."
    )
    data = _call_api("GET", "/admin/models/benchmark")
    if not data or not data.get("available"):
        st.info("Aucun benchmark généré. Exécutez `python -m src.models.benchmark_study`.")
        return

    models_rows = data.get("models") or []
    df_all = pd.DataFrame(models_rows)
    if df_all.empty:
        st.info("Aucune métrique disponible.")
        return

    ds = data.get("dataset") or {}
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Train (<= 400)", f"{int(ds.get('train_rows', 0)):,}", delta=f"{int(ds.get('train_frauds', 0))} fraudes", delta_color="off")
    k2.metric("Validation (401..550)", f"{int(ds.get('val_rows', 0)):,}", delta=f"{int(ds.get('val_frauds', 0))} fraudes", delta_color="off")
    k3.metric("Test (> 550)", f"{int(ds.get('test_rows', 0)):,}", delta=f"{int(ds.get('test_frauds', 0))} fraudes", delta_color="off")
    k4.metric("Déséquilibre", f"1 : {ds.get('imbalance_ratio', '—')}", delta="Négatifs / Fraudes", delta_color="off")

    f1, f2 = st.columns([2, 1])
    selected_models = f1.multiselect(
        "Filtrer les modèles",
        options=df_all["model"].tolist(),
        default=df_all["model"].tolist(),
        key="bench_models_filter",
    )
    metric_choice = f2.selectbox(
        "Métrique du graphique",
        ["pr_auc", "roc_auc", "f1_score", "precision", "recall", "accuracy", "fpr", "fnr", "train_time_s", "inference_time_ms"],
        key="bench_metric_filter",
    )

    df_view = df_all[df_all["model"].isin(selected_models)] if selected_models else df_all
    st.subheader("Tableau comparatif (jeu de Test)")
    cols_show = [
        "rank", "model", "family", "accuracy", "precision", "recall",
        "f1_score", "roc_auc", "pr_auc", "fpr", "fnr", "train_time_s", "inference_time_ms",
    ]
    st.dataframe(df_view[[c for c in cols_show if c in df_view.columns]], use_container_width=True, hide_index=True)

    with st.container(border=True):
        st.subheader(f"Comparaison dynamique : {metric_choice}")
        if not df_view.empty and metric_choice in df_view.columns:
            st.bar_chart(df_view.set_index("model")[metric_choice], color="#2563EB")

    opt = data.get("xgboost_optimization") or {}
    best_p = opt.get("best_params") or {}
    st.subheader("Modèle retenu & optimisation XGBoost")
    render_key_value_cards([
        ("Modèle de production", "XGBoost (@production)", "Inférence ~11 ms sur 9 830 tx + TreeSHAP exact"),
        ("Seuil F1 optimal (val)", f"{float(opt.get('optimal_f1_threshold_val', 0.0)):.6f}", "Précision test 100 %, Rappel 94,02 %"),
        ("Seuil précision >= 90 %", f"{float(opt.get('precision90_threshold_val', 0.0)):.6f}", "Compromis rappel élevé"),
    ])
    if best_p:
        with st.expander("Hyperparamètres XGBoost optimisés"):
            st.json(opt)

    shap_rows = data.get("shap_importance_xgb") or []
    if shap_rows:
        with st.container(border=True):
            st.subheader("Explications TreeSHAP globales (XGBoost)")
            render_shap_importance_chart(shap_rows)


def page_admin_drift() -> None:
    if not _guard_admin():
        return
    st.header("Surveillance du modèle (dérive & performance)")
    st.caption("Suivi Evidently de la dérive des variables/scores et évolution journalière de la performance.")
    st.info(
        "La dérive des données (changement de distribution des variables ou des scores) "
        "n'est pas la dérive de performance (baisse du rappel ou de la précision) : "
        "une dérive des variables peut survenir sans dégrader la frontière de décision, "
        "et inversement une dérive de concept peut dégrader les performances sans dérive des variables."
    )

    drift_data = _call_api("GET", "/admin/drift")
    reports = (drift_data or {}).get("reports", [])
    with st.container(border=True):
        st.subheader("Rapports de dérive Evidently")
        if reports:
            df_rep = pd.DataFrame([
                {
                    "report_id": r["report_id"],
                    "date": r["created_at"],
                    "référence": r["reference_window"],
                    "fenêtre_courante": r["window_label"],
                    "part_en_dérive": f"{float(r['drifted_share']):.2%}",
                    "dérive_jeu": "OUI" if r["dataset_drift"] else "NON",
                    "dérive_scores": "OUI" if r["score_drift"] else "NON",
                    "rapport_html": r["report_path"],
                }
                for r in reports
            ])
            st.dataframe(df_rep, use_container_width=True, hide_index=True)
        else:
            st.info("Aucun rapport de dérive enregistré pour le moment.")

    perf_data = _call_api("GET", "/admin/performance")
    perf_rows = (perf_data or {}).get("performance", [])
    with st.container(border=True):
        st.subheader("Évolution journalière du rappel et de la précision (étiquettes simulées)")
        st.caption(f"Source des étiquettes : {(perf_data or {}).get('labels_note', 'étiquettes simulées')}")
        if perf_rows:
            perf_df = pd.DataFrame(perf_rows)
            render_precision_recall_chart(perf_df)
            st.dataframe(perf_df, use_container_width=True, hide_index=True)
        else:
            st.info("Aucune métrique journalière disponible.")


def page_analyst_try() -> None:
    if not _guard_analyst():
        return
    st.header("Banc d'essai (simulation sans écriture)")
    st.caption("Testez le scoring et l'explicabilité TreeSHAP en direct sans écrire dans la base ni le lac de données.")
    scenario_name = st.selectbox("Scénario prédéfini (modifiable)", list(BANC_ESSAI_SCENARIOS.keys()))
    sc = BANC_ESSAI_SCENARIOS[scenario_name]

    with st.form("model_try_form"):
        f1, f2, f3 = st.columns(3)
        step = f1.number_input("Step (heure simulée)", min_value=0, value=int(sc["step"]))
        tx_type = f2.selectbox("Type d'opération", ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"], index=["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"].index(sc["type"]))
        amount = f3.number_input("Montant (unités monétaires)", min_value=0.0, value=float(sc["amount"]))

        b1, b2, b3, b4 = st.columns(4)
        old_org = b1.number_input("Ancien solde émetteur (unités monétaires)", min_value=0.0, value=float(sc["oldbalanceOrg"]))
        new_org = b2.number_input("Nouveau solde émetteur (unités monétaires)", min_value=0.0, value=float(sc["newbalanceOrig"]))
        old_dest = b3.number_input("Ancien solde destinataire (unités monétaires)", min_value=0.0, value=float(sc["oldbalanceDest"]))
        new_dest = b4.number_input("Nouveau solde destinataire (unités monétaires)", min_value=0.0, value=float(sc["newbalanceDest"]))
        run_try = st.form_submit_button("Évaluer la transaction", type="primary")

    if run_try:
        res = _call_api(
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
            c1, c2, c3 = st.columns(3)
            c1.metric("Score fraude", f"{float(res['score']):.6f}")
            c2.metric("Décision", res["decision"])
            c3.metric("Modèle", f"{res['model_alias']} v{res['model_version']}")
            if res.get("explanation_text"):
                st.info(res["explanation_text"])
            top_feats = (res.get("explanation") or {}).get("top_features") or []
            if top_feats:
                factor_bars(top_feats)


def page_admin_bi() -> None:
    if not _guard_admin():
        return
    st.header("Tableau de bord métier (BI)")
    st.caption(
        "Équivalent intégré à Apache Superset sur le schéma PostgreSQL 'mart'. "
        "Les totaux globaux utilisent les agrégats complets ; le détail factuel porte sur un échantillon de 10 000 transactions (en unités monétaires)."
    )
    data = _call_cached_admin_api("/admin/bi/overview")
    if not data:
        return

    gt = data.get("global_totals") or {}
    g1, g2, g3, g4 = st.columns(4)
    g1.metric("Transactions (agrégats complets)", f"{int(gt.get('nb_transactions', 0)):,}")
    g2.metric("Fraudes (agrégats complets)", f"{int(gt.get('nb_frauds', 0)):,}")
    g3.metric("Volume total (unités monétaires)", f"{float(gt.get('total_amount', 0.0)):,.0f}")
    g4.metric("Montant exposé fraude (unités monétaires)", f"{float(gt.get('fraud_amount', 0.0)):,.0f}")

    c1, c2 = st.columns(2)
    with c1:
        with st.container(border=True):
            st.subheader("Taux de fraude et montants exposés par type (agrégats complets)")
            f_type = pd.DataFrame(data.get("fraud_by_type") or [])
            if not f_type.empty:
                render_fraud_rate_by_type_chart(f_type)
                st.dataframe(f_type, use_container_width=True, hide_index=True)
            else:
                st.info("Exportez le mart vers PostgreSQL (`python -m src.mart.export_mart_to_postgres`).")
    with c2:
        with st.container(border=True):
            st.subheader("Taux par tranche temporelle et type (Cube complet)")
            cube = pd.DataFrame(data.get("cube_by_type_period") or [])
            if not cube.empty:
                cube["taux_fraude"] = cube["nb_frauds"] / cube["nb_transactions"].clip(lower=1)
                st.dataframe(cube, use_container_width=True, hide_index=True)
            else:
                st.info("Aucune donnée de cube disponible dans le schéma `mart`.")

    c3, c4 = st.columns(2)
    with c3:
        with st.container(border=True):
            st.subheader("Alertes par décision et statut")
            al_sum = pd.DataFrame(data.get("alerts_summary") or [])
            if not al_sum.empty:
                st.dataframe(al_sum, use_container_width=True, hide_index=True)
            else:
                st.info("Aucune alerte enregistrée.")
    with c4:
        with st.container(border=True):
            st.subheader("Signalements traités et activité par analyste (ID uniquement)")
            esc_d = pd.DataFrame(data.get("escalations_daily") or [])
            if not esc_d.empty:
                st.dataframe(esc_d, use_container_width=True, hide_index=True)
            an_act = pd.DataFrame(data.get("analyst_activity") or [])
            if not an_act.empty:
                st.dataframe(an_act, use_container_width=True, hide_index=True)
            if esc_d.empty and an_act.empty:
                st.info("Aucun signalement ou activité analyste clôturée.")

    with st.container(border=True):
        st.subheader("Performance par jour (étiquettes simulées)")
        perf = pd.DataFrame(data.get("model_performance") or [])
        if not perf.empty:
            render_precision_recall_chart(perf)
            st.dataframe(perf, use_container_width=True, hide_index=True)
        else:
            st.info("Aucune métrique journalière disponible.")

    s_stats = data.get("sample_stats") or {}
    st.subheader("Détail transactions — échantillon de 10 000 transactions")
    st.caption(
        f"Échantillon exporté : {int(s_stats.get('fact_sample_count', 0)):,} lignes dans `mart.fact_transactions` "
        f"| {int(s_stats.get('dim_customer_count', 0)):,} clients correspondants dans `mart.dim_customer` (jointure vérifiée)."
    )
    prev = pd.DataFrame(data.get("fact_sample_preview") or [])
    if not prev.empty:
        st.dataframe(prev, use_container_width=True, hide_index=True)


def page_admin_catalog() -> None:
    if not _guard_admin():
        return
    st.header("Catalogue des données")
    st.caption("Inventaire et lignage des tables Delta Lake et PostgreSQL.")
    st.caption(
        "OpenMetadata n'est pas déployé dans cet environnement : catalogue léger généré automatiquement "
        "depuis Delta Lake, PostgreSQL et docs/data_dictionary.md."
    )
    c_btn, _ = st.columns([1, 3])
    if c_btn.button("Actualiser le catalogue", type="primary"):
        res = _call_api("POST", "/admin/catalog/refresh")
        if res:
            st.success(f"Catalogue actualisé ({res.get('tables_count', 0)} tables, {res.get('columns_count', 0)} colonnes).")
            st.rerun()

    c1, c2 = st.columns(2)
    layer_filter = c1.selectbox("Couche", ["toutes", "bronze", "silver", "gold", "mart", "operationnel"])
    pii_filter = c2.selectbox("Classification RGPD", ["toutes", "personnelle", "pseudonymisée", "non personnelle"])
    params: Dict[str, str] = {}
    if layer_filter != "toutes":
        params["layer"] = layer_filter
    if pii_filter != "toutes":
        params["pii"] = pii_filter

    data = _call_api("GET", "/admin/catalog", params=params)
    if not data:
        return
    tables_df = pd.DataFrame(data.get("tables") or [])
    cols_df = pd.DataFrame(data.get("columns") or [])

    t1, t2, t3 = st.columns(3)
    t1.metric("Tables inventoriées", len(tables_df))
    t2.metric("Colonnes listées", len(cols_df))
    pii_pers = int((cols_df["pii_classification"] == "personnelle").sum()) if not cols_df.empty else 0
    t3.metric("Colonnes personnelles", pii_pers)

    st.subheader("Tables et lignage")
    if not tables_df.empty:
        st.dataframe(tables_df, use_container_width=True, hide_index=True)
    else:
        st.info("Aucune table enregistrée dans le catalogue.")

    st.subheader("Colonnes et classification RGPD")
    if not cols_df.empty:
        st.dataframe(cols_df, use_container_width=True, hide_index=True)


def page_admin_governance() -> None:
    if not _guard_admin():
        return
    st.header("Gouvernance RGPD")
    st.caption("Politique de rétention des couches Delta Lake, effacement pseudonymisé et journaux de conformité.")
    _render_reauth_box("governance")
    data = _call_api("GET", "/admin/governance", params={"limit": 100})
    if not data:
        return

    if data.get("legal_basis"):
        st.caption(data["legal_basis"])
    policy = data.get("policy") or {}
    p1, p2, p3, p4 = st.columns(4)
    p1.metric("Rétention Bronze (jours)", policy.get("bronze_days", "-"))
    p2.metric("Rétention CDC Bronze (jours)", policy.get("cdc_bronze_days", "-"))
    p3.metric("Rétention Quarantaine (jours)", policy.get("quarantine_days", "-"))
    p4.metric("Rétention Rapports (jours)", policy.get("reports_days", "-"))

    g_left, g_right = st.columns(2)
    with g_left:
        with st.container(border=True):
            st.subheader("Politique de rétention et purge Delta")
            b1, b2 = st.columns(2)
            if b1.button("Simuler la rétention (DRY-RUN)", use_container_width=True):
                res = _call_api("POST", "/admin/governance/retention", json_body={"apply": False})
                if res:
                    st.info(res.get("details", "Simulation effectuée."))
                    st.rerun()
            apply_confirm = b2.checkbox("Confirmer la purge physique (DELETE + VACUUM)", key="retention_apply_chk")
            if b2.button("Exécuter la rétention (--apply)", use_container_width=True):
                if not apply_confirm:
                    st.warning("Cochez la confirmation avant d'appliquer la purge.")
                else:
                    res = _call_api("POST", "/admin/governance/retention", json_body={"apply": True})
                    if res:
                        st.success(res.get("details", "Purge appliquée."))
                        st.rerun()

    with g_right:
        st.subheader("Droit à l'effacement client")
        st.caption(
            "L'identifiant saisi n'est jamais journalisé ni stocké en clair (seule son empreinte HMAC-SHA256 est conservée). "
            "Limite documentée : alert_events et escalation_events restent immuables dans PostgreSQL."
        )
        with st.form("rgpd_erase_form"):
            cust_id = st.text_input("Identifiant client à effacer", type="password")
            confirm_erase = st.checkbox("Je confirme l'effacement irréversible des couches Bronze/Silver/Gold/Mart et l'anonymisation des alertes.")
            if st.form_submit_button("Effacer ce client", type="primary"):
                if not cust_id.strip():
                    st.error("Saisissez un identifiant client.")
                elif not confirm_erase:
                    st.error("Cochez la case de confirmation.")
                else:
                    res = _call_api("POST", "/admin/governance/erase", json_body={"customer_id": cust_id.strip()})
                    if res:
                        st.success(f"Effacement exécuté (empreinte {res.get('target_hash', '')[:16]}...).")
                        st.json(res.get("affected_counts") or {})

    st.subheader("Journal des opérations RGPD (`governance_events`)")
    ev_df = pd.DataFrame(data.get("events") or [])
    if not ev_df.empty:
        st.dataframe(ev_df, use_container_width=True, hide_index=True)
    else:
        st.info("Aucun événement de gouvernance enregistré.")

    st.subheader("Journal d'accès (`access_log`)")
    acc_df = pd.DataFrame(data.get("access_log") or [])
    if not acc_df.empty:
        st.dataframe(acc_df, use_container_width=True, hide_index=True)


def page_admin_system_status() -> None:
    if not _guard_admin():
        return
    st.header("État du système")
    st.caption("Santé en direct des microservices, voie rapide, modèle actif, dérive et exécutions batch.")
    data = _call_api("GET", "/admin/system-status")
    if not data:
        return

    st.subheader("Micro-services")
    svcs = data.get("services") or []
    if svcs:
        render_service_cards(svcs)
        with st.expander("Vue tabulaire des microservices"):
            st.dataframe(pd.DataFrame(svcs), use_container_width=True, hide_index=True)

    st.subheader("Voie rapide, modèle actif, alertes et stockage")
    mod = data.get("model") or {}
    pend = data.get("pending_alerts") or {}
    fp = data.get("fast_path_metric") or {}
    disk = data.get("disk") or {}
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Modèle actif", f"{mod.get('model_alias', '—')} v{mod.get('model_version', '—')}")
    k2.metric(
        "Seuils actifs",
        f"v{mod.get('settings_version', '—')}",
        delta=f"{float(mod.get('low_threshold') or 0.0):.4f} / {float(mod.get('high_threshold') or 0.0):.4f}",
        delta_color="off",
    )
    k3.metric(
        "Alertes en attente",
        int(pend.get("total_en_attente", 0)),
        delta=f"{int(pend.get('nouvelle', 0))} nouvelles | {int(pend.get('en_cours', 0))} en cours",
        delta_color="off",
    )
    k4.metric(
        "Retard Kafka (voie rapide)",
        int(fp.get("kafka_lag", 0)) if fp else 0,
        delta=f"{float(fp.get('throughput_tps', 0.0)):.1f} tx/s" if fp else "aucun lot récent",
        delta_color="off",
    )
    k5.metric(
        "Espace disque libre",
        f"{float(disk.get('free_gb', 0.0)):.2f} Go" if disk else "—",
        delta=f"/ {float(disk.get('total_gb', 0.0)):.1f} Go" if disk else "indisponible",
        delta_color="off",
    )

    c_left, c_right = st.columns(2)
    with c_left:
        with st.container(border=True):
            st.subheader("Dernier rapport de dérive")
            ld = data.get("latest_drift")
            if ld:
                render_key_value_cards([
                    ("Fenêtre", str(ld.get("window_label") or "—"), str(ld.get("created_at") or "")[:19]),
                    ("Part en dérive", f"{float(ld.get('drifted_share') or 0.0):.2%}", "Variables Evidently"),
                    ("Dérive jeu", "Oui" if ld.get("dataset_drift") else "Non", None),
                ])
            else:
                st.info("Aucun rapport de dérive disponible.")

    with c_right:
        with st.container(border=True):
            st.subheader("Liens externes (lus depuis .env)")
            links = data.get("links") or {}
            l1, l2, l3 = st.columns(3)
            if links.get("grafana_url"):
                l1.link_button("Ouvrir Grafana", links["grafana_url"], use_container_width=True)
            if links.get("airflow_url"):
                l2.link_button("Ouvrir Airflow", links["airflow_url"], use_container_width=True)
            if links.get("superset_url"):
                l3.link_button("Ouvrir Superset", links["superset_url"], use_container_width=True)
            else:
                st.caption("Superset : non déployé (voir la page « Tableau de bord métier (BI) »).")

    st.subheader("Dernières exécutions du DAG / batch (`batch_runs`)")
    runs_df = pd.DataFrame(data.get("latest_batch_runs") or [])
    if not runs_df.empty:
        st.dataframe(runs_df, use_container_width=True, hide_index=True)
    else:
        st.info("Aucune exécution batch enregistrée.")


def page_account() -> None:
    st.header("Mon compte")
    st.caption("Informations personnelles, sécurité du mot de passe et gestion de session.")
    user = st.session_state["auth_user"]
    me_info = _call_auth("GET", "/auth/me") or user
    render_key_value_cards([
        ("Identifiant", str(me_info.get("login", user["login"])), str(me_info.get("display_name") or "—")),
        ("Rôle", str(me_info.get("role", user["role"])), "Attribution gérée côté serveur"),
        ("Dernière connexion", str(me_info.get("last_login_at") or "—")[:19], None),
        ("Mot de passe modifié", str(me_info.get("password_changed_at") or "—")[:19], None),
    ])

    with st.form("change_pw_form"):
        st.subheader("Modifier mon mot de passe")
        cur_pw = st.text_input("Mot de passe actuel", type="password")
        new_pw = st.text_input("Nouveau mot de passe (12 caractères min.)", type="password")
        confirm_pw = st.text_input("Confirmation", type="password")
        if st.form_submit_button("Changer le mot de passe", type="primary"):
            if new_pw != confirm_pw:
                st.error("Les deux mots de passe ne correspondent pas.")
            else:
                res = _call_auth(
                    "POST",
                    "/auth/change-password",
                    json_body={"current_password": cur_pw, "new_password": new_pw},
                )
                if res:
                    st.session_state["auth_user"] = res["user"]
                    st.success("Mot de passe modifié.")

    if st.button("Se déconnecter (révoquer le jeton)", key="account_logout_btn"):
        _logout_and_clear("Session révoquée et fermée.")
        st.rerun()


_ADMIN_PLATFORM_PAGE = None


# --- Wrappers Analyste (menu structuré) ---
def nav_analyst_mes_alertes() -> None:
    render_analyst_alerts_page(call_api_fn=_call_api)


def nav_analyst_mes_signalements() -> None:
    render_analyst_escalations_page(call_api_fn=_call_api)


def nav_analyst_explorer_transactions() -> None:
    render_explore_transactions_page(role="analyst", call_api_fn=_call_api)


def nav_analyst_tendances_fraude() -> None:
    render_fraud_trends_page(role="analyst", call_api_fn=_call_api)


def nav_analyst_comprendre_modele() -> None:
    render_understand_model_page(call_api_fn=_call_api)


def nav_analyst_banc_dessai() -> None:
    render_test_bench_page(call_api_fn=_call_api)


def nav_analyst_mon_activite() -> None:
    render_analyst_activity_page(call_api_fn=_call_api)


def nav_analyst_mon_compte() -> None:
    render_account_page(role="analyst", call_auth_fn=_call_auth, logout_fn=_logout_and_clear)


# --- Wrappers Administrateur (menu structuré) ---
def nav_admin_pilotage() -> None:
    render_admin_pilotage_page(call_api_fn=_call_api, platform_page=_ADMIN_PLATFORM_PAGE)


def nav_admin_etat_systeme() -> None:
    render_admin_system_status_page(call_api_fn=_call_api)


def nav_admin_fraudes_signalees() -> None:
    render_admin_escalations_page(call_api_fn=_call_api)


def nav_admin_toutes_alertes() -> None:
    render_admin_all_alerts_page(call_api_fn=_call_api, call_auth_fn=_call_auth)


def nav_admin_explorer_transactions() -> None:
    render_explore_transactions_page(role="admin", call_api_fn=_call_api)


def nav_admin_tendances_fraude() -> None:
    render_fraud_trends_page(role="admin", call_api_fn=_call_api)


def nav_admin_gestion_donnees() -> None:
    render_admin_data_management_page(call_api_fn=_call_api)


def nav_admin_utilisateurs() -> None:
    render_admin_users_page(call_auth_fn=_call_auth, reauth_box_fn=_render_reauth_box)


def nav_admin_demandes_inscription() -> None:
    render_admin_registrations_page(call_auth_fn=_call_auth, reauth_box_fn=_render_reauth_box)


def nav_admin_activite_equipe() -> None:
    render_admin_team_activity_page(call_api_fn=_call_api)


def nav_admin_securite_journaux() -> None:
    render_admin_security_page(call_api_fn=_call_api, call_auth_fn=_call_auth)


def nav_admin_catalogue_donnees() -> None:
    render_admin_catalog_page(call_api_fn=_call_api)


def nav_admin_conformite_rgpd() -> None:
    render_admin_governance_page(call_api_fn=_call_api, reauth_box_fn=_render_reauth_box)


def nav_admin_mon_compte() -> None:
    render_account_page(role="admin", call_auth_fn=_call_auth, logout_fn=_logout_and_clear)


# Alias conservés pour compatibilité des tests existants avant PARTIE 2
def nav_analyst_fraudes() -> None:
    render_analyst_frauds_page(call_api_fn=_call_api)


def nav_analyst_transactions() -> None:
    render_transactions_page(role="analyst", call_api_fn=_call_api)


def nav_analyst_activite() -> None:
    render_analyst_activity_page(call_api_fn=_call_api)


def nav_admin_fraudes() -> None:
    render_admin_frauds_page(call_api_fn=_call_api, call_auth_fn=_call_auth, reauth_box_fn=_render_reauth_box)


def nav_admin_transactions() -> None:
    render_transactions_page(role="admin", call_api_fn=_call_api)


def nav_admin_equipe() -> None:
    render_admin_team_page(call_api_fn=_call_api, call_auth_fn=_call_auth, reauth_box_fn=_render_reauth_box)


def nav_admin_plateforme() -> None:
    render_admin_platform_page(call_api_fn=_call_api, call_auth_fn=_call_auth, reauth_box_fn=_render_reauth_box)


_ALL_URL_PATHS = (
    "pilotage",
    "etat-systeme",
    "fraudes-signalees",
    "toutes-les-alertes",
    "admin-explorer-transactions",
    "admin-gestion-donnees",
    "utilisateurs",
    "demandes-inscription",
    "activite-equipe",
    "securite-journaux",
    "catalogue-donnees",
    "admin-mon-compte",
    "mes-alertes",
    "mes-signalements",
    "explorer-transactions",
    "tendances-fraude",
    "comprendre-modele",
    "banc-dessai",
    "mon-activite",
    "mon-compte",
)


def main() -> None:
    global _ADMIN_PLATFORM_PAGE
    if _restore_session_from_cookie():
        st.rerun()

    clear_cookie_now = bool(st.session_state.pop("_pending_clear_cookie", False))
    if clear_cookie_now:
        _sync_session_cookie(None)

    token = st.session_state.get("auth_token")
    user = st.session_state.get("auth_user")
    if not token or not user or user.get("must_change_password"):
        # Enregistre les routes connues en mode masqué pour éviter "Page not found" lors d'un F5 sur une sous-URL.
        # La page par défaut n'utilise pas url_path="connexion" afin de rester sur "/" et éviter un 404 à la reconnexion.
        login_default = st.Page(_render_auth_gate, title="Connexion à FraudLens", default=True)
        login_pages = [login_default] + [
            st.Page(_render_auth_gate, title="Connexion à FraudLens", url_path=p) for p in _ALL_URL_PATHS
        ]
        nav_login = st.navigation(login_pages, position="hidden")
        if clear_cookie_now and not user:
            st.switch_page(login_default)
        nav_login.run()
        return

    st.session_state.pop("_skip_cookie_restore", None)
    if st.session_state.get("_cookie_synced_tok") != token:
        _sync_session_cookie(str(token))
        st.session_state["_cookie_synced_tok"] = str(token)

    render_top_bar(user, call_auth_fn=_call_auth, logout_fn=_logout_and_clear)

    if user["role"] == "admin":
        unread, pending_cnt = get_admin_badge_counts(str(token))
        esc_title = f"Fraudes signalées ({unread})" if unread > 0 else "Fraudes signalées"
        reg_title = f"Demandes d'inscription ({pending_cnt})" if pending_cnt > 0 else "Demandes d'inscription"
        home_page = st.Page(nav_admin_pilotage, title="Pilotage", url_path="pilotage", icon=":material/dashboard:", default=True)
        _ADMIN_PLATFORM_PAGE = st.Page(nav_admin_etat_systeme, title="État du système", url_path="etat-systeme", icon=":material/dns:")
        sections: Dict[str, List[Any]] = {
            "SUPERVISION": [
                home_page,
                _ADMIN_PLATFORM_PAGE,
            ],
            "FRAUDE": [
                st.Page(nav_admin_fraudes_signalees, title=esc_title, url_path="fraudes-signalees", icon=":material/notification_important:"),
                st.Page(nav_admin_toutes_alertes, title="Toutes les alertes", url_path="toutes-les-alertes", icon=":material/list_alt:"),
            ],
            "TRANSACTIONS": [
                st.Page(nav_admin_explorer_transactions, title="Explorer les transactions", url_path="admin-explorer-transactions", icon=":material/search:"),
                st.Page(nav_admin_gestion_donnees, title="Gestion des données", url_path="admin-gestion-donnees", icon=":material/database:"),
            ],
            "ÉQUIPE": [
                st.Page(nav_admin_utilisateurs, title="Utilisateurs", url_path="utilisateurs", icon=":material/manage_accounts:"),
                st.Page(nav_admin_demandes_inscription, title=reg_title, url_path="demandes-inscription", icon=":material/person_add:"),
                st.Page(nav_admin_activite_equipe, title="Activité de l'équipe", url_path="activite-equipe", icon=":material/groups:"),
            ],
            "GOUVERNANCE": [
                st.Page(nav_admin_securite_journaux, title="Sécurité et journaux", url_path="securite-journaux", icon=":material/shield:"),
                st.Page(nav_admin_catalogue_donnees, title="Catalogue des données", url_path="catalogue-donnees", icon=":material/menu_book:"),
            ],
            "MON ESPACE": [
                st.Page(nav_admin_mon_compte, title="Mon compte", url_path="admin-mon-compte", icon=":material/person:"),
            ],
        }
    else:
        home_page = st.Page(nav_analyst_mes_alertes, title="Mes alertes", url_path="mes-alertes", icon=":material/gpp_maybe:", default=True)
        sections = {
            "FRAUDE": [
                home_page,
                st.Page(nav_analyst_mes_signalements, title="Mes signalements", url_path="mes-signalements", icon=":material/flag:"),
            ],
            "TRANSACTIONS": [
                st.Page(nav_analyst_explorer_transactions, title="Explorer les transactions", url_path="explorer-transactions", icon=":material/search:"),
                st.Page(nav_analyst_tendances_fraude, title="Tendances de fraude", url_path="tendances-fraude", icon=":material/trending_up:"),
            ],
            "MODÈLE": [
                st.Page(nav_analyst_comprendre_modele, title="Comprendre le modèle", url_path="comprendre-modele", icon=":material/psychology:"),
                st.Page(nav_analyst_banc_dessai, title="Banc d'essai", url_path="banc-dessai", icon=":material/science:"),
            ],
            "MON ESPACE": [
                st.Page(nav_analyst_mon_activite, title="Mon activité", url_path="mon-activite", icon=":material/bar_chart:"),
                st.Page(nav_analyst_mon_compte, title="Mon compte", url_path="mon-compte", icon=":material/person:"),
            ],
        }

    nav = st.navigation(sections)
    if st.session_state.pop("_reset_to_home", False):
        st.switch_page(home_page)
    nav.run()


if __name__ == "__main__":
    main()
