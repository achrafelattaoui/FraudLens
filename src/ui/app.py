"""Interface utilisateur Streamlit FraudLens (`python -m streamlit run src/ui/app.py`).

Aucune logique métier ni accès direct à la base : l'authentification passe par
`FRAUDLENS_AUTH_URL` et les appels métier par `FRAUDLENS_API_URL`.
Le jeton JWT est conservé uniquement en session (`st.session_state`), jamais dans l'URL.
"""

from typing import Any, Dict, List, Optional

import pandas as pd
import streamlit as st

from src.ui import client as ui_client
from src.ui.client import (
    BANC_ESSAI_SCENARIOS,
    ApiPermissionDeniedError,
    ApiRequestError,
    ApiSessionExpiredError,
    ensure_admin_role,
)

st.set_page_config(page_title="FraudLens", page_icon="🛡️", layout="wide")


def _clear_session(message: Optional[str] = None) -> None:
    st.session_state.pop("auth_token", None)
    st.session_state.pop("auth_user", None)
    st.session_state.pop("last_temp_admin_pw", None)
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
    except ApiRequestError as exc:
        st.error(str(exc))
        return None
    except Exception as exc:
        st.error(f"API indisponible : {exc}")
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
    except ApiRequestError as exc:
        st.error(str(exc))
        return None
    except Exception as exc:
        st.error(f"API indisponible : {exc}")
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
    st.title("FraudLens — Connexion")
    if st.session_state.get("auth_notice"):
        st.warning(st.session_state.pop("auth_notice"))

    tab_an, tab_adm = st.tabs(["Espace analyste", "Espace administrateur"])

    with tab_an:
        with st.form("login_form"):
            login = st.text_input("Identifiant", key="login_analyst")
            password = st.text_input("Mot de passe", type="password", key="pw_analyst")
            submitted = st.form_submit_button("Se connecter", type="primary")

        if submitted:
            try:
                data = ui_client.api_request(
                    "POST",
                    "/auth/login",
                    json_body={"login": login, "password": password, "actor_type": "analyst"},
                    base_url=ui_client.get_auth_base_url(),
                )
                st.session_state["auth_token"] = data["access_token"]
                st.session_state["auth_user"] = data["user"]
                st.rerun()
            except Exception as exc:
                st.error(str(exc))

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
                reg_submit = st.form_submit_button("Envoyer la demande")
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
                    except Exception as exc:
                        st.error(str(exc))

    with tab_adm:
        with st.form("login_form_admin"):
            adm_login = st.text_input("Identifiant administrateur", key="login_admin")
            adm_password = st.text_input("Mot de passe", type="password", key="pw_admin")
            adm_submitted = st.form_submit_button("Se connecter (administrateur)", type="primary")

        if adm_submitted:
            try:
                data = ui_client.api_request(
                    "POST",
                    "/auth/login",
                    json_body={"login": adm_login, "password": adm_password, "actor_type": "admin"},
                    base_url=ui_client.get_auth_base_url(),
                )
                st.session_state["auth_token"] = data["access_token"]
                st.session_state["auth_user"] = data["user"]
                st.rerun()
            except Exception as exc:
                st.error(str(exc))


def _render_force_password_change() -> None:
    user = st.session_state["auth_user"]
    st.title("Changement de mot de passe obligatoire")
    st.info(
        f"Bonjour {user['login']}. Votre mot de passe doit être modifié avant d'accéder à la plateforme (12 caractères minimum)."
    )
    with st.form("force_pw_form"):
        new_pw = st.text_input("Nouveau mot de passe (12 caractères min.)", type="password")
        confirm_pw = st.text_input("Confirmation du nouveau mot de passe", type="password")
        submitted = st.form_submit_button("Mettre à jour le mot de passe", type="primary")
    if submitted:
        if new_pw != confirm_pw:
            st.error("Les deux mots de passe ne correspondent pas.")
            return
        res = _call_auth("POST", "/auth/change-password", json_body={"new_password": new_pw})
        if res:
            st.session_state["auth_user"] = res["user"]
            st.success("Mot de passe mis à jour.")
            st.rerun()


# --- Pages Analyste ----------------------------------------------------------
def page_analyst_alerts() -> None:
    st.header("Mes alertes")
    user = st.session_state["auth_user"]
    status_opt = st.selectbox("Filtrer par statut", ["tous", "nouvelle", "en_cours", "confirmée", "rejetée"])
    params = {} if status_opt == "tous" else {"status": status_opt}
    data = _call_api("GET", "/alerts", params=params)
    if not data:
        return
    alerts = data.get("alerts", [])
    if not alerts:
        st.info("Aucune alerte à afficher.")
        return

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
    st.dataframe(df_view, use_container_width=True, hide_index=True)

    alert_ids = [a["alert_id"] for a in alerts]
    selected_id = st.selectbox("Sélectionner une alerte", alert_ids)
    detail = _call_api("GET", f"/alerts/{selected_id}")
    if not detail:
        return

    st.subheader(f"Détail de l'alerte #{detail['alert_id']} (transaction {detail['transaction_id']})")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Score", f"{float(detail['score']):.4f}")
    c2.metric("Montant", f"{float(detail['amount']):,.2f} unités monétaires")
    c3.metric("Décision modèle", detail["decision"])
    c4.metric("Statut", detail["status"])
    st.caption(f"Pseudonyme client (RGPD) : `{detail['customer_pseudo_id']}`")

    expl = detail.get("explanation") or {}
    top_feats = expl.get("top_features") or []
    if top_feats:
        st.markdown("**3 principaux facteurs de risque :**")
        st.dataframe(pd.DataFrame(top_feats[:3]), use_container_width=True, hide_index=True)
    if detail.get("explanation_text"):
        st.info(detail["explanation_text"])

    col_a, col_b = st.columns(2)
    with col_a:
        if detail["status"] == "nouvelle" and detail.get("analyst") is None:
            if st.button("Prendre en charge cette alerte", type="primary"):
                res = _call_api("POST", f"/alerts/{selected_id}/take", json_body={})
                if res:
                    st.success("Alerte prise en charge.")
                    st.rerun()

        if detail["status"] == "en_cours" and detail.get("analyst") == user["login"]:
            st.warning("Confirmer une fraude notifiera automatiquement l'administrateur.")
            st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
            confirm_comment = st.text_input("Commentaire de confirmation (optionnel)", key="conf_c")
            if st.button("Confirmer la fraude", type="primary"):
                res = _call_api("POST", f"/alerts/{selected_id}/confirm", json_body={"comment": confirm_comment or None})
                if res:
                    st.success("Fraude confirmée et administrateur notifié.")
                    st.rerun()

    with col_b:
        if detail["status"] == "en_cours" and detail.get("analyst") == user["login"]:
            st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
            rej_comment = st.text_input("Motif de rejet (obligatoire)", key="rej_c")
            if st.button("Rejeter (fausse alerte)"):
                if not rej_comment.strip():
                    st.error("Un motif est obligatoire pour rejeter.")
                else:
                    res = _call_api("POST", f"/alerts/{selected_id}/reject", json_body={"comment": rej_comment})
                    if res:
                        st.success("Alerte rejetée.")
                        st.rerun()

            esc_comment = st.text_input("Motif du signalement manuel (obligatoire)", key="esc_c")
            if st.button("Signaler à l'administrateur"):
                if not esc_comment.strip():
                    st.error("Un commentaire est obligatoire pour signaler.")
                else:
                    res = _call_api("POST", f"/alerts/{selected_id}/escalate", json_body={"comment": esc_comment})
                    if res:
                        st.success("Signalement envoyé à l'administrateur.")
                        st.rerun()


def page_analyst_escalations() -> None:
    st.header("Mes signalements")
    data = _call_api("GET", "/escalations/mine")
    if not data:
        return
    rows = data.get("escalations", [])
    if not rows:
        st.info("Vous n'avez aucun signalement.")
        return
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)


def page_analyst_stats() -> None:
    st.header("Mes statistiques")
    stats = _call_api("GET", "/stats/me")
    if not stats:
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total attribuées", stats["total"])
    c2.metric("En cours", stats["en_cours"])
    c3.metric("Fraudes confirmées", stats["confirmees"])
    c4.metric("Rejetées", stats["rejetees"])


def page_analyst_history() -> None:
    st.header("Mon historique")
    data = _call_api("GET", "/history/me")
    if not data:
        return
    events = data.get("events", [])
    if not events:
        st.info("Aucun événement enregistré.")
        return
    st.dataframe(pd.DataFrame(events), use_container_width=True, hide_index=True)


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
    stats = _call_cached_admin_api("/stats")
    notifs = _call_api("GET", "/admin/notifications", params={"unread_only": True})
    if stats:
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Total alertes", stats["total"])
        c2.metric("Nouvelles", stats["by_status"].get("nouvelle", 0))
        c3.metric("En cours", stats["by_status"].get("en_cours", 0))
        c4.metric("Notifications non lues", notifs.get("unread_count", 0) if notifs else 0)
        if stats.get("workload"):
            st.subheader("Charge par analyste")
            st.dataframe(pd.DataFrame(stats["workload"]), use_container_width=True, hide_index=True)


def page_admin_escalations() -> None:
    if not _guard_admin():
        return
    st.header("Fraudes signalées (boîte de réception)")
    data = _call_api("GET", "/admin/escalations")
    if not data:
        return
    rows = data.get("escalations", [])
    if not rows:
        st.info("Aucun signalement reçu.")
        return
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    esc_ids = [r["escalation_id"] for r in rows]
    sel_id = st.selectbox("Signalement à traiter", esc_ids)
    sel_row = next(r for r in rows if r["escalation_id"] == sel_id)

    c1, c2 = st.columns(2)
    with c1:
        if sel_row["status"] == "reçue":
            if st.button("Prendre en charge (en_traitement)", type="primary"):
                res = _call_api("POST", f"/admin/escalations/{sel_id}/take")
                if res:
                    st.success("Signalement pris en charge.")
                    st.rerun()
    with c2:
        if sel_row["status"] != "traitée":
            with st.form("handle_esc_form"):
                decision = st.selectbox("Décision administrateur", ["blocage_confirmé", "classée_sans_suite", "à_investiguer"])
                st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
                comment = st.text_input("Commentaire administrateur (obligatoire)")
                submit = st.form_submit_button("Clôturer le signalement", type="primary")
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
    data = _call_api("GET", "/alerts", params={"limit": 200})
    users_data = _call_api("GET", "/admin/users")
    if not data:
        return
    alerts = data.get("alerts", [])
    st.dataframe(pd.DataFrame(alerts), use_container_width=True, hide_index=True)
    if alerts and users_data:
        active_analysts = [u["login"] for u in users_data.get("users", []) if u["active"]]
        with st.form("reassign_form"):
            aid = st.selectbox("Alerte à réaffecter", [a["alert_id"] for a in alerts])
            target = st.selectbox("Nouvel analyste", active_analysts)
            st.caption("RGPD : ne saisissez aucun identifiant ou nom dans les commentaires libres.")
            comment = st.text_input("Motif (optionnel)")
            if st.form_submit_button("Réaffecter"):
                res = _call_api("POST", f"/alerts/{aid}/reassign", json_body={"analyst": target, "comment": comment or None})
                if res:
                    st.success("Alerte réaffectée.")
                    st.rerun()


def page_admin_registrations() -> None:
    if not _guard_admin():
        return
    st.header("Demandes d'inscription (analystes)")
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
            if st.button("Approuver au rôle analyste", type="primary"):
                res = _call_auth("POST", f"/admin/registrations/{selected_id}/approve")
                if res:
                    st.success(f"Compte '{res['login']}' approuvé ({res['role']}).")
                    st.rerun()
        with c_rej:
            with st.form("reject_reg_form"):
                reason = st.text_input("Motif de rejet obligatoire (3 car. min.)")
                if st.form_submit_button("Rejeter la demande"):
                    res = _call_auth("POST", f"/admin/registrations/{selected_id}/reject", json_body={"reason": reason})
                    if res:
                        st.warning(f"Demande #{selected_id} rejetée.")
                        st.rerun()


def page_admin_users() -> None:
    if not _guard_admin():
        return
    st.header("Gestion des utilisateurs")
    st.info(
        "Règles administrateur appliquées par le serveur : maximum 3 administrateurs actifs ; "
        "impossible de désactiver, rétrograder ou supprimer le dernier administrateur actif ; "
        "aucune modification de son propre rôle ou statut."
    )
    _render_reauth_box("users")

    if st.session_state.get("last_temp_admin_pw"):
        tmp_info = st.session_state.pop("last_temp_admin_pw")
        st.warning(
            f"Mot de passe temporaire généré une seule fois pour `{tmp_info['login']}` "
            f"(changement obligatoire à la 1re connexion) : `{tmp_info['password']}`"
        )

    data = _call_auth("GET", "/admin/users")
    if data:
        st.dataframe(pd.DataFrame(data.get("users", [])), use_container_width=True, hide_index=True)

    c_an, c_adm = st.columns(2)
    with c_an:
        st.subheader("Créer un analyste")
        with st.form("create_user_form"):
            new_login = st.text_input("Login analyste")
            new_name = st.text_input("Nom affiché")
            new_pw = st.text_input("Mot de passe initial (12 caractères min.)", type="password")
            must_chg = st.checkbox("Exiger le changement de mot de passe à la première connexion", value=True)
            if st.form_submit_button("Créer l'analyste"):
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
                    st.success(f"Analyste '{res['login']}' créé.")
                    st.rerun()

    with c_adm:
        st.subheader("Créer un administrateur (réauthentification requise)")
        with st.form("create_admin_form"):
            adm_login = st.text_input("Login administrateur")
            adm_name = st.text_input("Nom affiché administrateur")
            if st.form_submit_button("Créer l'administrateur", type="primary"):
                res = _call_auth(
                    "POST",
                    "/admin/users/admins",
                    json_body={"login": adm_login, "display_name": adm_name or None},
                )
                if res:
                    st.session_state["last_temp_admin_pw"] = {
                        "login": res["user"]["login"],
                        "password": res["temporary_password"],
                    }
                    st.rerun()

    if data and data.get("users"):
        st.subheader("Modifier un compte")
        with st.form("edit_user_form"):
            target_id = st.selectbox("Compte", [u["analyst_id"] for u in data["users"]])
            active_opt = st.selectbox("Statut actif", ["inchangé", "activer", "désactiver"])
            role_opt = st.selectbox("Rôle (réauth requise si modifié)", ["inchangé", "analyst", "admin"])
            reset_pw = st.text_input("Réinitialiser le mot de passe (optionnel, 12 car. min.)", type="password")
            if st.form_submit_button("Appliquer"):
                payload: Dict[str, Any] = {}
                if active_opt != "inchangé":
                    payload["active"] = active_opt == "activer"
                if role_opt != "inchangé":
                    payload["role"] = role_opt
                if reset_pw:
                    payload["reset_password"] = reset_pw
                if payload:
                    res = _call_auth("PATCH", f"/admin/users/{target_id}", json_body=payload)
                    if res:
                        st.success("Compte mis à jour.")
                        st.rerun()


def page_admin_audit() -> None:
    if not _guard_admin():
        return
    st.header("Journaux d'audit et d'accès RGPD")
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
    _render_reauth_box("settings")
    cur = _call_api("GET", "/admin/settings")
    active = (cur or {}).get("active_settings") or {}
    low_cur = float(active.get("low_threshold", 0.98))
    high_cur = float(active.get("high_threshold", 0.99))
    st.write(f"Version active : `{active.get('version')}` | seuil bas=`{low_cur:.6f}` | seuil haut=`{high_cur:.6f}`")

    with st.form("sim_settings_form"):
        low_val = st.number_input("Seuil bas (vérifier)", min_value=0.0001, max_value=0.9999, value=low_cur, format="%.6f")
        high_val = st.number_input("Seuil haut (bloquer)", min_value=0.0001, max_value=0.9999, value=high_cur, format="%.6f")
        n_analysts = st.number_input("Nombre d'analystes", min_value=1, value=2)
        per_day = st.number_input("Alertes / analyste / jour", min_value=1, value=30)
        sim_btn = st.form_submit_button("Simuler la capacité")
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
            st.json(sim)

    with st.form("apply_settings_form"):
        apply_low = st.number_input("Nouveau seuil bas", min_value=0.0001, max_value=0.9999, value=low_cur, format="%.6f")
        apply_high = st.number_input("Nouveau seuil haut", min_value=0.0001, max_value=0.9999, value=high_cur, format="%.6f")
        reason = st.text_input("Motif obligatoire")
        if st.form_submit_button("Appliquer les seuils", type="primary"):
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
    st.markdown(
        """
        <style>
        div[data-testid="stMetricValue"] { font-size: 1.25rem !important; line-height: 1.3 !important; }
        div[data-testid="stMetricLabel"] { font-size: 0.82rem !important; }
        div[data-testid="stMetricDelta"] { font-size: 0.78rem !important; }
        </style>
        """,
        unsafe_allow_html=True,
    )
    st.header("Modèle en production")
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


def page_admin_drift() -> None:
    if not _guard_admin():
        return
    st.header("Surveillance du modèle (dérive & performance)")
    st.info(
        "La dérive des données (changement de distribution des variables ou des scores) "
        "n'est pas la dérive de performance (baisse du rappel ou de la précision) : "
        "une dérive des variables peut survenir sans dégrader la frontière de décision, "
        "et inversement une dérive de concept peut dégrader les performances sans dérive des variables."
    )

    drift_data = _call_api("GET", "/admin/drift")
    reports = (drift_data or {}).get("reports", [])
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
    st.subheader("Évolution journalière du rappel et de la précision (étiquettes simulées)")
    st.caption(f"Source des étiquettes : {(perf_data or {}).get('labels_note', 'étiquettes simulées')}")
    if perf_rows:
        perf_df = pd.DataFrame(perf_rows)
        cols_chart = [c for c in ("recall", "precision") if c in perf_df.columns]
        if cols_chart and "day_index" in perf_df.columns:
            st.line_chart(perf_df.set_index("day_index")[cols_chart])
        st.dataframe(perf_df, use_container_width=True, hide_index=True)
    else:
        st.info("Aucune métrique journalière disponible.")


def page_admin_try() -> None:
    if not _guard_admin():
        return
    st.header("Banc d'essai (simulation sans écriture)")
    scenario_name = st.selectbox("Scénario prédéfini (modifiable)", list(BANC_ESSAI_SCENARIOS.keys()))
    sc = BANC_ESSAI_SCENARIOS[scenario_name]

    with st.form("model_try_form"):
        step = st.number_input("Step (heure simulée)", min_value=0, value=int(sc["step"]))
        tx_type = st.selectbox("Type d'opération", ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"], index=["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"].index(sc["type"]))
        amount = st.number_input("Montant (unités monétaires)", min_value=0.0, value=float(sc["amount"]))
        old_org = st.number_input("Ancien solde émetteur (unités monétaires)", min_value=0.0, value=float(sc["oldbalanceOrg"]))
        new_org = st.number_input("Nouveau solde émetteur (unités monétaires)", min_value=0.0, value=float(sc["newbalanceOrig"]))
        old_dest = st.number_input("Ancien solde destinataire (unités monétaires)", min_value=0.0, value=float(sc["oldbalanceDest"]))
        new_dest = st.number_input("Nouveau solde destinataire (unités monétaires)", min_value=0.0, value=float(sc["newbalanceDest"]))
        run_try = st.form_submit_button("Évaluer la transaction", type="primary")

    if run_try:
        res = _call_api(
            "POST",
            "/model/try",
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
                st.dataframe(pd.DataFrame(top_feats), use_container_width=True, hide_index=True)


def page_admin_bi() -> None:
    if not _guard_admin():
        return
    st.header("Tableau de bord métier (BI)")
    st.caption(
        "Équivalent intégré à Apache Superset sur le schéma PostgreSQL 'mart' (avec Grafana pour le suivi temps réel). "
        "Les totaux globaux ci-dessous sont calculés sur les agrégats complets ; le détail factuel porte sur un échantillon de 10 000 transactions. "
        "Toutes les sommes sont en unités monétaires."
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
        st.subheader("Taux de fraude et montants exposés par type (agrégats complets)")
        f_type = pd.DataFrame(data.get("fraud_by_type") or [])
        if not f_type.empty:
            st.bar_chart(f_type.set_index("type")["fraud_rate"])
            st.dataframe(f_type, use_container_width=True, hide_index=True)
        else:
            st.info("Exportez le mart vers PostgreSQL (`python -m src.mart.export_mart_to_postgres`).")
    with c2:
        st.subheader("Taux par tranche temporelle et type (Cube complet)")
        cube = pd.DataFrame(data.get("cube_by_type_period") or [])
        if not cube.empty:
            cube["taux_fraude"] = cube["nb_frauds"] / cube["nb_transactions"].clip(lower=1)
            st.dataframe(cube, use_container_width=True, hide_index=True)
        else:
            st.info("Aucune donnée de cube disponible dans le schéma `mart`.")

    c3, c4 = st.columns(2)
    with c3:
        st.subheader("Alertes par décision et statut")
        al_sum = pd.DataFrame(data.get("alerts_summary") or [])
        if not al_sum.empty:
            st.dataframe(al_sum, use_container_width=True, hide_index=True)
        else:
            st.info("Aucune alerte enregistrée.")
    with c4:
        st.subheader("Signalements traités et activité par analyste (ID uniquement)")
        esc_d = pd.DataFrame(data.get("escalations_daily") or [])
        if not esc_d.empty:
            st.dataframe(esc_d, use_container_width=True, hide_index=True)
        an_act = pd.DataFrame(data.get("analyst_activity") or [])
        if not an_act.empty:
            st.dataframe(an_act, use_container_width=True, hide_index=True)
        if esc_d.empty and an_act.empty:
            st.info("Aucun signalement ou activité analyste clôturée.")

    st.subheader("Performance par jour (étiquettes simulées)")
    perf = pd.DataFrame(data.get("model_performance") or [])
    if not perf.empty:
        st.line_chart(perf.set_index("day_index")[["precision", "recall"]])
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
    st.caption(
        "OpenMetadata n'est pas déployé dans cet environnement : catalogue léger généré automatiquement "
        "depuis Delta Lake, PostgreSQL et docs/data_dictionary.md."
    )
    if st.button("Actualiser le catalogue"):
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
    _render_reauth_box("governance")
    data = _call_api("GET", "/admin/governance", params={"limit": 100})
    if not data:
        return

    st.caption(data.get("legal_basis") or "")
    policy = data.get("policy") or {}
    p1, p2, p3, p4 = st.columns(4)
    p1.metric("Rétention Bronze (jours)", policy.get("bronze_days", "-"))
    p2.metric("Rétention CDC Bronze (jours)", policy.get("cdc_bronze_days", "-"))
    p3.metric("Rétention Quarantaine (jours)", policy.get("quarantine_days", "-"))
    p4.metric("Rétention Rapports (jours)", policy.get("reports_days", "-"))

    st.subheader("Politique de rétention et purge Delta")
    b1, b2 = st.columns(2)
    if b1.button("Simuler la rétention (DRY-RUN)"):
        res = _call_api("POST", "/admin/governance/retention", json_body={"apply": False})
        if res:
            st.info(res.get("details", "Simulation effectuée."))
            st.rerun()
    apply_confirm = b2.checkbox("Confirmer la purge physique (DELETE + VACUUM)", key="retention_apply_chk")
    if b2.button("Exécuter la rétention (--apply)"):
        if not apply_confirm:
            st.warning("Cochez la confirmation avant d'appliquer la purge.")
        else:
            res = _call_api("POST", "/admin/governance/retention", json_body={"apply": True})
            if res:
                st.success(res.get("details", "Purge appliquée."))
                st.rerun()

    st.subheader("Droit à l'effacement client")
    st.caption(
        "L'identifiant saisi n'est jamais journalisé ni stocké en clair (seule son empreinte SHA-256 est conservée). "
        "Limite documentée : alert_events et escalation_events restent immuables dans PostgreSQL."
    )
    with st.form("rgpd_erase_form"):
        cust_id = st.text_input("Identifiant client à effacer", type="password")
        confirm_erase = st.checkbox("Je confirme l'effacement irréversible des couches Bronze/Silver/Gold/Mart et l'anonymisation des alertes.")
        if st.form_submit_button("Effacer ce client"):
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
    data = _call_api("GET", "/admin/system-status")
    if not data:
        return

    st.subheader("Micro-services")
    svcs = data.get("services") or []
    if svcs:
        cols = st.columns(min(3, len(svcs)))
        for idx, s in enumerate(svcs):
            st_lbl = "OK" if s.get("status") == "ok" else str(s.get("status", "—")).upper()
            cols[idx % len(cols)].metric(str(s.get("service")), st_lbl, delta=str(s.get("detail") or ""), delta_color="off")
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
        st.subheader("Dernier rapport de dérive")
        ld = data.get("latest_drift")
        if ld:
            st.write(
                f"Fenêtre : `{ld.get('window_label')}` | "
                f"Part en dérive : `{float(ld.get('drifted_share') or 0.0):.2%}` | "
                f"Dérive jeu : `{'Oui' if ld.get('dataset_drift') else 'Non'}` | "
                f"Date : `{ld.get('created_at')}`"
            )
        else:
            st.info("Aucun rapport de dérive disponible.")

    with c_right:
        st.subheader("Liens externes (lus depuis .env)")
        links = data.get("links") or {}
        if links.get("grafana_url"):
            st.link_button("Ouvrir Grafana", links["grafana_url"])
        if links.get("airflow_url"):
            st.link_button("Ouvrir Airflow", links["airflow_url"])
        if links.get("superset_url"):
            st.link_button("Ouvrir Superset", links["superset_url"])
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
    user = st.session_state["auth_user"]
    me_info = _call_auth("GET", "/auth/me") or user
    st.write(
        f"Identifiant : `{me_info.get('login', user['login'])}` | "
        f"Nom affiché : `{me_info.get('display_name') or '—'}` | "
        f"Rôle : `{me_info.get('role', user['role'])}`"
    )
    c_m1, c_m2 = st.columns(2)
    c_m1.metric("Dernière connexion", str(me_info.get("last_login_at") or "—")[:19])
    c_m2.metric("Mot de passe modifié", str(me_info.get("password_changed_at") or "—")[:19])

    with st.form("change_pw_form"):
        cur_pw = st.text_input("Mot de passe actuel", type="password")
        new_pw = st.text_input("Nouveau mot de passe (12 caractères min.)", type="password")
        confirm_pw = st.text_input("Confirmation", type="password")
        if st.form_submit_button("Changer le mot de passe"):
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


def main() -> None:
    token = st.session_state.get("auth_token")
    user = st.session_state.get("auth_user")
    if not token or not user:
        _render_login_page()
        return

    if user.get("must_change_password"):
        _render_force_password_change()
        return

    with st.sidebar:
        st.markdown(f"**{user['login']}** (`{user['role']}`)")
        if user["role"] == "admin":
            notifs = _call_api("GET", "/admin/notifications", params={"unread_only": True})
            unread = notifs.get("unread_count", 0) if notifs else 0
            st.metric("Signalements non lus", unread)
            regs_pending = _call_auth("GET", "/admin/registrations", params={"status": "pending"})
            pending_cnt = regs_pending.get("count", 0) if regs_pending else 0
            st.metric("Inscriptions en attente", pending_cnt)
        if st.button("Se déconnecter"):
            _logout_and_clear("Déconnexion effectuée.")
            st.rerun()

    if user["role"] == "admin":
        pages = [
            st.Page(page_admin_dashboard, title="Tableau de bord", url_path="admin-dashboard"),
            st.Page(page_admin_bi, title="Tableau de bord métier (BI)", url_path="admin-bi"),
            st.Page(page_admin_escalations, title="Fraudes signalées", url_path="admin-escalations"),
            st.Page(page_admin_alerts, title="Toutes les alertes", url_path="admin-alerts"),
            st.Page(page_admin_registrations, title="Demandes d'inscription", url_path="admin-registrations"),
            st.Page(page_admin_users, title="Utilisateurs", url_path="admin-users"),
            st.Page(page_admin_audit, title="Journaux d'audit et d'accès", url_path="admin-audit"),
            st.Page(page_admin_settings, title="Seuils et capacité", url_path="admin-settings"),
            st.Page(page_admin_model, title="Modèle", url_path="admin-model"),
            st.Page(page_admin_drift, title="Surveillance du modèle", url_path="admin-drift"),
            st.Page(page_admin_try, title="Banc d'essai", url_path="admin-try"),
            st.Page(page_admin_catalog, title="Catalogue des données", url_path="admin-catalog"),
            st.Page(page_admin_governance, title="Gouvernance", url_path="admin-governance"),
            st.Page(page_admin_system_status, title="État du système", url_path="admin-system"),
            st.Page(page_account, title="Mon compte", url_path="account"),
        ]
    else:
        pages = [
            st.Page(page_analyst_alerts, title="Mes alertes", url_path="mes-alertes"),
            st.Page(page_analyst_escalations, title="Mes signalements", url_path="mes-signalements"),
            st.Page(page_analyst_stats, title="Mes statistiques", url_path="mes-statistiques"),
            st.Page(page_analyst_history, title="Mon historique", url_path="mon-historique"),
            st.Page(page_account, title="Mon compte", url_path="account"),
        ]

    nav = st.navigation(pages)
    nav.run()


if __name__ == "__main__":
    main()
