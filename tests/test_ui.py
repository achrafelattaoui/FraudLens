"""Tests unitaires et de sécurité de l'interface Streamlit FraudLens (src/ui/)."""

import pytest

from src.ui.client import (
    BANC_ESSAI_SCENARIOS,
    ApiPermissionDeniedError,
    ApiSessionExpiredError,
    allowed_page_keys_for_role,
    api_request,
    ensure_admin_role,
)


def test_role_navigation_excludes_admin_pages_for_analyst():
    """Séparation stricte des deux espaces : Analyste (analytique/ML/BI) vs Admin (utilisateurs/sécurité/plateforme)."""
    from src.ui.client import ensure_analyst_role

    analyst_pages = allowed_page_keys_for_role("analyst")
    assert not any(p.startswith("admin_") for p in analyst_pages)
    assert analyst_pages == [
        "analyst_mes_alertes",
        "analyst_mes_signalements",
        "analyst_explorer_transactions",
        "analyst_tendances_fraude",
        "analyst_comprendre_modele",
        "analyst_banc_dessai",
        "analyst_mon_activite",
        "analyst_mon_compte",
    ]

    admin_pages = allowed_page_keys_for_role("admin")
    assert not any(p.startswith("analyst_") for p in admin_pages)
    assert admin_pages == [
        "admin_pilotage",
        "admin_etat_systeme",
        "admin_fraudes_signalees",
        "admin_toutes_alertes",
        "admin_explorer_transactions",
        "admin_gestion_donnees",
        "admin_utilisateurs",
        "admin_demandes_inscription",
        "admin_activite_equipe",
        "admin_securite_journaux",
        "admin_catalogue_donnees",
        "admin_mon_compte",
    ]

    ok_a, _ = ensure_analyst_role({"login": "alice", "role": "analyst"})
    assert ok_a is True
    ok_b, _ = ensure_analyst_role({"login": "root", "role": "admin"})
    assert ok_b is False
    assert ensure_analyst_role(None)[0] is False


def test_ensure_admin_role_blocks_forced_analyst_access():
    """Un analyste qui force l'ouverture d'une page admin est bloqué."""
    ok, msg = ensure_admin_role({"login": "alice", "role": "analyst"})
    assert ok is False
    assert "administrateur" in msg.lower()

    ok_none, _ = ensure_admin_role(None)
    assert ok_none is False

    ok_admin, _ = ensure_admin_role({"login": "root", "role": "admin"})
    assert ok_admin is True


def test_banc_essai_has_six_editable_scenarios():
    """Vérifie les 6 scénarios prédéfinis du banc d'essai."""
    assert len(BANC_ESSAI_SCENARIOS) == 6
    for name, sc in BANC_ESSAI_SCENARIOS.items():
        assert {"step", "type", "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"}.issubset(sc.keys())


def test_api_request_raises_on_401_and_403(monkeypatch):
    """Vérifie l'expiration de session (401) et le refus (403) côté client UI."""
    class _FakeResp:
        def __init__(self, status_code, detail):
            self.status_code = status_code
            self._detail = detail
            self.content = b"{}"

        def json(self):
            return {"detail": self._detail}

    monkeypatch.setattr("requests.request", lambda **kwargs: _FakeResp(401, "Jeton expiré"))
    with pytest.raises(ApiSessionExpiredError):
        api_request("GET", "/alerts", token="tok", base_url="http://127.0.0.1:8000")

    monkeypatch.setattr("requests.request", lambda **kwargs: _FakeResp(403, "Admin requis"))
    with pytest.raises(ApiPermissionDeniedError):
        api_request("GET", "/admin/users", token="tok", base_url="http://127.0.0.1:8000")


def test_streamlit_apptest_flows(monkeypatch):
    """Tests d'interface sans navigateur via streamlit.testing.v1.AppTest."""
    from streamlit.testing.v1 import AppTest

    # 1. Connexion échouée -> message générique
    from src.ui.client import ApiSessionExpiredError

    def _mock_fail_login(method, path, **kwargs):
        raise ApiSessionExpiredError("Identifiant ou mot de passe invalide.")

    monkeypatch.setattr("src.ui.client.api_request", _mock_fail_login)
    at = AppTest.from_file("src/ui/app.py", default_timeout=15).run()
    at.text_input[0].set_value("unknown").run()
    at.text_input[1].set_value("wrongpass1234").run()
    at.button[0].click().run()
    assert any("Identifiant ou mot de passe invalide." in e.value for e in at.error)

    # 2. Changement de mot de passe obligatoire
    at_pw = AppTest.from_file("src/ui/app.py", default_timeout=15)
    at_pw.session_state["auth_token"] = "tok_pw"
    at_pw.session_state["auth_user"] = {
        "analyst_id": 2,
        "login": "analyst1",
        "role": "analyst",
        "must_change_password": True,
    }
    at_pw.run()
    assert any("Changement de mot de passe obligatoire" in t.value for t in at_pw.title)

    # 3. Session analyste -> aucune page admin
    def _mock_analyst_api(method, path, **kwargs):
        if path == "/alerts":
            return {"alerts": [], "count": 0}
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_analyst_api)
    at_an = AppTest.from_file("src/ui/app.py", default_timeout=15)
    at_an.session_state["auth_token"] = "tok_an"
    at_an.session_state["auth_user"] = {
        "analyst_id": 2,
        "login": "analyst1",
        "role": "analyst",
        "must_change_password": False,
    }
    at_an.run()
    assert not any("Fraudes signalées" in str(m.value) for m in at_an.markdown)
    assert any("Mes alertes" in h.value for h in at_an.header)

    # 4. Session admin -> tableau de bord administratif + notifications
    def _mock_admin_api(method, path, **kwargs):
        if path == "/admin/dashboard":
            return {"kpis": {"total_transactions": 100, "fraud_rate_pct": 1.0, "pending_alerts": 3, "confirmed_frauds": 1, "avg_handling_minutes": 2.0}}
        if path == "/admin/notifications":
            return {"notifications": [], "unread_count": 2}
        if path == "/admin/registrations":
            return {"registrations": [], "count": 1}
        if path == "/admin/security/users":
            return {"accounts": [{"active": True}], "locked_accounts": [], "failed_attempts_accounts": [], "active_revocations": 0}
        if path == "/admin/security/overview":
            return {"access_logs": []}
        if path == "/admin/system-status":
            return {"services": [{"service": "PostgreSQL", "status": "ok", "detail": "Actif"}]}
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_admin_api)
    at_adm = AppTest.from_file("src/ui/app.py", default_timeout=15)
    at_adm.session_state["auth_token"] = "tok_adm"
    at_adm.session_state["auth_user"] = {
        "analyst_id": 1,
        "login": "admin_demo",
        "role": "admin",
        "must_change_password": False,
    }
    at_adm.run()
    assert any("Signalements non lus" in m.label for m in at_adm.metric)
    assert any("Pilotage" in h.value for h in at_adm.header)

    # 5. Page Modèle en production : lecture seule, métriques affichées, aucun sélecteur de modèle
    def _mock_model_page_api(method, path, **kwargs):
        if path == "/model/info":
            return {
                "model_name": "fraudlens-detector",
                "model_alias": "staging",
                "model_version": "3",
                "algo": "xgboost",
                "feature_config": "complet",
                "features_count": 13,
                "active_features": ["amount", "log_amount"],
                "run_id": "f819745cda354ed0901b9591fced9fd0",
                "low_threshold": 0.000403,
                "high_threshold": 0.800526,
                "settings_version": 2,
                "thresholds_source": "model_settings",
                "selection_mode": "automatique — meilleur modèle unique verrouillé en production (aucun choix manuel)",
                "metrics": {
                    "val_pr_auc": 1.0,
                    "test_pr_auc": 0.9832,
                    "test_pr_auc_ci_low": 0.9569,
                    "test_pr_auc_ci_high": 1.0,
                    "test_recall": 0.9829,
                    "test_precision": 1.0,
                    "test_business_cost": 0.0,
                },
            }
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_model_page_api)
    at_mod = AppTest.from_string("from src.ui.app import page_admin_model\npage_admin_model()", default_timeout=15)
    at_mod.session_state["auth_token"] = "tok_adm"
    at_mod.session_state["auth_user"] = {
        "analyst_id": 1,
        "login": "admin_demo",
        "role": "admin",
        "must_change_password": False,
    }
    at_mod.run()
    assert any("Modèle en production" in h.value for h in at_mod.header)
    assert any("PR-AUC Test" in m.label for m in at_mod.metric)
    assert len(at_mod.info) == 0
    assert len(at_mod.selectbox) == 0


def test_complete_e2e_user_journey_and_rights_apptest(monkeypatch):
    """Parcours complet AppTest (Étape E) : login, changement MDP, alerte->confirmation->notification->traitement, surveillance, catalogue, état système, et blocage droits analyste."""
    from streamlit.testing.v1 import AppTest

    state = {
        "must_change": True,
        "alert_status": "nouvelle",
        "alert_analyst": None,
        "escalation_status": None,
        "admin_decision": None,
        "unread_notifs": 0,
    }

    def _mock_journey_api(method, path, **kwargs):
        if path == "/auth/login":
            body = kwargs.get("json_body") or {}
            login = body.get("login")
            role = "admin" if login == "adm_e2e" else "analyst"
            return {
                "access_token": f"tok_{role}",
                "user": {
                    "analyst_id": 1 if role == "admin" else 2,
                    "login": login,
                    "role": role,
                    "must_change_password": state["must_change"] if role == "analyst" else False,
                },
            }
        if path == "/auth/change-password":
            state["must_change"] = False
            return {
                "user": {
                    "analyst_id": 2,
                    "login": "an_e2e",
                    "role": "analyst",
                    "must_change_password": False,
                }
            }
        if path == "/alerts":
            return {
                "alerts": [
                    {
                        "alert_id": 42,
                        "transaction_id": 90042,
                        "customer_pseudo_id": "a" * 64,
                        "type": "TRANSFER",
                        "amount": 75000.0,
                        "score": 0.992,
                        "decision": "bloquer simulé",
                        "status": state["alert_status"],
                        "analyst": state["alert_analyst"],
                        "escalated": state["escalation_status"] is not None,
                        "explanation_text": "Montant élevé (75 000 unités monétaires). Contributions du modèle, pas une preuve de fraude.",
                        "explanation": {"top_features": [{"feature": "amount", "value": 75000.0, "contribution": 4.2}]},
                    },
                    {
                        "alert_id": 43,
                        "transaction_id": 90043,
                        "customer_pseudo_id": "b" * 64,
                        "type": "CASH_OUT",
                        "amount": 12000.0,
                        "score": 0.910,
                        "decision": "vérifier",
                        "status": "nouvelle",
                        "analyst": None,
                        "escalated": False,
                        "explanation_text": "Montant inhabituel. Contributions du modèle, pas une preuve de fraude.",
                        "explanation": {"top_features": [{"feature": "amount", "value": 12000.0, "contribution": 2.1}]},
                    },
                ],
                "count": 2,
            }
        if path == "/alerts/999":
            from src.ui.client import ApiRequestError

            raise ApiRequestError("Alerte 999 introuvable (HTTP 404).")
        if path in ("/alerts/42", "/alerts/43"):
            aid = 42 if path.endswith("42") else 43
            return {
                "alert_id": aid,
                "transaction_id": 90000 + aid,
                "customer_pseudo_id": "a" * 64,
                "type": "TRANSFER",
                "amount": 75000.0,
                "score": 0.992,
                "decision": "bloquer simulé",
                "status": state["alert_status"] if aid == 42 else "nouvelle",
                "analyst": state["alert_analyst"] if aid == 42 else None,
                "escalated": state["escalation_status"] is not None if aid == 42 else False,
                "explanation_text": "Montant élevé (75 000 unités monétaires). Contributions du modèle, pas une preuve de fraude.",
                "explanation": {"top_features": [{"feature": "amount", "value": 75000.0, "contribution": 4.2}]},
            }
        if path == "/alerts/42/take":
            state["alert_status"] = "en_cours"
            state["alert_analyst"] = "an_e2e"
            return {"alert_id": 42, "status": "en_cours"}
        if path == "/alerts/42/confirm":
            state["alert_status"] = "confirmée"
            state["escalation_status"] = "reçue"
            state["unread_notifs"] = 1
            return {"alert_id": 42, "status": "confirmée", "escalation_id": 7}
        if path == "/admin/dashboard":
            return {"kpis": {"total_transactions": 100, "fraud_rate_pct": 1.0, "pending_alerts": 3, "confirmed_frauds": 1, "avg_handling_minutes": 2.0}}
        if path == "/admin/notifications":
            return {
                "notifications": ([{"notification_id": 1, "escalation_id": 7, "type": "fraude_confirmée", "read_at": None}] if state["unread_notifs"] else []),
                "unread_count": state["unread_notifs"],
            }
        if path == "/admin/escalations":
            return {
                "escalations": [
                    {
                        "escalation_id": 7,
                        "alert_id": 42,
                        "reason": "fraude_confirmée",
                        "status": state["escalation_status"] or "reçue",
                        "reported_by_login": "an_e2e",
                        "amount": 75000.0,
                        "score": 0.992,
                        "comment": "Vérifié",
                        "admin_decision": state["admin_decision"],
                    }
                ]
            }
        if path == "/admin/escalations/7/handle":
            body = kwargs.get("json_body") or {}
            state["escalation_status"] = "traitée"
            state["admin_decision"] = body.get("admin_decision")
            state["unread_notifs"] = 0
            return {"escalation_id": 7, "status": "traitée", "admin_decision": state["admin_decision"]}
        if path == "/admin/drift":
            return {"reports": [{"report_id": 1, "window_label": "step>550", "drifted_share": 0.15, "dataset_drift": False, "score_drift": True, "created_at": "2026-12-11"}]}
        if path == "/admin/performance":
            return {"performance": [{"day_index": 24, "precision": 1.0, "recall": 0.98}], "labels_note": "étiquettes simulées"}
        if path == "/admin/catalog":
            return {
                "openmetadata_deployed": False,
                "tables": [{"storage_kind": "delta", "layer": "bronze", "table_name": "delta.bronze.transactions", "location": "lakehouse/bronze/transactions", "row_count": 318131}],
                "columns": [{"table_name": "delta.bronze.transactions", "layer": "bronze", "storage_kind": "delta", "column_name": "value", "data_type": "string", "pii_classification": "personnelle"}],
            }
        if path == "/model/info":
            return {
                "model_name": "fraudlens-detector",
                "model_alias": "production",
                "model_version": "3",
                "algo": "xgboost",
                "feature_config": "complet",
                "features_count": 13,
                "active_features": ["amount", "log_amount"],
                "run_id": "f819745cda354ed0901b9591fced9fd0",
                "low_threshold": 0.000403,
                "high_threshold": 0.800526,
                "settings_version": 2,
                "thresholds_source": "model_settings",
                "selection_mode": "automatique — meilleur modèle unique verrouillé en production (aucun choix manuel)",
                "metrics": {
                    "val_pr_auc": 1.0,
                    "test_pr_auc": 0.9832,
                    "test_pr_auc_ci_low": 0.9569,
                    "test_pr_auc_ci_high": 1.0,
                    "test_recall": 0.9829,
                    "test_precision": 1.0,
                    "test_business_cost": 0.0,
                },
            }
        if path == "/admin/governance":
            return {
                "policy": {"bronze_days": 30, "cdc_bronze_days": 30, "quarantine_days": 30, "reports_days": 90, "vacuum_hours": 0.0},
                "legal_basis": "Prévention de la fraude (conservation limitée).",
                "events": [{"event_id": 1, "event_type": "erasure", "actor": "admin", "mode": "apply", "target_hash": "abcd" * 16, "created_at": "2026-12-12"}],
                "access_log": [],
            }
        if path == "/admin/system-status":
            return {
                "services": [
                    {"service": "PostgreSQL", "status": "ok", "detail": "Connexion active"},
                    {"service": "API FastAPI", "status": "ok", "detail": "En ligne"},
                    {"service": "Kafka", "status": "ok", "detail": "3 topic(s)"},
                    {"service": "Airflow", "status": "ok", "detail": "HTTP 200"},
                    {"service": "Debezium Connect", "status": "ok", "detail": "HTTP 200"},
                    {"service": "Grafana", "status": "ok", "detail": "HTTP 200"},
                ],
                "model": {"model_alias": "production", "model_version": "3", "settings_version": 2, "low_threshold": 0.000403, "high_threshold": 0.800526},
                "pending_alerts": {"nouvelle": 0, "en_cours": 0, "total_en_attente": 0},
                "fast_path_metric": {"kafka_lag": 0, "throughput_tps": 18.9},
                "disk": {"free_gb": 21.8, "total_gb": 510.9},
                "latest_drift": {"window_label": "step>550", "drifted_share": 0.15, "dataset_drift": False, "created_at": "2026-12-11"},
                "latest_batch_runs": [{"run_id": 1, "step_name": "mart", "status": "success"}],
                "links": {"grafana_url": "http://127.0.0.1:3000", "airflow_url": "http://127.0.0.1:8080", "superset_url": None},
            }
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_journey_api)
    monkeypatch.setattr("src.ui.client.probe_demo_status", lambda: False)
    monkeypatch.setattr(
        "src.ui.client.probe_services_health",
        lambda: {"overall": "ok", "auth": {"ok": True}, "api": {"ok": True}},
    )

    # 1. Connexion analyste -> changement de mot de passe obligatoire
    at_login = AppTest.from_file("src/ui/app.py", default_timeout=15).run()
    at_login.text_input[0].set_value("an_e2e").run()
    at_login.text_input[1].set_value("TempPass123456").run()
    at_login.button[0].click().run()
    assert any("Changement de mot de passe obligatoire" in t.value for t in at_login.title)

    # Soumission du nouveau mot de passe (>= 12 caractères)
    at_login.text_input[0].set_value("NewAnalystStrong!2026").run()
    at_login.text_input[1].set_value("NewAnalystStrong!2026").run()
    at_login.button[0].click().run()
    assert state["must_change"] is False
    assert any("Mes alertes" in h.value for h in at_login.header)

    # 2. Prise + confirmation de fraude de l'alerte #42 par l'analyste
    take_btns = [b for b in at_login.button if "Prendre en charge cette alerte" in b.label]
    assert take_btns
    take_btns[0].click().run()
    assert state["alert_status"] == "en_cours"

    at_login.segmented_control(key="_seg_analyst_frauds_section").set_value("En cours").run()
    conf_btns = [b for b in at_login.button if "Confirmer la fraude" in b.label]
    assert conf_btns
    conf_btns[0].click().run()
    assert state["alert_status"] == "confirmée"
    assert state["unread_notifs"] == 1

    # 3. Droits stricts : un analyste ne voit aucune alerte d'un autre analyste (404 / absente de sa file) ni aucune page admin
    from src.ui.client import ApiRequestError, allowed_page_keys_for_role
    assert not any(k.startswith("admin_") for k in allowed_page_keys_for_role("analyst"))
    assert "999" not in str(at_login.selectbox[0].options)
    with pytest.raises(ApiRequestError, match="404|introuvable"):
        _mock_journey_api("GET", "/alerts/999")

    for admin_fn in (
        "nav_admin_pilotage",
        "nav_admin_fraudes",
        "nav_admin_transactions",
        "nav_admin_equipe",
        "nav_admin_plateforme",
    ):
        at_blk = AppTest.from_string(f"from src.ui.app import {admin_fn}\n{admin_fn}()", default_timeout=15)
        at_blk.session_state["auth_token"] = "tok_analyst"
        at_blk.session_state["auth_user"] = {"analyst_id": 2, "login": "an_e2e", "role": "analyst", "must_change_password": False}
        at_blk.run()
        assert any("Accès refusé" in e.value for e in at_blk.error)

    # 4. Admin : voit la notification, traite le signalement, consulte toutes les sections de Plateforme
    at_esc = AppTest.from_string("from src.ui.app import nav_admin_fraudes\nnav_admin_fraudes()", default_timeout=15)
    at_esc.session_state["auth_token"] = "tok_admin"
    at_esc.session_state["auth_user"] = {"analyst_id": 1, "login": "adm_e2e", "role": "admin", "must_change_password": False}
    at_esc.run()
    at_esc.text_input[0].set_value("Fraude avérée confirmée").run()
    close_btns = [b for b in at_esc.button if "Clôturer le signalement" in b.label]
    assert close_btns
    close_btns[0].click().run()
    assert state["escalation_status"] == "traitée"
    assert state["unread_notifs"] == 0

    for section_name, expected_text in [
        ("État du système", "Micro-services"),
        ("Sécurité et journaux", "Sécurité"),
        ("Catalogue des données", "Catalogue des données"),
        ("Gouvernance RGPD", "Gouvernance RGPD"),
    ]:
        at_pg = AppTest.from_string("from src.ui.app import nav_admin_plateforme\nnav_admin_plateforme()", default_timeout=15)
        at_pg.session_state["auth_token"] = "tok_admin"
        at_pg.session_state["auth_user"] = {"analyst_id": 1, "login": "adm_e2e", "role": "admin", "must_change_password": False}
        at_pg.session_state["admin_platform_section"] = section_name
        at_pg.run()
        assert any("Plateforme" in h.value for h in at_pg.header)
        if section_name == "État du système":
            assert any(expected_text in s.value for s in at_pg.subheader)
            assert any("Disque libre" in m.label for m in at_pg.metric)


def test_ui_routes_auth_and_api_urls_separately(monkeypatch):
    """L'UI envoie l'authentification vers FRAUDLENS_AUTH_URL et le métier vers FRAUDLENS_API_URL."""
    from src.ui import client as ui_client

    monkeypatch.setenv("FRAUDLENS_AUTH_URL", "http://127.0.0.1:8001")
    monkeypatch.setenv("FRAUDLENS_API_URL", "http://127.0.0.1:8000")
    recorded = []

    class _FakeResp:
        status_code = 200
        content = b'{"ok": true}'

        def json(self):
            return {"ok": True}

    def _fake_request(method, url, **kwargs):
        recorded.append((method, url))
        return _FakeResp()

    monkeypatch.setattr("src.ui.client.requests.request", _fake_request)
    ui_client.auth_request("POST", "/auth/login", json_body={"login": "a", "password": "b"})
    ui_client.api_request("GET", "/alerts", token="tok")
    assert recorded == [
        ("POST", "http://127.0.0.1:8001/auth/login"),
        ("GET", "http://127.0.0.1:8000/alerts"),
    ]


def test_login_tabs_registration_and_registrations_page_rbac(monkeypatch):
    """Onglets Connexion (analyste/admin), formulaire demande de compte et accès admin uniquement aux demandes."""
    from streamlit.testing.v1 import AppTest

    captured = []

    def _mock_s2_api(method, path, **kwargs):
        captured.append((method, path, kwargs.get("json_body")))
        if path == "/auth/register":
            return {"message": "Si les informations sont valides, votre demande sera examinée par un administrateur."}
        if path == "/admin/registrations":
            return {
                "registrations": [
                    {
                        "analyst_id": 9,
                        "login": "jdupont",
                        "display_name": "Jean Dupont",
                        "role": "analyst",
                        "status": "pending",
                        "registration_note": "Équipe SOC",
                    }
                ],
                "count": 1,
            }
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_s2_api)

    # 1. Page de connexion : deux onglets et formulaire d'inscription
    at_login = AppTest.from_file("src/ui/app.py", default_timeout=15)
    at_login.run()
    tab_labels = [t.label for t in at_login.tabs]
    assert "Espace analyste" in tab_labels
    assert "Espace administrateur" in tab_labels
    assert any("Demander un compte" in e.label for e in at_login.expander)

    # Soumission de demande d'inscription (widgets du formulaire d'inscription)
    at_login.text_input(key="reg_login").set_value("jdupont").run()
    at_login.text_input(key="reg_name").set_value("Jean Dupont").run()
    at_login.text_input(key="reg_pw").set_value("StrongRegisterPass!2026#1").run()
    at_login.text_input(key="reg_pw2").set_value("StrongRegisterPass!2026#1").run()
    reg_btn = [b for b in at_login.button if "Envoyer la demande" in b.label][0]
    reg_btn.click().run()
    assert any(p == "/auth/register" for _, p, _ in captured)
    assert any("examinée" in s.value for s in at_login.success)

    # 2. Page Demandes d'inscription : refusée à l'analyste, accessible à l'administrateur
    at_an_reg = AppTest.from_string("from src.ui.app import page_admin_registrations\npage_admin_registrations()", default_timeout=15)
    at_an_reg.session_state["auth_token"] = "tok_an"
    at_an_reg.session_state["auth_user"] = {"analyst_id": 2, "login": "analyst1", "role": "analyst", "must_change_password": False}
    at_an_reg.run()
    assert any("administrateur" in e.value.lower() for e in at_an_reg.error)

    at_adm_reg = AppTest.from_string("from src.ui.app import page_admin_registrations\npage_admin_registrations()", default_timeout=15)
    at_adm_reg.session_state["auth_token"] = "tok_adm"
    at_adm_reg.session_state["auth_user"] = {"analyst_id": 1, "login": "adm1", "role": "admin", "must_change_password": False}
    at_adm_reg.run()
    assert any("Demandes d'inscription" in h.value for h in at_adm_reg.header)
    assert any("Approuver" in b.label for b in at_adm_reg.button)


def test_theme_safety_no_external_urls_and_contrast():
    """Échoue si unsafe_allow_html sort de theme.py, si une URL externe existe dans src/ui/, ou si le contraste < 4,5:1."""
    import ast
    import re
    from pathlib import Path
    from src.ui.theme import COLORS, GLOBAL_CSS, LOGO_PATH, contrast_table

    cfg = Path(".streamlit/config.toml").read_text(encoding="utf-8")
    assert 'base = "light"' in cfg
    assert 'toolbarMode = "minimal"' in cfg
    assert "gatherUsageStats = false" in cfg
    assert COLORS["background"] == "#F7F8FA"
    assert COLORS["surface"] == "#FFFFFF"
    assert LOGO_PATH.exists() and "<svg" in LOGO_PATH.read_text(encoding="utf-8")

    # Vérifie que chaque couple texte/fond atteint au moins 4,5:1
    for row in contrast_table():
        assert row["conforme_aa"], f"Contraste insuffisant : {row}"

    # Vérifie unsafe_allow_html : autorisé uniquement dans src/ui/theme.py (1 seul bloc CSS statique)
    for py_file in Path("src/ui").rglob("*.py"):
        src_text = py_file.read_text(encoding="utf-8")
        tree = ast.parse(src_text)
        html_calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "unsafe_allow_html"
        ]
        if py_file.name == "theme.py":
            assert len(html_calls) == 1
        else:
            assert len(html_calls) == 0, f"unsafe_allow_html interdit dans {py_file}"

        # Aucune URL externe (CDN, police distante, API externe) dans src/ui/
        urls = re.findall(r"https?://[^\s\"'<>`]+", src_text)
        for u in urls:
            assert u.startswith(("http://127.0.0.1", "http://localhost")), f"URL externe interdite : {u}"

    assert "http://" not in GLOBAL_CSS and "https://" not in GLOBAL_CSS


def test_login_and_logout_hide_sidebar_menu(monkeypatch):
    """La page de connexion et le retour après déconnexion n'affichent aucun menu latéral."""
    from streamlit.testing.v1 import AppTest

    def _mock_auth_ui(method, path, **kwargs):
        if path == "/admin/dashboard":
            return {"kpis": {"total_transactions": 100, "fraud_rate_pct": 1.0, "pending_alerts": 3, "confirmed_frauds": 1, "avg_handling_minutes": 2.0}}
        if path == "/admin/notifications":
            return {"notifications": [], "unread_count": 0}
        if path == "/admin/registrations":
            return {"registrations": [], "count": 0}
        if path == "/stats":
            return {"total": 0, "by_status": {}, "workload": []}
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_auth_ui)

    at = AppTest.from_file("src/ui/app.py", default_timeout=15).run()
    assert len(at.sidebar) == 0

    at.session_state["auth_token"] = "tok_adm"
    at.session_state["auth_user"] = {"analyst_id": 1, "login": "adm", "role": "admin", "must_change_password": False}
    at.run()
    logout_btns = [b for b in at.button if "Se déconnecter" in b.label]
    assert logout_btns
    logout_btns[0].click().run()

    assert "auth_token" not in at.session_state
    assert any("Connexion à FraudLens" in t.value for t in at.title)
    assert len(at.sidebar) == 0


def test_login_split_screen_and_password_toggle_ux(monkeypatch):
    """Vérifie la carte de connexion centrée, le texte d'aide, la validation et la visibilité du mot de passe."""
    from streamlit.testing.v1 import AppTest

    monkeypatch.setattr("src.ui.client.api_request", lambda *a, **kw: {})
    monkeypatch.setattr("src.ui.client.probe_services_health", lambda: {"overall": "ok", "auth": {"ok": True}, "api": {"ok": True}})
    at = AppTest.from_file("src/ui/app.py", default_timeout=15).run()
    assert any("Connexion à FraudLens" in t.value for t in at.title)
    assert any("Sélectionnez votre espace" in str(c.value) for c in at.caption)
    assert len(at.toggle) >= 2
    # Basculer l'affichage du mot de passe analyste
    at.toggle(key="show_pw_analyst").set_value(True).run()
    assert at.text_input(key="pw_analyst").proto.type == 0
    # Validation côté interface sur champs vides
    at.button[0].click().run()
    assert any("Veuillez renseigner" in e.value for e in at.error)


def test_admin_benchmark_page_rbac_and_render(monkeypatch):
    """La page Comparaison des modèles est réservée à l'admin et affiche filtres + SHAP."""
    from streamlit.testing.v1 import AppTest

    at_an = AppTest.from_string("from src.ui.app import page_admin_benchmark\npage_admin_benchmark()", default_timeout=15)
    at_an.session_state["auth_token"] = "tok_an"
    at_an.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
    at_an.run()
    assert any("Accès refusé" in e.value for e in at_an.error)

    def _mock_bench(method, path, **kwargs):
        if path == "/admin/models/benchmark":
            return {
                "available": True,
                "dataset": {"train_rows": 289352, "train_frauds": 223, "val_rows": 18949, "val_frauds": 75, "test_rows": 9830, "test_frauds": 117, "imbalance_ratio": 1296.54},
                "models": [
                    {"rank": 1, "model": "GBTClassifier (Spark MLlib)", "family": "Supervisé", "accuracy": 0.9998, "precision": 1.0, "recall": 0.9829, "f1_score": 0.9914, "roc_auc": 0.9926, "pr_auc": 0.9833, "fpr": 0.0, "fnr": 0.0171, "train_time_s": 63.8, "inference_time_ms": 1913.7},
                    {"rank": 2, "model": "XGBoost (Optimisé)", "family": "Supervisé", "accuracy": 0.9993, "precision": 1.0, "recall": 0.9402, "f1_score": 0.9692, "roc_auc": 0.9920, "pr_auc": 0.9833, "fpr": 0.0, "fnr": 0.0598, "train_time_s": 6.8, "inference_time_ms": 11.0},
                ],
                "xgboost_optimization": {"best_params": {"max_depth": 3}, "optimal_f1_threshold_val": 0.999984, "precision90_threshold_val": 0.000173},
                "shap_importance_xgb": [{"feature": "orig_emptied", "mean_abs_shap": 7.37}],
            }
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_bench)
    at_adm = AppTest.from_string("from src.ui.app import page_admin_benchmark\npage_admin_benchmark()", default_timeout=15)
    at_adm.session_state["auth_token"] = "tok_adm"
    at_adm.session_state["auth_user"] = {"analyst_id": 1, "login": "adm1", "role": "admin", "must_change_password": False}
    at_adm.run()
    assert any("Comparaison expérimentale des modèles" in h.value for h in at_adm.header)
    assert len(at_adm.multiselect) == 1
    assert len(at_adm.selectbox) == 1


def test_analyst_analytics_and_cross_role_ui_blocking(monkeypatch):
    """L'analyste accède aux vues analytiques/ML/BI ; l'admin est bloqué sur les pages analyste et inversement."""
    from streamlit.testing.v1 import AppTest

    def _mock_an_api(method, path, **kwargs):
        if path == "/analyst/analytics":
            return {
                "bi": {
                    "global_totals": {"nb_transactions": 318131, "nb_frauds": 415, "total_amount": 50000000.0},
                    "fraud_by_type": [{"type": "TRANSFER", "fraud_rate": 0.01}],
                    "alerts_summary": [{"decision": "bloquer simulé", "nb_alertes": 5}],
                    "fact_sample_preview": [{"transaction_id": 1, "type": "TRANSFER", "amount": 5000.0, "isFraud": 1}],
                    "model_performance": [{"day_index": 24, "precision": 1.0, "recall": 0.98}],
                },
                "model": {
                    "algo": "xgboost",
                    "model_alias": "production",
                    "model_version": "3",
                    "features_count": 13,
                    "low_threshold": 0.000403,
                    "high_threshold": 0.800526,
                    "settings_version": 2,
                    "metrics": {"val_pr_auc": 1.0, "test_pr_auc": 0.9832, "test_recall": 0.9829, "test_precision": 1.0},
                },
            }
        if path == "/analyst/models/info":
            return {
                "algo": "xgboost",
                "model_alias": "production",
                "model_version": "3",
                "features_count": 13,
                "low_threshold": 0.000403,
                "high_threshold": 0.800526,
                "settings_version": 2,
                "metrics": {"val_pr_auc": 1.0, "test_pr_auc": 0.9832},
            }
        if path == "/analyst/models/benchmark":
            return {
                "available": True,
                "models": [
                    {"rank": 1, "model": "GBTClassifier (Spark MLlib)", "family": "Supervisé", "precision": 1.0, "recall": 0.98, "f1_score": 0.99, "roc_auc": 0.99, "pr_auc": 0.98, "fpr": 0.0, "fnr": 0.02, "train_time_s": 63.8, "inference_time_ms": 1913.7},
                    {"rank": 2, "model": "XGBoost (Optimisé)", "family": "Supervisé", "precision": 1.0, "recall": 0.94, "f1_score": 0.97, "roc_auc": 0.99, "pr_auc": 0.98, "fpr": 0.0, "fnr": 0.06, "train_time_s": 6.8, "inference_time_ms": 11.0},
                ],
                "shap_importance_xgb": [{"feature": "orig_emptied", "mean_abs_shap": 7.37}],
            }
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_an_api)

    for fn, expected_h in [
        ("page_analyst_dashboard", "Dashboard analytique"),
        ("page_analyst_models", "Analyse des modèles ML & SHAP"),
        ("page_analyst_transactions", "Analyse des transactions"),
    ]:
        at_an = AppTest.from_string(f"from src.ui.app import {fn}\n{fn}()", default_timeout=15)
        at_an.session_state["auth_token"] = "tok_an"
        at_an.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
        at_an.run()
        assert any(expected_h in h.value for h in at_an.header)
        if fn == "page_analyst_dashboard":
            assert any("Agrégats complets & export Power BI" in s.value for s in at_an.subheader)
            assert any("Évolution de la précision et du rappel" in s.value for s in at_an.subheader)

        # Un admin qui tente d'ouvrir directement une page analytique est bloqué
        at_adm_blk = AppTest.from_string(f"from src.ui.app import {fn}\n{fn}()", default_timeout=15)
        at_adm_blk.session_state["auth_token"] = "tok_adm"
        at_adm_blk.session_state["auth_user"] = {"analyst_id": 1, "login": "adm1", "role": "admin", "must_change_password": False}
        at_adm_blk.run()
        assert any("Accès refusé" in e.value for e in at_adm_blk.error)

    # Un analyste qui tente d'ouvrir page_admin_security est bloqué
    at_an_blk = AppTest.from_string("from src.ui.app import page_admin_security\npage_admin_security()", default_timeout=15)
    at_an_blk.session_state["auth_token"] = "tok_an"
    at_an_blk.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
    at_an_blk.run()
    assert any("Accès refusé" in e.value for e in at_an_blk.error)


def test_http_client_retries_get_only_and_timeouts(monkeypatch):
    """Vérifie les délais (3s, 10s), 2 retries sur GET uniquement et aucun retry sur POST."""
    import requests
    from src.ui import client as ui_client

    assert ui_client.get_http_timeouts() == (3.0, 10.0)
    monkeypatch.setattr("src.ui.client.time.sleep", lambda *_a: None)

    calls_get = {"n": 0}

    class _FakeResp:
        def __init__(self, code, data, headers=None):
            self.status_code = code
            self._data = data
            self.content = b"{}"
            self.headers = headers or {}

        def json(self):
            return self._data

    def _flaky_get(**kwargs):
        calls_get["n"] += 1
        assert kwargs["timeout"] == (3.0, 10.0)
        if calls_get["n"] < 3:
            raise requests.ConnectionError("transient")
        return _FakeResp(200, {"ok": True})

    monkeypatch.setattr("requests.request", _flaky_get)
    assert ui_client.api_request("GET", "/alerts", token="tok") == {"ok": True}
    assert calls_get["n"] == 3

    calls_post = {"n": 0}

    def _fail_post(**kwargs):
        calls_post["n"] += 1
        return _FakeResp(503, {"message": "down", "request_id": "req999"}, headers={"X-Request-ID": "req999"})

    monkeypatch.setattr("requests.request", _fail_post)
    with pytest.raises(ui_client.ApiServiceUnavailableError) as exc_info:
        ui_client.api_request("POST", "/alerts/1/take", token="tok")
    assert calls_post["n"] == 1
    assert exc_info.value.request_id == "req999"


def test_apptest_service_error_shows_clean_card_no_traceback(monkeypatch):
    """Une erreur de service simulée affiche une carte claire avec bouton Réessayer et zéro trace."""
    from streamlit.testing.v1 import AppTest
    from src.ui.client import ApiServiceUnavailableError

    def _raise_unavailable(*_a, **_kw):
        raise ApiServiceUnavailableError(
            "Le service est momentanément indisponible. Nouvelle tentative automatique…",
            request_id="sup123456",
        )

    monkeypatch.setattr("src.ui.client.api_request", _raise_unavailable)
    monkeypatch.setattr("src.ui.client.probe_services_health", lambda: {"overall": "degraded", "auth": {"ok": True}, "api": {"ok": False}})

    at = AppTest.from_file("src/ui/app.py", default_timeout=15)
    at.session_state["auth_token"] = "tok_an"
    at.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
    at.run()

    assert len(at.exception) == 0
    assert any("momentanément indisponible" in str(m.value) for m in at.markdown)
    assert any("sup123456" in str(c.value) for c in at.caption)
    assert any(b.label == "Réessayer" for b in at.button)


def test_login_css_dimensions_and_responsive_rules():
    """Contrôle CSS de la carte de connexion (520px, 48px, media query petit écran, 0 URL externe)."""
    from src.ui.theme import GLOBAL_CSS, LOGIN_CHROME_CSS

    assert "max-width: 520px" in GLOBAL_CSS
    assert "min-height: 48px" in GLOBAL_CSS
    assert "@media (max-height: 768px)" in GLOBAL_CSS
    assert "display: none !important" in LOGIN_CHROME_CSS
    assert "http://" not in GLOBAL_CSS
    assert "https://" not in GLOBAL_CSS


def test_altair_charts_render_cleanly():
    """Vérifie le rendu sans exception des 6 graphiques Altair et l'absence de HTML/URL externe."""
    from pathlib import Path
    from streamlit.testing.v1 import AppTest

    charts_src = Path("src/ui/charts.py").read_text(encoding="utf-8")
    assert "unsafe_allow_html" not in charts_src
    assert "http://" not in charts_src
    assert "https://" not in charts_src

    script = """
import pandas as pd
from src.ui.charts import (
    render_alerts_by_day_chart,
    render_analyst_workload_chart,
    render_escalation_funnel_chart,
    render_fraud_rate_by_type_chart,
    render_precision_recall_chart,
    render_shap_importance_chart,
)

# Cas vides
render_fraud_rate_by_type_chart(pd.DataFrame())
render_shap_importance_chart([])
render_precision_recall_chart(pd.DataFrame())
render_alerts_by_day_chart([])
render_escalation_funnel_chart([])
render_analyst_workload_chart([])

# Cas nominaux
render_fraud_rate_by_type_chart(pd.DataFrame([
    {"type": "TRANSFER", "fraud_rate": 0.012, "tx_count": 500, "fraud_count": 6},
    {"type": "CASH_OUT", "fraud_rate": 0.008, "tx_count": 800, "fraud_count": 6},
    {"type": "PAYMENT", "fraud_rate": 0.0, "tx_count": 1200, "fraud_count": 0},
]))
render_shap_importance_chart([
    {"feature": "amount", "mean_abs_shap": 1.42},
    {"feature": "oldbalanceOrg", "mean_abs_shap": 0.88},
])
render_precision_recall_chart(pd.DataFrame([
    {"day_index": 1, "precision": 1.0, "recall": 0.95},
    {"day_index": 2, "precision": 0.98, "recall": 0.97},
]))
render_alerts_by_day_chart([
    {"day": "2026-12-16", "decision": "bloquer simulé", "count": 5},
    {"day": "2026-12-16", "decision": "vérifier", "count": 4},
])
render_escalation_funnel_chart([
    {"status": "reçue", "count": 3},
    {"status": "en_traitement", "count": 2},
    {"status": "traitée", "count": 4},
])
render_analyst_workload_chart([
    {"analyst": "youssef.elamrani", "total_assigned": 5, "confirmed": 4, "rejected": 1, "avg_handling_minutes": 3.2},
])
"""
    at = AppTest.from_string(script, default_timeout=15).run()
    assert len(at.exception) == 0


def test_new_navigation_badges_and_strict_rbac(monkeypatch):
    """Vérifie les badges dynamiques sur la navigation et l'isolation stricte des routes/pages admin."""
    from streamlit.testing.v1 import AppTest
    from src.ui.client import allowed_page_keys_for_role

    assert allowed_page_keys_for_role("analyst") == [
        "analyst_mes_alertes",
        "analyst_mes_signalements",
        "analyst_explorer_transactions",
        "analyst_tendances_fraude",
        "analyst_comprendre_modele",
        "analyst_banc_dessai",
        "analyst_mon_activite",
        "analyst_mon_compte",
    ]
    assert allowed_page_keys_for_role("admin") == [
        "admin_pilotage",
        "admin_etat_systeme",
        "admin_fraudes_signalees",
        "admin_toutes_alertes",
        "admin_explorer_transactions",
        "admin_gestion_donnees",
        "admin_utilisateurs",
        "admin_demandes_inscription",
        "admin_activite_equipe",
        "admin_securite_journaux",
        "admin_catalogue_donnees",
        "admin_mon_compte",
    ]

    def _mock_nav(method, path, **kwargs):
        if path == "/admin/dashboard":
            return {"kpis": {"total_transactions": 100, "fraud_rate_pct": 1.0, "pending_alerts": 3, "confirmed_frauds": 1, "avg_handling_minutes": 2.0}}
        if path == "/admin/notifications":
            return {"notifications": [], "unread_count": 2}
        if path == "/admin/registrations":
            return {"registrations": [], "count": 1}
        if path == "/admin/dashboard":
            return {"kpis": {"total_transactions": 100, "fraud_rate_pct": 1.0, "pending_alerts": 3, "confirmed_frauds": 1, "avg_handling_minutes": 2.0}}
        if path == "/admin/bi/overview":
            return {"global_totals": {"fraud_amount": 5000.0}, "by_type": [], "by_day": []}
        if path == "/stats":
            return {"workload": []}
        if path == "/admin/system-status":
            return {"services": []}
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_nav)
    monkeypatch.setattr("src.ui.client.probe_services_health", lambda: {"overall": "ok", "auth": {"ok": True}, "api": {"ok": True}})
    monkeypatch.setattr("src.ui.client.probe_demo_status", lambda: False)

    at_adm = AppTest.from_file("src/ui/app.py", default_timeout=15)
    at_adm.session_state["auth_token"] = "tok_adm"
    at_adm.session_state["auth_user"] = {"analyst_id": 1, "login": "adm", "role": "admin", "must_change_password": False}
    at_adm.run()
    assert len(at_adm.exception) == 0
    assert any("Pilotage" in h.value for h in at_adm.header)

    for admin_fn in (
        "nav_admin_pilotage",
        "nav_admin_fraudes",
        "nav_admin_transactions",
        "nav_admin_equipe",
        "nav_admin_plateforme",
    ):
        at_blk = AppTest.from_string(f"from src.ui.app import {admin_fn}\n{admin_fn}()", default_timeout=15)
        at_blk.session_state["auth_token"] = "tok_an"
        at_blk.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
        at_blk.run()
        assert any("Accès refusé" in e.value for e in at_blk.error)


def test_section_isolation_zero_unselected_api_calls(monkeypatch):
    """Une section non sélectionnée ne déclenche AUCUN appel API."""
    from streamlit.testing.v1 import AppTest

    called_paths = []

    def _mock_spy(method, path, **kwargs):
        called_paths.append(path)
        if path == "/admin/catalog":
            return {"entries": []}
        if path == "/escalations/mine":
            return {"escalations": []}
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_spy)
    monkeypatch.setattr("src.ui.client.probe_services_health", lambda: {"overall": "ok", "auth": {"ok": True}, "api": {"ok": True}})
    monkeypatch.setattr("src.ui.client.probe_demo_status", lambda: False)

    # 1. Admin Plateforme -> Catalogue des données uniquement
    called_paths.clear()
    at_plat = AppTest.from_string("from src.ui.app import nav_admin_plateforme\nnav_admin_plateforme()", default_timeout=15)
    at_plat.session_state["auth_token"] = "tok_adm"
    at_plat.session_state["auth_user"] = {"analyst_id": 1, "login": "adm", "role": "admin", "must_change_password": False}
    at_plat.session_state["admin_platform_section"] = "Catalogue des données"
    at_plat.run()
    assert called_paths == ["/admin/catalog"]

    # 2. Analyste Fraudes -> Signalées à l'administrateur uniquement
    called_paths.clear()
    at_fr = AppTest.from_string("from src.ui.app import nav_analyst_fraudes\nnav_analyst_fraudes()", default_timeout=15)
    at_fr.session_state["auth_token"] = "tok_an"
    at_fr.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
    at_fr.session_state["analyst_frauds_section"] = "Signalées à l'administrateur"
    at_fr.run()
    assert called_paths == ["/escalations/mine"]

    # 3. Analyste Transactions -> Tester uniquement (zéro appel BI/modèle)
    called_paths.clear()
    at_tx = AppTest.from_string("from src.ui.app import nav_analyst_transactions\nnav_analyst_transactions()", default_timeout=15)
    at_tx.session_state["auth_token"] = "tok_an"
    at_tx.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
    at_tx.session_state["analyst_transactions_section"] = "Tester"
    at_tx.run()
    assert called_paths == []


def test_alerts_pagination_beyond_200_limit():
    """Vérifie que _fetch_all_alerts enchaîne les pages API au-delà de la limite de 200."""
    from src.ui.pages.fraudes import _fetch_all_alerts

    calls = []

    def _mock_paginated(method, path, params=None, **kwargs):
        calls.append(dict(params or {}))
        offset = int((params or {}).get("offset", 0))
        limit = int((params or {}).get("limit", 200))
        total = 319
        end = min(total, offset + limit)
        return {"alerts": [{"alert_id": i + 1} for i in range(offset, end)], "count": end - offset}

    rows = _fetch_all_alerts(_mock_paginated)
    assert rows is not None
    assert len(rows) == 319
    assert calls == [{"limit": 200}, {"limit": 200, "offset": 200}]


def test_all_25_pages_render_and_rbac_strict(monkeypatch):
    """Vérifie que les 9 pages analyste + 16 pages admin s'affichent sans erreur et que le RBAC bloque tout accès croisé."""
    from streamlit.testing.v1 import AppTest

    def _mock_all(method, path, **kwargs):
        if path == "/alerts":
            return {"alerts": [], "count": 0}
        if path == "/escalations/mine":
            return {"escalations": []}
        if path == "/history/me":
            return {"history": []}
        if path == "/stats/me":
            return {"confirmees": 0, "rejetees": 0}
        if path in ("/analyst/analytics", "/admin/bi/overview"):
            return {"bi": {"global_totals": {"fraud_amount": 0.0}, "fraud_by_type": [], "fact_sample_preview": []}, "global_totals": {"fraud_amount": 0.0}, "fraud_by_type": [], "fact_sample_preview": []}
        if path == "/analyst/models/benchmark":
            return {"shap_importance_xgb": []}
        if path == "/model/info":
            return {"algo": "xgboost", "model_alias": "production", "model_version": "3", "features_count": 13, "low_threshold": 0.0004, "high_threshold": 0.8, "metrics": {"val_pr_auc": 1.0, "test_pr_auc": 0.98}}
        if path == "/admin/dashboard":
            return {"kpis": {"total_transactions": 100, "fraud_rate_pct": 1.0, "alerts_to_take": 0, "avg_handling_minutes": 1.0}, "alerts_by_day_decision": [], "analyst_workload": []}
        if path == "/admin/notifications":
            return {"notifications": [], "unread_count": 0}
        if path == "/admin/escalations":
            return {"escalations": []}
        if path == "/admin/settings":
            return {"active_settings": {"version": 2, "low_threshold": 0.0004, "high_threshold": 0.8}}
        if path == "/admin/users":
            return {"users": []}
        if path == "/admin/registrations":
            return {"registrations": [], "count": 0}
        if path == "/stats":
            return {"workload": []}
        if path == "/admin/system-status":
            return {"services": [], "fast_path_metric": {}, "disk": {"free_gb": 20.0, "total_gb": 500.0}, "links": {}, "latest_batch_runs": []}
        if path == "/admin/drift":
            return {"reports": []}
        if path == "/admin/performance":
            return {"performance": []}
        if path == "/admin/security/users":
            return {"accounts": [], "locked_accounts": [], "failed_attempts_accounts": [], "active_revocations": 0}
        if path == "/admin/security/overview":
            return {"access_logs": []}
        if path == "/admin/catalog":
            return {"openmetadata_deployed": False, "tables": [], "columns": []}
        if path == "/admin/governance":
            return {"policy": {}, "events": [], "access_log": []}
        if path == "/auth/me":
            return {"login": "u1", "role": "analyst"}
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_all)
    monkeypatch.setattr("src.ui.client.probe_services_health", lambda: {"overall": "ok", "auth": {"ok": True}, "api": {"ok": True}})
    monkeypatch.setattr("src.ui.client.probe_demo_status", lambda: False)

    analyst_fns = [
        ("nav_analyst_mes_alertes", "Mes alertes"),
        ("nav_analyst_mes_signalements", "Mes signalements"),
        ("nav_analyst_explorer_transactions", "Explorer les transactions"),
        ("nav_analyst_tendances_fraude", "Tendances de fraude"),
        ("nav_analyst_comprendre_modele", "Comprendre le modèle"),
        ("nav_analyst_banc_dessai", "Banc d'essai"),
        ("nav_analyst_mon_activite", "Mon activité"),
        ("nav_analyst_mon_compte", "Mon compte"),
    ]
    admin_fns = [
        ("nav_admin_pilotage", "Pilotage"),
        ("nav_admin_etat_systeme", "État du système"),
        ("nav_admin_fraudes_signalees", "Fraudes signalées"),
        ("nav_admin_toutes_alertes", "Toutes les alertes"),
        ("nav_admin_explorer_transactions", "Explorer les transactions"),
        ("nav_admin_gestion_donnees", "Gestion des données"),
        ("nav_admin_utilisateurs", "Utilisateurs"),
        ("nav_admin_demandes_inscription", "Demandes d'inscription"),
        ("nav_admin_activite_equipe", "Activité de l'équipe"),
        ("nav_admin_securite_journaux", "Sécurité et journaux"),
        ("nav_admin_catalogue_donnees", "Catalogue des données"),
        ("nav_admin_mon_compte", "Mon compte"),
    ]

    for fn_name, expected_h in analyst_fns:
        at = AppTest.from_string(f"from src.ui.app import {fn_name}\n{fn_name}()", default_timeout=15)
        at.session_state["auth_token"] = "tok_an_25"
        at.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
        at.run()
        assert len(at.exception) == 0, f"{fn_name}: {at.exception}"
        assert any(expected_h in h.value for h in at.header)

    for fn_name, expected_h in admin_fns:
        at_ok = AppTest.from_string(f"from src.ui.app import {fn_name}\n{fn_name}()", default_timeout=15)
        at_ok.session_state["auth_token"] = "tok_adm_25"
        at_ok.session_state["auth_user"] = {"analyst_id": 1, "login": "adm1", "role": "admin", "must_change_password": False}
        at_ok.run()
        assert len(at_ok.exception) == 0, f"{fn_name}: {at_ok.exception}"
        assert any(expected_h in h.value for h in at_ok.header)

        # L'analyste ne peut atteindre aucune des 16 pages d'administration
        at_blk = AppTest.from_string(f"from src.ui.app import {fn_name}\n{fn_name}()", default_timeout=15)
        at_blk.session_state["auth_token"] = "tok_an_blk"
        at_blk.session_state["auth_user"] = {"analyst_id": 2, "login": "an1", "role": "analyst", "must_change_password": False}
        at_blk.run()
        assert any("Accès refusé" in e.value for e in at_blk.error), f"{fn_name} accessible à l'analyste"


def test_metrics_single_source_no_inline_recalculation():
    """Vérifie qu'aucune page de src/ui/pages/ ne recalcule un indicateur hors de src/ui/metrics.py."""
    from pathlib import Path

    pages_dir = Path("src/ui/pages")
    forbidden_patterns = (
        "* 100.0 /",
        "100.0 * float(",
        "sum(float(r.get(",
        "fraud_count / total",
    )
    for py_file in sorted(pages_dir.glob("*.py")):
        content = py_file.read_text(encoding="utf-8")
        for pat in forbidden_patterns:
            assert pat not in content, f"Recalcul interdit ({pat}) dans {py_file}"


def test_mon_activite_metrics_and_recent_decisions(monkeypatch):
    """Vérifie le calcul des KPIs, le délai moyen, les décisions récentes (/history/me) et les états vides sur Mon activité."""
    from streamlit.testing.v1 import AppTest
    from src.ui.metrics import avg_handling_minutes, confirmation_rate_pct, handling_minutes_from_stats

    # Calculs purs : confirmation, en_cours exclu, timestamps nuls
    assert confirmation_rate_pct(2, 0) == 100.0
    assert confirmation_rate_pct(3, 1) == 75.0
    assert confirmation_rate_pct(0, 0) == 0.0
    assert avg_handling_minutes([{"created_at": None, "verdict_at": None}, {"created_at": "bad", "verdict_at": "bad"}]) == 0.0
    assert handling_minutes_from_stats({"avg_handling_seconds": 150.0}, []) == 2.5
    assert handling_minutes_from_stats({"avg_handling_seconds": None}, [{"handling_minutes": 4.2}]) == 4.2

    monkeypatch.setattr("src.ui.client.probe_services_health", lambda: {"overall": "ok", "auth": {"ok": True}, "api": {"ok": True}})
    monkeypatch.setattr("src.ui.client.probe_demo_status", lambda: False)

    # Cas 1 : Analyste avec 2 alertes confirmées + 1 rejetée + 1 en_cours (non incluse dans traitées)
    def _mock_with_decisions(method, path, **kwargs):
        if path == "/stats/me":
            return {"total": 4, "en_cours": 1, "confirmees": 2, "rejetees": 1, "escaladees": 1, "avg_handling_seconds": 270.0}
        if path == "/history/me":
            return {
                "events": [
                    {
                        "event_id": 10,
                        "alert_id": 42,
                        "old_status": "en_cours",
                        "new_status": "confirmée",
                        "analyst": "omar.chraibi",
                        "created_at": "2026-12-19T14:20:00+00:00",
                        "verdict_at": "2026-12-19T14:25:00+00:00",
                        "amount": 125000.0,
                        "risk_decision": "bloquer simulé",
                        "handling_minutes": 5.0,
                    },
                    {
                        "event_id": 9,
                        "alert_id": 41,
                        "old_status": "en_cours",
                        "new_status": "rejetée",
                        "analyst": "omar.chraibi",
                        "created_at": "2026-12-19T14:00:00+00:00",
                        "verdict_at": "2026-12-19T14:04:00+00:00",
                        "amount": 3200.0,
                        "risk_decision": "vérifier",
                        "handling_minutes": 4.0,
                    },
                    {
                        "event_id": 8,
                        "alert_id": 99,
                        "old_status": "nouvelle",
                        "new_status": "en_cours",
                        "analyst": "omar.chraibi",
                        "created_at": "2026-12-19T13:50:00+00:00",
                    },
                ],
                "count": 3,
            }
        return {}

    def _run_activity_page():
        import streamlit as st
        from src.ui import client as _c
        from src.ui.pages.activite import render_analyst_activity_page

        def _call(method, path, **kw):
            return _c.api_request(method, path, **kw)

        render_analyst_activity_page(call_api_fn=_call)

    monkeypatch.setattr("src.ui.client.api_request", _mock_with_decisions)
    at_page = AppTest.from_function(_run_activity_page, default_timeout=15)
    at_page.session_state["auth_token"] = "tok-act"
    at_page.session_state["auth_user"] = {"login": "omar.chraibi", "role": "analyst"}
    at_page.run()
    assert not at_page.exception
    metric_vals = [m.value for m in at_page.metric]
    assert "3" in metric_vals
    assert "66.7 %" in metric_vals
    assert "4.5 min" in metric_vals
    assert len(at_page.dataframe) == 1
    df_shown = at_page.dataframe[0].value
    assert list(df_shown["Alerte"]) == ["#42", "#41"]
    assert list(df_shown["Verdict"]) == ["Confirmée", "Rejetée"]

    # Cas 2 : Analyste sans décision clôturée (en_cours uniquement) -> état vide explicite
    monkeypatch.setattr(
        "src.ui.client.api_request",
        lambda m, p, **kw: {"total": 1, "en_cours": 1, "confirmees": 0, "rejetees": 0, "avg_handling_seconds": None}
        if p == "/stats/me"
        else {"events": [{"event_id": 1, "alert_id": 5, "new_status": "en_cours", "analyst": "salma.benjelloun"}]},
    )
    at_empty = AppTest.from_function(_run_activity_page, default_timeout=15)
    at_empty.session_state["auth_token"] = "tok-empty"
    at_empty.session_state["auth_user"] = {"login": "salma.benjelloun", "role": "analyst"}
    at_empty.run()
    assert not at_empty.exception
    assert [m.value for m in at_empty.metric] == ["0", "0.0 %", "0.0 min"]
    assert len(at_empty.dataframe) == 0

    # Cas 3 : Erreur API (/stats/me retourne None) -> pas d'exception
    monkeypatch.setattr("src.ui.client.api_request", lambda m, p, **kw: None)
    at_err = AppTest.from_function(_run_activity_page, default_timeout=15)
    at_err.session_state["auth_token"] = "tok-err"
    at_err.session_state["auth_user"] = {"login": "salma.benjelloun", "role": "analyst"}
    at_err.run()
    assert not at_err.exception


def test_reconnection_no_404_multiple_cycles(monkeypatch):
    """Vérifie connexion -> déconnexion -> reconnexion répétées (y compris changement de rôle) sans 404."""
    from streamlit.testing.v1 import AppTest

    monkeypatch.setattr("src.ui.client.probe_services_health", lambda: {"overall": "ok", "auth": {"ok": True}, "api": {"ok": True}})
    monkeypatch.setattr("src.ui.client.probe_demo_status", lambda: False)

    def _mock_reconn(method, path, **kwargs):
        if path == "/auth/login":
            body = kwargs.get("json_body") or {}
            role = body.get("actor_type", "analyst")
            return {
                "access_token": f"tok-{role}",
                "user": {"analyst_id": 1 if role == "admin" else 2, "login": body.get("login"), "role": role, "must_change_password": False},
            }
        if path == "/auth/logout":
            return {"revoked": True}
        if path == "/auth/me":
            return {"analyst_id": 2, "login": "youssef.elamrani", "role": "analyst", "must_change_password": False}
        if path == "/alerts":
            return {"alerts": [], "count": 0}
        if path == "/admin/dashboard":
            return {"totals": {}, "alerts_by_day_decision": [], "analyst_workload": []}
        if path == "/admin/notifications":
            return {"notifications": [], "unread_count": 0}
        if path == "/admin/registrations":
            return {"registrations": [], "count": 0}
        if path == "/model/info":
            return {"algo": "xgboost", "model_version": "3"}
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_reconn)

    # Cycle 1 : connexion analyste -> déconnexion -> reconnexion admin -> déconnexion -> reconnexion analyste
    at = AppTest.from_file("src/ui/app.py", default_timeout=15)
    at.run()
    assert not at.exception
    assert any("Connexion" in t.value for t in at.title)

    # Simule connexion analyste
    at.session_state["auth_token"] = "tok-analyst"
    at.session_state["auth_user"] = {"analyst_id": 2, "login": "youssef.elamrani", "role": "analyst", "must_change_password": False}
    at.session_state["_reset_to_home"] = True
    at.run()
    assert not at.exception

    # Simule déconnexion propre
    at.session_state["auth_token"] = None
    at.session_state["auth_user"] = None
    at.session_state["_pending_clear_cookie"] = True
    at.session_state["_skip_cookie_restore"] = True
    at.run()
    assert not at.exception
    assert any("Connexion" in t.value for t in at.title)

    # Reconnexion admin (changement de rôle) -> pas de 404
    at.session_state["auth_token"] = "tok-admin"
    at.session_state["auth_user"] = {"analyst_id": 1, "login": "achraf", "role": "admin", "must_change_password": False}
    at.session_state["_reset_to_home"] = True
    at.run()
    assert not at.exception

    # Déconnexion -> Reconnexion analyste -> pas de 404
    at.session_state["auth_token"] = None
    at.session_state["auth_user"] = None
    at.session_state["_pending_clear_cookie"] = True
    at.session_state["_skip_cookie_restore"] = True
    at.run()
    assert not at.exception
    at.session_state["auth_token"] = "tok-analyst"
    at.session_state["auth_user"] = {"analyst_id": 2, "login": "youssef.elamrani", "role": "analyst", "must_change_password": False}
    at.session_state["_reset_to_home"] = True
    at.run()
    assert not at.exception









