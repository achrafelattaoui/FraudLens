"""Tests complets de l'API FastAPI FraudLens (authentification, RBAC, escalades, RGPD).

Tous les tests utilisent TestClient et la base PostgreSQL de test séparée (`migrated_conn`).
"""

from datetime import datetime, timedelta, timezone
import logging
import re

from fastapi.testclient import TestClient
import jwt
import pytest

from src.alerts import service
from src.api.app import ModelTryRequest, create_app
from src.api.security import EXAMPLE_JWT_SECRET, JWT_ALGORITHM
from src.auth.app import create_auth_app


@pytest.fixture()
def api_env(monkeypatch, migrated_conn):
    """Configure un secret JWT partagé et retourne (api_client, conn, secret) avec auth_client attaché."""
    test_secret = "test_only_jwt_secret_key_9f8e7d6c5b4a3210"
    monkeypatch.setenv("JWT_SECRET", test_secret)
    monkeypatch.setenv("JWT_EXPIRE_MINUTES", "30")

    def _mock_info(conn):
        return {"model_name": "fraudlens-detector", "model_alias": "staging-a1", "model_version": "2"}

    def _mock_try(conn, payload: ModelTryRequest):
        return {
            "score": 0.995,
            "decision": "bloquer simulé",
            "model_version": "2",
            "model_alias": "staging-a1",
            "explanation": {"top_features": [{"feature": "amount", "value": payload.amount, "contribution": 2.1}]},
            "explanation_text": "Facteurs de risque : montant élevé.",
        }

    app = create_app(
        conn_factory=lambda: migrated_conn,
        model_info_fn=_mock_info,
        model_try_fn=_mock_try,
    )
    auth_app = create_auth_app(conn_factory=lambda: migrated_conn)
    client = TestClient(app)
    client.auth_client = TestClient(auth_app)
    return client, migrated_conn, test_secret


def _seed_sample_alerts(conn):
    service.insert_alerts(
        conn,
        [
            {
                "transaction_id": 9001,
                "customer_pseudo_id": "a" * 64,
                "type": "TRANSFER",
                "amount": 150000.0,
                "score": 0.996,
                "decision": "bloquer simulé",
                "model_version": "2",
                "settings_version": 1,
                "explanation": {"top_features": []},
                "explanation_text": "Facteurs de risque : montant élevé.",
            },
            {
                "transaction_id": 9002,
                "customer_pseudo_id": "b" * 64,
                "type": "CASH_OUT",
                "amount": 50000.0,
                "score": 0.985,
                "decision": "vérifier",
                "model_version": "2",
                "settings_version": 1,
                "explanation": {"top_features": []},
                "explanation_text": "Facteurs de risque : retrait.",
            },
        ],
        source="test",
    )
    alerts = service.list_alerts(conn)
    return [a["alert_id"] for a in alerts]


def _login(client: TestClient, login: str, password: str, actor_type: str = "analyst"):
    target = getattr(client, "auth_client", client)
    return target.post("/auth/login", json={"login": login, "password": password, "actor_type": actor_type})


def test_api_refuses_missing_or_example_jwt_secret(monkeypatch, migrated_conn):
    """L'API refuse de démarrer si JWT_SECRET est absent ou égal à la valeur d'exemple."""
    monkeypatch.setenv("JWT_SECRET", "")
    with pytest.raises(RuntimeError, match="JWT_SECRET manquant"):
        create_app(conn_factory=lambda: migrated_conn)

    monkeypatch.setenv("JWT_SECRET", EXAMPLE_JWT_SECRET)
    with pytest.raises(RuntimeError, match="valeur d'exemple"):
        create_app(conn_factory=lambda: migrated_conn)


def test_analyst_receives_403_on_all_admin_routes(api_env):
    """Un analyste reçoit 403 sur la liste complète des routes d'administration."""
    client, conn, _ = api_env
    service.create_user(conn, login="alice", password="StrongPassPhrase!2026#1", role="analyst")
    tok = _login(client, "alice", "StrongPassPhrase!2026#1", "analyst").json()["access_token"]
    headers = {"Authorization": f"Bearer {tok}"}

    admin_calls = [
        ("POST", "/alerts/1/reassign", {"analyst": "alice"}),
        ("GET", "/stats", None),
        ("GET", "/audit/alert-events", None),
        ("GET", "/audit/access-log", None),
        ("GET", "/admin/escalations", None),
        ("POST", "/admin/escalations/1/take", None),
        ("POST", "/admin/escalations/1/handle", {"admin_decision": "blocage_confirmé", "admin_comment": "OK"}),
        ("GET", "/admin/notifications", None),
        ("GET", "/admin/settings", None),
        ("POST", "/admin/settings/simulate", {"low_threshold": 0.9, "high_threshold": 0.99}),
        ("POST", "/admin/settings", {"low_threshold": 0.9, "high_threshold": 0.99, "reason": "test"}),
        ("GET", "/model/info", None),
        ("GET", "/admin/drift", None),
        ("GET", "/admin/performance", None),
        ("GET", "/admin/bi/overview", None),
        ("GET", "/admin/dashboard", None),
        ("GET", "/admin/catalog", None),
        ("POST", "/admin/catalog/refresh", None),
        ("GET", "/admin/governance", None),
        ("POST", "/admin/governance/retention", {"apply": False}),
        ("POST", "/admin/governance/erase", {"customer_id": "C123456"}),
        ("GET", "/admin/system-status", None),
        ("GET", "/admin/security/overview", None),
        ("GET", "/admin/models/benchmark", None),
        (
            "POST",
            "/model/try",
            {
                "step": 600,
                "type": "TRANSFER",
                "amount": 1000.0,
                "oldbalanceOrg": 1000.0,
                "newbalanceOrig": 0.0,
                "oldbalanceDest": 0.0,
                "newbalanceDest": 1000.0,
            },
        ),
    ]
    tested_paths = set()
    for method, path, payload in admin_calls:
        tested_paths.add((method, path))
        resp = client.request(method, path, headers=headers, json=payload)
        assert resp.status_code == 403, f"Route {method} {path} aurait dû retourner 403, obtenu {resp.status_code}"

    # Vérifie dynamiquement qu'aucune route admin (require_admin) n'est oubliée dans ce test
    app_admin_routes = set()
    for route in client.app.routes:
        methods = set(getattr(route, "methods", set())) - {"HEAD", "OPTIONS"}
        dep_names = [
            getattr(d.call, "__name__", "")
            for d in getattr(getattr(route, "dependant", None), "dependencies", [])
            if d.call is not None
        ]
        if "require_admin" in dep_names or "require_reauth" in dep_names:
            for m in methods:
                normalized = re.sub(r"\{[^}]+\}", "1", route.path)
                app_admin_routes.add((m, normalized))
    # Normalise C123456 vs 1 uniquement pour les routes paramétrées
    assert len(app_admin_routes) == len(admin_calls), f"Routes admin non couvertes: {app_admin_routes - tested_paths}"


def test_object_level_isolation_and_no_impersonation(api_env):
    """Un analyste ne lit ni ne modifie l'alerte d'un autre (404) et ne peut pas usurper un autre login."""
    client, conn, _ = api_env
    service.create_user(conn, login="alice", password="StrongPassPhrase!2026#1", role="analyst")
    service.create_user(conn, login="bob", password="StrongPassPhrase!2026#2", role="analyst")
    a_ids = _seed_sample_alerts(conn)
    a1 = a_ids[0]

    tok_alice = _login(client, "alice", "StrongPassPhrase!2026#1", "analyst").json()["access_token"]
    tok_bob = _login(client, "bob", "StrongPassPhrase!2026#2", "analyst").json()["access_token"]
    h_alice = {"Authorization": f"Bearer {tok_alice}"}
    h_bob = {"Authorization": f"Bearer {tok_bob}"}

    # Alice prend a1 (même si un client tentait d'envoyer un champ parasite, le login vient du JWT)
    r_take = client.post(f"/alerts/{a1}/take", headers=h_alice, json={"comment": "prise", "analyst": "bob"})
    assert r_take.status_code == 200
    assert r_take.json()["analyst"] == "alice"

    # Bob ne voit pas a1 dans sa liste ni ne peut lire/modifier a1 -> 404
    bob_list_ids = {a["alert_id"] for a in client.get("/alerts", headers=h_bob).json()["alerts"]}
    assert a1 not in bob_list_ids
    assert client.get(f"/alerts/{a1}", headers=h_bob).status_code == 404
    assert client.get(f"/alerts/{a1}/history", headers=h_bob).status_code == 404
    assert client.post(f"/alerts/{a1}/take", headers=h_bob).status_code == 404
    assert client.post(f"/alerts/{a1}/confirm", headers=h_bob).status_code == 404
    assert client.post(f"/alerts/{a1}/reject", headers=h_bob, json={"comment": "x"}).status_code == 404
    assert client.post(f"/alerts/{a1}/escalate", headers=h_bob, json={"comment": "x"}).status_code == 404


def test_expired_token_lockout_disabled_and_must_change_password(api_env):
    """Teste expiration JWT, verrouillage 5 échecs, message identique, compte désactivé et changement MDP obligatoire."""
    client, conn, secret = api_env
    u = service.create_user(
        conn,
        login="charlie",
        password="InitStrongPassPhrase!2026",
        role="analyst",
        must_change_password=True,
    )

    # 1. Jeton expiré refusé
    expired_tok = jwt.encode(
        {
            "jti": "expired-test-jti-1",
            "sub": str(u["analyst_id"]),
            "login": "charlie",
            "role": "analyst",
            "exp": int((datetime.now(timezone.utc) - timedelta(minutes=5)).timestamp()),
        },
        secret,
        algorithm=JWT_ALGORITHM,
    )
    assert client.get("/alerts", headers={"Authorization": f"Bearer {expired_tok}"}).status_code == 401

    # 2. Message identique pour login inconnu et mot de passe faux
    r_unknown = _login(client, "unknown_user", "WrongPassword123", "analyst")
    r_wrong = _login(client, "charlie", "WrongPassword123", "analyst")
    assert r_unknown.status_code == 401 and r_wrong.status_code == 401
    assert r_unknown.json()["detail"] == r_wrong.json()["detail"]

    # 3. Verrouillage après 5 échecs (4 tentatives restantes -> 5e déclenche verrouillage)
    for _ in range(4):
        _login(client, "charlie", "WrongPassword123", "analyst")
    r_locked = _login(client, "charlie", "InitStrongPassPhrase!2026", "analyst")
    assert r_locked.status_code == 423

    # Déverrouillage simulé en DB pour tester must_change_password
    with conn.cursor() as cur:
        cur.execute("UPDATE analysts SET failed_attempts = 0, locked_until = NULL WHERE analyst_id = %s;", (u["analyst_id"],))
        conn.commit()

    tok_init = _login(client, "charlie", "InitStrongPassPhrase!2026", "analyst").json()["access_token"]
    h_charlie = {"Authorization": f"Bearer {tok_init}"}
    # Tant que must_change_password=True, /alerts est refusé (403)
    assert client.get("/alerts", headers=h_charlie).status_code == 403
    # Nouveau mot de passe < 12 caractères refusé sur le microservice auth
    assert client.auth_client.post(
        "/auth/change-password",
        headers=h_charlie,
        json={"new_password": "short"},
    ).status_code == 422
    # Changement valide (>= 12 caractères) débloque l'accès sur l'API métier
    assert client.auth_client.post(
        "/auth/change-password",
        headers=h_charlie,
        json={"new_password": "UpdatedStrongPassPhrase!2026"},
    ).status_code == 200
    assert client.get("/alerts", headers=h_charlie).status_code == 200

    # 4. Compte désactivé refusé immédiatement
    with conn.cursor() as cur:
        cur.execute("UPDATE analysts SET active = FALSE, status = 'disabled' WHERE analyst_id = %s;", (u["analyst_id"],))
        conn.commit()
    assert _login(client, "charlie", "UpdatedStrongPassPhrase!2026", "analyst").status_code == 403
    assert client.get("/alerts", headers=h_charlie).status_code == 403


def test_confirm_fraud_escalates_and_notifies_admin_and_logs_rgpd(api_env, caplog):
    """Confirmer une fraude notifie l'admin, access_log trace autorisé/refusé, aucun secret en logs."""
    client, conn, _ = api_env
    admin_pw = "RootStrongPassPhrase!2026#1"
    analyst_pw = "WorkerStrongPassPhrase!2026#2"
    service.create_user(conn, login="admin1", password=admin_pw, role="admin")
    service.create_user(conn, login="dana", password=analyst_pw, role="analyst")
    a_ids = _seed_sample_alerts(conn)
    a1, a2 = a_ids[0], a_ids[1]

    with caplog.at_level(logging.DEBUG):
        tok_dana = _login(client, "dana", analyst_pw, "analyst").json()["access_token"]
        tok_admin = _login(client, "admin1", admin_pw, "admin").json()["access_token"]
        h_dana = {"Authorization": f"Bearer {tok_dana}"}
        h_admin = {"Authorization": f"Bearer {tok_admin}"}

        # Dana prend et confirme a1 -> escalation fraude_confirmée + notification admin
        assert client.post(f"/alerts/{a1}/take", headers=h_dana).status_code == 200
        r_conf = client.post(f"/alerts/{a1}/confirm", headers=h_dana, json={"comment": "Fraude avérée"})
        assert r_conf.status_code == 200
        assert r_conf.json()["escalated"] is True

        # Dana prend et signale manuellement a2 -> alerts.escalated=TRUE sans changer le statut (en_cours)
        assert client.post(f"/alerts/{a2}/take", headers=h_dana).status_code == 200
        r_esc = client.post(f"/alerts/{a2}/escalate", headers=h_dana, json={"comment": "Montant suspect"})
        assert r_esc.status_code == 200
        a2_after = client.get(f"/alerts/{a2}", headers=h_dana).json()
        assert a2_after["escalated"] is True
        assert a2_after["status"] == "en_cours"

        # Admin voit 2 notifications non lues
        r_notif = client.get("/admin/notifications", headers=h_admin)
        assert r_notif.status_code == 200
        assert r_notif.json()["unread_count"] == 2

        # Admin prend en charge et traite la première escalation
        esc1_id = r_conf.json()["escalation_id"]
        assert client.post(f"/admin/escalations/{esc1_id}/take", headers=h_admin).status_code == 200
        r_handle = client.post(
            f"/admin/escalations/{esc1_id}/handle",
            headers=h_admin,
            json={"admin_decision": "blocage_confirmé", "admin_comment": "Compte bloqué"},
        )
        assert r_handle.status_code == 200
        assert r_handle.json()["status"] == "traitée"

        # Dana voit uniquement statut et décision de SES signalements
        mine = client.get("/escalations/mine", headers=h_dana).json()["escalations"]
        assert len(mine) == 2
        assert "admin_comment" not in mine[0]

        # Banc d'essai /model/try ne crée pas d'alerte
        before_cnt = service.count_alerts(conn)
        r_try = client.post(
            "/model/try",
            headers=h_admin,
            json={
                "step": 600,
                "type": "TRANSFER",
                "amount": 250000.0,
                "oldbalanceOrg": 250000.0,
                "newbalanceOrig": 0.0,
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
            },
        )
        assert r_try.status_code == 200
        assert service.count_alerts(conn) == before_cnt

        # access_log rempli (autorisé + refusé après une tentative 403)
        assert client.get("/stats", headers=h_dana).status_code == 403
        logs = client.get("/audit/access-log", headers=h_admin).json()["logs"]
        results_seen = {entry["result"] for entry in logs}
        assert {"autorisé", "refusé"}.issubset(results_seen)

    # Aucun mot de passe ni jeton dans les journaux applicatifs
    assert admin_pw not in caplog.text
    assert analyst_pw not in caplog.text
    assert tok_dana not in caplog.text
    assert tok_admin not in caplog.text


def test_confirm_fraud_atomic_rollback_on_notification_failure(api_env):
    """Simule une panne lors de l'insertion notification : rollback complet (alerts, alert_events, escalations, notifications)."""
    client, conn, _ = api_env
    service.create_user(conn, login="admin_rb", password="RootStrongPassPhrase!2026#3", role="admin")
    service.create_user(conn, login="eve", password="WorkerStrongPassPhrase!2026#4", role="analyst")
    a_ids = _seed_sample_alerts(conn)
    a1 = a_ids[0]

    tok_eve = _login(client, "eve", "WorkerStrongPassPhrase!2026#4", "analyst").json()["access_token"]
    h_eve = {"Authorization": f"Bearer {tok_eve}"}
    assert client.post(f"/alerts/{a1}/take", headers=h_eve).status_code == 200

    events_before = len(service.list_events(conn))

    # Déclencheur temporaire sur fraudlens_test simulant une panne lors de l'insertion de notification
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE OR REPLACE FUNCTION fail_notification_insert() RETURNS TRIGGER AS $$
            BEGIN
                RAISE EXCEPTION 'Panne simulée sur notifications';
            END;
            $$ LANGUAGE plpgsql;
            CREATE TRIGGER trg_fail_notif
            BEFORE INSERT ON notifications
            FOR EACH ROW EXECUTE FUNCTION fail_notification_insert();
            """
        )
        conn.commit()

    try:
        with pytest.raises(Exception, match="Panne simulée sur notifications"):
            service.confirm_alert_with_escalation(
                conn,
                a1,
                analyst_id=service.get_user_by_id(conn, 2)["analyst_id"],
                analyst_login="eve",
                source="test",
                comment="Test atomicité",
            )
    finally:
        with conn.cursor() as cur:
            cur.execute("DROP TRIGGER IF EXISTS trg_fail_notif ON notifications;")
            cur.execute("DROP FUNCTION IF EXISTS fail_notification_insert();")
            conn.commit()

    # Vérifie le retour en arrière complet
    alert_after = service.get_alert(conn, a1)
    assert alert_after["status"] == service.STATUS_IN_PROGRESS
    assert alert_after["escalated"] is False
    assert len(service.list_events(conn)) == events_before
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS cnt FROM escalations;")
        assert cur.fetchone()["cnt"] == 0
        cur.execute("SELECT COUNT(*) AS cnt FROM notifications;")
        assert cur.fetchone()["cnt"] == 0


def test_model_try_writes_nothing_to_alerts_events_or_gold_scores(api_env, tmp_path, monkeypatch):
    """POST /model/try n'écrit rien dans alerts, alert_events ni gold/scores."""
    import os
    client, conn, _ = api_env
    service.create_user(conn, login="admin_try", password="RootStrongPassPhrase!2026#5", role="admin")
    _seed_sample_alerts(conn)

    scores_dir = tmp_path / "gold_scores_check"
    scores_dir.mkdir()
    sentinel = scores_dir / "_sentinel"
    sentinel.write_text("unchanged", encoding="utf-8")
    monkeypatch.setenv("SCORES_DELTA_PATH", str(scores_dir))

    alerts_before = service.count_alerts(conn)
    events_before = len(service.list_events(conn))
    files_before = sorted(os.listdir(scores_dir))

    tok = _login(client, "admin_try", "RootStrongPassPhrase!2026#5", "admin").json()["access_token"]
    r_try = client.post(
        "/model/try",
        headers={"Authorization": f"Bearer {tok}"},
        json={
            "step": 600,
            "type": "TRANSFER",
            "amount": 120000.0,
            "oldbalanceOrg": 120000.0,
            "newbalanceOrig": 0.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
        },
    )
    assert r_try.status_code == 200
    assert service.count_alerts(conn) == alerts_before
    assert len(service.list_events(conn)) == events_before
    assert sorted(os.listdir(scores_dir)) == files_before


def test_cors_restricted_to_ui_origin(api_env):
    """CORS autorise uniquement l'origine de l'interface."""
    client, _, _ = api_env
    r_ok = client.options(
        "/alerts",
        headers={"Origin": "http://127.0.0.1:8501", "Access-Control-Request-Method": "GET"},
    )
    assert r_ok.headers.get("access-control-allow-origin") == "http://127.0.0.1:8501"

    r_bad = client.options(
        "/alerts",
        headers={"Origin": "https://evil.example", "Access-Control-Request-Method": "GET"},
    )
    assert "access-control-allow-origin" not in r_bad.headers


def test_single_best_production_model_locked_no_admin_choice(monkeypatch, migrated_conn):
    """L'API impose l'alias unique 'production' sans route de sélection manuelle."""
    monkeypatch.delenv("DEFAULT_MODEL_ALIAS", raising=False)
    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")

    from src.api.app import _default_model_info

    service.apply_threshold_settings(
        migrated_conn,
        low_threshold=0.00040304,
        high_threshold=0.80052622,
        author="test_align",
        reason="Alignement test sur production v3",
    )
    info = _default_model_info(migrated_conn)
    assert info["model_alias"] == "production"
    assert info["features_count"] == 13
    assert info["settings_version"] == 1
    assert info["metrics"]["test_pr_auc"] > 0.98
    assert "production" in info["selection_mode"].lower()

    app = create_app(conn_factory=lambda: migrated_conn)
    client = TestClient(app)
    client.auth_client = TestClient(create_auth_app(conn_factory=lambda: migrated_conn))
    service.create_user(migrated_conn, login="adm_model_lock", password="RootStrongPassPhrase!2026#6", role="admin")
    tok = _login(client, "adm_model_lock", "RootStrongPassPhrase!2026#6", "admin").json()["access_token"]

    r_get = client.get("/model/info", headers={"Authorization": f"Bearer {tok}"})
    assert r_get.status_code == 200
    assert r_get.json()["model_alias"] == "production"

    # Aucune route pour changer ou sélectionner un autre modèle
    assert client.post("/model/info", headers={"Authorization": f"Bearer {tok}"}, json={"model_alias": "staging-a1"}).status_code == 405
    assert client.patch("/model/info", headers={"Authorization": f"Bearer {tok}"}, json={"model_alias": "staging"}).status_code == 405
    assert client.post("/model/select", headers={"Authorization": f"Bearer {tok}"}, json={"model_alias": "staging-a1"}).status_code == 404
    assert client.post("/model/promote", headers={"Authorization": f"Bearer {tok}"}, json={"model_alias": "challenger"}).status_code == 404


def test_health_and_admin_system_status_routes(monkeypatch, migrated_conn):
    """Vérifie /health et /admin/system-status (sans fuite de secret)."""
    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")
    monkeypatch.setenv("GRAFANA_URL", "http://127.0.0.1:3000")
    monkeypatch.setenv("AIRFLOW_WEBSERVER_URL", "http://127.0.0.1:8080")
    app = create_app(
        conn_factory=lambda: migrated_conn,
        model_info_fn=lambda conn: {
            "model_name": "fraudlens-detector",
            "model_alias": "production",
            "model_version": "3",
            "algo": "xgboost",
            "low_threshold": 0.000403,
            "high_threshold": 0.800526,
            "settings_version": 2,
        },
        system_probe_fn=lambda: [
            {"service": "Kafka", "status": "ok", "detail": "3 topic(s)"},
            {"service": "Airflow", "status": "ok", "detail": "HTTP 200"},
            {"service": "Debezium Connect", "status": "ok", "detail": "HTTP 200"},
            {"service": "Grafana", "status": "ok", "detail": "HTTP 200"},
        ],
    )
    client = TestClient(app)
    client.auth_client = TestClient(create_auth_app(conn_factory=lambda: migrated_conn))

    r_h = client.get("/health")
    assert r_h.status_code == 200
    assert r_h.json()["status"] == "ok"

    service.create_user(migrated_conn, login="adm_sys", password="RootStrongPassPhrase!2026#7", role="admin")
    tok = _login(client, "adm_sys", "RootStrongPassPhrase!2026#7", "admin").json()["access_token"]
    r_sys = client.get("/admin/system-status", headers={"Authorization": f"Bearer {tok}"})
    assert r_sys.status_code == 200
    body = r_sys.json()
    names = {s["service"] for s in body["services"]}
    assert {"PostgreSQL", "API FastAPI", "Kafka", "Airflow", "Debezium Connect", "Grafana"}.issubset(names)
    assert body["model"]["model_alias"] == "production"
    assert body["disk"]["free_gb"] > 0
    assert body["disk"]["total_gb"] > 0
    assert body["links"]["grafana_url"] == "http://127.0.0.1:3000"
    assert body["links"]["airflow_url"] == "http://127.0.0.1:8080"


def test_api_reauth_required_for_sensitive_routes(api_env):
    """POST /admin/settings, /admin/governance/retention(apply=True) et /admin/governance/erase exigent POST /auth/reauth."""
    client, conn, _ = api_env
    pw = "RootStrongPassPhrase!2026#8"
    service.create_user(conn, login="adm_reauth_api", password=pw, role="admin")
    tok = _login(client, "adm_reauth_api", pw, "admin").json()["access_token"]
    h = {"Authorization": f"Bearer {tok}"}

    assert client.post("/admin/settings", headers=h, json={"low_threshold": 0.90, "high_threshold": 0.99, "reason": "test"}).status_code == 403
    assert client.post("/admin/governance/retention", headers=h, json={"apply": True}).status_code == 403
    assert client.post("/admin/governance/erase", headers=h, json={"customer_id": "C12345"}).status_code == 403

    assert client.auth_client.post("/auth/reauth", headers=h, json={"password": pw}).status_code == 200
    r_set = client.post("/admin/settings", headers=h, json={"low_threshold": 0.90, "high_threshold": 0.99, "reason": "avec reauth"})
    assert r_set.status_code == 200


def test_default_system_probe_and_governance_admin(monkeypatch, migrated_conn):
    """Vérifie la sonde Kafka réelle (confluent_kafka.admin.AdminClient) et GET /admin/governance."""
    import types
    import requests
    import confluent_kafka.admin as ck_admin

    class _FakeAdmin:
        def __init__(self, cfg):
            self.cfg = cfg

        def list_topics(self, timeout=3.0):
            return types.SimpleNamespace(topics={"transactions_live": None, "fraudlens_cdc.public.alerts": None})

    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")
    monkeypatch.setattr(ck_admin, "AdminClient", _FakeAdmin)
    monkeypatch.setattr(
        requests,
        "get",
        lambda url, timeout=3.0: types.SimpleNamespace(status_code=200),
    )

    app = create_app(
        conn_factory=lambda: migrated_conn,
        model_info_fn=lambda conn: {
            "model_name": "fraudlens-detector",
            "model_alias": "production",
            "model_version": "3",
            "algo": "xgboost",
            "low_threshold": 0.000403,
            "high_threshold": 0.800526,
            "settings_version": 2,
        },
    )
    client = TestClient(app)
    client.auth_client = TestClient(create_auth_app(conn_factory=lambda: migrated_conn))

    service.create_user(migrated_conn, login="adm_probe", password="RootStrongPassPhrase!2026#9", role="admin")
    tok = _login(client, "adm_probe", "RootStrongPassPhrase!2026#9", "admin").json()["access_token"]
    h = {"Authorization": f"Bearer {tok}"}

    r_sys = client.get("/admin/system-status", headers=h)
    assert r_sys.status_code == 200
    services = {s["service"]: s for s in r_sys.json()["services"]}
    assert services["Kafka"]["status"] == "ok"
    assert "2 topic(s)" in services["Kafka"]["detail"]
    assert services["Debezium Connect"]["status"] == "ok"
    assert services["Auth"]["status"] == "ok"

    r_gov = client.get("/admin/governance", headers=h)
    assert r_gov.status_code == 200
    assert "access_log" in r_gov.json()

    r_bench = client.get("/admin/models/benchmark", headers=h)
    assert r_bench.status_code == 200
    assert "models" in r_bench.json()

    service.create_user(migrated_conn, login="an_bench_blk", password="RootStrongPassPhrase!2026#9", role="analyst")
    tok_an = _login(client, "an_bench_blk", "RootStrongPassPhrase!2026#9", "analyst").json()["access_token"]
    assert client.get("/admin/models/benchmark", headers={"Authorization": f"Bearer {tok_an}"}).status_code == 403


def test_strict_analyst_admin_separation_routes(api_env):
    """Vérifie la séparation stricte côté backend : l'analyste accède à /analyst/*, l'admin reçoit 403 dessus."""
    client, conn, _ = api_env
    pw = "RootStrongPassPhrase!2026#9"
    service.create_user(conn, login="an_sep", password=pw, role="analyst")
    service.create_user(conn, login="adm_sep", password=pw, role="admin")
    tok_an = _login(client, "an_sep", pw, "analyst").json()["access_token"]
    tok_adm = _login(client, "adm_sep", pw, "admin").json()["access_token"]
    h_an = {"Authorization": f"Bearer {tok_an}"}
    h_adm = {"Authorization": f"Bearer {tok_adm}"}

    # Analyste autorisé sur ses routes analytiques / modèles / SHAP
    assert client.get("/analyst/models/info", headers=h_an).status_code == 200
    assert client.get("/analyst/models/benchmark", headers=h_an).status_code == 200
    assert client.get("/analyst/analytics", headers=h_an).status_code == 200
    assert client.post(
        "/analyst/models/try",
        headers=h_an,
        json={"step": 600, "type": "TRANSFER", "amount": 1000.0, "oldbalanceOrg": 1000.0, "newbalanceOrig": 0.0, "oldbalanceDest": 0.0, "newbalanceDest": 1000.0},
    ).status_code == 200

    # Admin refusé (403) sur toutes les routes analytiques réservées à l'analyste
    assert client.get("/analyst/models/info", headers=h_adm).status_code == 403
    assert client.get("/analyst/models/benchmark", headers=h_adm).status_code == 403
    assert client.get("/analyst/analytics", headers=h_adm).status_code == 403
    assert client.post(
        "/analyst/models/try",
        headers=h_adm,
        json={"step": 600, "type": "TRANSFER", "amount": 1000.0, "oldbalanceOrg": 1000.0, "newbalanceOrig": 0.0, "oldbalanceDest": 0.0, "newbalanceDest": 1000.0},
    ).status_code == 403

    # Admin autorisé sur /admin/security/overview et auth:/admin/security/users, analyste refusé (403)
    assert client.get("/admin/security/overview", headers=h_adm).status_code == 200
    assert client.get("/admin/security/overview", headers=h_an).status_code == 403
    assert client.auth_client.get("/admin/security/users", headers=h_adm).status_code == 200
    assert client.auth_client.get("/admin/security/users", headers=h_an).status_code == 403

    # /health/ready et format d'erreur unifié (code, message, request_id, X-Request-ID)
    r_ready_api = client.get("/health/ready")
    assert r_ready_api.status_code == 200
    assert r_ready_api.json()["production_model"] is True

    r_ready_auth = client.auth_client.get("/health/ready")
    assert r_ready_auth.status_code == 200
    assert r_ready_auth.json()["postgres"] is True

    r_err = client.get("/admin/security/overview", headers=h_an)
    assert r_err.status_code == 403
    err_body = r_err.json()
    assert err_body["code"] == "FORBIDDEN"
    assert err_body["message"]
    assert err_body["request_id"]
    assert r_err.headers.get("X-Request-ID") == err_body["request_id"]


