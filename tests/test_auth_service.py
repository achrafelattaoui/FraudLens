"""Tests unitaires et d'isolation du microservice d'authentification (`src/auth/app.py`)."""

from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient
import jwt
import pytest

from src.alerts import service
from src.api.security import EXAMPLE_JWT_SECRET, JWT_ALGORITHM
from src.auth.app import create_auth_app


@pytest.fixture()
def auth_env(monkeypatch, migrated_conn):
    test_secret = "test_only_auth_jwt_secret_9f8e7d6c5b4a3210"
    monkeypatch.setenv("JWT_SECRET", test_secret)
    monkeypatch.setenv("JWT_EXPIRE_MINUTES", "30")
    app = create_auth_app(conn_factory=lambda: migrated_conn)
    return TestClient(app), migrated_conn, test_secret


def test_auth_refuses_missing_or_example_jwt_secret(monkeypatch, migrated_conn):
    """Le microservice Auth refuse de démarrer si JWT_SECRET est absent ou égal à la valeur d'exemple."""
    monkeypatch.setenv("JWT_SECRET", "")
    with pytest.raises(RuntimeError, match="JWT_SECRET manquant"):
        create_auth_app(conn_factory=lambda: migrated_conn)

    monkeypatch.setenv("JWT_SECRET", EXAMPLE_JWT_SECRET)
    with pytest.raises(RuntimeError, match="valeur d'exemple"):
        create_auth_app(conn_factory=lambda: migrated_conn)


def test_auth_login_lockout_change_password_and_me(auth_env):
    """Teste login, message uniforme, verrouillage 5 échecs, changement MDP obligatoire et /auth/me."""
    client, conn, secret = auth_env
    u = service.create_user(
        conn,
        login="auth_charlie",
        password="CharlieInitPass!2026",
        role="analyst",
        must_change_password=True,
    )

    # Message uniforme pour login inconnu et mauvais mot de passe
    r_unknown = client.post("/auth/login", json={"login": "nobody", "password": "WrongPassword123"})
    r_wrong = client.post("/auth/login", json={"login": "auth_charlie", "password": "WrongPassword123"})
    assert r_unknown.status_code == 401 and r_wrong.status_code == 401
    assert r_unknown.json()["detail"] == r_wrong.json()["detail"]

    # 5e échec déclenche verrouillage 423
    for _ in range(4):
        client.post("/auth/login", json={"login": "auth_charlie", "password": "WrongPassword123"})
    assert client.post("/auth/login", json={"login": "auth_charlie", "password": "CharlieInitPass!2026"}).status_code == 423

    # Déverrouillage pour tester /auth/me et changement MDP
    with conn.cursor() as cur:
        cur.execute("UPDATE analysts SET failed_attempts = 0, locked_until = NULL WHERE analyst_id = %s;", (u["analyst_id"],))
        conn.commit()

    tok = client.post("/auth/login", json={"login": "auth_charlie", "password": "CharlieInitPass!2026"}).json()["access_token"]
    headers = {"Authorization": f"Bearer {tok}"}

    me_resp = client.get("/auth/me", headers=headers)
    assert me_resp.status_code == 200
    assert me_resp.json()["must_change_password"] is True

    assert client.post("/auth/change-password", headers=headers, json={"new_password": "short"}).status_code == 422
    r_chg = client.post("/auth/change-password", headers=headers, json={"new_password": "CharlieNewStrongPass!2026"})
    assert r_chg.status_code == 200
    assert r_chg.json()["user"]["must_change_password"] is False

    # Jeton expiré refusé
    expired_tok = jwt.encode(
        {
            "sub": str(u["analyst_id"]),
            "login": "auth_charlie",
            "role": "analyst",
            "exp": int((datetime.now(timezone.utc) - timedelta(minutes=5)).timestamp()),
        },
        secret,
        algorithm=JWT_ALGORITHM,
    )
    assert client.get("/auth/me", headers={"Authorization": f"Bearer {expired_tok}"}).status_code == 401


def test_auth_admin_users_rbac_and_crud(auth_env):
    """Un analyste reçoit 403 sur /admin/users ; un admin crée, liste et met à jour les comptes."""
    client, conn, _ = auth_env
    service.create_user(conn, login="an_rbac", password="AnalystStrongPass!2026", role="analyst")
    service.create_user(conn, login="adm_rbac", password="AdminStrongPass!2026", role="admin")

    tok_an = client.post("/auth/login", json={"login": "an_rbac", "password": "AnalystStrongPass!2026"}).json()["access_token"]
    tok_adm = client.post("/auth/login", json={"login": "adm_rbac", "password": "AdminStrongPass!2026"}).json()["access_token"]
    h_an = {"Authorization": f"Bearer {tok_an}"}
    h_adm = {"Authorization": f"Bearer {tok_adm}"}

    assert client.get("/admin/users", headers=h_an).status_code == 403
    assert client.post("/admin/users", headers=h_an, json={"login": "x", "password": "StrongPassword!123", "role": "analyst"}).status_code == 403
    assert client.patch("/admin/users/1", headers=h_an, json={"active": False}).status_code == 403

    r_create = client.post(
        "/admin/users",
        headers=h_adm,
        json={"login": "bob_created", "password": "BobStrongPassword!2026", "role": "analyst"},
    )
    assert r_create.status_code == 201
    bob_id = r_create.json()["analyst_id"]

    r_list = client.get("/admin/users", headers=h_adm)
    assert r_list.status_code == 200
    assert any(u["login"] == "bob_created" for u in r_list.json()["users"])

    r_patch = client.patch(f"/admin/users/{bob_id}", headers=h_adm, json={"active": False})
    assert r_patch.status_code == 200
    assert r_patch.json()["active"] is False

    r_health = client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["auth"] == "ok"


def test_auth_cors_restricted_to_ui_origin(auth_env):
    """CORS autorise uniquement l'origine de l'interface sur le microservice Auth."""
    client, _, _ = auth_env
    r_ok = client.options(
        "/auth/login",
        headers={"Origin": "http://127.0.0.1:8501", "Access-Control-Request-Method": "POST"},
    )
    assert r_ok.headers.get("access-control-allow-origin") == "http://127.0.0.1:8501"

    r_bad = client.options(
        "/auth/login",
        headers={"Origin": "https://evil.example", "Access-Control-Request-Method": "POST"},
    )
    assert "access-control-allow-origin" not in r_bad.headers
