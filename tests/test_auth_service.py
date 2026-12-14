"""Tests unitaires et d'isolation du microservice d'authentification (`src/auth/app.py` - S1)."""

from datetime import datetime, timedelta, timezone
import logging

from fastapi.testclient import TestClient
import jwt
import pytest

from src.alerts import service
from src.api.app import create_app
from src.api.security import EXAMPLE_JWT_SECRET, JWT_ALGORITHM
from src.auth.app import create_auth_app


@pytest.fixture()
def auth_env(monkeypatch, migrated_conn):
    test_secret = "test_only_auth_jwt_secret_9f8e7d6c5b4a3210"
    monkeypatch.setenv("JWT_SECRET", test_secret)
    monkeypatch.setenv("JWT_EXPIRE_MINUTES", "30")
    monkeypatch.setenv("REAUTH_TTL_MINUTES", "5")
    monkeypatch.setenv("MAX_ACTIVE_ADMINS", "3")
    monkeypatch.setenv("REGISTER_RATE_LIMIT_PER_HOUR", "5")
    auth_app = create_auth_app(conn_factory=lambda: migrated_conn)
    api_app = create_app(conn_factory=lambda: migrated_conn, model_info_fn=lambda c: {"model_alias": "production"})
    return TestClient(auth_app), TestClient(api_app), migrated_conn, test_secret


def test_auth_refuses_missing_or_example_jwt_secret(monkeypatch, migrated_conn):
    """Le microservice Auth refuse de démarrer si JWT_SECRET est absent ou égal à la valeur d'exemple."""
    monkeypatch.setenv("JWT_SECRET", "")
    with pytest.raises(RuntimeError, match="JWT_SECRET manquant"):
        create_auth_app(conn_factory=lambda: migrated_conn)

    monkeypatch.setenv("JWT_SECRET", EXAMPLE_JWT_SECRET)
    with pytest.raises(RuntimeError, match="valeur d'exemple"):
        create_auth_app(conn_factory=lambda: migrated_conn)


def test_auth_actor_type_mismatch_pending_rejected_and_lockout(auth_env):
    """Teste actor_type, vérification MDP avant statut, verrouillage croissant, /auth/me et changement MDP."""
    client, _, conn, secret = auth_env
    u = service.create_user(
        conn,
        login="auth_charlie",
        password="InitStrongPassPhrase!2026",
        role="analyst",
        must_change_password=True,
    )

    # 1. Réponse identique pour login inconnu, mauvais mot de passe et actor_type incorrect
    r_unknown = client.post("/auth/login", json={"login": "nobody", "password": "WrongPassword123", "actor_type": "analyst"})
    r_wrong = client.post("/auth/login", json={"login": "auth_charlie", "password": "WrongPassword123", "actor_type": "analyst"})
    r_mismatch = client.post("/auth/login", json={"login": "auth_charlie", "password": "InitStrongPassPhrase!2026", "actor_type": "admin"})
    assert r_unknown.status_code == 401
    assert r_wrong.status_code == 401
    assert r_mismatch.status_code == 401
    assert r_unknown.json()["detail"] == r_wrong.json()["detail"] == r_mismatch.json()["detail"]

    # 2. Verrouillage croissant après 5 échecs (délai >= 15 min)
    for _ in range(4):
        client.post("/auth/login", json={"login": "auth_charlie", "password": "WrongPassword123", "actor_type": "analyst"})
    assert client.post("/auth/login", json={"login": "auth_charlie", "password": "InitStrongPassPhrase!2026", "actor_type": "analyst"}).status_code == 423

    # Déverrouillage puis /auth/me et changement de mot de passe
    with conn.cursor() as cur:
        cur.execute("UPDATE analysts SET failed_attempts = 0, locked_until = NULL WHERE analyst_id = %s;", (u["analyst_id"],))
        conn.commit()

    tok = client.post(
        "/auth/login",
        json={"login": "auth_charlie", "password": "InitStrongPassPhrase!2026", "actor_type": "analyst"},
    ).json()["access_token"]
    headers = {"Authorization": f"Bearer {tok}"}

    me_resp = client.get("/auth/me", headers=headers)
    assert me_resp.status_code == 200
    assert me_resp.json()["must_change_password"] is True

    # Rejet mot de passe faible / contenant le login
    assert client.post("/auth/change-password", headers=headers, json={"new_password": "password1234"}).status_code == 400
    assert client.post("/auth/change-password", headers=headers, json={"new_password": "Strong_auth_charlie_2026!"}).status_code == 400

    r_chg = client.post("/auth/change-password", headers=headers, json={"new_password": "ValidStrongPassPhrase!2026"})
    assert r_chg.status_code == 200
    assert r_chg.json()["user"]["must_change_password"] is False

    # Jeton expiré refusé
    expired_tok = jwt.encode(
        {
            "jti": "expired-auth-jti",
            "sub": str(u["analyst_id"]),
            "login": "auth_charlie",
            "role": "analyst",
            "exp": int((datetime.now(timezone.utc) - timedelta(minutes=5)).timestamp()),
        },
        secret,
        algorithm=JWT_ALGORITHM,
    )
    assert client.get("/auth/me", headers={"Authorization": f"Bearer {expired_tok}"}).status_code == 401


def test_register_no_enumeration_extra_fields_rate_limit_and_approval(auth_env):
    """Teste /auth/register (pending, 422 extra field, mots de passe faibles, 429, notifications, approve/reject)."""
    client, _, conn, _ = auth_env
    adm = service.create_user(conn, login="adm_reg", password="RootStrongPassPhrase!2026#1", role="admin")

    # Champ role ou status rejeté (422)
    assert client.post(
        "/auth/register",
        json={"login": "hacker1", "display_name": "Hacker", "password": "StrongPassPhrase!2026#9", "role": "admin"},
    ).status_code == 422
    assert client.post(
        "/auth/register",
        json={"login": "hacker1", "display_name": "Hacker", "password": "StrongPassPhrase!2026#9", "status": "active"},
    ).status_code == 422

    # Mot de passe courant ou contenant le login refusé
    assert client.post(
        "/auth/register",
        json={"login": "jdupont", "display_name": "Jean Dupont", "password": "password1234"},
    ).status_code == 400
    assert client.post(
        "/auth/register",
        json={"login": "jdupont", "display_name": "Jean Dupont", "password": "Strong_jdupont_Pass!2026"},
    ).status_code == 400

    # Demande valide -> 202 + notification admin + statut pending
    r1 = client.post(
        "/auth/register",
        json={"login": "jdupont", "display_name": "Jean Dupont", "password": "ValidRegisterPass!2026#1", "registration_note": "Équipe SOC"},
    )
    assert r1.status_code == 202
    # Même login -> réponse strictement identique (aucune énumération)
    r_dup = client.post(
        "/auth/register",
        json={"login": "jdupont", "display_name": "Jean Dupont", "password": "AnotherValidPass!2026#2"},
    )
    assert r_dup.status_code == 202
    assert r1.json() == r_dup.json()

    # Pending : mauvais MDP -> 401 générique ; bon MDP -> 403 explicite
    assert client.post("/auth/login", json={"login": "jdupont", "password": "WrongPassword999", "actor_type": "analyst"}).status_code == 401
    r_pend = client.post("/auth/login", json={"login": "jdupont", "password": "ValidRegisterPass!2026#1", "actor_type": "analyst"})
    assert r_pend.status_code == 403
    assert "attente" in r_pend.json()["detail"].lower()

    # Notification créée pour l'administrateur
    assert service.count_unread_notifications(conn, adm["analyst_id"]) == 1

    # Connexion admin et liste des demandes
    tok_adm = client.post("/auth/login", json={"login": "adm_reg", "password": "RootStrongPassPhrase!2026#1", "actor_type": "admin"}).json()["access_token"]
    h_adm = {"Authorization": f"Bearer {tok_adm}"}
    regs = client.get("/admin/registrations", headers=h_adm).json()["registrations"]
    assert len(regs) == 1
    reg_id = regs[0]["analyst_id"]

    # Approbation exige réauthentification récente
    assert client.post(f"/admin/registrations/{reg_id}/approve", headers=h_adm).status_code == 403
    assert client.post("/auth/reauth", headers=h_adm, json={"password": "RootStrongPassPhrase!2026#1"}).status_code == 200
    r_app = client.post(f"/admin/registrations/{reg_id}/approve", headers=h_adm)
    assert r_app.status_code == 200
    assert r_app.json()["role"] == "analyst"
    assert r_app.json()["status"] == "active"

    # Le compte approuvé peut maintenant se connecter comme analyste (jamais comme admin)
    assert client.post("/auth/login", json={"login": "jdupont", "password": "ValidRegisterPass!2026#1", "actor_type": "analyst"}).status_code == 200
    assert client.post("/auth/login", json={"login": "jdupont", "password": "ValidRegisterPass!2026#1", "actor_type": "admin"}).status_code == 401

    # Limitation de débit (max 5/h : 2 déjà consommés + 3 autres -> 6e à 429)
    for idx in range(3):
        assert client.post(
            "/auth/register",
            json={"login": f"cand_{idx}", "display_name": f"Cand {idx}", "password": f"ValidCandPass!2026#{idx}"},
        ).status_code == 202
    assert client.post(
        "/auth/register",
        json={"login": "cand_over", "display_name": "Cand Over", "password": "ValidCandPass!2026#99"},
    ).status_code == 429


def test_revocation_immediate_role_and_status_enforcement_and_admin_protections(auth_env, caplog):
    """Teste logout jti révoqué, effet immédiat désactivation/changement rôle, max 3 admins, dernier admin et auto-protection."""
    client, api_client, conn, _ = auth_env
    an = service.create_user(conn, login="an_rbac", password="WorkerStrongPassPhrase!2026#1", role="analyst")
    adm1 = service.create_user(conn, login="adm_one", password="RootStrongPassPhrase!2026#1", role="admin")

    tok_an = client.post("/auth/login", json={"login": "an_rbac", "password": "WorkerStrongPassPhrase!2026#1", "actor_type": "analyst"}).json()["access_token"]
    tok_adm1 = client.post("/auth/login", json={"login": "adm_one", "password": "RootStrongPassPhrase!2026#1", "actor_type": "admin"}).json()["access_token"]
    h_an = {"Authorization": f"Bearer {tok_an}"}
    h_adm1 = {"Authorization": f"Bearer {tok_adm1}"}

    # Analyste refusé sur toutes les routes d'administration de auth
    assert client.get("/admin/users", headers=h_an).status_code == 403
    assert client.post("/admin/users", headers=h_an, json={"login": "xuser", "password": "StrongPassPhrase!2026#2", "role": "analyst"}).status_code == 403
    assert client.post("/admin/users/admins", headers=h_an, json={"login": "xadmin", "display_name": "X Admin"}).status_code == 403
    assert client.patch(f"/admin/users/{adm1['analyst_id']}", headers=h_an, json={"active": False}).status_code == 403
    assert client.delete(f"/admin/users/{adm1['analyst_id']}", headers=h_an).status_code == 403
    assert client.get("/admin/registrations", headers=h_an).status_code == 403
    assert client.post("/admin/registrations/1/approve", headers=h_an).status_code == 403
    assert client.post("/admin/registrations/1/reject", headers=h_an, json={"reason": "non"}).status_code == 403

    # Dernier administrateur protégé (désactivation, rétrogradation, suppression, auto-modification)
    assert client.post("/auth/reauth", headers=h_adm1, json={"password": "RootStrongPassPhrase!2026#1"}).status_code == 200
    assert client.patch(f"/admin/users/{adm1['analyst_id']}", headers=h_adm1, json={"active": False}).status_code == 409
    assert client.patch(f"/admin/users/{adm1['analyst_id']}", headers=h_adm1, json={"role": "analyst"}).status_code == 409
    assert client.delete(f"/admin/users/{adm1['analyst_id']}", headers=h_adm1).status_code == 409

    # Création de 2 nouveaux admins (plafond 3 atteint au 4e) sans fuite de mot de passe dans les journaux
    with caplog.at_level(logging.DEBUG):
        r_a2 = client.post("/admin/users/admins", headers=h_adm1, json={"login": "adm_two", "display_name": "Admin Two"})
        assert r_a2.status_code == 201
        temp_pw2 = r_a2.json()["temporary_password"]
        assert r_a2.json()["user"]["must_change_password"] is True
        assert temp_pw2 not in caplog.text

        r_a3 = client.post("/admin/users/admins", headers=h_adm1, json={"login": "adm_three", "display_name": "Admin Three"})
        assert r_a3.status_code == 201

        # 4e admin refusé (max 3)
        assert client.post("/admin/users/admins", headers=h_adm1, json={"login": "adm_four", "display_name": "Admin Four"}).status_code == 409

    # Changement de rôle immédiat sur jeton existant : adm_two rétrogradé -> son jeton est immédiatement 403 sur route admin !
    tok_a2_init = client.post("/auth/login", json={"login": "adm_two", "password": temp_pw2, "actor_type": "admin"}).json()["access_token"]
    assert client.post("/auth/change-password", headers={"Authorization": f"Bearer {tok_a2_init}"}, json={"new_password": "AdminTwoStrongPass!2026"}).status_code == 200
    tok_a2 = client.post("/auth/login", json={"login": "adm_two", "password": "AdminTwoStrongPass!2026", "actor_type": "admin"}).json()["access_token"]
    h_a2 = {"Authorization": f"Bearer {tok_a2}"}
    assert api_client.get("/stats", headers=h_a2).status_code == 200

    # Auto-modification interdite même avec 3 admins (statut ET rôle)
    assert client.patch(f"/admin/users/{adm1['analyst_id']}", headers=h_adm1, json={"active": False}).status_code == 409
    assert client.patch(f"/admin/users/{adm1['analyst_id']}", headers=h_adm1, json={"role": "analyst"}).status_code == 409

    # adm1 rétrograde adm_two -> effet immédiat sur tok_a2
    assert client.patch(f"/admin/users/{r_a2.json()['user']['analyst_id']}", headers=h_adm1, json={"role": "analyst"}).status_code == 200
    assert api_client.get("/stats", headers=h_a2).status_code == 403
    assert client.get("/admin/users", headers=h_a2).status_code == 403

    # Désactivation immédiate d'an_rbac -> son jeton est immédiatement refusé sur api et auth
    assert api_client.get("/alerts", headers=h_an).status_code == 200
    assert client.patch(f"/admin/users/{an['analyst_id']}", headers=h_adm1, json={"active": False}).status_code == 200
    assert api_client.get("/alerts", headers=h_an).status_code == 403
    assert client.get("/auth/me", headers=h_an).status_code == 403

    # Déconnexion révoque immédiatement le jti sur auth et api
    assert client.post("/auth/logout", headers=h_adm1).status_code == 200
    assert client.get("/auth/me", headers=h_adm1).status_code == 401
    assert api_client.get("/alerts", headers=h_adm1).status_code == 401


def test_reset_admin_password_unlocks_last_admin(auth_env):
    """La commande technique reset_admin_password_cli déverrouille et réinitialise le dernier administrateur."""
    client, _, conn, _ = auth_env
    service.create_user(conn, login="last_adm", password="RootStrongPassPhrase!2026#9", role="admin")
    for _ in range(5):
        client.post("/auth/login", json={"login": "last_adm", "password": "WrongPassword999", "actor_type": "admin"})
    assert client.post("/auth/login", json={"login": "last_adm", "password": "RootStrongPassPhrase!2026#9", "actor_type": "admin"}).status_code == 423

    res = service.reset_admin_password_cli(
        conn,
        login="last_adm",
        new_password="RecoveredStrongPass!2026#1",
        must_change_password=False,
    )
    assert res["status"] == "active"
    assert client.post("/auth/login", json={"login": "last_adm", "password": "RecoveredStrongPass!2026#1", "actor_type": "admin"}).status_code == 200


def test_auth_cors_restricted_to_ui_origin(auth_env):
    """CORS autorise uniquement l'origine de l'interface sur le microservice Auth."""
    client, _, _, _ = auth_env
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
