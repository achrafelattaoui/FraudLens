"""Tests pour la création idempotente et l'isolation des comptes fictifs de démonstration."""

from __future__ import annotations

import json
import os
from pathlib import Path

from fastapi.testclient import TestClient
import pytest

from src.alerts import service
from src.api.app import create_app
from src.api.setup_demo_accounts import (
    DEMO_ACCOUNTS,
    generate_compliant_password,
    purge_demo_accounts,
    setup_demo_accounts,
)
from src.auth.app import create_auth_app


def _make_auth_http_adapter(auth_client: TestClient):
    def _call(method: str, url: str, *, headers=None, json_body=None):
        path = "/" + url.split("://", 1)[-1].split("/", 1)[-1]
        return auth_client.request(method, path, headers=headers, json=json_body)

    return _call


def test_setup_demo_accounts_refuses_outside_dev(monkeypatch, tmp_path):
    """Refuse de s'exécuter si ENVIRONMENT != dev."""
    monkeypatch.setenv("ENVIRONMENT", "prod")
    with pytest.raises(RuntimeError, match="ENVIRONMENT=dev"):
        setup_demo_accounts(creds_path=tmp_path / ".demo_credentials.local")
    with pytest.raises(RuntimeError, match="ENVIRONMENT=dev"):
        purge_demo_accounts(creds_path=tmp_path / ".demo_credentials.local")


def test_setup_demo_accounts_idempotent_policies_and_rbac(migrated_conn, monkeypatch, tmp_path, capsys):
    """Teste création idempotente, politique MDP, blocage pending/disabled, changement MDP Imane Tazi et isolation."""
    monkeypatch.setenv("ENVIRONMENT", "dev")
    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")
    monkeypatch.setenv("MAX_ACTIVE_ADMINS", "5")
    monkeypatch.setenv("REGISTER_RATE_LIMIT_PER_HOUR", "10")

    creds_file = tmp_path / ".demo_credentials.local"
    auth_app = create_auth_app(conn_factory=lambda: migrated_conn)
    auth_client = TestClient(auth_app)
    api_app = create_app(
        conn_factory=lambda: migrated_conn,
        model_info_fn=lambda c: {"model_version": "3", "model_alias": "production", "algo": "xgboost"},
    )
    api_client = TestClient(api_app)
    http_adapter = _make_auth_http_adapter(auth_client)

    # 1. Exécution initiale
    res1 = setup_demo_accounts(
        auth_base_url="http://test-auth",
        creds_path=creds_file,
        http_fn=http_adapter,
        conn_factory=lambda: migrated_conn,
    )
    assert res1["created"] == 11
    assert creds_file.exists()

    # 2. Idempotence à la seconde exécution
    res2 = setup_demo_accounts(
        auth_base_url="http://test-auth",
        creds_path=creds_file,
        http_fn=http_adapter,
        conn_factory=lambda: migrated_conn,
    )
    assert res2["created"] == 0
    assert res2["existing"] == 11

    # 3. Mots de passe conformes (>= 16 car.) et absents des sorties
    creds = json.loads(creds_file.read_text(encoding="utf-8"))
    assert len(creds) == 11
    captured = capsys.readouterr()
    for spec in DEMO_ACCOUNTS:
        pw = creds[spec.login]["password"]
        assert len(pw) >= 16
        service.validate_password_policy(pw, login=spec.login)
        assert pw not in captured.out
        assert pw not in captured.err

    # 4. Comptes en attente et désactivé impossibles à connecter (403)
    for blocked_login in ("mehdi.lahlou", "khadija.berrada", "anass.fassi"):
        r_blk = auth_client.post(
            "/auth/login",
            json={"login": blocked_login, "password": creds[blocked_login]["password"], "actor_type": "analyst"},
        )
        assert r_blk.status_code == 403

    # 5. Parcours changement de mot de passe obligatoire d'Imane Tazi
    r_imane = auth_client.post(
        "/auth/login",
        json={"login": "imane.tazi", "password": creds["imane.tazi"]["password"], "actor_type": "analyst"},
    )
    assert r_imane.status_code == 200
    tok_imane = r_imane.json()["access_token"]
    assert r_imane.json()["user"]["must_change_password"] is True
    assert api_client.get("/alerts", headers={"Authorization": f"Bearer {tok_imane}"}).status_code == 403

    new_imane_pw = generate_compliant_password("imane.tazi", length=18)
    r_chg = auth_client.post(
        "/auth/change-password",
        headers={"Authorization": f"Bearer {tok_imane}"},
        json={"current_password": creds["imane.tazi"]["password"], "new_password": new_imane_pw},
    )
    assert r_chg.status_code == 200
    assert r_chg.json()["user"]["must_change_password"] is False
    assert api_client.get("/alerts", headers={"Authorization": f"Bearer {tok_imane}"}).status_code == 200

    # 6. Isolation entre analystes : Youssef ne voit pas une alerte prise par Salma (404)
    service.insert_alerts(
        migrated_conn,
        [
            {
                "transaction_id": 999001,
                "customer_pseudo_id": "C_ISO_1",
                "type": "TRANSFER",
                "amount": 5000.0,
                "score": 0.95,
                "decision": "bloquer simulé",
                "model_version": "3",
            }
        ],
        source="test",
    )
    tok_salma = auth_client.post(
        "/auth/login",
        json={"login": "salma.benjelloun", "password": creds["salma.benjelloun"]["password"], "actor_type": "analyst"},
    ).json()["access_token"]
    tok_youssef = auth_client.post(
        "/auth/login",
        json={"login": "youssef.elamrani", "password": creds["youssef.elamrani"]["password"], "actor_type": "analyst"},
    ).json()["access_token"]

    alerts_salma = api_client.get("/alerts", headers={"Authorization": f"Bearer {tok_salma}"}).json()["alerts"]
    aid = alerts_salma[0]["alert_id"]
    assert api_client.post(f"/alerts/{aid}/take", headers={"Authorization": f"Bearer {tok_salma}"}).status_code == 200
    assert api_client.get(f"/alerts/{aid}", headers={"Authorization": f"Bearer {tok_youssef}"}).status_code == 404

    # 7. Demo status endpoint
    r_demo = auth_client.get("/auth/demo-status")
    assert r_demo.status_code == 200
    assert r_demo.json()["demo_mode"] is True

    # 8. Purge anonymisée (pas de suppression physique)
    purge_res = purge_demo_accounts(
        creds_path=creds_file,
        conn_factory=lambda: migrated_conn,
    )
    assert purge_res["anonymized"] == 11
    assert not creds_file.exists()
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*)::int AS cnt FROM analysts WHERE login = 'youssef.elamrani';")
        assert cur.fetchone()["cnt"] == 1
