"""Tests de durcissement sécurité (S3) et performance PostgreSQL/API (S4)."""

from pathlib import Path
import re

from fastapi import APIRouter
from fastapi.testclient import TestClient
import pytest

from src.alerts import service
from src.api.app import create_app
from src.auth.app import create_auth_app
from src.cli import console as cli_console
from src.common.db import close_all_pools, get_connection


def test_security_headers_docs_toggle_and_error_masking(monkeypatch, migrated_conn):
    """En-têtes HTTP de sécurité, /docs et /openapi.json coupés hors dev, et erreurs 500 masquées."""
    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")

    monkeypatch.setenv("ENVIRONMENT", "prod")
    auth_prod = create_auth_app(conn_factory=lambda: migrated_conn)
    api_prod = create_app(conn_factory=lambda: migrated_conn, model_info_fn=lambda c: {"model_alias": "production"})

    c_auth_prod = TestClient(auth_prod, raise_server_exceptions=False)
    c_api_prod = TestClient(api_prod, raise_server_exceptions=False)

    assert c_auth_prod.get("/docs").status_code == 404
    assert c_auth_prod.get("/openapi.json").status_code == 404
    assert c_api_prod.get("/docs").status_code == 404
    assert c_api_prod.get("/openapi.json").status_code == 404

    r_h = c_api_prod.get("/health")
    assert r_h.status_code == 200
    assert r_h.headers.get("x-content-type-options") == "nosniff"
    assert r_h.headers.get("referrer-policy") == "no-referrer"
    assert r_h.headers.get("x-frame-options") == "DENY"

    r_auth = c_api_prod.get("/alerts")
    assert r_auth.status_code == 401
    assert r_auth.headers.get("cache-control") == "no-store"

    # Vérifie que les exceptions 500 ne divulguent pas la trace interne
    router = APIRouter()

    @router.get("/boom-test")
    def _boom():
        raise RuntimeError("SECRET_INTERNAL_STACK_LEAK")

    api_prod.include_router(router)
    r_boom = c_api_prod.get("/boom-test")
    assert r_boom.status_code == 500
    assert "SECRET_INTERNAL_STACK_LEAK" not in r_boom.text
    assert r_boom.json()["detail"] == "Erreur interne du serveur."

    monkeypatch.setenv("ENVIRONMENT", "dev")
    api_dev = create_app(conn_factory=lambda: migrated_conn, model_info_fn=lambda c: {"model_alias": "production"})
    c_api_dev = TestClient(api_dev)
    assert c_api_dev.get("/docs").status_code == 200
    assert c_api_dev.get("/openapi.json").status_code == 200


def test_login_rate_limit_configured_enforced(monkeypatch, migrated_conn):
    """Le rate limit /auth/login déclenche HTTP 429 au-delà de LOGIN_RATE_LIMIT_PER_MINUTE."""
    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")
    monkeypatch.setenv("LOGIN_RATE_LIMIT_PER_MINUTE", "3")
    service.create_user(migrated_conn, login="rate_user", password="StrongPassPhrase!2026#9", role="analyst")
    client = TestClient(create_auth_app(conn_factory=lambda: migrated_conn))

    for _ in range(3):
        r = client.post("/auth/login", json={"login": "rate_user", "password": "WrongPassword999", "actor_type": "analyst"})
        assert r.status_code == 401
    r_over = client.post("/auth/login", json={"login": "rate_user", "password": "StrongPassPhrase!2026#9", "actor_type": "analyst"})
    assert r_over.status_code == 429


def test_console_refuses_non_dev_environment(monkeypatch, capsys):
    """La console de développement sans authentification refuse de démarrer si ENVIRONMENT != dev."""
    monkeypatch.setenv("ENVIRONMENT", "prod")
    rc = cli_console.main(["stats"])
    assert rc == 1


def test_no_raw_sql_string_concatenation_with_user_input():
    """Vérifie qu'aucun cur.execute de src/ ne concatène directement une chaîne avec +."""
    root = Path(__file__).resolve().parents[1] / "src"
    bad = []
    pat = re.compile(r"cur\.execute\(\s*[^)]*\+")
    for py in sorted(root.rglob("*.py")):
        txt = py.read_text(encoding="utf-8", errors="ignore")
        for idx, line in enumerate(txt.splitlines(), 1):
            if pat.search(line):
                bad.append(f"{py.name}:{idx}")
    assert bad == []


def test_postgres_pool_atomic_transaction_rollback(pg_schema_conn):
    """Vérifie que conn.transaction() reste atomique avec psycopg_pool activé."""
    _, _, dbname = pg_schema_conn
    close_all_pools()
    try:
        with get_connection(dbname=dbname, use_pool=True) as conn:
            with conn.cursor() as cur:
                cur.execute("CREATE TEMP TABLE pool_tx_check (id INT PRIMARY KEY) ON COMMIT PRESERVE ROWS;")
            conn.commit()
            with pytest.raises(RuntimeError):
                with conn.transaction():
                    with conn.cursor() as cur:
                        cur.execute("INSERT INTO pool_tx_check (id) VALUES (42);")
                    raise RuntimeError("rollback forcé")
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS cnt FROM pool_tx_check WHERE id = 42;")
                assert cur.fetchone()["cnt"] == 0
    finally:
        close_all_pools()


def test_api_pagination_limits_and_offset(monkeypatch, migrated_conn):
    """Vérifie la pagination (limit, offset, plafond API_LIST_MAX_LIMIT) sur /alerts et /admin/users."""
    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")
    monkeypatch.setenv("API_LIST_MAX_LIMIT", "2")
    auth_app = create_auth_app(conn_factory=lambda: migrated_conn)
    api_app = create_app(conn_factory=lambda: migrated_conn, model_info_fn=lambda c: {"model_alias": "production"})
    c_auth = TestClient(auth_app)
    c_api = TestClient(api_app)

    service.create_user(migrated_conn, login="adm_pag", password="RootStrongPassPhrase!2026#1", role="admin")
    for idx in range(3):
        service.create_user(migrated_conn, login=f"an_pag_{idx}", password="WorkerStrongPassPhrase!2026#2", role="analyst")

    service.insert_alerts(
        migrated_conn,
        [
            {
                "transaction_id": 91000 + i,
                "customer_pseudo_id": f"{i:064x}",
                "type": "TRANSFER",
                "amount": 1000.0 + i,
                "score": 0.99,
                "decision": "bloquer simulé",
                "model_version": "3",
                "settings_version": 1,
            }
            for i in range(3)
        ],
        source="test",
    )

    tok = c_auth.post("/auth/login", json={"login": "adm_pag", "password": "RootStrongPassPhrase!2026#1", "actor_type": "admin"}).json()["access_token"]
    h = {"Authorization": f"Bearer {tok}"}

    assert c_api.get("/alerts", headers=h, params={"limit": 3}).status_code == 422
    p1 = c_api.get("/alerts", headers=h, params={"limit": 2, "offset": 0}).json()
    p2 = c_api.get("/alerts", headers=h, params={"limit": 2, "offset": 2}).json()
    assert p1["count"] == 2 and p2["count"] == 1
    assert {a["alert_id"] for a in p1["alerts"]}.isdisjoint({a["alert_id"] for a in p2["alerts"]})

    assert c_auth.get("/admin/users", headers=h, params={"limit": 3}).status_code == 422
    u1 = c_auth.get("/admin/users", headers=h, params={"limit": 2, "offset": 0}).json()
    assert u1["count"] == 2
