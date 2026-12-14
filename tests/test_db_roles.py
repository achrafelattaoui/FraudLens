"""Tests des rôles PostgreSQL à privilèges minimaux (base de test fraudlens_test)."""

import os

import psycopg
import pytest

from src.alerts import service
from src.common.db import get_connection
from src.governance.db_roles import apply_role_passwords_and_grants


@pytest.fixture()
def roles_migrated_conn(migrated_conn, pg_schema_conn):
    """Réutilise le schéma de test migré (001..016) et synchronise les mots de passe des rôles."""
    _, schema_name, dbname = pg_schema_conn
    apply_role_passwords_and_grants(dbname=dbname, search_path=schema_name)
    return migrated_conn, schema_name, dbname


def _expect_denied(conn, query: str, params=()):
    with conn.cursor() as cur:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute(query, params)
    conn.rollback()


def test_scoring_role_least_privilege_and_no_analysts_access(roles_migrated_conn):
    """Le rôle scoring écrit alertes/métriques mais ne peut ni lire analysts ni modifier/supprimer."""
    owner_conn, schema_name, dbname = roles_migrated_conn
    service.apply_threshold_settings(
        owner_conn, low_threshold=0.05, high_threshold=0.80, author="owner", reason="Init test scoring"
    )
    with get_connection(dbname=dbname, search_path=schema_name, role="scoring") as sc:
        with sc.cursor() as cur:
            cur.execute("SELECT version, low_threshold, high_threshold FROM model_settings LIMIT 1;")
            assert cur.fetchone() is not None

        inserted = service.insert_alerts(
            sc,
            [
                {
                    "transaction_id": 777001,
                    "customer_pseudo_id": "c" * 64,
                    "type": "TRANSFER",
                    "amount": 12000.0,
                    "score": 0.995,
                    "decision": "bloquer simulé",
                    "model_version": "v3",
                    "settings_version": 1,
                }
            ],
            source="scoring_job",
        )
        assert inserted == 1

        with sc.cursor() as cur:
            cur.execute(
                """
                INSERT INTO pipeline_metrics (
                    batch_id, topic, model_version, model_alias, settings_version,
                    rows_scored, alerts_created
                ) VALUES (1, 'transactions_live', 'v3', 'production', 1, 10, 1);
                """
            )
        sc.commit()

        # Interdictions strictes
        _expect_denied(sc, "SELECT COUNT(*) FROM analysts;")
        _expect_denied(sc, "SELECT COUNT(*) FROM escalations;")
        _expect_denied(sc, "SELECT COUNT(*) FROM notifications;")
        _expect_denied(sc, "SELECT COUNT(*) FROM access_log;")
        _expect_denied(sc, "UPDATE alerts SET status = 'en_cours';")
        _expect_denied(sc, "DELETE FROM alerts;")
        _expect_denied(sc, "CREATE TABLE illegal_tbl (id INT);")


def test_auth_role_exclusive_access_to_analysts_and_api_denied_secrets(roles_migrated_conn):
    """Seul fraudlens_auth lit password_hash/failed_attempts/locked_until et modifie analysts ; fraudlens_api en est privé."""
    owner_conn, schema_name, dbname = roles_migrated_conn
    with get_connection(dbname=dbname, search_path=schema_name, role="auth") as authc:
        created = service.create_user(authc, login="auth_only_user", role="analyst", password="StrongPassword#123")
        assert created["login"] == "auth_only_user"
        auth_res = service.authenticate_user(authc, login="auth_only_user", password="StrongPassword#123")
        assert auth_res["analyst_id"] == created["analyst_id"]
        service.log_access(authc, analyst_id=created["analyst_id"], action="login", resource="auth", result="autorisé")

        _expect_denied(authc, "SELECT COUNT(*) FROM alerts;")
        _expect_denied(authc, "SELECT COUNT(*) FROM escalations;")
        _expect_denied(authc, "SELECT COUNT(*) FROM model_settings;")
        _expect_denied(authc, "DELETE FROM access_log;")
        _expect_denied(authc, "CREATE TABLE auth_illegal (id INT);")

    with get_connection(dbname=dbname, search_path=schema_name, role="api") as ac:
        user_safe = service.get_user_by_id(ac, created["analyst_id"])
        assert user_safe is not None and user_safe["login"] == "auth_only_user"
        _expect_denied(ac, "SELECT password_hash FROM analysts;")
        _expect_denied(ac, "SELECT failed_attempts FROM analysts;")
        _expect_denied(ac, "SELECT locked_until FROM analysts;")
        _expect_denied(ac, "SELECT * FROM analysts;")
        _expect_denied(ac, "INSERT INTO analysts (login, role, password_hash) VALUES ('x', 'analyst', 'h');")
        _expect_denied(ac, "UPDATE analysts SET role = 'admin';")


def test_api_role_cannot_update_or_delete_audit_events_or_run_ddl(roles_migrated_conn):
    """Le rôle api gère le workflow opérationnel mais ne peut ni modifier analysts ni UPDATE/DELETE alert_events."""
    owner_conn, schema_name, dbname = roles_migrated_conn
    created = service.create_user(owner_conn, login="api_test_analyst", role="analyst", password="StrongPassword#123")
    assert created["login"] == "api_test_analyst"

    with get_connection(dbname=dbname, search_path=schema_name, role="api") as ac:
        with ac.cursor() as cur:
            cur.execute("SELECT version FROM model_settings;")
        assert service.get_user_by_id(ac, created["analyst_id"])["login"] == "api_test_analyst"

        service.insert_alerts(
            ac,
            [
                {
                    "transaction_id": 777002,
                    "customer_pseudo_id": "d" * 64,
                    "type": "CASH_OUT",
                    "amount": 9000.0,
                    "score": 0.99,
                    "decision": "bloquer simulé",
                    "model_version": "v3",
                    "settings_version": 1,
                }
            ],
            source="api",
        )
        alerts = service.list_alerts(ac)
        assert len(alerts) == 1
        service.log_access(ac, analyst_id=created["analyst_id"], action="login", resource="auth", result="autorisé")
        updated_settings = service.apply_threshold_settings(
            ac, low_threshold=0.05, high_threshold=0.85, author="admin", reason="Test API role"
        )
        assert updated_settings["version"] >= 1

        _expect_denied(ac, "UPDATE alert_events SET new_status = 'rejetée';")
        _expect_denied(ac, "DELETE FROM alert_events;")
        _expect_denied(ac, "UPDATE escalation_events SET action = 'fake';")
        _expect_denied(ac, "DELETE FROM escalation_events;")
        _expect_denied(ac, "CREATE TABLE api_illegal (id INT);")


def test_batch_role_cannot_read_analyst_login_or_password_hash(roles_migrated_conn):
    """Le rôle batch lit les colonnes sûres d'analysts (jamais login ni password_hash) et écrit le suivi."""
    owner_conn, schema_name, dbname = roles_migrated_conn
    service.create_user(owner_conn, login="hidden_login", role="analyst", password="StrongPassword#123")

    with get_connection(dbname=dbname, search_path=schema_name, role="batch") as bc:
        with bc.cursor() as cur:
            cur.execute("SELECT analyst_id, role, active, created_at FROM analysts;")
            rows = cur.fetchall()
            assert len(rows) == 1
            cur.execute("SELECT resolve_analyst_id('hidden_login') AS aid;")
            assert cur.fetchone()["aid"] == rows[0]["analyst_id"]

            cur.execute(
                "INSERT INTO batch_runs (step_name, status, rows_processed) VALUES ('score', 'success', 100) RETURNING run_id;"
            )
            rid = cur.fetchone()["run_id"]
            cur.execute("UPDATE batch_runs SET rows_processed = 120 WHERE run_id = %s;", (rid,))

            cur.execute(
                """
                INSERT INTO model_decisions (
                    action, winner_run_id, winner_model_name, winner_version,
                    val_pr_auc, val_recall, val_fp, inference_ms, exact_explainability,
                    reason, candidates_summary
                ) VALUES ('conservation', 'run1', 'xgboost', '3', 1.0, 1.0, 1, 10.0, TRUE, 'test', '[]'::jsonb);
                """
            )
        bc.commit()

        _expect_denied(bc, "SELECT login FROM analysts;")
        _expect_denied(bc, "SELECT password_hash FROM analysts;")
        _expect_denied(bc, "SELECT * FROM analysts;")
        _expect_denied(bc, "UPDATE model_decisions SET reason = 'altered';")
        _expect_denied(bc, "DELETE FROM model_decisions;")
        _expect_denied(bc, "INSERT INTO alerts (transaction_id, customer_pseudo_id, type, amount, score, decision, status, priority, model_version) VALUES (1, 'x', 'TRANSFER', 1.0, 0.5, 'vérifier', 'nouvelle', 1, 'v3');")


def test_grafana_role_is_strictly_read_only_on_allowed_tables(roles_migrated_conn):
    """Le rôle grafana est en lecture seule uniquement sur pipeline_metrics, batch_runs, drift_reports (et mart.*)."""
    _, schema_name, dbname = roles_migrated_conn
    with get_connection(dbname=dbname, search_path=schema_name, role="grafana") as gc:
        with gc.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM pipeline_metrics;")
            cur.execute("SELECT COUNT(*) FROM batch_runs;")
            cur.execute("SELECT COUNT(*) FROM drift_reports;")

        _expect_denied(gc, "SELECT COUNT(*) FROM alerts;")
        _expect_denied(gc, "SELECT COUNT(*) FROM analysts;")
        _expect_denied(gc, "SELECT COUNT(*) FROM model_settings;")
        _expect_denied(gc, "INSERT INTO pipeline_metrics (batch_id, topic, rows_scored) VALUES (1, 't', 1);")
        _expect_denied(gc, "DELETE FROM batch_runs;")
        _expect_denied(gc, "UPDATE drift_reports SET dataset_drift = TRUE;")
        _expect_denied(gc, "CREATE TABLE grafana_illegal (id INT);")


def test_role_table_grants_matrix_in_information_schema(roles_migrated_conn):
    """Vérifie la matrice réelle des privilèges dans information_schema sur la base de test."""
    conn, schema_name, _ = roles_migrated_conn
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT grantee, table_name, STRING_AGG(privilege_type, ',' ORDER BY privilege_type) AS privs
            FROM information_schema.role_table_grants
            WHERE table_schema = %s
              AND grantee IN ('fraudlens_auth', 'fraudlens_scoring', 'fraudlens_api', 'fraudlens_batch', 'fraudlens_grafana')
            GROUP BY grantee, table_name
            ORDER BY grantee, table_name;
            """,
            (schema_name,),
        )
        matrix = {(r["grantee"], r["table_name"]): r["privs"] for r in cur.fetchall()}

    assert matrix[("fraudlens_auth", "analysts")] == "DELETE,INSERT,SELECT,UPDATE"
    assert matrix[("fraudlens_auth", "revoked_tokens")] == "DELETE,INSERT,SELECT"
    assert matrix[("fraudlens_auth", "notifications")] == "INSERT,SELECT,UPDATE"
    assert matrix[("fraudlens_auth", "governance_events")] == "INSERT,SELECT"
    assert matrix[("fraudlens_auth", "access_log")] == "INSERT,SELECT"
    assert ("fraudlens_auth", "alerts") not in matrix
    assert ("fraudlens_api", "analysts") not in matrix  # SELECT au niveau colonne uniquement (sans password_hash)
    assert matrix[("fraudlens_api", "revoked_tokens")] == "SELECT"
    assert matrix[("fraudlens_scoring", "alerts")] == "INSERT,SELECT"
    assert matrix[("fraudlens_scoring", "alert_events")] == "INSERT"
    assert ("fraudlens_scoring", "analysts") not in matrix
    assert matrix[("fraudlens_api", "alert_events")] == "INSERT,SELECT"
    assert "UPDATE" not in matrix[("fraudlens_api", "alert_events")]
    assert "DELETE" not in matrix[("fraudlens_api", "alert_events")]
    assert ("fraudlens_batch", "analysts") not in matrix  # droits au niveau colonne uniquement
    assert ("fraudlens_grafana", "alerts") not in matrix
    assert matrix[("fraudlens_grafana", "pipeline_metrics")] == "SELECT"
