"""Tests des migrations PostgreSQL et de l'immutabilité du journal alert_events.

Base utilisée : base de TEST séparée (fixture `pg_schema_conn` de conftest.py,
POSTGRES_TEST_DB ou "<POSTGRES_DB>_test"), jamais la base de développement.
"""

import os
from pathlib import Path

import psycopg
import pytest

from scripts.migrate_db import DEFAULT_MIGRATIONS_DIR, apply_migrations
from src.common.db import get_connection, get_dev_dbname

MIGRATION_FILES = sorted(Path(DEFAULT_MIGRATIONS_DIR).glob("*.sql"))


def _mlflow_kwargs():
    return {
        "tracking_uri": os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
        "model_name": os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
        "model_alias": os.getenv("DEFAULT_MODEL_ALIAS", "staging-a1"),
    }


def test_tests_never_use_development_database(pg_schema_conn):
    """Garde-fou : la connexion de test ne pointe jamais sur la base de développement."""
    conn, _, test_db = pg_schema_conn
    with conn.cursor() as cur:
        cur.execute("SELECT current_database() AS db;")
        current_db = cur.fetchone()["db"]
    assert current_db == test_db
    assert current_db != get_dev_dbname()


def test_migrations_idempotent_without_data_loss(pg_schema_conn):
    """Vérifie que migrate_db et le SQL brut sont idempotents sans perte de données."""
    conn, schema_name, test_db = pg_schema_conn

    first = apply_migrations(conn, migrations_dir=DEFAULT_MIGRATIONS_DIR, seed_settings=False, **_mlflow_kwargs())
    assert first["applied"] == [f.name for f in MIGRATION_FILES]
    assert first["skipped"] == []

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO alerts (
                    transaction_id, customer_pseudo_id, type, amount, score,
                    decision, status, priority, model_version, settings_version
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (999001, "a" * 64, "TRANSFER", 12345.0, 0.995, "bloquer simulé", "nouvelle", 1, "2", 1),
            )
            cur.execute(
                """
                INSERT INTO model_settings (version, low_threshold, high_threshold, author, reason)
                VALUES (1, 0.95, 0.99, 'test', 'valeur de test');
                """
            )

    second = apply_migrations(conn, migrations_dir=DEFAULT_MIGRATIONS_DIR, seed_settings=True, **_mlflow_kwargs())
    assert second["applied"] == []
    assert second["skipped"] == first["applied"]
    assert second["seeded_model_settings"] is None

    # Ré-exécution directe du SQL brut de chaque fichier (idempotence DDL)
    for sql_file in MIGRATION_FILES:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(sql_file.read_text(encoding="utf-8"))

    with get_connection(dbname=test_db, search_path=schema_name) as fresh_conn:
        with fresh_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM schema_migrations;")
            assert cur.fetchone()["cnt"] == len(MIGRATION_FILES)
            cur.execute("SELECT COUNT(*) AS cnt, MAX(settings_version) AS sv FROM alerts;")
            row = cur.fetchone()
            assert row["cnt"] == 1 and row["sv"] == 1
            cur.execute("SELECT low_threshold FROM model_settings WHERE version = 1;")
            assert cur.fetchone()["low_threshold"] == pytest.approx(0.95)


def test_alert_events_forbids_update_and_delete(migrated_conn):
    """Vérifie que le déclencheur SQL interdit toute modification/suppression et qu'aucun commentaire libre n'est stocké."""
    conn = migrated_conn
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = current_schema() AND table_name = 'alert_events';
                """
            )
            cols = {r["column_name"] for r in cur.fetchall()}
            assert "comment" not in cols

            cur.execute(
                """
                INSERT INTO alerts (
                    transaction_id, customer_pseudo_id, type, amount, score,
                    decision, status, priority, model_version
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING alert_id;
                """,
                (888001, "b" * 64, "CASH_OUT", 5000.0, 0.991, "vérifier", "nouvelle", 2, "2"),
            )
            alert_id = cur.fetchone()["alert_id"]
            cur.execute(
                """
                INSERT INTO alert_events (alert_id, old_status, new_status, analyst, source)
                VALUES (%s, NULL, 'nouvelle', NULL, 'scoring_job')
                RETURNING event_id;
                """,
                (alert_id,),
            )
            event_id = cur.fetchone()["event_id"]

    with pytest.raises(psycopg.errors.InsufficientPrivilege) as exc_update:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("UPDATE alert_events SET source = %s WHERE event_id = %s;", ("altération", event_id))
    assert "immuable" in str(exc_update.value).lower()

    with pytest.raises(psycopg.errors.InsufficientPrivilege) as exc_delete:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("DELETE FROM alert_events WHERE event_id = %s;", (event_id,))
    assert "immuable" in str(exc_delete.value).lower()

    with conn.cursor() as cur:
        cur.execute("SELECT source FROM alert_events WHERE event_id = %s;", (event_id,))
        assert cur.fetchone()["source"] == "scoring_job"
