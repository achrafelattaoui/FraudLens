"""Fixtures partagées : base PostgreSQL de TEST séparée (jamais la base de développement).

- La base de test est nommée par POSTGRES_TEST_DB (défaut : "<POSTGRES_DB>_test").
- Elle est créée au besoin au début de la session pytest et supprimée à la fin.
- Chaque test PostgreSQL travaille dans un schéma temporaire de cette base de test.
"""

import os
import shutil
import uuid

import pytest

from src.common.db import get_connection, get_dev_dbname, validate_identifier


def _test_dbname() -> str:
    dev_db = get_dev_dbname()
    test_db = os.getenv("POSTGRES_TEST_DB") or f"{dev_db}_test"
    validate_identifier(test_db)
    if test_db == dev_db:
        raise RuntimeError(
            f"Sécurité : la base de test ({test_db}) ne peut pas être la base de développement."
        )
    return test_db


def _maintenance_dbname() -> str:
    return validate_identifier(os.getenv("POSTGRES_MAINTENANCE_DB", "postgres"))


@pytest.fixture(scope="session")
def pg_test_dbname():
    """Crée la base de test séparée pour la session, puis la supprime à la fin."""
    test_db = _test_dbname()
    with get_connection(dbname=_maintenance_dbname(), autocommit=True) as admin:
        with admin.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (test_db,))
            if cur.fetchone() is None:
                cur.execute(f'CREATE DATABASE "{test_db}"')
    try:
        yield test_db
    finally:
        with get_connection(dbname=_maintenance_dbname(), autocommit=True) as admin:
            with admin.cursor() as cur:
                cur.execute(f'DROP DATABASE IF EXISTS "{test_db}" WITH (FORCE)')


@pytest.fixture()
def pg_schema_conn(pg_test_dbname):
    """Connexion vers un schéma temporaire vide de la base de TEST (supprimé après le test)."""
    schema_name = f"t_{uuid.uuid4().hex[:12]}"
    with get_connection(dbname=pg_test_dbname, autocommit=True) as admin:
        with admin.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema_name}"')
    try:
        with get_connection(dbname=pg_test_dbname, search_path=schema_name) as conn:
            yield conn, schema_name, pg_test_dbname
    finally:
        with get_connection(dbname=pg_test_dbname, autocommit=True) as admin:
            with admin.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


@pytest.fixture()
def migrated_conn(pg_schema_conn):
    """Schéma temporaire de la base de TEST avec toutes les migrations appliquées."""
    from scripts.migrate_db import DEFAULT_MIGRATIONS_DIR, apply_migrations

    conn, schema_name, dbname = pg_schema_conn
    apply_migrations(
        conn,
        migrations_dir=DEFAULT_MIGRATIONS_DIR,
        tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
        model_name=os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
        model_alias=os.getenv("DEFAULT_MODEL_ALIAS", "staging-a1"),
        seed_settings=False,
    )
    yield conn


@pytest.fixture(autouse=True)
def cleanup_slow_test_tmp(request):
    """Nettoie les répertoires temporaires créés par les tests lents (@pytest.mark.slow)."""
    tmp_dir = (
        request.getfixturevalue("tmp_path")
        if (request.node.get_closest_marker("slow") and "tmp_path" in request.fixturenames)
        else None
    )
    yield
    if tmp_dir is not None and tmp_dir.exists():
        for child in list(tmp_dir.iterdir()):
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            else:
                try:
                    child.unlink(missing_ok=True)
                except OSError:
                    pass


@pytest.fixture(scope="session", autouse=True)
def stop_spark_at_session_end():
    """Arrête proprement l'éventuelle SparkSession partagée en fin de session pytest."""
    yield
    try:
        from pyspark.sql import SparkSession

        active = SparkSession.getActiveSession()
        if active is not None:
            active.stop()
    except Exception:
        pass
