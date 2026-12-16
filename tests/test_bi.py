"""Tests du schéma PostgreSQL `bi`, des privilèges minimaux `fraudlens_powerbi` et de la gouvernance Power BI."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
import pytest

from src.mart.export_bi import BI_TABLES, BI_VIEWS, _create_or_replace_bi_views, _load_model_tables
from src.mart.export_mart_to_postgres import write_dataframe_to_pg_table
import pandas as pd


def test_powerbi_role_least_privilege_matrix(migrated_conn):
    """Prouve que `fraudlens_powerbi` lit uniquement `bi.*`, jamais `public.*` ni `mart.*`, et n'écrit rien."""
    test_db = os.getenv("POSTGRES_TEST_DB", "fraudlens_test")

    # Prépare un échantillon minimal dans `bi` sur la base de test
    sample_df = pd.DataFrame(
        [
            {
                "transaction_id": 1,
                "step": 1,
                "hour_of_day": 1,
                "type": "TRANSFER",
                "amount": 1000.0,
                "customer_pseudo_id": "C_TEST_1",
                "decision": "bloquer simulé",
                "score": 0.99,
                "isFraud": 1,
            }
        ]
    )
    write_dataframe_to_pg_table(migrated_conn, schema_name="bi", table_name="fact_transactions_sample", pdf=sample_df)
    for mname, mdf in _load_model_tables(migrated_conn).items():
        write_dataframe_to_pg_table(migrated_conn, schema_name="bi", table_name=mname, pdf=mdf)
    _create_or_replace_bi_views(migrated_conn, include_names=False)

    # Définit un mot de passe temporaire sur la base de test pour le rôle fraudlens_powerbi
    tmp_pw = "TestOnlyPbiRole!2026#9"
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT current_schema() AS s;")
        test_schema = cur.fetchone()["s"]
        cur.execute(psycopg.sql.SQL("ALTER ROLE fraudlens_powerbi WITH PASSWORD {}").format(psycopg.sql.Literal(tmp_pw)))
    migrated_conn.commit()

    # Connexion avec le rôle restreint fraudlens_powerbi
    pbi_conninfo = (
        f"host={os.getenv('POSTGRES_HOST', '127.0.0.1')} "
        f"port={os.getenv('POSTGRES_PORT', '5432')} "
        f"dbname={test_db} user=fraudlens_powerbi password={tmp_pw}"
    )
    with psycopg.connect(pbi_conninfo, autocommit=True) as pbi_conn:
        with pbi_conn.cursor() as cur:
            # 1. Lecture autorisée sur toutes les vues bi.*
            for v in BI_VIEWS:
                cur.execute(psycopg.sql.SQL("SELECT * FROM bi.{} LIMIT 1;").format(psycopg.sql.Identifier(v)))

            # 2. Aucune colonne sensible (comment, login, password_hash) dans bi.v_alerts et bi.v_escalations
            cur.execute(
                """
                SELECT table_name, column_name
                FROM information_schema.columns
                WHERE table_schema = 'bi' AND table_name IN ('v_alerts', 'v_escalations', 'v_analyst_activity');
                """
            )
            cols_by_view = {}
            for tname, cname in cur.fetchall():
                cols_by_view.setdefault(tname, set()).add(cname)
            assert {"comment", "admin_comment", "explanation_text", "login", "password_hash"}.isdisjoint(
                cols_by_view.get("v_alerts", set())
            )
            assert {"comment", "admin_comment", "login", "password_hash"}.isdisjoint(
                cols_by_view.get("v_escalations", set())
            )
            assert {"login", "password_hash"}.isdisjoint(cols_by_view.get("v_analyst_activity", set()))

            # 3. Accès refusé sur <test_schema>.analysts, <test_schema>.alerts, mart.* et écriture impossible
            for forbidden_sql in (
                f"SELECT * FROM {test_schema}.analysts LIMIT 1;",
                f"SELECT * FROM {test_schema}.alerts LIMIT 1;",
                "CREATE TABLE bi.illegal_tbl (id INT);",
                "DELETE FROM bi.model_comparison;",
            ):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    cur.execute(forbidden_sql)

            # 4. Matrice réelle des privilèges depuis information_schema
            cur.execute(
                """
                SELECT table_schema, table_name, privilege_type
                FROM information_schema.role_table_grants
                WHERE grantee = 'fraudlens_powerbi'
                ORDER BY table_schema, table_name;
                """
            )
            grants = cur.fetchall()
            assert len(grants) > 0
            assert all(g[0] == "bi" and g[2] == "SELECT" for g in grants)


def test_powerbi_kit_files_present_and_valid():
    """Vérifie la présence et la validité du kit Power BI et de .gitignore."""
    import json

    theme_path = Path("docs/powerbi/fraudlens_theme.json")
    assert theme_path.exists()
    theme = json.loads(theme_path.read_text(encoding="utf-8"))
    assert theme["background"] == "#F7F8FA"

    dax_text = Path("docs/powerbi/measures.dax").read_text(encoding="utf-8")
    assert dax_text.count("=") >= 20

    assert Path("docs/powerbi/modele_de_donnees.md").exists()
    guide = Path("docs/powerbi/guide_construction.md").read_text(encoding="utf-8")
    assert "fraudlens_powerbi" in guide
    assert "127.0.0.1:5432" in guide
    assert "*.pbix" in Path(".gitignore").read_text(encoding="utf-8")
