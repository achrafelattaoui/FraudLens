"""Tests de l'export PostgreSQL BI (`mart.*`), Grafana provisioning et `pipeline_metrics`."""

import os
from pathlib import Path

import pandas as pd
import pytest

from src.mart.export_mart_to_postgres import get_bi_dashboard_overview, write_dataframe_to_pg_table
from src.streaming.scoring_job import insert_pipeline_metric_safely


def test_export_mart_table_idempotent_and_rejects_pii(migrated_conn):
    """Vérifie l'export idempotent vers PostgreSQL (schéma de test) et le blocage PII."""
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT current_schema() AS sch;")
        test_schema = cur.fetchone()["sch"]

    df_ok = pd.DataFrame([
        {"type": "TRANSFER", "tx_count": 100, "fraud_count": 5, "fraud_rate": 0.05, "total_amount": 50000.0, "fraud_amount": 10000.0, "avg_amount": 500.0}
    ])
    migrated_conn.commit()

    cnt1 = write_dataframe_to_pg_table(
        migrated_conn,
        schema_name=test_schema,
        table_name="operation_type_kpis",
        pdf=df_ok,
    )
    cnt2 = write_dataframe_to_pg_table(
        migrated_conn,
        schema_name=test_schema,
        table_name="operation_type_kpis",
        pdf=df_ok,
    )
    assert cnt1 == 1 and cnt2 == 1

    with migrated_conn.cursor() as cur:
        cur.execute(f'SELECT COUNT(*) AS cnt FROM "{test_schema}".operation_type_kpis;')
        assert int(cur.fetchone()["cnt"]) == 1

    df_bad = pd.DataFrame([{"customer_pseudo_id": "abc", "nameOrig": "C12345"}])
    with pytest.raises(RuntimeError, match="RGPD"):
        write_dataframe_to_pg_table(
            migrated_conn,
            schema_name=test_schema,
            table_name="bad_table",
            pdf=df_bad,
        )


def test_bi_overview_query_returns_expected_sections(migrated_conn):
    """Vérifie que get_bi_dashboard_overview retourne toutes les rubriques métier sans PII."""
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT current_schema() AS sch;")
        test_schema = cur.fetchone()["sch"]
    migrated_conn.commit()

    write_dataframe_to_pg_table(
        migrated_conn,
        schema_name=test_schema,
        table_name="operation_type_kpis",
        pdf=pd.DataFrame([
            {"tranche_ordre": 3, "tranche_temporelle": "Test", "type": "CASH_OUT", "nb_transactions": 200, "nb_frauds": 4, "total_amount": 120000.0, "fraud_amount": 8000.0, "fraud_rate": 0.02}
        ]),
    )
    write_dataframe_to_pg_table(
        migrated_conn,
        schema_name=test_schema,
        table_name="cube_kpis",
        pdf=pd.DataFrame([
            {"type": "TOUS", "tranche_temporelle": "TOUTES", "decision": "TOUTES", "grp_type": 1, "grp_tranche": 1, "grp_decision": 1, "nb_transactions": 200, "nb_frauds": 4, "total_amount": 120000.0, "fraud_amount": 8000.0}
        ]),
    )
    ov = get_bi_dashboard_overview(migrated_conn, schema_name=test_schema)
    assert ov["currency_unit"] == "unités monétaires"
    assert ov["sample_label"] == "échantillon de 10 000 transactions"
    assert ov["global_totals"]["nb_transactions"] == 200
    assert len(ov["fraud_by_type"]) == 1
    assert ov["fraud_by_type"][0]["type"] == "CASH_OUT"
    for key in ("cube_by_type_period", "alerts_summary", "model_performance", "escalations_daily", "analyst_activity"):
        assert key in ov


def test_pipeline_metrics_table_and_grafana_provisioning_have_no_secrets(migrated_conn, pg_test_dbname):
    """Vérifie l'insertion dans pipeline_metrics (base de test) et l'absence de secrets en dur dans Grafana."""
    with migrated_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline_metrics (
                batch_id, topic, model_version, model_alias, settings_version,
                rows_scored, alerts_created, spark_ms, explain_ms, pg_ms,
                delta_ms, total_ms, throughput_tps, alert_latency_median_ms,
                alert_latency_p95_ms, kafka_lag
            ) VALUES (0, 'transactions_test', '3', 'production', 2, 250, 4, 120.0, 15.0, 40.0, 800.0, 980.0, 255.1, 450.0, 610.0, 0)
            RETURNING metric_id, rows_scored, throughput_tps;
            """
        )
        row = cur.fetchone()
    assert row["rows_scored"] == 250
    assert float(row["throughput_tps"]) == pytest.approx(255.1)

    root = Path(__file__).resolve().parent.parent
    ds_text = (root / "docker" / "grafana" / "provisioning" / "datasources" / "postgres.yml").read_text(encoding="utf-8")
    dash_text = (root / "docker" / "grafana" / "dashboards" / "fraudlens_pipeline.json").read_text(encoding="utf-8")
    sup_text = (root / "docs" / "bi" / "superset_dashboard_template_non_teste.json").read_text(encoding="utf-8")
    for text in (ds_text, dash_text, sup_text):
        assert "CHANGE_ME" not in text
        assert "fraudlens_dev_password" not in text
        assert "JWT_SECRET" not in text
    assert "modèle non testé" in sup_text
    assert "${GRAFANA_PG_USER}" in ds_text
    assert "${GRAFANA_PG_PASSWORD}" in ds_text
    assert "${POSTGRES_PASSWORD}" not in ds_text
    assert callable(insert_pipeline_metric_safely)
