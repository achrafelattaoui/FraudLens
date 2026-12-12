"""Tests du Data Mart applicatif (src/mart/sync_app_mart.py et check_app_mart.py).

Tous les tests PostgreSQL utilisent uniquement la base de test séparée (`pg_test_dbname`).
"""

import uuid
import pytest

from scripts.migrate_db import DEFAULT_MIGRATIONS_DIR, apply_migrations
from src.alerts import service
from src.common.db import get_connection
from src.mart.check_app_mart import check_app_mart
from src.mart.sync_app_mart import FORBIDDEN_PII_COLUMNS, sync_app_mart


@pytest.mark.slow
def test_app_mart_sync_idempotent_rgpd_and_incremental(pg_test_dbname, tmp_path):
    """Vérifie sync_app_mart + check_app_mart : RGPD, intégrité, relance sans changement, mises à jour."""
    test_dbname = pg_test_dbname
    schema_name = f"t_mart_{uuid.uuid4().hex[:10]}"

    with get_connection(dbname=test_dbname, autocommit=True) as admin:
        with admin.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema_name}"')

    try:
        with get_connection(dbname=test_dbname, autocommit=True, search_path=schema_name) as conn:
            apply_migrations(
                conn,
                migrations_dir=DEFAULT_MIGRATIONS_DIR,
                tracking_uri="sqlite:///mlflow.db",
                model_name="fraudlens-detector",
                model_alias="staging-a1",
                seed_settings=False,
            )
            adm = service.create_user(conn, login="adm_mart", password="AdminMartPassword!2026", role="admin")
            an = service.create_user(conn, login="an_mart", password="AnalystMartPass!2026", role="analyst")
            service.insert_alerts(
                conn,
                [{
                    "transaction_id": 77001,
                    "customer_pseudo_id": "c" * 64,
                    "type": "TRANSFER",
                    "amount": 50000.0,
                    "score": 0.995,
                    "decision": "bloquer simulé",
                    "model_version": "2",
                    "settings_version": 1,
                    "explanation": {"top_features": []},
                    "explanation_text": "Facteurs de risque : montant élevé.",
                }],
                source="test_mart",
            )
            alerts = service.list_alerts(conn)
            aid = alerts[0]["alert_id"]
            service.take_alert_for_analyst(conn, aid, actor_login="an_mart", source="api")
            service.confirm_alert_with_escalation(
                conn, aid, analyst_id=an["analyst_id"], analyst_login="an_mart", source="api", comment="OK"
            )
            service.log_access(conn, analyst_id=an["analyst_id"], action="confirm_alert", resource=f"alert:{aid}", result="autorisé")

        from src.streaming.spark_session import get_spark
        spark = get_spark("Test-App-Mart", shuffle_partitions=2)
        mart_dir = str(tmp_path / "app_mart")

        # 1. Premier sync
        res1 = sync_app_mart(mart_dir=mart_dir, dbname=test_dbname, search_path=schema_name, spark=spark)
        assert res1["table_totals"]["dim_analyst"] == 2
        assert res1["table_totals"]["fact_alerts"] == 1
        assert res1["table_totals"]["fact_escalations"] == 1
        assert res1["table_totals"]["agg_analyst_activity"] == 1
        assert check_app_mart(mart_dir=mart_dir, dbname=test_dbname, search_path=schema_name, spark=spark) == 0

        dim_cols = set(spark.read.format("delta").load(f"{mart_dir}/dim_analyst").columns)
        assert not FORBIDDEN_PII_COLUMNS.intersection(dim_cols)

        # 2. Relance sans changement (idempotence)
        res2 = sync_app_mart(mart_dir=mart_dir, dbname=test_dbname, search_path=schema_name, spark=spark)
        assert res2["table_totals"] == res1["table_totals"]
        assert res2["merged_counts"]["fact_alert_events"] == 0
        assert res2["merged_counts"]["fact_access_log"] == 0

        # 3. Nouvel événement + modification d'alerte et de signalement visibles après resynchronisation
        with get_connection(dbname=test_dbname, autocommit=True, search_path=schema_name) as conn:
            service.log_access(conn, analyst_id=adm["analyst_id"], action="list_escalations", resource="admin:escalations", result="autorisé")
            service.insert_alerts(
                conn,
                [{
                    "transaction_id": 77002,
                    "customer_pseudo_id": "d" * 64,
                    "type": "CASH_OUT",
                    "amount": 12000.0,
                    "score": 0.985,
                    "decision": "vérifier",
                    "model_version": "2",
                    "settings_version": 1,
                    "explanation": {"top_features": []},
                    "explanation_text": "Facteurs de risque : retrait.",
                }],
                source="test_mart",
            )
            aid2 = [a["alert_id"] for a in service.list_alerts(conn) if a["transaction_id"] == 77002][0]

        res3a = sync_app_mart(mart_dir=mart_dir, dbname=test_dbname, search_path=schema_name, spark=spark)
        assert res3a["table_totals"]["fact_alerts"] == 2

        with get_connection(dbname=test_dbname, autocommit=True, search_path=schema_name) as conn:
            service.take_alert_for_analyst(conn, aid2, actor_login="an_mart", source="api")
            esc_id = service.list_escalations_admin(conn)[0]["escalation_id"]
            service.handle_escalation_admin(
                conn,
                esc_id,
                admin_id=adm["analyst_id"],
                admin_decision="blocage_confirmé",
                admin_comment="Traité test",
            )
            # Notification sans escalation_id (dérive / dag_echec) : escalation_id = NULL
            service.record_drift_report_with_notifications(
                conn,
                window_label="step >= 551",
                reference_window="step <= 400",
                drifted_share=0.5,
                dataset_drift=True,
                score_drift=True,
                score_drift_p_value=0.001,
                drifted_features_count=5,
                total_features_count=10,
                report_path="lakehouse/gold/drift_reports/test.html",
                mlflow_run_id="run_test",
                notify_admins=True,
            )

        res3b = sync_app_mart(mart_dir=mart_dir, dbname=test_dbname, search_path=schema_name, spark=spark)
        assert res3b["merged_counts"]["fact_alerts"] == 1
        assert res3b["merged_counts"]["fact_escalations"] == 1
        assert res3b["table_totals"]["fact_notifications"] == 2
        notif_df = spark.read.format("delta").load(f"{mart_dir}/fact_notifications").toPandas()
        assert notif_df["escalation_id"].isna().sum() == 1
        fa_status = spark.read.format("delta").load(f"{mart_dir}/fact_alerts").filter(f"alert_id = {aid2}").collect()[0]["status"]
        fe_status = spark.read.format("delta").load(f"{mart_dir}/fact_escalations").filter(f"escalation_id = {esc_id}").collect()[0]["status"]
        assert fa_status == "en_cours"
        assert fe_status == "traitée"
        assert check_app_mart(mart_dir=mart_dir, dbname=test_dbname, search_path=schema_name, spark=spark) == 0
    finally:
        with get_connection(dbname=test_dbname, autocommit=True) as admin:
            with admin.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
