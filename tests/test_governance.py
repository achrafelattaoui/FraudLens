"""Tests de gouvernance RGPD et du catalogue léger (base PostgreSQL de test séparée)."""

from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import os

from pyspark.sql import Row
import pytest

from scripts.migrate_db import DEFAULT_MIGRATIONS_DIR, apply_migrations
from src.alerts import service
from src.governance.catalog import classify_column_pii, scan_and_publish_catalog
from src.governance.erase import compute_erasure_target_hash, erase_customer, get_erasure_hmac_key
from src.governance.retention import load_retention_policy, run_retention
from src.streaming.pseudonymization import pseudonymize_identifier
from src.streaming.spark_session import get_spark


def test_retention_policy_requires_positive_env(monkeypatch):
    """Refuse une configuration de rétention absente ou non positive."""
    monkeypatch.setenv("RETENTION_BRONZE_DAYS", "0")
    with pytest.raises(ValueError, match="strictement positive"):
        load_retention_policy()

    monkeypatch.delenv("RETENTION_BRONZE_DAYS", raising=False)
    with pytest.raises(ValueError, match="RETENTION_BRONZE_DAYS"):
        load_retention_policy()


def test_erasure_hmac_key_required_and_rejects_example(monkeypatch):
    """ERASURE_HMAC_KEY doit être définie et distincte des valeurs CHANGE_ME."""
    monkeypatch.delenv("ERASURE_HMAC_KEY", raising=False)
    with pytest.raises(ValueError, match="ERASURE_HMAC_KEY"):
        get_erasure_hmac_key()

    monkeypatch.setenv("ERASURE_HMAC_KEY", "CHANGE_ME_ERASURE_HMAC_KEY_32_BYTES_EXAMPLE")
    with pytest.raises(ValueError, match="CHANGE_ME|exemple"):
        get_erasure_hmac_key()


def test_governance_events_is_immutable(migrated_conn):
    """La table governance_events interdit UPDATE et DELETE par déclencheur SQL."""
    import psycopg

    with migrated_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO governance_events (event_type, actor, mode, target_hash, affected_counts, details)
            VALUES ('catalog_scan', 'pytest', 'apply', NULL, '{}'::jsonb, 'test immutable')
            RETURNING event_id;
            """
        )
        ev_id = int(cur.fetchone()["event_id"])
    migrated_conn.commit()

    with pytest.raises(psycopg.Error) as exc_update:
        with migrated_conn.cursor() as cur:
            cur.execute("UPDATE governance_events SET details = 'modifié' WHERE event_id = %s;", (ev_id,))
    assert exc_update.value.sqlstate == "42501"
    migrated_conn.rollback()

    with pytest.raises(psycopg.Error) as exc_delete:
        with migrated_conn.cursor() as cur:
            cur.execute("DELETE FROM governance_events WHERE event_id = %s;", (ev_id,))
    assert exc_delete.value.sqlstate == "42501"
    migrated_conn.rollback()


def test_catalog_pii_classification_and_pg_scan(pg_schema_conn, tmp_path):
    """Vérifie la classification RGPD, l'absence d'OpenMetadata et l'écriture du catalogue PG + MD."""
    conn, schema_name, dbname = pg_schema_conn
    apply_migrations(
        conn,
        migrations_dir=DEFAULT_MIGRATIONS_DIR,
        tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
        model_name=os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
        model_alias="production",
        seed_settings=False,
    )
    conn.commit()

    assert classify_column_pii("nameOrig", table_name="bronze.transactions") == "personnelle"
    assert classify_column_pii("login", table_name="pg.public.analysts") == "personnelle"
    assert classify_column_pii("comment", table_name="pg.public.alerts") == "personnelle"
    assert classify_column_pii("customer_pseudo_id", table_name="delta.silver.transactions") == "pseudonymisée"
    assert classify_column_pii("customer_key", table_name="delta.mart.dim_customer") == "pseudonymisée"
    assert classify_column_pii("amount", table_name="delta.silver.transactions") == "non personnelle"

    class _DummySpark:
        pass

    md_path = tmp_path / "catalog.md"
    res = scan_and_publish_catalog(
        lakehouse_dir=str(tmp_path / "empty_lakehouse"),
        output_md=str(md_path),
        dbname=dbname,
        search_path=schema_name,
        actor="pytest_catalog",
        spark=_DummySpark(),
    )
    assert res["openmetadata_deployed"] is False
    assert res["tables_count"] >= 10
    assert md_path.exists()
    md_text = md_path.read_text(encoding="utf-8")
    assert "OpenMetadata n'est pas déployé" in md_text

    cat = service.list_catalog(conn, pii_classification="personnelle")
    col_names = {c["column_name"] for c in cat["columns"]}
    assert {"login", "password_hash", "comment"}.issubset(col_names)

    events = service.list_governance_events(conn, limit=10)
    assert events[0]["event_type"] == "catalog_scan"
    assert events[0]["actor"] == "pytest_catalog"


def test_governance_ui_pages_with_apptest(monkeypatch):
    """Vérifie le rendu AppTest des pages admin Catalogue des données et Gouvernance."""
    from streamlit.testing.v1 import AppTest

    def _mock_gov_api(method, path, **kwargs):
        if path == "/admin/catalog":
            return {
                "openmetadata_deployed": False,
                "tables": [
                    {
                        "storage_kind": "delta",
                        "layer": "bronze",
                        "table_name": "delta.bronze.transactions",
                        "location": "lakehouse/bronze/transactions",
                        "row_count": 318131,
                        "lineage_upstream": "Kafka",
                        "lineage_downstream": "Silver",
                    }
                ],
                "columns": [
                    {
                        "table_name": "delta.bronze.transactions",
                        "layer": "bronze",
                        "storage_kind": "delta",
                        "column_name": "value",
                        "data_type": "string",
                        "pii_classification": "personnelle",
                        "description": "Charge JSON brute",
                    }
                ],
            }
        if path == "/admin/governance":
            return {
                "policy": {
                    "bronze_days": 30,
                    "cdc_bronze_days": 30,
                    "quarantine_days": 30,
                    "reports_days": 90,
                    "vacuum_hours": 0.0,
                },
                "legal_basis": "Prévention de la fraude (conservation limitée).",
                "events": [
                    {
                        "event_id": 1,
                        "event_type": "retention_dry_run",
                        "actor": "admin",
                        "mode": "dry_run",
                        "target_hash": None,
                        "details": "Simulation propre",
                        "created_at": "2026-12-11T12:00:00Z",
                    }
                ],
                "access_log": [],
            }
        return {}

    monkeypatch.setattr("src.ui.client.api_request", _mock_gov_api)

    at_cat = AppTest.from_string("from src.ui.app import page_admin_catalog\npage_admin_catalog()", default_timeout=15)
    at_cat.session_state["auth_token"] = "tok_adm"
    at_cat.session_state["auth_user"] = {"analyst_id": 1, "login": "adm", "role": "admin", "must_change_password": False}
    at_cat.run()
    assert any("Catalogue des données" in h.value for h in at_cat.header)
    assert any("OpenMetadata n'est pas déployé" in c.value for c in at_cat.caption)

    at_gov = AppTest.from_string("from src.ui.app import page_admin_governance\npage_admin_governance()", default_timeout=15)
    at_gov.session_state["auth_token"] = "tok_adm"
    at_gov.session_state["auth_user"] = {"analyst_id": 1, "login": "adm", "role": "admin", "must_change_password": False}
    at_gov.run()
    assert any("Gouvernance RGPD" in h.value for h in at_gov.header)
    assert any("Rétention Bronze (jours)" in m.label for m in at_gov.metric)


@pytest.mark.slow
def test_retention_dry_run_and_apply_with_delta(pg_schema_conn, tmp_path):
    """Vérifie la rétention DRY-RUN par défaut puis --apply avec suppression + VACUUM."""
    conn, schema_name, dbname = pg_schema_conn
    apply_migrations(
        conn,
        migrations_dir=DEFAULT_MIGRATIONS_DIR,
        tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
        model_name=os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
        model_alias="production",
        seed_settings=False,
    )
    conn.commit()

    lk = tmp_path / "lakehouse"
    now = datetime.now(timezone.utc)
    old_ts = now - timedelta(days=45)
    fresh_ts = now - timedelta(days=2)

    spark = get_spark(app_name="FraudLens-Test-Retention")
    try:
        b_df = spark.createDataFrame([
            Row(key="C_OLD", value='{"nameOrig":"C_OLD"}', kafka_timestamp=old_ts, ingestion_timestamp=old_ts),
            Row(key="C_NEW", value='{"nameOrig":"C_NEW"}', kafka_timestamp=fresh_ts, ingestion_timestamp=fresh_ts),
        ])
        b_path = str(lk / "bronze" / "transactions")
        b_df.write.format("delta").mode("overwrite").save(b_path)

        c_df = spark.createDataFrame([
            Row(topic="fraudlens_cdc.public.alerts", table_name="alerts", value='{"after":{"alert_id":1}}', kafka_timestamp=old_ts, ingestion_timestamp=old_ts),
            Row(topic="fraudlens_cdc.public.alerts", table_name="alerts", value='{"after":{"alert_id":2}}', kafka_timestamp=fresh_ts, ingestion_timestamp=fresh_ts),
        ])
        c_path = str(lk / "bronze" / "cdc" / "events")
        c_df.write.format("delta").mode("overwrite").save(c_path)

        q_df = spark.createDataFrame([
            Row(transaction_id=101, quarantined_at=old_ts.isoformat()),
            Row(transaction_id=102, quarantined_at=fresh_ts.isoformat()),
        ])
        q_path = str(lk / "silver" / "quarantine")
        q_df.write.format("delta").mode("overwrite").save(q_path)

        qdir = lk / "quality_reports"
        qdir.mkdir(parents=True, exist_ok=True)
        old_rep = qdir / "old_report.json"
        old_rep.write_text("{}", encoding="utf-8")
        old_mtime = (now - timedelta(days=120)).timestamp()
        os.utime(old_rep, (old_mtime, old_mtime))

        dry = run_retention(
            apply=False,
            lakehouse_dir=str(lk),
            bronze_days=30,
            cdc_days=30,
            quarantine_days=30,
            reports_days=90,
            vacuum_hours=0.0,
            now_utc=now,
            dbname=dbname,
            search_path=schema_name,
            actor="pytest_retention",
            spark=spark,
        )
        assert dry["mode"] == "dry_run"
        assert dry["results"]["bronze_transactions"]["expired_rows"] == 1
        assert dry["results"]["bronze_transactions"]["deleted_rows"] == 0
        assert spark.read.format("delta").load(b_path).count() == 2
        assert old_rep.exists()

        app_res = run_retention(
            apply=True,
            lakehouse_dir=str(lk),
            bronze_days=30,
            cdc_days=30,
            quarantine_days=30,
            reports_days=90,
            vacuum_hours=0.0,
            now_utc=now,
            dbname=dbname,
            search_path=schema_name,
            actor="pytest_retention",
            spark=spark,
        )
        assert app_res["mode"] == "apply"
        assert app_res["results"]["bronze_transactions"]["deleted_rows"] == 1
        assert app_res["results"]["bronze_transactions"]["vacuum_executed"] is True
        assert app_res["results"]["bronze_cdc_events"]["deleted_rows"] == 1
        assert app_res["results"]["silver_quarantine"]["deleted_rows"] == 1
        assert app_res["results"]["reports"]["deleted_files"] == 1
        assert not old_rep.exists()

        remaining_bronze = [r["key"] for r in spark.read.format("delta").load(b_path).collect()]
        assert remaining_bronze == ["C_NEW"]
        remaining_q = [r["transaction_id"] for r in spark.read.format("delta").load(q_path).collect()]
        assert remaining_q == [102]
    finally:
        spark.catalog.clearCache()

    evs = service.list_governance_events(conn, limit=10)
    assert [e["event_type"] for e in evs[:2]] == ["retention_apply", "retention_dry_run"]
    assert "C_OLD" not in json.dumps(evs[0]["affected_counts"])


@pytest.mark.slow
def test_end_to_end_erasure_removes_bronze_cdc_silver_gold_and_anonymizes_pg(pg_schema_conn, tmp_path, monkeypatch):
    """Teste l'effacement RGPD de bout en bout (Bronze JSON, CDC brut, Silver, Gold, Mart, commentaires PG et HMAC dédié)."""
    monkeypatch.setenv("ERASURE_HMAC_KEY", "unit_test_erasure_hmac_key_only_9f8e7d6c5b4a")
    conn, schema_name, dbname = pg_schema_conn
    apply_migrations(
        conn,
        migrations_dir=DEFAULT_MIGRATIONS_DIR,
        tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
        model_name=os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
        model_alias="production",
        seed_settings=False,
    )
    service.create_user(conn, login="an_rgpd", password="StrongPassword!2026", role="analyst")
    with conn.cursor() as cur:
        cur.execute("SELECT analyst_id FROM analysts WHERE login = 'an_rgpd';")
        an_id = int(cur.fetchone()["analyst_id"])

    target_id = "C_DEMO_RGPD_999"
    keep_id = "C_KEEP_RGPD_111"
    target_pseudo = pseudonymize_identifier(target_id)
    keep_pseudo = pseudonymize_identifier(keep_id)

    # Seed PG alerts + escalations + alert_events
    service.insert_alerts(
        conn,
        [
            {
                "transaction_id": 990001,
                "customer_pseudo_id": target_pseudo,
                "type": "TRANSFER",
                "amount": 50000.0,
                "score": 0.99,
                "decision": "bloquer simulé",
                "model_version": "3",
                "settings_version": 1,
                "comment": None,
            },
            {
                "transaction_id": 990002,
                "customer_pseudo_id": keep_pseudo,
                "type": "CASH_OUT",
                "amount": 1200.0,
                "score": 0.65,
                "decision": "vérifier",
                "model_version": "3",
                "settings_version": 1,
                "comment": None,
            },
        ],
        source="pytest",
    )
    with conn.cursor() as cur:
        cur.execute("SELECT alert_id, transaction_id FROM alerts ORDER BY transaction_id;")
        al_rows = cur.fetchall()
        target_alert_id = int(al_rows[0]["alert_id"])
        keep_alert_id = int(al_rows[1]["alert_id"])

    service.take_alert(conn, target_alert_id, "an_rgpd", source="api")
    service.confirm_alert_with_escalation(
        conn,
        target_alert_id,
        analyst_id=an_id,
        analyst_login="an_rgpd",
        source="api",
        comment=f"Contact client {target_id} suspect",
    )
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE escalations SET admin_comment = %s WHERE alert_id = %s;",
            (f"Confirmation pour {target_id}", target_alert_id),
        )
    conn.commit()

    # Seed Delta tables (Bronze, CDC Bronze, Silver, Gold, Mart)
    lk = tmp_path / "lakehouse"
    now = datetime.now(timezone.utc)
    spark = get_spark(app_name="FraudLens-Test-Erasure")
    try:
        b_df = spark.createDataFrame([
            Row(key=target_id, value=json.dumps({"nameOrig": target_id, "nameDest": "M1", "amount": 50000.0}), ingestion_timestamp=now),
            Row(key=keep_id, value=json.dumps({"nameOrig": keep_id, "nameDest": "M2", "amount": 1200.0}), ingestion_timestamp=now),
        ])
        b_df.write.format("delta").mode("overwrite").save(str(lk / "bronze" / "transactions"))

        cdc_target_alert = json.dumps({"payload": {"op": "u", "after": {"alert_id": target_alert_id, "customer_pseudo_id": target_pseudo, "comment": f"Client {target_id}"}}})
        cdc_target_esc = json.dumps({"payload": {"op": "c", "after": {"escalation_id": 1, "alert_id": target_alert_id, "comment": f"Client {target_id}"}}})
        cdc_keep_alert = json.dumps({"payload": {"op": "c", "after": {"alert_id": keep_alert_id, "customer_pseudo_id": keep_pseudo}}})
        cdc_df = spark.createDataFrame([
            Row(topic="fraudlens_cdc.public.alerts", table_name="alerts", value=cdc_target_alert, ingestion_timestamp=now),
            Row(topic="fraudlens_cdc.public.escalations", table_name="escalations", value=cdc_target_esc, ingestion_timestamp=now),
            Row(topic="fraudlens_cdc.public.alerts", table_name="alerts", value=cdc_keep_alert, ingestion_timestamp=now),
        ])
        cdc_df.write.format("delta").mode("overwrite").save(str(lk / "bronze" / "cdc" / "events"))

        s_df = spark.createDataFrame([
            Row(transaction_id=990001, customer_pseudo_id=target_pseudo, counterparty_pseudo_id="P_M1", amount=50000.0),
            Row(transaction_id=990002, customer_pseudo_id=keep_pseudo, counterparty_pseudo_id="P_M2", amount=1200.0),
        ])
        s_df.write.format("delta").mode("overwrite").save(str(lk / "silver" / "transactions"))

        f_df = spark.createDataFrame([
            Row(transaction_id=990001, customer_pseudo_id=target_pseudo, step=601, amount=50000.0),
            Row(transaction_id=990002, customer_pseudo_id=keep_pseudo, step=601, amount=1200.0),
        ])
        f_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "features"))

        sc_df = spark.createDataFrame([
            Row(transaction_id=990001, score=0.99, decision="bloquer"),
            Row(transaction_id=990002, score=0.65, decision="vérifier"),
        ])
        sc_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "scores"))
        sc_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "batch_scores"))
        sc_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "scores_reconciled"))

        dc_df = spark.createDataFrame([Row(customer_key=target_pseudo), Row(customer_key=keep_pseudo)])
        dc_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "mart" / "dim_customer"))

        crs_df = spark.createDataFrame([Row(customer_pseudo_id=target_pseudo), Row(customer_pseudo_id=keep_pseudo)])
        crs_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "mart" / "customer_risk_summary"))

        ft_df = spark.createDataFrame([
            Row(transaction_id=990001, customer_key=target_pseudo, amount=50000.0),
            Row(transaction_id=990002, customer_key=keep_pseudo, amount=1200.0),
        ])
        ft_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "mart" / "fact_transactions"))

        fa_df = spark.createDataFrame([
            Row(alert_id=target_alert_id, transaction_id=990001, customer_pseudo_id=target_pseudo),
            Row(alert_id=keep_alert_id, transaction_id=990002, customer_pseudo_id=keep_pseudo),
        ])
        fa_df.write.format("delta").mode("overwrite").save(str(lk / "gold" / "mart" / "fact_alerts"))

        res = erase_customer(
            target_id,
            lakehouse_dir=str(lk),
            actor="pytest_erasure",
            erasure_marker="ERASED_RGPD",
            vacuum_hours=0.0,
            dbname=dbname,
            search_path=schema_name,
            spark=spark,
        )

        raw_sha256 = hashlib.sha256(target_id.encode("utf-8")).hexdigest()
        expected_hmac = compute_erasure_target_hash(target_id)
        assert res["target_hash"] == expected_hmac
        assert res["target_hash"] != raw_sha256
        assert target_id not in json.dumps(res)
        assert target_pseudo not in json.dumps(res)
        assert res["affected_counts"]["pg_alerts_anonymized"] == 1
        assert res["affected_counts"]["pg_escalations_anonymized"] == 1
        assert res["affected_counts"]["delta_bronze_transactions"] == 1
        assert res["affected_counts"]["delta_bronze_cdc_events"] == 2
        assert res["affected_counts"]["delta_silver_transactions"] == 1
        assert res["affected_counts"]["delta_gold_features"] == 1
        assert res["affected_counts"]["delta_mart_fact_transactions"] == 1
        assert res["affected_counts"]["delta_mart_fact_alerts"] == 1

        # Vérifier qu'aucune trace du client cible ne subsiste dans Delta, tout en gardant C_KEEP
        assert [r["key"] for r in spark.read.format("delta").load(str(lk / "bronze" / "transactions")).collect()] == [keep_id]
        assert spark.read.format("delta").load(str(lk / "bronze" / "cdc" / "events")).count() == 1
        assert [r["transaction_id"] for r in spark.read.format("delta").load(str(lk / "silver" / "transactions")).collect()] == [990002]
        assert [r["transaction_id"] for r in spark.read.format("delta").load(str(lk / "gold" / "features")).collect()] == [990002]
        assert [r["transaction_id"] for r in spark.read.format("delta").load(str(lk / "gold" / "scores")).collect()] == [990002]
        assert [r["customer_key"] for r in spark.read.format("delta").load(str(lk / "gold" / "mart" / "dim_customer")).collect()] == [keep_pseudo]
        assert [r["transaction_id"] for r in spark.read.format("delta").load(str(lk / "gold" / "mart" / "fact_transactions")).collect()] == [990002]
        assert [r["alert_id"] for r in spark.read.format("delta").load(str(lk / "gold" / "mart" / "fact_alerts")).collect()] == [keep_alert_id]
    finally:
        spark.catalog.clearCache()

    with conn.cursor() as cur:
        cur.execute("SELECT customer_pseudo_id, comment FROM alerts WHERE alert_id = %s;", (target_alert_id,))
        al_after = cur.fetchone()
        assert al_after["customer_pseudo_id"].startswith("ERASED_RGPD:")
        assert al_after["comment"] == "[ERASED_RGPD]"

        cur.execute("SELECT comment, admin_comment FROM escalations WHERE alert_id = %s;", (target_alert_id,))
        esc_after = cur.fetchone()
        assert esc_after["comment"] == "[ERASED_RGPD]"
        assert esc_after["admin_comment"] == "[ERASED_RGPD]"

        cur.execute("SELECT * FROM alert_events WHERE alert_id = %s;", (target_alert_id,))
        ev_rows = cur.fetchall()
        assert len(ev_rows) >= 2
        for ev_r in ev_rows:
            assert "comment" not in ev_r
            assert target_id not in json.dumps(dict(ev_r), default=str)

        cur.execute("SELECT details FROM escalation_events;")
        for esc_ev in cur.fetchall():
            assert target_id not in json.dumps(esc_ev["details"] or {}, ensure_ascii=False)

        cur.execute("SELECT event_type, target_hash, details FROM governance_events ORDER BY event_id DESC LIMIT 1;")
        gev = cur.fetchone()
        assert gev["event_type"] == "erasure"
        assert gev["target_hash"] == expected_hmac
        assert gev["target_hash"] != raw_sha256
        assert target_id not in (gev["details"] or "")
