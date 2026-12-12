"""Tests unitaires et d'intégration de la chaîne CDC Debezium (Étape B).

Vérifie :
- Aucune donnée secrète ni la table `analysts` dans le connecteur Debezium.
- Reconstruction d'état courant depuis des événements CDC (snapshots, updates, deletes).
- Idempotence et absence de PII vers Delta Gold Mart (`@pytest.mark.slow` pour Spark).
"""

import json
import pytest

from src.streaming.cdc_bronze_job import (
    FORBIDDEN_CDC_TABLES,
    apply_cdc_events_to_mart,
    decode_debezium_envelope,
    reconstruct_table_state,
)
from src.streaming.cdc_setup import CDC_CAPTURED_TABLES, render_connector_config


def test_connector_template_excludes_analysts_and_hardcoded_secrets():
    """Le connecteur Debezium n'inclut jamais 'analysts' ni mot de passe en dur."""
    cfg = render_connector_config(
        "docker/debezium/postgres-connector.json",
        {
            "CDC_CONNECTOR_NAME": "fraudlens-postgres-cdc",
            "CDC_PG_USER": "cdc_test_user",
            "CDC_PG_PASSWORD": "random_non_default_cdc_password_xyz",
            "POSTGRES_DB": "fraudlens_test",
            "CDC_TOPIC_PREFIX": "fraudlens_cdc",
            "CDC_PUBLICATION_NAME": "fraudlens_cdc_pub",
            "CDC_SLOT_NAME": "fraudlens_cdc_slot",
        },
    )
    included = {p.strip().split(".")[-1] for p in cfg["config"]["table.include.list"].split(",")}
    assert included == set(CDC_CAPTURED_TABLES)
    assert not FORBIDDEN_CDC_TABLES.intersection(included)
    assert cfg["config"]["publication.autocreate.mode"] == "disabled"


def test_connector_rejects_example_password_and_analysts(tmp_path):
    """Refuse le mot de passe d'exemple et refuse si 'analysts' est ajoutée."""
    with pytest.raises(ValueError):
        render_connector_config(
            "docker/debezium/postgres-connector.json",
            {"CDC_PG_USER": "u", "CDC_PG_PASSWORD": "CHANGE_ME_CDC_PG_PASSWORD"},
        )

    bad_tpl = tmp_path / "bad_conn.json"
    bad_tpl.write_text(
        json.dumps({
            "name": "${CDC_CONNECTOR_NAME}",
            "config": {"table.include.list": "public.alerts,public.analysts"},
        }),
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        render_connector_config(
            str(bad_tpl),
            {"CDC_PG_USER": "u", "CDC_PG_PASSWORD": "strong_random_value"},
        )


def test_reconstruct_table_state_handles_updates_and_deletes():
    """Le dernier événement par PK gagne et op='d' supprime la ligne de l'état courant."""
    events = [
        {
            "partition": 0,
            "offset": 1,
            "value": json.dumps({
                "op": "r",
                "ts_ms": 1000,
                "source": {"ts_ms": 1000},
                "after": {"alert_id": 1, "status": "nouvelle"},
            }),
        },
        {
            "partition": 0,
            "offset": 2,
            "value": json.dumps({
                "op": "u",
                "ts_ms": 2000,
                "source": {"ts_ms": 2000},
                "before": {"alert_id": 1, "status": "nouvelle"},
                "after": {"alert_id": 1, "status": "en_cours"},
            }),
        },
        {
            "partition": 0,
            "offset": 3,
            "value": json.dumps({
                "op": "c",
                "ts_ms": 1500,
                "source": {"ts_ms": 1500},
                "after": {"alert_id": 2, "status": "nouvelle"},
            }),
        },
        {
            "partition": 0,
            "offset": 4,
            "value": json.dumps({
                "op": "d",
                "ts_ms": 2500,
                "source": {"ts_ms": 2500},
                "before": {"alert_id": 2, "status": "nouvelle"},
                "after": None,
            }),
        },
        {"partition": 0, "offset": 5, "value": None},  # tombstone
    ]
    assert decode_debezium_envelope(None) is None
    active, deleted = reconstruct_table_state(events, pk_col="alert_id")
    assert active == [{"alert_id": 1, "status": "en_cours"}]
    assert deleted == [2]


@pytest.mark.slow
def test_cdc_reconstruction_rejects_analysts_and_applies_delete(migrated_conn, pg_test_dbname, tmp_path):
    """Vérifie le blocage RGPD d'analysts et la prise en compte des updates/deletes en Delta."""
    from src.alerts import service
    from src.streaming.spark_session import get_spark

    spark = get_spark("Test-CDC-Mart", shuffle_partitions=2)
    mart_dir = str(tmp_path / "cdc_mart")

    # Vérifier le refus explicite si un événement 'analysts' arrive
    with pytest.raises(RuntimeError):
        apply_cdc_events_to_mart(
            spark,
            [{"table_name": "analysts", "partition": 0, "offset": 0, "value": "{}"}],
            mart_dir=mart_dir,
        )

    service.create_user(migrated_conn, login="an_cdc", password="AnalystCDCPass!2026", role="analyst")
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT current_schema() AS sch;")
        schema_name = cur.fetchone()["sch"]
    migrated_conn.commit()

    events = [
        {
            "table_name": "alerts",
            "partition": 0,
            "offset": 1,
            "value": json.dumps({
                "op": "c",
                "source": {"ts_ms": 1700000000000},
                "after": {
                    "alert_id": 10,
                    "transaction_id": 9001,
                    "customer_pseudo_id": "a" * 64,
                    "type": "TRANSFER",
                    "amount": 5000.0,
                    "score": 0.99,
                    "decision": "bloquer simulé",
                    "status": "nouvelle",
                    "priority": 1,
                    "analyst": "an_cdc",
                    "verdict": None,
                    "verdict_at": None,
                    "model_version": "3",
                    "settings_version": 2,
                    "escalated": False,
                    "produced_at": None,
                    "scored_at": None,
                    "created_at": "2026-12-10T09:00:00Z",
                    "updated_at": "2026-12-10T09:00:00Z",
                },
            }),
        },
        {
            "table_name": "alerts",
            "partition": 0,
            "offset": 2,
            "value": json.dumps({
                "op": "c",
                "source": {"ts_ms": 1700000001000},
                "after": {
                    "alert_id": 11,
                    "transaction_id": 9002,
                    "customer_pseudo_id": "b" * 64,
                    "type": "CASH_OUT",
                    "amount": 1000.0,
                    "score": 0.5,
                    "decision": "vérifier",
                    "status": "nouvelle",
                    "priority": 2,
                    "analyst": None,
                    "verdict": None,
                    "verdict_at": None,
                    "model_version": "3",
                    "settings_version": 2,
                    "escalated": False,
                    "produced_at": None,
                    "scored_at": None,
                    "created_at": "2026-12-10T09:00:01Z",
                    "updated_at": "2026-12-10T09:00:01Z",
                },
            }),
        },
    ]
    apply_cdc_events_to_mart(spark, events, mart_dir=mart_dir, dbname=pg_test_dbname, search_path=schema_name)
    fa_df = spark.read.format("delta").load(f"{mart_dir}/fact_alerts")
    assert fa_df.count() == 2
    assert "analyst" not in fa_df.columns
    assert "login" not in fa_df.columns

    # Suppression alert_id=11 + update alert_id=10
    events_2 = [
        {
            "table_name": "alerts",
            "partition": 0,
            "offset": 3,
            "value": json.dumps({
                "op": "u",
                "source": {"ts_ms": 1700000002000},
                "after": {
                    "alert_id": 10,
                    "transaction_id": 9001,
                    "customer_pseudo_id": "a" * 64,
                    "type": "TRANSFER",
                    "amount": 5000.0,
                    "score": 0.99,
                    "decision": "bloquer simulé",
                    "status": "en_cours",
                    "priority": 1,
                    "analyst": "an_cdc",
                    "verdict": None,
                    "verdict_at": None,
                    "model_version": "3",
                    "settings_version": 2,
                    "escalated": False,
                    "produced_at": None,
                    "scored_at": None,
                    "created_at": "2026-12-10T09:00:00Z",
                    "updated_at": "2026-12-10T09:00:02Z",
                },
            }),
        },
        {
            "table_name": "alerts",
            "partition": 0,
            "offset": 4,
            "value": json.dumps({
                "op": "d",
                "source": {"ts_ms": 1700000003000},
                "before": {"alert_id": 11},
                "after": None,
            }),
        },
    ]
    apply_cdc_events_to_mart(spark, events_2, mart_dir=mart_dir, dbname=pg_test_dbname, search_path=schema_name)
    rows = spark.read.format("delta").load(f"{mart_dir}/fact_alerts").collect()
    assert len(rows) == 1
    assert rows[0]["alert_id"] == 10
    assert rows[0]["status"] == "en_cours"
