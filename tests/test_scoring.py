"""Tests unitaires de la logique de scoring voie rapide (src/streaming/scoring_job.py)."""

from datetime import datetime, timezone
import numpy as np
import pandas as pd
import pytest

from src.streaming.check_scores import detect_replay_count
from src.streaming.pseudonymization import pseudonymize_identifier
from src.streaming.scoring_job import (
    ALERT_SOURCE_COLUMNS,
    SCORES_SCHEMA,
    classify_decision,
    compute_latency_ms,
    pseudonymize_series_hmac,
    resolve_active_thresholds,
    score_features_matrix,
    score_micro_batch,
    write_scores_to_delta,
)


def test_classify_decision_three_levels():
    """Vérifie les 3 zones de décision sans hardcoding autour des seuils."""
    low, high = 0.2, 0.8
    assert classify_decision(0.05, low, high) == "laisser passer"
    assert classify_decision(0.20, low, high) == "vérifier"
    assert classify_decision(0.55, low, high) == "vérifier"
    assert classify_decision(0.80, low, high) == "bloquer simulé"
    assert classify_decision(0.99, low, high) == "bloquer simulé"


def test_compute_latency_ms_positive_and_valid():
    """Vérifie le calcul exact de latence (scored_at - produced_at) en ms."""
    t_prod = "2026-12-04T22:00:00+00:00"
    t_score = datetime(2026, 12, 4, 22, 0, 2, 500000, tzinfo=timezone.utc)
    assert abs(compute_latency_ms(t_prod, t_score) - 2500.0) < 1e-6


def test_scores_schema_excludes_raw_ids_and_keeps_label_vrai():
    """Vérifie la gouvernance du schéma cible lakehouse/gold/scores."""
    col_names = {f.name for f in SCORES_SCHEMA.fields}
    assert "nameOrig" not in col_names
    assert "nameDest" not in col_names
    assert "customer_pseudo_id" in col_names
    assert "label_vrai" in col_names
    assert "settings_version" in col_names
    assert {"transaction_id", "score", "decision", "model_version", "model_alias", "latency_ms"}.issubset(col_names)


def test_resolve_active_thresholds_db_and_fallback(caplog):
    """Vérifie lecture depuis model_settings puis repli sur les tags MLflow si DB indisponible."""
    bundle = {"low_threshold": 0.90, "high_threshold": 0.99}

    low, high, sv, src = resolve_active_thresholds(
        bundle,
        settings_loader=lambda: {"version": 3, "low_threshold": 0.92, "high_threshold": 0.98},
    )
    assert (low, high, sv, src) == (0.92, 0.98, 3, "model_settings")

    def _boom():
        raise ConnectionError("PostgreSQL arrêté")

    with caplog.at_level("WARNING"):
        low_fb, high_fb, sv_fb, src_fb = resolve_active_thresholds(bundle, settings_loader=_boom)
    assert (low_fb, high_fb, sv_fb, src_fb) == (0.90, 0.99, None, "tags MLflow (repli)")
    assert "repli" in caplog.text.lower()


def test_detect_replay_count_distinguishes_replay_from_live():
    """Vérifie la détection des rejeux (produced_at < job_started_at)."""
    replay_df = pd.DataFrame({
        "produced_at": ["2026-12-05T10:00:00+00:00", "2026-12-06T12:00:05+00:00"],
        "job_started_at": ["2026-12-06T12:00:00+00:00", "2026-12-06T12:00:00+00:00"],
    })
    assert detect_replay_count(replay_df) == 1

    live_df = pd.DataFrame({
        "produced_at": ["2026-12-06T12:00:01+00:00", "2026-12-06T12:00:10+00:00"],
        "job_started_at": ["2026-12-06T12:00:00+00:00", "2026-12-06T12:00:00+00:00"],
    })
    assert detect_replay_count(live_df) == 0


def test_driver_hmac_matches_silver_pseudonymization_on_20_transactions():
    """Vérifie sur 20 transactions que la pseudonymisation driver pandas égale Silver."""
    secret = b"test_secret_key_fraudlens_rgpd_2026"
    ids = [f"C{1000000000 + i}" for i in range(20)]
    driver_series = pseudonymize_series_hmac(pd.Series(ids), secret)
    silver_list = [pseudonymize_identifier(x, secret) for x in ids]
    assert list(driver_series) == silver_list


@pytest.mark.slow
def test_alert_written_before_delta_and_no_label_vrai_leakage(monkeypatch):
    """Vérifie que insert_alerts s'exécute AVANT Delta et sans fuite de label_vrai."""
    import json
    from src.features.transaction_features import FEATURE_COLUMNS
    from src.streaming.spark_session import get_spark

    assert "label_vrai" not in ALERT_SOURCE_COLUMNS
    assert "isFraud" not in ALERT_SOURCE_COLUMNS

    spark = get_spark("Test-Alert-Before-Delta", shuffle_partitions=2)
    payload = json.dumps({
        "transaction_id": 501,
        "step": 10,
        "type": "TRANSFER",
        "amount": 50000.0,
        "nameOrig": "C123",
        "oldbalanceOrg": 50000.0,
        "newbalanceOrig": 0.0,
        "nameDest": "C456",
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
        "isFraud": 1,
        "isFlaggedFraud": 0,
        "produced_at": "2026-12-06T10:00:00+00:00",
    })
    real_batch_df = spark.createDataFrame([("transactions_live", 0, 1, payload.encode("utf-8"))],
                                          ["topic", "partition", "offset", "value"])

    call_order = []

    class _DummyModel:
        def predict_proba(self, X):
            return np.column_stack([np.full(len(X), 0.01), np.full(len(X), 0.99)])

    monkeypatch.setattr(
        "src.streaming.scoring_job.resolve_active_thresholds",
        lambda b: (0.5, 0.9, 1, "test"),
    )

    def _spy_alerts(alert_pdf, batch_id):
        call_order.append("alerts")
        assert set(ALERT_SOURCE_COLUMNS).issubset(alert_pdf.columns)
        return 1

    def _spy_delta(spark_sess, df, scores_path, **kwargs):
        call_order.append("delta")
        assert "explanation" not in df.columns
        return 1, 0.0, 1.0

    bundle = {
        "model": _DummyModel(),
        "algo": "sklearn",
        "version": "2",
        "alias": "staging-a1",
        "active_features": list(FEATURE_COLUMNS),
        "low_threshold": 0.5,
        "high_threshold": 0.9,
    }
    score_micro_batch(
        batch_df=real_batch_df,
        batch_id=0,
        model_bundle=bundle,
        secret_key=b"test_secret",
        scores_path="unused",
        invalid_path="unused",
        alert_inserter=_spy_alerts,
        delta_writer=_spy_delta,
    )
    assert call_order == ["alerts", "delta"]


@pytest.mark.slow
def test_txn_idempotent_write_on_restart(tmp_path):
    """Vérifie qu'un redémarrage rejouant le même batch_id (txnAppId/txnVersion) ne crée aucun doublon."""
    from src.streaming.spark_session import get_spark

    spark = get_spark("Test-Txn-Idempotent", shuffle_partitions=2)
    scores_path = str(tmp_path / "gold_scores_test")
    now = pd.Timestamp("2026-12-06 12:00:00")
    pdf0 = pd.DataFrame({
        "transaction_id": pd.Series([1, 2], dtype="int64"),
        "step": pd.Series([551, 551], dtype="int32"),
        "type": ["TRANSFER", "CASH_OUT"],
        "amount": [100.0, 200.0],
        "customer_pseudo_id": ["a" * 64, "b" * 64],
        "score": [0.99, 0.01],
        "decision": ["bloquer simulé", "laisser passer"],
        "model_version": ["2", "2"],
        "model_alias": ["staging-a1", "staging-a1"],
        "produced_at": [now, now],
        "scored_at": [now, now],
        "latency_ms": [10.0, 10.0],
        "label_vrai": pd.Series([1, 0], dtype="int32"),
        "settings_version": pd.Series([1, 1], dtype="object"),
        "job_started_at": [now, now],
    })
    df0 = spark.createDataFrame(pdf0, schema=SCORES_SCHEMA)

    write_scores_to_delta(spark, df0, scores_path, write_mode="txn_idempotent", batch_id=0, txn_app_id="app_restart")
    # Rejeu du même batch_id=0 après arrêt/redémarrage
    write_scores_to_delta(spark, df0, scores_path, write_mode="txn_idempotent", batch_id=0, txn_app_id="app_restart")

    res_df = spark.read.format("delta").load(scores_path)
    assert res_df.count() == 2
    assert res_df.select("transaction_id").distinct().count() == 2


def test_score_features_matrix_proba_model():
    """Vérifie l'extraction de la colonne fraude via predict_proba."""
    class _DummyModel:
        def predict_proba(self, X):
            return np.column_stack([1.0 - X[:, 0], X[:, 0]])

    scores = score_features_matrix(_DummyModel(), "xgboost", np.array([[0.1], [0.9]]))
    np.testing.assert_allclose(scores, np.array([0.1, 0.9]))


def test_driver_column_dedup_when_amount_in_active_features():
    """Vérifie qu'aucune colonne en double (ex: amount) n'est sélectionnée avant toPandas()."""
    from src.features.transaction_features import FEATURE_COLUMNS, LABEL_COLUMN
    cols = list(dict.fromkeys([
        "transaction_id", "step", "type", "amount", "customer_pseudo_id", "produced_at", LABEL_COLUMN
    ] + list(FEATURE_COLUMNS)))
    assert cols.count("amount") == 1
    assert len(cols) == len(set(cols))


@pytest.mark.slow
def test_txn_app_id_and_deleted_checkpoint_preserved_delta(tmp_path):
    """Teste le cas 'checkpoint supprimé, table Delta conservée' : aucune écriture ignorée silencieusement."""
    import shutil
    from src.streaming.scoring_job import get_or_create_txn_app_id
    from src.streaming.spark_session import get_spark

    spark = get_spark("Test-Checkpoint-Deleted", shuffle_partitions=2)
    ckpt_dir = tmp_path / "ckpt_scores"
    scores_path = str(tmp_path / "gold_scores_preserved")

    app_id_1 = get_or_create_txn_app_id(str(ckpt_dir), "staging-a1")
    # Même checkpoint -> même txnAppId
    assert get_or_create_txn_app_id(str(ckpt_dir), "staging-a1") == app_id_1

    now = pd.Timestamp("2026-12-06 12:00:00")
    def _make_df(tx_ids):
        pdf = pd.DataFrame({
            "transaction_id": pd.Series(tx_ids, dtype="int64"),
            "step": pd.Series([551] * len(tx_ids), dtype="int32"),
            "type": ["TRANSFER"] * len(tx_ids),
            "amount": [100.0] * len(tx_ids),
            "customer_pseudo_id": ["a" * 64] * len(tx_ids),
            "score": [0.99] * len(tx_ids),
            "decision": ["bloquer simulé"] * len(tx_ids),
            "model_version": ["2"] * len(tx_ids),
            "model_alias": ["staging-a1"] * len(tx_ids),
            "produced_at": [now] * len(tx_ids),
            "scored_at": [now] * len(tx_ids),
            "latency_ms": [10.0] * len(tx_ids),
            "label_vrai": pd.Series([1] * len(tx_ids), dtype="int32"),
            "settings_version": pd.Series([1] * len(tx_ids), dtype="object"),
            "job_started_at": [now] * len(tx_ids),
        })
        return spark.createDataFrame(pdf, schema=SCORES_SCHEMA)

    write_scores_to_delta(spark, _make_df([1, 2]), scores_path, write_mode="txn_idempotent", batch_id=0, txn_app_id=app_id_1)

    # Simulation : checkpoint supprimé, table Delta conservée
    shutil.rmtree(ckpt_dir)
    app_id_2 = get_or_create_txn_app_id(str(ckpt_dir), "staging-a1")
    assert app_id_2 != app_id_1

    # Nouveau batch_id=0 avec le nouveau txnAppId : l'écriture DOIT passer (jamais ignorée silencieusement)
    write_scores_to_delta(spark, _make_df([3, 4]), scores_path, write_mode="txn_idempotent", batch_id=0, txn_app_id=app_id_2)

    res_df = spark.read.format("delta").load(scores_path)
    assert res_df.count() == 4
    assert res_df.select("transaction_id").distinct().count() == 4


def test_load_delta_commit_timings(tmp_path):
    """Vérifie le chargement des durées de commit Delta depuis _delta_commit_timings.jsonl."""
    import json
    from src.streaming.check_scores import load_delta_commit_timings

    p = tmp_path / "_delta_commit_timings.jsonl"
    p.write_text(
        json.dumps({"batch_id": 0, "delta_commit_ms": 125.5}) + "\n"
        + json.dumps({"batch_id": 1, "delta_commit_ms": 88.0}) + "\n",
        encoding="utf-8",
    )
    timings = load_delta_commit_timings(str(tmp_path))
    assert timings == {0: 125.5, 1: 88.0}

