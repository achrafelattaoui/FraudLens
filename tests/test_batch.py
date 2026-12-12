"""Tests unitaires et d'intégration de la couche batch Lambda (src/batch/run_batch.py).

Tous les tests PostgreSQL utilisent uniquement la base de test séparée `fraudlens_test` (fixture `migrated_conn`).
"""

import pandas as pd
import pytest

from src.batch.run_batch import log_batch_run_end, log_batch_run_start, step_reconcile


def test_batch_runs_logging_on_test_db(migrated_conn):
    """Vérifie la journalisation start/end dans batch_runs sur fraudlens_test uniquement."""
    run_id = log_batch_run_start("score", conn=migrated_conn)
    assert run_id is not None

    log_batch_run_end(
        run_id,
        status="success",
        rows_processed=1234,
        details={"blocks": 1},
        conn=migrated_conn,
    )

    with migrated_conn.cursor() as cur:
        cur.execute("SELECT step_name, status, rows_processed FROM batch_runs WHERE run_id = %s", (run_id,))
        row = cur.fetchone()
    assert row["step_name"] == "score"
    assert row["status"] == "success"
    assert row["rows_processed"] == 1234


@pytest.mark.slow
def test_step_reconcile_identifies_sources_and_concordance(tmp_path):
    """Vérifie la réconciliation voie rapide vs batch (les deux / batch seul / rapide seul, concordant / discordant)."""
    from src.streaming.spark_session import get_spark

    spark = get_spark("Test-Batch-Reconcile", shuffle_partitions=2)
    batch_path = str(tmp_path / "batch_scores")
    fast_path = str(tmp_path / "scores")
    reconciled_path = str(tmp_path / "scores_reconciled")

    batch_pdf = pd.DataFrame({
        "transaction_id": [1, 2, 3],
        "step": [10, 560, 561],
        "type": ["PAYMENT", "TRANSFER", "CASH_OUT"],
        "amount": [100.0, 2000.0, 3000.0],
        "score": [0.01, 0.99, 0.85],
        "decision": ["laisser passer", "bloquer simulé", "vérifier"],
        "model_version": ["2", "2", "2"],
        "label_vrai": [0, 1, 1],
    })
    fast_pdf = pd.DataFrame({
        "transaction_id": [2, 3, 4],
        "step": [560, 561, 562],
        "score": [0.99, 0.10, 0.50],
        "decision": ["bloquer simulé", "laisser passer", "laisser passer"],
        "model_version": ["2", "2", "2"],
    })
    spark.createDataFrame(batch_pdf).write.format("delta").mode("overwrite").save(batch_path)
    spark.createDataFrame(fast_pdf).write.format("delta").mode("overwrite").save(fast_path)

    res = step_reconcile(spark, fast_path, batch_path, reconciled_path)
    assert res["sources"]["les deux"] == 2
    assert res["sources"]["batch seul"] == 1
    assert res["sources"]["rapide seul"] == 1
    assert res["statuses"]["concordant"] == 1
    assert res["statuses"]["discordant"] == 1
