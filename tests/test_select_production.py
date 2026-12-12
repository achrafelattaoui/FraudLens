"""Tests de sélection automatique du modèle 'production', immuabilité de model_decisions et refus sans alias."""

import json
import pytest
from psycopg.errors import InsufficientPrivilege

from src.models.select_production import rank_candidates
from src.streaming.scoring_job import load_registered_model_bundle


def test_rank_candidates_tie_breaks_under_0005():
    """Départage sous 0,005 d'écart PR-AUC : contrôles -> rappel -> FP -> latence -> explicabilité exacte."""
    candidates = [
        {
            "run_id": "r_mllib",
            "model_name": "gbt_mllib",
            "val_pr_auc": 1.0,
            "val_recall": 1.0,
            "val_fp": 0,
            "inference_ms": None,
            "exact_explainability": False,
            "controls_passed": False,
        },
        {
            "run_id": "r_hgb",
            "model_name": "hist_gbt_sklearn",
            "val_pr_auc": 1.0,
            "val_recall": 1.0,
            "val_fp": 5,
            "inference_ms": 200.0,
            "exact_explainability": False,
            "controls_passed": True,
        },
        {
            "run_id": "r_xgb_slow",
            "model_name": "xgboost",
            "val_pr_auc": 0.999,
            "val_recall": 1.0,
            "val_fp": 1,
            "inference_ms": 120.0,
            "exact_explainability": True,
            "controls_passed": True,
        },
        {
            "run_id": "r_xgb_fast",
            "model_name": "xgboost",
            "val_pr_auc": 0.998,
            "val_recall": 1.0,
            "val_fp": 1,
            "inference_ms": 40.0,
            "exact_explainability": True,
            "controls_passed": True,
        },
    ]
    ranked = rank_candidates(candidates)
    assert ranked[0]["run_id"] == "r_xgb_fast"
    assert ranked[-1]["run_id"] == "r_mllib"


def test_model_decisions_is_immutable(migrated_conn):
    """Vérifie que UPDATE et DELETE sur model_decisions sont bloqués par le déclencheur."""
    with migrated_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO model_decisions (
                action, winner_run_id, winner_model_name, winner_version,
                val_pr_auc, val_recall, val_fp, inference_ms,
                exact_explainability, reason, candidates_summary
            ) VALUES (
                'promotion_initiale', 'f819745c', 'xgboost', '3',
                1.0, 1.0, 1, 50.0, TRUE, 'test', CAST(%s AS JSONB)
            )
            RETURNING decision_id;
            """,
            (json.dumps([]),),
        )
        did = int(cur.fetchone()["decision_id"])

    with pytest.raises(InsufficientPrivilege):
        with migrated_conn.transaction():
            with migrated_conn.cursor() as cur:
                cur.execute("UPDATE model_decisions SET reason = 'falsifié' WHERE decision_id = %s;", (did,))

    with pytest.raises(InsufficientPrivilege):
        with migrated_conn.transaction():
            with migrated_conn.cursor() as cur:
                cur.execute("DELETE FROM model_decisions WHERE decision_id = %s;", (did,))


def test_runtime_components_require_production_alias_and_refuse_legacy(monkeypatch, tmp_path, migrated_conn):
    """scoring_job, drift_report et API refusent tout alias autre que 'production' ou son absence."""
    for legacy in ("staging", "staging-a1", "challenger"):
        with pytest.raises(ValueError, match="production"):
            load_registered_model_bundle("sqlite:///mlflow.db", "fraudlens-detector", legacy)

    empty_uri = f"sqlite:///{(tmp_path / 'empty_mlflow.db').as_posix()}"
    with pytest.raises(RuntimeError, match="production"):
        load_registered_model_bundle(empty_uri, "fraudlens-detector", "production")

    from src.api.app import create_app
    from src.monitoring.drift_report import run_drift_monitoring

    monkeypatch.setenv("MLFLOW_TRACKING_URI", empty_uri)
    monkeypatch.setenv("JWT_SECRET", "test_only_jwt_secret_key_9f8e7d6c5b4a3210")

    with pytest.raises(RuntimeError, match="production"):
        create_app(conn_factory=lambda: migrated_conn)

    with pytest.raises(RuntimeError, match="production"):
        run_drift_monitoring(tracking_uri=empty_uri)
