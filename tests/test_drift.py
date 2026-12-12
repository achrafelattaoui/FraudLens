"""Tests unitaires et d'intégration de la surveillance de dérive Evidently (src/monitoring/drift_report.py).

Les tests PostgreSQL utilisent uniquement la base de test séparée (`migrated_conn`).
"""

import numpy as np
import pandas as pd

from src.alerts import service
from src.features.transaction_features import FEATURE_COLUMNS
from src.monitoring.drift_report import compute_drift_metrics


def _make_sample_df(n: int = 200, seed: int = 42, shift_amount: float = 0.0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    data = {col: rng.normal(loc=0.0, scale=1.0, size=n) for col in FEATURE_COLUMNS}
    if shift_amount != 0.0:
        for col in FEATURE_COLUMNS:
            data[col] = data[col] + shift_amount
    data["nameOrig"] = [f"C_RAW_{i}" for i in range(n)]
    data["nameDest"] = [f"M_RAW_{i}" for i in range(n)]
    data["customer_pseudo_id"] = ["a" * 64] * n
    return pd.DataFrame(data)


def test_drift_detected_on_shifted_features_and_no_pii_in_report(tmp_path):
    """Dérive détectée lorsque les variables sont décalées et aucun identifiant en clair dans le rapport."""
    ref_df = _make_sample_df(n=300, seed=1, shift_amount=0.0)
    cur_df = _make_sample_df(n=300, seed=2, shift_amount=5.0)
    ref_scores = pd.DataFrame({"score": np.linspace(0.01, 0.2, 300)})
    cur_scores = pd.DataFrame({"score": np.linspace(0.7, 0.99, 300)})

    summary, snap = compute_drift_metrics(
        ref_df, cur_df, ref_scores_df=ref_scores, cur_scores_df=cur_scores, drift_share_threshold=0.3
    )
    assert summary["dataset_drift"] is True
    assert summary["drifted_share"] >= 0.5
    assert summary["score_drift"] is True
    assert "nameOrig" not in summary["per_feature"]
    assert "nameDest" not in summary["per_feature"]
    assert "customer_pseudo_id" not in summary["per_feature"]
    out_html = tmp_path / "drift_test.html"
    snap.save_html(str(out_html))
    html = out_html.read_text(encoding="utf-8")
    assert "C_RAW_" not in html
    assert "M_RAW_" not in html


def test_no_drift_between_two_samples_from_same_distribution():
    """Absence de dérive entre deux échantillons issus de la même distribution."""
    ref_df = _make_sample_df(n=400, seed=10, shift_amount=0.0)
    cur_df = _make_sample_df(n=400, seed=11, shift_amount=0.0)
    ref_scores = pd.DataFrame({"score": np.zeros(400) + 0.05})
    cur_scores = pd.DataFrame({"score": np.zeros(400) + 0.05})

    summary, _ = compute_drift_metrics(
        ref_df, cur_df, ref_scores_df=ref_scores, cur_scores_df=cur_scores, drift_share_threshold=0.3
    )
    assert summary["dataset_drift"] is False
    assert summary["score_drift"] is False


def test_drift_notification_created_for_admin_on_test_db(migrated_conn):
    """Notification de type 'dérive' créée pour chaque admin actif dans la même transaction."""
    adm = service.create_user(migrated_conn, login="adm_drift", password="AdminDriftPass!2026", role="admin")
    service.create_user(migrated_conn, login="an_drift", password="AnalystDriftPass!2026", role="analyst")

    res = service.record_drift_report_with_notifications(
        migrated_conn,
        window_label="step >= 551",
        reference_window="step <= 400",
        drifted_share=0.45,
        dataset_drift=True,
        score_drift=True,
        score_drift_p_value=0.001,
        drifted_features_count=6,
        total_features_count=13,
        report_path="lakehouse/gold/drift_reports/test.html",
        mlflow_run_id="run_test_drift",
        notify_admins=True,
    )
    assert res["notifications_created"] == 1
    notifs = service.list_notifications_admin(migrated_conn, adm["analyst_id"], unread_only=True)
    assert len(notifs) == 1
    assert notifs[0]["type"] == "dérive"
    assert notifs[0]["drift_report_id"] == res["report_id"]
    assert notifs[0]["escalation_id"] is None
