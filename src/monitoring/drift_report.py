"""Surveillance de la dérive des données et des scores avec Evidently (`src/monitoring/drift_report.py`).

Compare :
- Référence : période d'entraînement (`step <= 400`) de `lakehouse/gold/features` (et `score` de `gold/batch_scores`)
- Courante  : fenêtre configurable (par défaut `step > 550`)

Génère :
1. Un rapport HTML Evidently dans `lakehouse/gold/drift_reports/` (sans aucun identifiant en clair).
2. Une ligne dans PostgreSQL `drift_reports` + notifications `type='dérive'` pour chaque admin actif
   dans la même transaction si la dérive dépasse le seuil configuré.
3. Un run MLflow `"drift"` avec les indicateurs et le rapport HTML en artefact.
"""

import argparse
from datetime import datetime, timezone
import json
import logging
import os
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv
from evidently import Report
from evidently.presets import DataDriftPreset
import pandas as pd

from src.alerts import service
from src.common.db import get_connection
from src.features.transaction_features import FEATURE_COLUMNS
from src.streaming.scoring_job import set_portable_mlflow_experiment

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("FraudLens-Drift")


def compute_drift_metrics(
    ref_features_df: pd.DataFrame,
    cur_features_df: pd.DataFrame,
    ref_scores_df: Optional[pd.DataFrame] = None,
    cur_scores_df: Optional[pd.DataFrame] = None,
    *,
    drift_share_threshold: float = 0.3,
) -> Tuple[Dict[str, Any], Any]:
    """Calcule la dérive Evidently sur FEATURE_COLUMNS (sans isFraud ni ID) et sur `score`."""
    feature_cols = [c for c in FEATURE_COLUMNS if c in ref_features_df.columns and c in cur_features_df.columns]
    if not feature_cols:
        raise ValueError("Aucune colonne de FEATURE_COLUMNS disponible pour le calcul de dérive.")

    ref_clean = ref_features_df[feature_cols].astype(float).reset_index(drop=True)
    cur_clean = cur_features_df[feature_cols].astype(float).reset_index(drop=True)

    feat_report = Report([DataDriftPreset(drift_share=float(drift_share_threshold))])
    feat_snap = feat_report.run(reference_data=ref_clean, current_data=cur_clean)
    feat_dict = feat_snap.dict()

    drifted_count = 0
    total_count = len(feature_cols)
    drifted_share = 0.0
    per_feature: Dict[str, Any] = {}

    for m in feat_dict.get("metrics", []):
        cfg = m.get("config", {})
        mtype = cfg.get("type", "")
        val = m.get("value")
        if mtype.endswith("DriftedColumnsCount") and isinstance(val, dict):
            drifted_count = int(round(float(val.get("count", 0))))
            drifted_share = float(val.get("share", 0.0))
        elif mtype.endswith("ValueDrift") and "column" in cfg:
            col = cfg["column"]
            thr = float(cfg.get("threshold", 0.05))
            pval = float(val) if isinstance(val, (int, float)) else None
            method = str(cfg.get("method", ""))
            is_drifted = (pval < thr) if (pval is not None and "p_value" in method) else (pval > thr if pval is not None else False)
            per_feature[col] = {
                "method": method,
                "value": pval,
                "threshold": thr,
                "drifted": bool(is_drifted),
            }

    dataset_drift = bool(drifted_share >= drift_share_threshold)

    score_drift = False
    score_drift_p_value: Optional[float] = None
    if (
        ref_scores_df is not None
        and cur_scores_df is not None
        and "score" in ref_scores_df.columns
        and "score" in cur_scores_df.columns
        and len(ref_scores_df) > 0
        and len(cur_scores_df) > 0
    ):
        s_ref = ref_scores_df[["score"]].astype(float).reset_index(drop=True)
        s_cur = cur_scores_df[["score"]].astype(float).reset_index(drop=True)
        score_snap = Report([DataDriftPreset()]).run(reference_data=s_ref, current_data=s_cur)
        for m in score_snap.dict().get("metrics", []):
            cfg = m.get("config", {})
            if cfg.get("type", "").endswith("ValueDrift") and cfg.get("column") == "score":
                val = m.get("value")
                thr = float(cfg.get("threshold", 0.05))
                method = str(cfg.get("method", ""))
                score_drift_p_value = float(val) if isinstance(val, (int, float)) else None
                if score_drift_p_value is not None:
                    score_drift = (
                        (score_drift_p_value < thr)
                        if "p_value" in method
                        else (score_drift_p_value > thr)
                    )

    summary = {
        "drifted_share": round(float(drifted_share), 6),
        "dataset_drift": dataset_drift,
        "score_drift": bool(score_drift),
        "score_drift_p_value": round(float(score_drift_p_value), 6) if score_drift_p_value is not None else None,
        "drifted_features_count": int(drifted_count),
        "total_features_count": int(total_count),
        "per_feature": per_feature,
    }
    return summary, feat_snap


def run_drift_monitoring(
    *,
    gold_path: str = "lakehouse/gold/features",
    batch_scores_path: str = "lakehouse/gold/batch_scores",
    reports_dir: str = "lakehouse/gold/drift_reports",
    ref_max_step: int = 400,
    cur_min_step: int = 551,
    cur_max_step: Optional[int] = None,
    drift_threshold: float = 0.3,
    tracking_uri: str = "sqlite:///mlflow.db",
    experiment_name: str = "fraudlens",
    mlflow_model_name: str = "fraudlens-detector",
    dbname: Optional[str] = None,
) -> Dict[str, Any]:
    """Exécute la surveillance de dérive sur gold/features + gold/batch_scores (alias 'production' requis)."""
    import mlflow
    from delta.tables import DeltaTable
    from src.streaming.scoring_job import load_registered_model_bundle
    from src.streaming.spark_session import get_spark

    prod_bundle = load_registered_model_bundle(
        tracking_uri=tracking_uri,
        model_name=mlflow_model_name,
        model_alias="production",
    )

    spark = get_spark(app_name="FraudLens-Drift-Report")
    cols = list(dict.fromkeys(["transaction_id", "step", "isFraud"] + list(FEATURE_COLUMNS)))
    feat_pdf = spark.read.format("delta").load(gold_path).select(*cols).toPandas()

    ref_df = feat_pdf[feat_pdf["step"] <= ref_max_step].copy()
    if cur_max_step is not None:
        cur_df = feat_pdf[(feat_pdf["step"] >= cur_min_step) & (feat_pdf["step"] <= cur_max_step)].copy()
        win_label = f"step {cur_min_step}..{cur_max_step}"
    else:
        cur_df = feat_pdf[feat_pdf["step"] >= cur_min_step].copy()
        win_label = f"step >= {cur_min_step}"
    ref_label = f"step <= {ref_max_step}"

    ref_scores_df = None
    cur_scores_df = None
    if os.path.exists(batch_scores_path) and DeltaTable.isDeltaTable(spark, batch_scores_path):
        bs_pdf = spark.read.format("delta").load(batch_scores_path).select("step", "score").toPandas()
        ref_scores_df = bs_pdf[bs_pdf["step"] <= ref_max_step][["score"]]
        if cur_max_step is not None:
            cur_scores_df = bs_pdf[(bs_pdf["step"] >= cur_min_step) & (bs_pdf["step"] <= cur_max_step)][["score"]]
        else:
            cur_scores_df = bs_pdf[bs_pdf["step"] >= cur_min_step][["score"]]

    summary, feat_snap = compute_drift_metrics(
        ref_df,
        cur_df,
        ref_scores_df=ref_scores_df,
        cur_scores_df=cur_scores_df,
        drift_share_threshold=drift_threshold,
    )

    ref_prev = float(ref_df["isFraud"].mean()) * 100.0 if len(ref_df) > 0 else 0.0
    cur_prev = float(cur_df["isFraud"].mean()) * 100.0 if len(cur_df) > 0 else 0.0
    summary["ref_fraud_prevalence_pct"] = round(ref_prev, 4)
    summary["cur_fraud_prevalence_pct"] = round(cur_prev, 4)
    summary["ref_rows"] = int(len(ref_df))
    summary["cur_rows"] = int(len(cur_df))

    os.makedirs(reports_dir, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    report_path = os.path.join(reports_dir, f"drift_report_{ts}.html")
    feat_snap.save_html(report_path)

    set_portable_mlflow_experiment(tracking_uri, experiment_name)
    with mlflow.start_run(run_name="drift") as run:
        mlflow.log_params({
            "reference_window": ref_label,
            "current_window": win_label,
            "drift_threshold": drift_threshold,
            "ref_rows": len(ref_df),
            "cur_rows": len(cur_df),
            "production_model_version": str(prod_bundle["version"]),
            "production_model_alias": "production",
        })
        mlflow.log_metrics({
            "drifted_share": summary["drifted_share"],
            "drifted_features_count": summary["drifted_features_count"],
            "total_features_count": summary["total_features_count"],
            "dataset_drift": int(summary["dataset_drift"]),
            "score_drift": int(summary["score_drift"]),
            "ref_fraud_prevalence_pct": summary["ref_fraud_prevalence_pct"],
            "cur_fraud_prevalence_pct": summary["cur_fraud_prevalence_pct"],
        })
        if summary["score_drift_p_value"] is not None:
            mlflow.log_metric("score_drift_p_value", summary["score_drift_p_value"])
        mlflow.log_artifact(report_path, artifact_path="drift_reports")
        mlflow_run_id = run.info.run_id

    notify_admins = bool(summary["dataset_drift"] or summary["score_drift"])
    with get_connection(dbname=dbname, role="batch") as conn:
        db_res = service.record_drift_report_with_notifications(
            conn,
            window_label=win_label,
            reference_window=ref_label,
            drifted_share=summary["drifted_share"],
            dataset_drift=summary["dataset_drift"],
            score_drift=summary["score_drift"],
            score_drift_p_value=summary["score_drift_p_value"],
            drifted_features_count=summary["drifted_features_count"],
            total_features_count=summary["total_features_count"],
            report_path=report_path,
            mlflow_run_id=mlflow_run_id,
            details=summary,
            notify_admins=notify_admins,
        )

    print("\n--- RAPPORT DE DÉRIVE EVIDENTLY ---")
    print(f"• Référence ({ref_label})  : {len(ref_df):,} lignes | prévalence fraude = {ref_prev:.4f}%")
    print(f"• Courante  ({win_label})  : {len(cur_df):,} lignes | prévalence fraude = {cur_prev:.4f}%")
    print(f"• Variables en dérive      : {summary['drifted_features_count']}/{summary['total_features_count']} ({summary['drifted_share']:.2%})")
    print(f"• Dérive du jeu            : {'OUI' if summary['dataset_drift'] else 'NON'}")
    print(f"• Dérive des scores        : {'OUI' if summary['score_drift'] else 'NON'} (stat={summary['score_drift_p_value']})")
    print(f"• Rapport HTML             : {report_path}")
    print(f"• Notifications admin      : {db_res['notifications_created']} (drift_report_id={db_res['report_id']})\n")

    return {**summary, **db_res, "report_path": report_path, "mlflow_run_id": mlflow_run_id}


def parse_args():
    parser = argparse.ArgumentParser(description="Surveillance de la dérive Evidently (FraudLens)")
    parser.add_argument("--gold-path", type=str, default=os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features"))
    parser.add_argument("--batch-scores-path", type=str, default="lakehouse/gold/batch_scores")
    parser.add_argument("--reports-dir", type=str, default="lakehouse/gold/drift_reports")
    parser.add_argument("--ref-max-step", type=int, default=400)
    parser.add_argument("--cur-min-step", type=int, default=551)
    parser.add_argument("--cur-max-step", type=int, default=None)
    parser.add_argument("--drift-threshold", type=float, default=0.3)
    parser.add_argument("--tracking-uri", type=str, default=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    parser.add_argument("--experiment", type=str, default=os.getenv("MLFLOW_EXPERIMENT_NAME", "fraudlens"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_drift_monitoring(
        gold_path=args.gold_path,
        batch_scores_path=args.batch_scores_path,
        reports_dir=args.reports_dir,
        ref_max_step=args.ref_max_step,
        cur_min_step=args.cur_min_step,
        cur_max_step=args.cur_max_step,
        drift_threshold=args.drift_threshold,
        tracking_uri=args.tracking_uri,
        experiment_name=args.experiment,
    )
