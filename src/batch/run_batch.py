"""Couche batch Lambda de FraudLens (`src/batch/run_batch.py`).

Orchestre 5 étapes indépendantes et idempotentes, journalisées dans PostgreSQL (`batch_runs`) :
1. `score`     : scoring batch par blocs de 200 000 lignes -> `lakehouse/gold/batch_scores`
2. `reconcile` : réconciliation voie rapide (`gold/scores`) vs batch (`gold/batch_scores`) -> `lakehouse/gold/scores_reconciled`
3. `evaluate`  : métriques journalières (fenêtres de 24 steps) -> `lakehouse/gold/model_performance` + run MLflow `batch_evaluation`
4. `retrain`   : comparaison champion (`staging-a1`, step <= 400) vs challenger (step <= 550) sur `step > 550` avec IC bootstrap
5. `mart`      : schéma en étoile (`fact_transactions`, `dim_time`, `dim_type`, `dim_customer`, `dim_decision`),
                 conservation des agrégats v1 et cube Spark SQL `GROUP BY CUBE` -> `lakehouse/gold/mart/cube_kpis`
"""

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import sys
from typing import Any, Callable, Dict, List, Optional, Sequence

from dotenv import load_dotenv
import numpy as np
import pandas as pd

from src.alerts.service import get_active_settings
from src.common.db import get_connection
from src.features.transaction_features import FEATURE_COLUMNS, LABEL_COLUMN
from src.models.evaluate import (
    bootstrap_ci,
    business_cost,
    compute_pr_auc,
    compute_roc_auc,
    compute_three_level_thresholds,
    metrics_at_threshold,
)
from src.streaming.mart_job import get_mart_paths, run_mart_job
from src.streaming.scoring_job import (
    classify_decision,
    load_registered_model_bundle,
    resolve_active_thresholds,
    score_features_matrix,
    set_portable_mlflow_experiment,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("FraudLens-Batch")

ALL_STEPS: Sequence[str] = ("score", "reconcile", "evaluate", "retrain", "mart")
BATCH_BLOCK_SIZE = 200_000


def log_batch_run_start(step_name: str, dbname: Optional[str] = None, conn=None) -> Optional[int]:
    """Insère une ligne 'running' dans batch_runs et retourne run_id."""
    try:
        def _exec(c):
            with c.cursor() as cur:
                cur.execute(
                    "INSERT INTO batch_runs (step_name, status) VALUES (%s, 'running') RETURNING run_id",
                    (step_name,),
                )
                row = cur.fetchone()
                c.commit()
                return int(row["run_id"]) if isinstance(row, dict) else int(row[0])

        if conn is not None:
            return _exec(conn)
        with get_connection(dbname=dbname, role="batch") as c:
            return _exec(c)
    except Exception as exc:
        logger.warning("Impossible de journaliser le démarrage de '%s' dans batch_runs : %s", step_name, exc)
        return None


def log_batch_run_end(
    run_id: Optional[int],
    status: str,
    rows_processed: int = 0,
    details: Optional[Dict[str, Any]] = None,
    error_message: Optional[str] = None,
    dbname: Optional[str] = None,
    conn=None,
) -> None:
    """Met à jour la ligne batch_runs à la fin d'une étape."""
    if run_id is None:
        return
    try:
        def _exec(c):
            with c.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_runs
                    SET status = %s,
                        finished_at = NOW(),
                        rows_processed = %s,
                        details = %s::jsonb,
                        error_message = %s
                    WHERE run_id = %s
                    """,
                    (status, int(rows_processed), json.dumps(details or {}), error_message, int(run_id)),
                )
                c.commit()

        if conn is not None:
            _exec(conn)
            return
        with get_connection(dbname=dbname, role="batch") as c:
            _exec(c)
    except Exception as exc:
        logger.warning("Impossible de mettre à jour batch_runs (run_id=%s) : %s", run_id, exc)


def _resolve_thresholds(bundle: Dict[str, Any], dbname: Optional[str] = None) -> Dict[str, Any]:
    """Lit les seuils actifs dans model_settings avec repli sur les tags MLflow."""
    def _loader():
        with get_connection(dbname=dbname, role="batch") as conn:
            return get_active_settings(conn)

    low, high, sv, src = resolve_active_thresholds(bundle, settings_loader=_loader)
    return {
        "low": float(low),
        "high": float(high),
        "settings_version": sv,
        "source": src,
    }


def step_score(
    spark,
    gold_path: str,
    batch_scores_path: str,
    tracking_uri: str,
    model_name: str,
    model_alias: str,
    block_size: int = BATCH_BLOCK_SIZE,
    dbname: Optional[str] = None,
) -> Dict[str, Any]:
    """Étape 1 : Scoring batch idempotent de gold/features par blocs de 200 000 lignes."""
    from pyspark.sql import Window, functions as F

    bundle = load_registered_model_bundle(tracking_uri, model_name, model_alias)
    thresh = _resolve_thresholds(bundle, dbname=dbname)
    active_features: List[str] = list(bundle["active_features"])

    gold_df = spark.read.format("delta").load(gold_path)
    silver_path = os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions")
    if "type" not in gold_df.columns or "customer_pseudo_id" not in gold_df.columns:
        silver_meta = spark.read.format("delta").load(silver_path).select(
            "transaction_id", "type", "customer_pseudo_id"
        )
        gold_df = gold_df.join(silver_meta, on="transaction_id", how="inner")

    total_rows = int(gold_df.count())
    select_cols = list(
        dict.fromkeys(
            ["transaction_id", "step", "type", "amount", "customer_pseudo_id", LABEL_COLUMN] + active_features
        )
    )
    projected_df = gold_df.select(*select_cols)

    # Découpage par plages de `step` pour éviter un Window global sur 6,3M lignes et toute concaténation en RAM
    step_counts = [
        (int(r["step"]), int(r["cnt"]))
        for r in projected_df.groupBy("step").count().withColumnRenamed("count", "cnt").orderBy("step").collect()
    ]
    step_ranges: List[tuple] = []
    cur_start: Optional[int] = None
    cur_end: Optional[int] = None
    cur_sum = 0
    for st_val, st_cnt in step_counts:
        if cur_start is None:
            cur_start, cur_end, cur_sum = st_val, st_val, st_cnt
        elif cur_sum + st_cnt <= block_size:
            cur_end = st_val
            cur_sum += st_cnt
        else:
            step_ranges.append((cur_start, cur_end))
            cur_start, cur_end, cur_sum = st_val, st_val, st_cnt
    if cur_start is not None:
        step_ranges.append((cur_start, cur_end))

    scored_at = pd.Timestamp(datetime.now(timezone.utc))
    os.makedirs(os.path.dirname(batch_scores_path) or ".", exist_ok=True)
    written_blocks = 0
    rows_written = 0

    for s_start, s_end in step_ranges:
        block_pdf = (
            projected_df.filter((F.col("step") >= int(s_start)) & (F.col("step") <= int(s_end)))
            .orderBy("transaction_id")
            .toPandas()
        )
        if block_pdf.empty:
            continue

        X = block_pdf[active_features].astype(float).to_numpy()
        scores = score_features_matrix(bundle["model"], bundle["algo"], X)
        decisions = [classify_decision(float(s), thresh["low"], thresh["high"]) for s in scores]

        out_block = pd.DataFrame({
            "transaction_id": block_pdf["transaction_id"].astype("int64"),
            "step": block_pdf["step"].astype("int32"),
            "type": block_pdf["type"].astype(str),
            "amount": block_pdf["amount"].astype("float64"),
            "customer_pseudo_id": block_pdf["customer_pseudo_id"].astype(str),
            "score": scores.astype("float64"),
            "decision": decisions,
            "model_version": str(bundle["version"]),
            "model_alias": str(bundle["alias"]),
            "settings_version": thresh["settings_version"],
            "label_vrai": block_pdf[LABEL_COLUMN].astype("int32"),
            "scored_at_batch": scored_at,
        })
        out_sdf = spark.createDataFrame(out_block)
        if written_blocks == 0:
            out_sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(batch_scores_path)
        else:
            out_sdf.write.format("delta").mode("append").save(batch_scores_path)
        written_blocks += 1
        rows_written += len(out_block)
        logger.info(
            "Bloc batch score (steps %d..%d) : %d lignes écrites (%d / %d).",
            s_start, s_end, len(out_block), rows_written, total_rows,
        )

    if written_blocks == 0:
        empty_sdf = spark.createDataFrame(
            [],
            "transaction_id BIGINT, step INT, type STRING, amount DOUBLE, customer_pseudo_id STRING, "
            "score DOUBLE, decision STRING, model_version STRING, model_alias STRING, settings_version INT, "
            "label_vrai INT, scored_at_batch TIMESTAMP",
        )
        empty_sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(batch_scores_path)

    return {
        "rows_processed": int(rows_written),
        "blocks": int(written_blocks),
        "model_version": str(bundle["version"]),
        "model_alias": str(bundle["alias"]),
        "settings_version": thresh["settings_version"],
        "batch_scores_path": batch_scores_path,
    }


def step_reconcile(
    spark,
    scores_path: str,
    batch_scores_path: str,
    reconciled_path: str,
) -> Dict[str, Any]:
    """Étape 2 : Réconciliation voie rapide (gold/scores) vs batch (gold/batch_scores)."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    batch_df = spark.read.format("delta").load(batch_scores_path).select(
        "transaction_id",
        F.col("step").alias("batch_step"),
        F.col("type").alias("batch_type"),
        F.col("amount").alias("batch_amount"),
        F.col("score").alias("batch_score"),
        F.col("decision").alias("batch_decision"),
        F.col("model_version").alias("batch_model_version"),
        F.col("label_vrai").alias("label_vrai"),
    )

    if os.path.exists(scores_path) and DeltaTable.isDeltaTable(spark, scores_path):
        fast_df = spark.read.format("delta").load(scores_path).select(
            "transaction_id",
            F.col("step").alias("rapide_step"),
            F.col("score").alias("rapide_score"),
            F.col("decision").alias("rapide_decision"),
            F.col("model_version").alias("rapide_model_version"),
        )
    else:
        fast_df = spark.createDataFrame(
            [],
            "transaction_id BIGINT, rapide_step INT, rapide_score DOUBLE, rapide_decision STRING, rapide_model_version STRING",
        )

    joined = batch_df.join(fast_df, on="transaction_id", how="full_outer")

    reconciled = (
        joined.withColumn(
            "source",
            F.when(F.col("batch_score").isNotNull() & F.col("rapide_score").isNotNull(), F.lit("les deux"))
            .when(F.col("batch_score").isNotNull(), F.lit("batch seul"))
            .otherwise(F.lit("rapide seul")),
        )
        .withColumn(
            "score_diff",
            F.when(
                F.col("batch_score").isNotNull() & F.col("rapide_score").isNotNull(),
                F.abs(F.col("rapide_score") - F.col("batch_score")),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "reconcile_status",
            F.when(
                F.col("source") != "les deux",
                F.lit("non comparable"),
            )
            .when(
                (F.col("score_diff") < 1e-6) & (F.col("rapide_decision") == F.col("batch_decision")),
                F.lit("concordant"),
            )
            .otherwise(F.lit("discordant")),
        )
    )

    os.makedirs(os.path.dirname(reconciled_path) or ".", exist_ok=True)
    reconciled.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(reconciled_path)

    counts_src = {
        r["source"]: int(r["cnt"])
        for r in reconciled.groupBy("source").count().withColumnRenamed("count", "cnt").collect()
    }
    counts_status = {
        r["reconcile_status"]: int(r["cnt"])
        for r in reconciled.groupBy("reconcile_status").count().withColumnRenamed("count", "cnt").collect()
    }
    max_diff_row = reconciled.agg(F.max("score_diff").alias("max_diff")).collect()[0]
    max_diff = float(max_diff_row["max_diff"]) if max_diff_row["max_diff"] is not None else 0.0

    total_rows = reconciled.count()
    explanation = (
        "La voie rapide (gold/scores) ne couvre que la période de test diffusée en temps réel sur Kafka "
        "(step > 550), tandis que la couche batch (gold/batch_scores) score l'ensemble de l'historique "
        "Gold (step 1..743)."
    )
    print("\n--- RÉCONCILIATION LAMBDA (RAPIDE vs BATCH) ---")
    print(f"• les deux    : {counts_src.get('les deux', 0):,}")
    print(f"• batch seul  : {counts_src.get('batch seul', 0):,}")
    print(f"• rapide seul : {counts_src.get('rapide seul', 0):,}")
    print(f"• concordant  : {counts_status.get('concordant', 0):,}")
    print(f"• discordant  : {counts_status.get('discordant', 0):,}")
    print(f"• écart max   : {max_diff:.3e}")
    print(f"• Explication : {explanation}\n")

    return {
        "rows_processed": int(total_rows),
        "sources": counts_src,
        "statuses": counts_status,
        "max_score_diff": max_diff,
        "explanation": explanation,
    }


def _load_analyst_verdicts(dbname: Optional[str] = None) -> Dict[int, int]:
    """Charge les verdicts simulés des analystes depuis PostgreSQL (alerts.decision)."""
    verdicts: Dict[int, int] = {}
    try:
        with get_connection(dbname=dbname, role="batch") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT transaction_id, decision FROM alerts WHERE decision IN ('confirmed_fraud', 'false_positive')"
                )
                for row in cur.fetchall():
                    tx_id = int(row["transaction_id"] if isinstance(row, dict) else row[0])
                    dec = row["decision"] if isinstance(row, dict) else row[1]
                    verdicts[tx_id] = 1 if dec == "confirmed_fraud" else 0
    except Exception as exc:
        logger.warning("Verdicts analystes PostgreSQL indisponibles (%s), utilisation des labels PaySim seuls.", exc)
    return verdicts


def step_evaluate(
    spark,
    batch_scores_path: str,
    model_performance_path: str,
    tracking_uri: str,
    experiment_name: str,
    fp_cost: float = 10.0,
    dbname: Optional[str] = None,
) -> Dict[str, Any]:
    """Étape 3 : Évaluation journalière (fenêtres de 24 steps) -> gold/model_performance + MLflow."""
    import mlflow
    from pyspark.sql import functions as F

    base_df = spark.read.format("delta").load(batch_scores_path).select(
        "transaction_id", "step", "amount", "score", "decision", "label_vrai"
    )

    analyst_verdicts = _load_analyst_verdicts(dbname=dbname)
    if analyst_verdicts:
        verdict_pdf = pd.DataFrame(
            [{"transaction_id": int(k), "verdict_label": int(v)} for k, v in analyst_verdicts.items()]
        )
        verdict_sdf = spark.createDataFrame(verdict_pdf)
        base_df = base_df.join(F.broadcast(verdict_sdf), on="transaction_id", how="left")
        eff_expr = F.coalesce(F.col("verdict_label"), F.col("label_vrai")).cast("int")
    else:
        eff_expr = F.col("label_vrai").cast("int")

    eval_sdf = (
        base_df.withColumn("effective_label", eff_expr)
        .withColumn("day_index", (F.floor((F.col("step").cast("int") - F.lit(1)) / F.lit(24)) + F.lit(1)).cast("int"))
        .withColumn("y_pred", F.when(F.col("decision") != F.lit("laisser passer"), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "period",
            F.when(F.col("step") <= 400, F.lit("Entraînement (<=400)"))
            .when(F.col("step") <= 550, F.lit("Validation (401..550)"))
            .otherwise(F.lit("Test (>550)")),
        )
    )

    # Agrégats Spark SQL (évite de rapatrier 6,3M lignes complètes en Pandas)
    daily_agg = (
        eval_sdf.groupBy("day_index")
        .agg(
            F.min("step").cast("int").alias("step_min"),
            F.max("step").cast("int").alias("step_max"),
            F.count("*").cast("long").alias("nb_transactions"),
            F.sum(F.when(F.col("effective_label") == 1, 1).otherwise(0)).cast("long").alias("nb_frauds"),
            F.sum("y_pred").cast("long").alias("nb_flagged"),
            F.sum(F.when((F.col("effective_label") == 1) & (F.col("y_pred") == 1), 1).otherwise(0)).cast("long").alias("tp"),
            F.sum(F.when((F.col("effective_label") == 0) & (F.col("y_pred") == 1), 1).otherwise(0)).cast("long").alias("fp"),
            F.sum(F.when((F.col("effective_label") == 1) & (F.col("y_pred") == 0), 1).otherwise(0)).cast("long").alias("fn"),
            F.sum(F.when((F.col("effective_label") == 0) & (F.col("y_pred") == 0), 1).otherwise(0)).cast("long").alias("tn"),
            F.sum(F.when((F.col("effective_label") == 1) & (F.col("y_pred") == 0), F.col("amount")).otherwise(0.0)).cast("double").alias("missed_amount"),
        )
        .orderBy("day_index")
        .collect()
    )

    # Lecture minimale (3 colonnes compactes) pour PR-AUC / ROC-AUC exactes
    scores_pdf = eval_sdf.select(
        F.col("day_index").cast("int"),
        F.col("period").cast("string"),
        F.col("score").cast("float").alias("score"),
        F.col("effective_label").cast("byte").alias("effective_label"),
    ).toPandas()

    daily_rows: List[Dict[str, Any]] = []
    for row in daily_agg:
        day_idx = int(row["day_index"])
        tp = int(row["tp"] or 0)
        fp = int(row["fp"] or 0)
        fn = int(row["fn"] or 0)
        tn = int(row["tn"] or 0)
        prec = float(tp / (tp + fp)) if (tp + fp) > 0 else 0.0
        rec = float(tp / (tp + fn)) if (tp + fn) > 0 else 0.0
        f1 = float(2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
        day_sub = scores_pdf[scores_pdf["day_index"] == day_idx]
        yt_d = day_sub["effective_label"].to_numpy(dtype=int)
        ys_d = day_sub["score"].to_numpy(dtype=float)
        pr_auc = compute_pr_auc(yt_d, ys_d) if int(row["nb_frauds"] or 0) > 0 else None
        cost = float(row["missed_amount"] or 0.0) + float(fp_cost) * float(fp)

        s_min = int(row["step_min"])
        s_max = int(row["step_max"])
        p_label = "Entraînement (<=400)" if s_max <= 400 else ("Validation (401..550)" if s_min > 400 and s_max <= 550 else ("Test (>550)" if s_min > 550 else "Mixte"))
        p_note = "biaisée (données d'entraînement)" if s_max <= 400 else ("validation" if s_min > 400 and s_max <= 550 else ("hors échantillon (test)" if s_min > 550 else "chevauchement"))

        daily_rows.append({
            "day_index": day_idx,
            "step_min": s_min,
            "step_max": s_max,
            "period": p_label,
            "period_note": p_note,
            "nb_transactions": int(row["nb_transactions"]),
            "nb_frauds": int(row["nb_frauds"] or 0),
            "nb_flagged": int(row["nb_flagged"] or 0),
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "tn": tn,
            "precision": round(prec, 6),
            "recall": round(rec, 6),
            "f1": round(f1, 6),
            "pr_auc": round(float(pr_auc), 6) if pr_auc is not None else None,
            "business_cost_um": round(cost, 2),
            "labels_source": "simulation (isFraud PaySim + verdicts analystes)",
        })

    perf_pdf = pd.DataFrame(daily_rows).sort_values("day_index").reset_index(drop=True)
    os.makedirs(os.path.dirname(model_performance_path) or ".", exist_ok=True)
    spark.createDataFrame(perf_pdf).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        model_performance_path
    )

    period_agg = {
        str(r["period"]): r
        for r in eval_sdf.groupBy("period")
        .agg(
            F.count("*").cast("long").alias("nb_transactions"),
            F.sum(F.when(F.col("effective_label") == 1, 1).otherwise(0)).cast("long").alias("nb_frauds"),
            F.sum(F.when((F.col("effective_label") == 1) & (F.col("y_pred") == 1), 1).otherwise(0)).cast("long").alias("tp"),
            F.sum(F.when((F.col("effective_label") == 0) & (F.col("y_pred") == 1), 1).otherwise(0)).cast("long").alias("fp"),
            F.sum(F.when((F.col("effective_label") == 1) & (F.col("y_pred") == 0), 1).otherwise(0)).cast("long").alias("fn"),
            F.sum(F.when((F.col("effective_label") == 1) & (F.col("y_pred") == 0), F.col("amount")).otherwise(0.0)).cast("double").alias("missed_amount"),
        )
        .collect()
    }

    period_defs = [
        ("train", "Entraînement (<=400)", "biaisée (données d'entraînement)"),
        ("val", "Validation (401..550)", "validation"),
        ("test", "Test (>550)", "hors échantillon (test)"),
    ]
    period_summary_rows: List[Dict[str, Any]] = []
    mlflow_metrics: Dict[str, float] = {"batch_days_evaluated": float(len(perf_pdf))}
    for prefix, p_label, p_note in period_defs:
        pa = period_agg.get(p_label)
        sub_s = scores_pdf[scores_pdf["period"] == p_label]
        yt_p = sub_s["effective_label"].to_numpy(dtype=int)
        ys_p = sub_s["score"].to_numpy(dtype=float)
        tp_p = int(pa["tp"] or 0) if pa is not None else 0
        fp_p = int(pa["fp"] or 0) if pa is not None else 0
        fn_p = int(pa["fn"] or 0) if pa is not None else 0
        nb_tx_p = int(pa["nb_transactions"] or 0) if pa is not None else 0
        nb_fr_p = int(pa["nb_frauds"] or 0) if pa is not None else 0
        prec_p = float(tp_p / (tp_p + fp_p)) if (tp_p + fp_p) > 0 else 0.0
        rec_p = float(tp_p / (tp_p + fn_p)) if (tp_p + fn_p) > 0 else 0.0
        f1_p = float(2 * prec_p * rec_p / (prec_p + rec_p)) if (prec_p + rec_p) > 0 else 0.0
        pr_auc_p = compute_pr_auc(yt_p, ys_p) if nb_fr_p > 0 else 0.0
        roc_auc_p = compute_roc_auc(yt_p, ys_p) if nb_fr_p > 0 else 0.0
        cost_p = (float(pa["missed_amount"] or 0.0) if pa is not None else 0.0) + float(fp_cost) * float(fp_p)

        period_summary_rows.append({
            "période": p_label,
            "qualification": p_note,
            "nb_transactions": nb_tx_p,
            "nb_frauds": nb_fr_p,
            "pr_auc": round(float(pr_auc_p), 4),
            "precision": round(prec_p, 4),
            "recall": round(rec_p, 4),
            "f1": round(f1_p, 4),
            "cout_um": round(float(cost_p), 2),
        })
        mlflow_metrics.update({
            f"batch_{prefix}_pr_auc": float(pr_auc_p),
            f"batch_{prefix}_roc_auc": float(roc_auc_p),
            f"batch_{prefix}_precision": float(prec_p),
            f"batch_{prefix}_recall": float(rec_p),
            f"batch_{prefix}_cost_um": float(cost_p),
        })

    set_portable_mlflow_experiment(tracking_uri, experiment_name)
    with mlflow.start_run(run_name="batch_evaluation") as run:
        mlflow.set_tag("evaluation_type", "batch_daily_by_period")
        mlflow.set_tag("labels_nature", "simulated_isFraud_plus_analyst_verdicts")
        mlflow.set_tag("analyst_verdicts_applied", str(len(analyst_verdicts)))
        mlflow.set_tag("train_period_warning", "biaisée (données d'entraînement)")
        mlflow.log_metrics(mlflow_metrics)
        eval_run_id = run.info.run_id

    print("\n--- ÉVALUATION BATCH PAR PÉRIODE (labels simulés : isFraud + verdicts analystes) ---")
    print(pd.DataFrame(period_summary_rows).to_string(index=False))
    print()

    return {
        "rows_processed": int(len(perf_pdf)),
        "periods": period_summary_rows,
        "mlflow_run_id": eval_run_id,
    }


def _booster_fingerprint(model: Any) -> str:
    """Calcule l'empreinte SHA-256 (16 car.) des paramètres du modèle XGBoost."""
    import hashlib
    if hasattr(model, "get_booster"):
        raw = bytes(model.get_booster().save_raw(raw_format="json"))
        return hashlib.sha256(raw).hexdigest()[:16]
    return hashlib.sha256(repr(model).encode("utf-8")).hexdigest()[:16]


def step_retrain(
    spark,
    gold_path: str,
    tracking_uri: str,
    experiment_name: str,
    model_name: str,
    champion_alias: str = "production",
    promote: bool = False,
    fp_cost: float = 10.0,
    seed: int = 42,
    min_val_frauds: int = 30,
) -> Dict[str, Any]:
    """Étape 4 : Champion (step <= 400) vs Challenger (step <= 450, val 451..550), test > 550."""
    import mlflow
    import mlflow.xgboost
    from xgboost import XGBClassifier

    champion = load_registered_model_bundle(tracking_uri, model_name, champion_alias)
    active_features = list(champion["active_features"])
    feature_config = champion.get("feature_config") or (
        "complet" if len(active_features) == len(FEATURE_COLUMNS) else "A1"
    )

    cols = list(dict.fromkeys(["transaction_id", "step", "amount", LABEL_COLUMN] + active_features))
    pdf = spark.read.format("delta").load(gold_path).select(*cols).orderBy("transaction_id").toPandas()

    # Le challenger voit step <= 450 (incluant 401..450 inédit pour le champion) ;
    # la validation 451..550 est réservée pour calibrer ses seuils sans fuite.
    champ_train_count = int((pdf["step"] <= 400).sum())
    train_chal = pdf[pdf["step"] <= 450]
    val_sub = pdf[(pdf["step"] >= 451) & (pdf["step"] <= 550)]
    test_pdf = pdf[pdf["step"] > 550]

    n_tr, f_tr = int(len(train_chal)), int(train_chal[LABEL_COLUMN].sum())
    n_val, f_val = int(len(val_sub)), int(val_sub[LABEL_COLUMN].sum())
    n_te, f_te = int(len(test_pdf)), int(test_pdf[LABEL_COLUMN].sum())
    print("\n--- RÉPARTITION DES TRANCHES POUR LE CHALLENGER ---")
    print(f"• Entraînement challenger (step <= 450) : {n_tr:>8,} lignes | {f_tr:>4} fraudes (dont {int(((pdf['step'] > 400) & (pdf['step'] <= 450) & (pdf[LABEL_COLUMN] == 1)).sum())} entre 401 et 450)")
    print(f"• Validation réservée   (451..550)     : {n_val:>8,} lignes | {f_val:>4} fraudes")
    print(f"• Fenêtre de test       (step > 550)   : {n_te:>8,} lignes | {f_te:>4} fraudes")

    if f_val < min_val_frauds:
        raise ValueError(
            f"Validation réservée (451..550) insuffisante : {f_val} fraude(s) < minimum requis ({min_val_frauds})."
        )

    X_tr = train_chal[active_features].astype(float).to_numpy()
    y_tr = train_chal[LABEL_COLUMN].astype(int).to_numpy()
    X_val = val_sub[active_features].astype(float).to_numpy()
    y_val = val_sub[LABEL_COLUMN].astype(int).to_numpy()
    X_test = test_pdf[active_features].astype(float).to_numpy()
    y_test = test_pdf[LABEL_COLUMN].astype(int).to_numpy()
    amounts_test = test_pdf["amount"].astype(float).to_numpy()

    neg_cnt = int(np.sum(y_tr == 0))
    pos_cnt = int(np.sum(y_tr == 1))
    scale_pos = float(neg_cnt / pos_cnt) if pos_cnt > 0 else 1.0

    challenger_clf = XGBClassifier(
        n_estimators=100,
        max_depth=5,
        learning_rate=0.1,
        scale_pos_weight=scale_pos,
        random_state=seed,
        seed=seed,
        eval_metric="logloss",
    )
    challenger_clf.fit(X_tr, y_tr)

    champ_scores = score_features_matrix(champion["model"], champion["algo"], X_test)
    chal_scores = challenger_clf.predict_proba(X_test)[:, 1]
    chal_val_scores = challenger_clf.predict_proba(X_val)[:, 1]

    champ_thresh = float(champion["low_threshold"])
    champ_m = metrics_at_threshold(y_test, champ_scores, champ_thresh)
    champ_pr = compute_pr_auc(y_test, champ_scores)
    champ_ci = bootstrap_ci(y_test, champ_scores, champ_thresh, n_boot=500, ci=0.95, seed=seed)
    champ_cost = business_cost(y_test, (champ_scores >= champ_thresh).astype(int), amounts_test, fp_cost=fp_cost)

    chal_thresh_info = compute_three_level_thresholds(y_val, chal_val_scores, low_min_precision=0.90, high_min_precision=0.99)
    chal_low = float(chal_thresh_info["threshold_low_verify"])
    chal_high = float(chal_thresh_info["threshold_high_block"])
    chal_m = metrics_at_threshold(y_test, chal_scores, chal_low)
    chal_pr = compute_pr_auc(y_test, chal_scores)
    chal_ci = bootstrap_ci(y_test, chal_scores, chal_low, n_boot=500, ci=0.95, seed=seed)
    chal_cost = business_cost(y_test, (chal_scores >= chal_low).astype(int), amounts_test, fp_cost=fp_cost)

    non_inferior = (chal_pr > champ_pr + 0.005) and (chal_m["recall"] >= champ_m["recall"] - 1e-4)
    if promote and non_inferior:
        decision = "promouvoir le challenger"
        reason = f"Option --promote activée et gain PR-AUC > 0.005 (PR-AUC {chal_pr:.4f} vs {champ_pr:.4f}, rappel {chal_m['recall']:.4f} >= {champ_m['recall']:.4f})."
    elif not non_inferior and promote:
        decision = "garder le champion"
        reason = f"Gain PR-AUC insuffisant ou rappel inférieur (PR-AUC {chal_pr:.4f} vs {champ_pr:.4f}, rappel {chal_m['recall']:.4f} vs {champ_m['recall']:.4f})."
    else:
        decision = "garder le champion"
        reason = f"Option --promote absente : challenger archivé uniquement (PR-AUC {chal_pr:.4f} vs {champ_pr:.4f})."

    set_portable_mlflow_experiment(tracking_uri, experiment_name)
    client = mlflow.tracking.MlflowClient()

    champ_fp = _booster_fingerprint(champion["model"])
    chal_fp = _booster_fingerprint(challenger_clf)
    if champ_fp == chal_fp:
        raise RuntimeError(
            f"ARRÊT : Le modèle challenger a la même empreinte que le champion ({champ_fp}). "
            f"Vérifiez les données d'entraînement (champion={champ_train_count}, challenger={n_tr})."
        )

    existing_chal_ver = None
    for mv_any in client.search_model_versions(f"name='{model_name}'"):
        if mv_any.tags.get("model_fingerprint") == chal_fp:
            existing_chal_ver = mv_any
            break

    with mlflow.start_run(run_name=f"retrain_challenger_{feature_config.lower()}"):
        mlflow.log_params({
            "model_name": "xgboost",
            "feature_config": feature_config,
            "active_features": json.dumps(active_features),
            "train_step_max": 450,
            "val_steps": "451..550",
            "train_rows": n_tr,
            "val_rows": n_val,
            "champion_version": champion["version"],
            "model_fingerprint": chal_fp,
            "seed": seed,
        })
        mlflow.set_tag("library", "xgboost")
        mlflow.set_tag("role", "challenger")
        mlflow.set_tag("model_fingerprint", chal_fp)
        mlflow.set_tag("threshold_low_verify", f"{chal_low:.8f}")
        mlflow.set_tag("threshold_high_block", f"{chal_high:.8f}")
        mlflow.set_tag("retrain_decision", decision)
        mlflow.set_tag("retrain_decision_reason", reason)
        mlflow.log_metrics({
            "champion_test_pr_auc": float(champ_pr),
            "champion_test_recall": float(champ_m["recall"]),
            "champion_test_cost_um": float(champ_cost),
            "test_pr_auc": float(chal_pr),
            "test_recall": float(chal_m["recall"]),
            "test_precision": float(chal_m["precision"]),
            "test_business_cost": float(chal_cost),
            "selected_threshold": float(chal_low),
        })
        if existing_chal_ver is not None:
            mv = existing_chal_ver
            chal_reg_action = f"réutilisation version v{mv.version} (empreinte identique {chal_fp})"
        else:
            model_info = mlflow.xgboost.log_model(challenger_clf, artifact_path="model")
            mv = mlflow.register_model(model_uri=model_info.model_uri, name=model_name)
            client.set_model_version_tag(model_name, mv.version, "lifecycle_status", "archivée")
            client.set_model_version_tag(model_name, mv.version, "model_fingerprint", chal_fp)
            client.set_model_version_tag(model_name, mv.version, "retrain_decision_reason", reason)
            chal_reg_action = f"nouvelle version archivée v{mv.version} (empreinte {chal_fp}, aucun alias secondaire)"
        if decision == "promouvoir le challenger":
            client.set_registered_model_alias(model_name, "production", mv.version)
            client.set_model_version_tag(model_name, mv.version, "lifecycle_status", "actif")

    comp_table = pd.DataFrame([
        {
            "rôle": f"Champion ({champion_alias} v{champion['version']})",
            "train_steps": f"<= 400 ({champ_train_count:,})",
            "val_steps": "401..550",
            "empreinte": champ_fp,
            "seuil_bas": round(champ_thresh, 6),
            "pr_auc_test": round(champ_pr, 4),
            "pr_auc_ic95": f"[{champ_ci['pr_auc'][0]:.4f}, {champ_ci['pr_auc'][1]:.4f}]",
            "rappel_test": round(champ_m["recall"], 4),
            "rappel_ic95": f"[{champ_ci['recall'][0]:.4f}, {champ_ci['recall'][1]:.4f}]",
            "precision_test": round(champ_m["precision"], 4),
            "cout_test_um": round(champ_cost, 2),
        },
        {
            "rôle": f"Challenger (v{mv.version})",
            "train_steps": f"<= 450 ({n_tr:,})",
            "val_steps": "451..550 (réservée)",
            "empreinte": chal_fp,
            "seuil_bas": round(chal_low, 6),
            "pr_auc_test": round(chal_pr, 4),
            "pr_auc_ic95": f"[{chal_ci['pr_auc'][0]:.4f}, {chal_ci['pr_auc'][1]:.4f}]",
            "rappel_test": round(chal_m["recall"], 4),
            "rappel_ic95": f"[{chal_ci['recall'][0]:.4f}, {chal_ci['recall'][1]:.4f}]",
            "precision_test": round(chal_m["precision"], 4),
            "cout_test_um": round(chal_cost, 2),
        },
    ])
    print("\n--- RETRAIN CHAMPION VS CHALLENGER (fenêtre inédite step > 550) ---")
    print(f"• Vérification de différence : Champion v{champion['version']} ({champ_train_count:,} lignes, empreinte={champ_fp}) != Challenger v{mv.version} ({n_tr:,} lignes, empreinte={chal_fp})")
    print(f"• Registre MLflow : {chal_reg_action}")
    print(f"• Choix du seuil challenger (sur validation réservée 451..550, {n_val:,} lignes, {f_val} fraudes) :")
    print(f"  - Seuil bas  (vérifier) : {chal_low:.6f} -> {chal_thresh_info['low_rule']}")
    print(f"  - Seuil haut (bloquer)  : {chal_high:.6f} -> {chal_thresh_info['high_rule']}")
    print(comp_table.to_string(index=False))
    print(f"• Décision : {decision} ({reason})")
    print(f"• Limite connue : étiquettes simulées (PaySim isFraud) et comparaison sur {f_te} fraudes de test (step > 550).\n")

    return {
        "rows_processed": int(len(test_pdf)),
        "champion_version": str(champion["version"]),
        "challenger_version": str(mv.version),
        "champion_fingerprint": champ_fp,
        "challenger_fingerprint": chal_fp,
        "challenger_registry_action": chal_reg_action,
        "champion_pr_auc": round(champ_pr, 6),
        "challenger_pr_auc": round(chal_pr, 6),
        "champion_recall": round(champ_m["recall"], 6),
        "challenger_recall": round(chal_m["recall"], 6),
        "decision": decision,
        "reason": reason,
    }


def step_mart(
    spark,
    gold_path: str,
    batch_scores_path: str,
    mart_base_dir: str,
) -> Dict[str, Any]:
    """Étape 5 : Schéma en étoile + conservation des tables v1 + cube Spark SQL GROUP BY CUBE."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    # 1. Conserve et rafraîchit les agrégats analytiques v1
    silver_path = os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions")
    run_mart_job(silver_path=silver_path, gold_path=gold_path, mart_base_path=mart_base_dir)
    h_path, o_path, c_path = get_mart_paths(mart_base_dir)
    v1_counts = {
        "hourly_kpis": spark.read.format("delta").load(h_path).count(),
        "operation_type_kpis": spark.read.format("delta").load(o_path).count(),
        "customer_risk_summary": spark.read.format("delta").load(c_path).count(),
    }

    gold_df = spark.read.format("delta").load(gold_path)
    if "type" not in gold_df.columns or "customer_pseudo_id" not in gold_df.columns or "isFlaggedFraud" not in gold_df.columns:
        silver_meta = spark.read.format("delta").load(silver_path).select(
            "transaction_id", "type", "customer_pseudo_id", "isFlaggedFraud"
        )
        gold_df = gold_df.join(silver_meta, on="transaction_id", how="inner")

    if os.path.exists(batch_scores_path) and DeltaTable.isDeltaTable(spark, batch_scores_path):
        bs_df = spark.read.format("delta").load(batch_scores_path).select("transaction_id", "score", "decision")
        base_df = gold_df.join(bs_df, on="transaction_id", how="left")
    else:
        base_df = gold_df.withColumn("score", F.lit(None).cast("double")).withColumn("decision", F.lit("non scoré"))

    base_df = base_df.withColumn(
        "decision", F.coalesce(F.col("decision"), F.lit("non scoré"))
    ).withColumn(
        "tranche_temporelle",
        F.when(F.col("step") <= 400, F.lit("Train"))
        .when(F.col("step") <= 550, F.lit("Validation"))
        .otherwise(F.lit("Test")),
    ).withColumn(
        "tranche_ordre",
        F.when(F.col("step") <= 400, F.lit(1))
        .when(F.col("step") <= 550, F.lit(2))
        .otherwise(F.lit(3)),
    )

    # Dimensions du schéma en étoile (strictement pseudonymisé)
    dim_time = (
        base_df.select("step", "hour_of_day", "tranche_ordre", "tranche_temporelle")
        .distinct()
        .withColumn("day_index", F.floor((F.col("step") - 1) / 24) + 1)
        .withColumn("time_key", F.col("step").cast("int"))
    )
    dim_type = (
        base_df.select("type")
        .distinct()
        .orderBy("type")
        .withColumn("type_key", F.abs(F.hash("type")).cast("bigint"))
    )
    dim_decision = (
        base_df.select("decision")
        .distinct()
        .orderBy("decision")
        .withColumn("decision_key", F.abs(F.hash("decision")).cast("bigint"))
    )
    dim_customer = (
        base_df.groupBy("customer_pseudo_id")
        .agg(
            F.count("*").alias("nb_transactions"),
            F.sum("amount").alias("total_amount"),
        )
        .withColumn("customer_key", F.col("customer_pseudo_id"))
    )

    fact_transactions = base_df.select(
        "transaction_id",
        F.col("step").cast("int").alias("time_key"),
        F.abs(F.hash("type")).cast("bigint").alias("type_key"),
        F.col("customer_pseudo_id").alias("customer_key"),
        F.abs(F.hash("decision")).cast("bigint").alias("decision_key"),
        "step",
        "type",
        "tranche_temporelle",
        "decision",
        "amount",
        "score",
        "isFraud",
        "isFlaggedFraud",
        "orig_emptied",
        "dest_balance_zero",
    )

    star_tables = {
        "dim_time": dim_time,
        "dim_type": dim_type,
        "dim_decision": dim_decision,
        "dim_customer": dim_customer,
        "fact_transactions": fact_transactions,
    }
    counts: Dict[str, int] = dict(v1_counts)
    for tbl_name, df in star_tables.items():
        path = os.path.join(mart_base_dir, tbl_name)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
        counts[tbl_name] = df.count()

    # Cube analytique Spark SQL GROUP BY CUBE(type, tranche_temporelle, decision)
    fact_transactions.createOrReplaceTempView("fact_tx_cube_src")
    cube_df = spark.sql("""
        SELECT
            COALESCE(type, 'TOUS') AS type,
            COALESCE(tranche_temporelle, 'TOUTES') AS tranche_temporelle,
            COALESCE(decision, 'TOUTES') AS decision,
            GROUPING(type) AS grp_type,
            GROUPING(tranche_temporelle) AS grp_tranche,
            GROUPING(decision) AS grp_decision,
            COUNT(*) AS nb_transactions,
            SUM(CAST(isFraud AS BIGINT)) AS nb_frauds,
            SUM(amount) AS total_amount,
            SUM(CASE WHEN isFraud = 1 THEN amount ELSE 0.0 END) AS fraud_amount
        FROM fact_tx_cube_src
        GROUP BY CUBE(type, tranche_temporelle, decision)
    """)
    cube_path = os.path.join(mart_base_dir, "cube_kpis")
    cube_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(cube_path)
    counts["cube_kpis"] = cube_df.count()

    logger.info("Mart étoile + cube Spark SQL construits : %s", counts)
    return {"rows_processed": int(counts["fact_transactions"]), "tables": counts}


def run_batch_pipeline(
    steps: Optional[Sequence[str]] = None,
    promote: bool = False,
    gold_path: str = "lakehouse/gold/features",
    scores_path: str = "lakehouse/gold/scores",
    batch_scores_path: str = "lakehouse/gold/batch_scores",
    reconciled_path: str = "lakehouse/gold/scores_reconciled",
    model_performance_path: str = "lakehouse/gold/model_performance",
    mart_base_dir: str = "lakehouse/gold/mart",
    tracking_uri: str = "sqlite:///mlflow.db",
    experiment_name: str = "fraudlens",
    model_name: str = "fraudlens-detector",
    model_alias: str = "production",
    dbname: Optional[str] = None,
) -> Dict[str, Any]:
    """Exécute les étapes demandées de la couche batch Lambda."""
    from src.streaming.spark_session import get_spark

    selected = list(steps) if steps else list(ALL_STEPS)
    invalid = [s for s in selected if s not in ALL_STEPS]
    if invalid:
        raise ValueError(f"Étape(s) batch inconnue(s) : {invalid}")

    spark = get_spark(app_name="FraudLens-Batch-Layer")
    results: Dict[str, Any] = {}

    handlers: Dict[str, Callable[[], Dict[str, Any]]] = {
        "score": lambda: step_score(spark, gold_path, batch_scores_path, tracking_uri, model_name, model_alias, dbname=dbname),
        "reconcile": lambda: step_reconcile(spark, scores_path, batch_scores_path, reconciled_path),
        "evaluate": lambda: step_evaluate(spark, batch_scores_path, model_performance_path, tracking_uri, experiment_name, dbname=dbname),
        "retrain": lambda: step_retrain(spark, gold_path, tracking_uri, experiment_name, model_name, model_alias, promote=promote),
        "mart": lambda: step_mart(spark, gold_path, batch_scores_path, mart_base_dir),
    }

    for step_name in selected:
        run_id = log_batch_run_start(step_name, dbname=dbname)
        try:
            res = handlers[step_name]()
            log_batch_run_end(
                run_id,
                status="success",
                rows_processed=int(res.get("rows_processed", 0)),
                details=res,
                dbname=dbname,
            )
            results[step_name] = res
        except Exception as exc:
            log_batch_run_end(run_id, status="failed", error_message=str(exc), dbname=dbname)
            raise

    return results


def parse_args():
    parser = argparse.ArgumentParser(description="Orchestrateur couche batch Lambda (FraudLens)")
    parser.add_argument("--steps", type=str, default=",".join(ALL_STEPS), help="Étapes : score,reconcile,evaluate,retrain,mart")
    parser.add_argument("--promote", action="store_true", help="Autorise la promotion du challenger si non inférieur")
    parser.add_argument("--gold-path", type=str, default=os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features"))
    parser.add_argument("--scores-path", type=str, default=os.getenv("SCORES_DELTA_PATH", "lakehouse/gold/scores"))
    parser.add_argument("--batch-scores-path", type=str, default="lakehouse/gold/batch_scores")
    parser.add_argument("--reconciled-path", type=str, default="lakehouse/gold/scores_reconciled")
    parser.add_argument("--model-performance-path", type=str, default="lakehouse/gold/model_performance")
    parser.add_argument("--mart-dir", type=str, default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    parser.add_argument("--tracking-uri", type=str, default=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    parser.add_argument("--experiment", type=str, default=os.getenv("MLFLOW_EXPERIMENT_NAME", "fraudlens"))
    parser.add_argument("--model-name", type=str, default="fraudlens-detector")
    parser.add_argument("--model-alias", type=str, default="production")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    steps_list = [s.strip() for s in args.steps.split(",") if s.strip()]
    run_batch_pipeline(
        steps=steps_list,
        promote=args.promote,
        gold_path=args.gold_path,
        scores_path=args.scores_path,
        batch_scores_path=args.batch_scores_path,
        reconciled_path=args.reconciled_path,
        model_performance_path=args.model_performance_path,
        mart_base_dir=args.mart_dir,
        tracking_uri=args.tracking_uri,
        experiment_name=args.experiment,
        model_name=args.model_name,
        model_alias=args.model_alias,
    )
