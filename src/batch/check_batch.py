"""Contrôle d'intégrité de la couche batch Lambda (`src/batch/check_batch.py`).

Affiche explicitement [OK] / [ÉCHEC] pour chaque contrôle et termine avec un code
de sortie non nul dès qu'au moins un contrôle échoue.
"""

import argparse
import os
import sys
from typing import Optional

from dotenv import load_dotenv

from src.common.db import get_connection

load_dotenv()


def check_batch(
    gold_path: str = "lakehouse/gold/features",
    batch_scores_path: str = "lakehouse/gold/batch_scores",
    reconciled_path: str = "lakehouse/gold/scores_reconciled",
    model_performance_path: str = "lakehouse/gold/model_performance",
    mart_dir: str = "lakehouse/gold/mart",
    dbname: Optional[str] = None,
) -> int:
    """Exécute les contrôles sur toutes les tables batch et retourne le nombre d'échecs."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from src.streaming.spark_session import get_spark

    failures = 0
    spark = get_spark(app_name="FraudLens-Check-Batch")

    print("\n" + "=" * 90)
    print("CONTROLE DE LA COUCHE BATCH LAMBDA (FRAUDLENS)")
    print("=" * 90)

    def _fail(msg: str) -> None:
        nonlocal failures
        failures += 1
        print(f"[ÉCHEC] {msg}")

    def _ok(msg: str) -> None:
        print(f"[OK] {msg}")

    if not DeltaTable.isDeltaTable(spark, gold_path):
        _fail(f"Table source gold/features introuvable : {gold_path}")
        return failures

    gold_count = spark.read.format("delta").load(gold_path).count()

    # 1. gold/batch_scores
    if not os.path.exists(batch_scores_path) or not DeltaTable.isDeltaTable(spark, batch_scores_path):
        _fail(f"Table Delta introuvable : {batch_scores_path}")
    else:
        bs_df = spark.read.format("delta").load(batch_scores_path)
        bs_cnt = bs_df.count()
        bs_dist = bs_df.select("transaction_id").distinct().count()
        if bs_cnt == gold_count:
            _ok(f"gold/batch_scores : {bs_cnt:,} lignes (== gold/features).")
        else:
            _fail(f"gold/batch_scores : {bs_cnt:,} lignes != gold/features ({gold_count:,}).")
        if bs_dist == bs_cnt:
            _ok(f"gold/batch_scores : aucun doublon sur transaction_id ({bs_dist:,}).")
        else:
            _fail(f"gold/batch_scores : {bs_cnt - bs_dist} doublon(s) détecté(s).")
        if "nameOrig" in bs_df.columns or "nameDest" in bs_df.columns:
            _fail("RGPD gold/batch_scores : colonnes en clair détectées.")
        else:
            _ok("RGPD gold/batch_scores : aucun identifiant en clair.")

    # 2. gold/scores_reconciled
    if not os.path.exists(reconciled_path) or not DeltaTable.isDeltaTable(spark, reconciled_path):
        _fail(f"Table Delta introuvable : {reconciled_path}")
    else:
        rec_df = spark.read.format("delta").load(reconciled_path)
        rec_cnt = rec_df.count()
        discordant_cnt = rec_df.filter(F.col("reconcile_status") == "discordant").count()
        concordant_cnt = rec_df.filter(F.col("reconcile_status") == "concordant").count()
        if rec_cnt >= gold_count:
            _ok(f"gold/scores_reconciled : {rec_cnt:,} lignes (concordant={concordant_cnt:,}, discordant={discordant_cnt:,}).")
        else:
            _fail(f"gold/scores_reconciled : {rec_cnt:,} lignes < {gold_count:,}.")
        if discordant_cnt == 0:
            _ok("Réconciliation Lambda : zéro ligne discordante.")
        else:
            _fail(f"Réconciliation Lambda : {discordant_cnt} ligne(s) discordante(s).")

    # 3. gold/model_performance
    if not os.path.exists(model_performance_path) or not DeltaTable.isDeltaTable(spark, model_performance_path):
        _fail(f"Table Delta introuvable : {model_performance_path}")
    else:
        perf_cnt = spark.read.format("delta").load(model_performance_path).count()
        if perf_cnt > 0:
            _ok(f"gold/model_performance : {perf_cnt} jour(s) évalué(s).")
        else:
            _fail("gold/model_performance est vide.")

    # 4. Data Mart (v1 + schéma en étoile + cube_kpis)
    expected_mart_tables = [
        "hourly_kpis",
        "operation_type_kpis",
        "customer_risk_summary",
        "dim_time",
        "dim_type",
        "dim_decision",
        "dim_customer",
        "fact_transactions",
        "cube_kpis",
    ]
    for tbl in expected_mart_tables:
        p = os.path.join(mart_dir, tbl)
        if not os.path.exists(p) or not DeltaTable.isDeltaTable(spark, p):
            _fail(f"Table Mart manquante : {p}")
            continue
        df_t = spark.read.format("delta").load(p)
        cnt_t = df_t.count()
        if cnt_t == 0:
            _fail(f"Table Mart vide : {tbl}")
        elif tbl == "fact_transactions" and cnt_t != gold_count:
            _fail(f"fact_transactions : {cnt_t:,} lignes != {gold_count:,}.")
        else:
            _ok(f"Mart {tbl} : {cnt_t:,} lignes.")

    # 5. PostgreSQL batch_runs
    try:
        with get_connection(dbname=dbname, role="batch") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT step_name, COUNT(*) AS cnt FROM batch_runs WHERE status = 'success' GROUP BY step_name"
                )
                rows = cur.fetchall()
        done_steps = {
            (r["step_name"] if isinstance(r, dict) else r[0]): int(r["cnt"] if isinstance(r, dict) else r[1])
            for r in rows
        }
        missing_steps = [s for s in ("score", "reconcile", "evaluate", "retrain", "mart") if done_steps.get(s, 0) < 1]
        if not missing_steps:
            _ok(f"PostgreSQL batch_runs : toutes les étapes enregistrées en succès ({done_steps}).")
        else:
            _fail(f"PostgreSQL batch_runs : étape(s) manquante(s) en succès : {missing_steps}")
    except Exception as exc:
        _fail(f"Impossible d'interroger PostgreSQL batch_runs : {exc}")

    print("=" * 90)
    if failures == 0:
        print("[OK] Tous les contrôles de la couche batch Lambda ont réussi.")
    else:
        print(f"[ÉCHEC] {failures} contrôle(s) de la couche batch ont échoué.")
    print("=" * 90 + "\n")
    return failures


def parse_args():
    parser = argparse.ArgumentParser(description="Contrôle d'intégrité de la couche batch Lambda")
    parser.add_argument("--gold-path", type=str, default=os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features"))
    parser.add_argument("--batch-scores-path", type=str, default="lakehouse/gold/batch_scores")
    parser.add_argument("--reconciled-path", type=str, default="lakehouse/gold/scores_reconciled")
    parser.add_argument("--model-performance-path", type=str, default="lakehouse/gold/model_performance")
    parser.add_argument("--mart-dir", type=str, default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    n_fail = check_batch(
        gold_path=args.gold_path,
        batch_scores_path=args.batch_scores_path,
        reconciled_path=args.reconciled_path,
        model_performance_path=args.model_performance_path,
        mart_dir=args.mart_dir,
    )
    if n_fail > 0:
        sys.exit(1)
