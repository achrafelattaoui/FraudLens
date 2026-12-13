"""Contrôle d'intégrité du Data Mart applicatif (`src/mart/check_app_mart.py`).

Affiche [OK] / [ÉCHEC] et termine avec un code de sortie non nul en cas d'échec.
"""

import argparse
import math
import os
import sys
from typing import Optional

from dotenv import load_dotenv

from src.common.db import get_connection
from src.mart.sync_app_mart import FORBIDDEN_PII_COLUMNS

load_dotenv()

APP_MART_TABLE_MAPPING = (
    ("dim_analyst", "analysts"),
    ("fact_alerts", "alerts"),
    ("fact_alert_events", "alert_events"),
    ("fact_escalations", "escalations"),
    ("fact_escalation_events", "escalation_events"),
    ("fact_notifications", "notifications"),
    ("fact_access_log", "access_log"),
)


def check_app_mart(
    *,
    mart_dir: str = "lakehouse/gold/mart",
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    spark=None,
) -> int:
    """Vérifie la cohérence PostgreSQL vs Delta Lake et la gouvernance RGPD."""
    from delta.tables import DeltaTable
    from src.streaming.spark_session import get_spark

    spark = spark or get_spark(app_name="FraudLens-Check-App-Mart")
    failures = 0

    def _ok(msg: str) -> None:
        print(f"[OK] {msg}")

    def _fail(msg: str) -> None:
        nonlocal failures
        failures += 1
        print(f"[ÉCHEC] {msg}")

    print("\n" + "=" * 90)
    print("CONTROLE DU DATA MART APPLICATIF (POSTGRESQL vs DELTA LAKE)")
    print("=" * 90)

    with get_connection(dbname=dbname, search_path=search_path, role="batch") as conn:
        with conn.cursor() as cur:
            for delta_tbl, pg_tbl in APP_MART_TABLE_MAPPING:
                cur.execute(f"SELECT COUNT(*) AS cnt FROM {pg_tbl};")
                pg_cnt = int(cur.fetchone()["cnt"])
                delta_path = os.path.join(mart_dir, delta_tbl)
                if not os.path.exists(delta_path) or not DeltaTable.isDeltaTable(spark, delta_path):
                    _fail(f"Table Delta manquante : {delta_path}")
                    continue
                df = spark.read.format("delta").load(delta_path)
                delta_cnt = df.count()
                if delta_cnt == pg_cnt:
                    _ok(f"{delta_tbl} == PostgreSQL {pg_tbl} ({delta_cnt:,} lignes).")
                else:
                    _fail(f"{delta_tbl} ({delta_cnt:,}) != PostgreSQL {pg_tbl} ({pg_cnt:,}).")

                bad_cols = FORBIDDEN_PII_COLUMNS.intersection(df.columns)
                if bad_cols:
                    _fail(f"RGPD {delta_tbl} : colonne(s) interdite(s) présente(s) : {sorted(bad_cols)}")
                else:
                    _ok(f"RGPD {delta_tbl} : aucune colonne login/password/PII.")

    for agg_tbl in ("agg_analyst_activity", "agg_escalations_daily"):
        p = os.path.join(mart_dir, agg_tbl)
        if os.path.exists(p) and DeltaTable.isDeltaTable(spark, p):
            cnt = spark.read.format("delta").load(p).count()
            _ok(f"Table d'agrégat {agg_tbl} présente ({cnt:,} ligne(s)).")
        else:
            _fail(f"Table d'agrégat manquante : {p}")

    # Intégrité référentielle : chaque analyst_id des tables de faits et agrégats existe dans dim_analyst
    dim_path = os.path.join(mart_dir, "dim_analyst")
    if os.path.exists(dim_path) and DeltaTable.isDeltaTable(spark, dim_path):
        dim_ids = {int(r["analyst_id"]) for r in spark.read.format("delta").load(dim_path).select("analyst_id").collect()}
        ref_checks = [
            ("fact_alerts", "analyst_id"),
            ("fact_alert_events", "analyst_id"),
            ("agg_analyst_activity", "analyst_id"),
            ("fact_access_log", "analyst_id"),
            ("fact_notifications", "recipient_analyst_id"),
            ("fact_escalations", "reported_by"),
            ("fact_escalations", "handled_by"),
            ("fact_escalation_events", "actor_analyst_id"),
        ]
        for tbl_name, col_name in ref_checks:
            tp = os.path.join(mart_dir, tbl_name)
            if not (os.path.exists(tp) and DeltaTable.isDeltaTable(spark, tp)):
                continue
            vals = {
                int(r[col_name])
                for r in spark.read.format("delta").load(tp).select(col_name).distinct().collect()
                if r[col_name] is not None and not (isinstance(r[col_name], float) and math.isnan(r[col_name]))
            }
            orphans = vals - dim_ids
            if orphans:
                _fail(f"Intégrité référentielle {tbl_name}.{col_name} : ID(s) orphelin(s) {sorted(orphans)} absents de dim_analyst.")
            else:
                _ok(f"Intégrité référentielle {tbl_name}.{col_name} -> dim_analyst ({len(vals)} ID(s) vérifiés).")

    print("=" * 90)
    if failures == 0:
        print("[OK] Tous les contrôles du Data Mart applicatif ont réussi.")
    else:
        print(f"[ÉCHEC] {failures} contrôle(s) du Data Mart applicatif ont échoué.")
    print("=" * 90 + "\n")
    return failures


def parse_args():
    parser = argparse.ArgumentParser(description="Contrôle d'intégrité du Data Mart applicatif")
    parser.add_argument("--mart-dir", type=str, default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    n_fail = check_app_mart(mart_dir=args.mart_dir)
    if n_fail > 0:
        sys.exit(1)
