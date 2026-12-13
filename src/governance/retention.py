"""Gestion de la rétention RGPD et purge Delta / rapports (`python -m src.governance.retention`).

Mode DRY-RUN par défaut : recense les lignes et fichiers expirés selon les durées
configurées dans `.env` (`RETENTION_*_DAYS`). L'option explicite `--apply` supprime
les données au-delà de leur durée de conservation, exécute `VACUUM` sur Delta Lake
et journalise l'exécution dans `governance_events` sans aucune donnée personnelle.
"""

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from pyspark.sql import functions as F

from src.common.db import get_connection
from src.streaming.spark_session import get_spark

load_dotenv()


def _require_positive_int_env(name: str, override: Optional[int] = None) -> int:
    if override is not None:
        val = int(override)
        if val <= 0:
            raise ValueError(f"La durée de rétention '{name}' doit être strictement positive.")
        return val
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        raise ValueError(f"Variable d'environnement obligatoire manquante pour la rétention : {name}")
    val = int(raw.strip())
    if val <= 0:
        raise ValueError(f"La variable '{name}' doit être strictement positive (reçu: {val}).")
    return val


def _require_non_negative_float_env(name: str, override: Optional[float] = None) -> float:
    if override is not None:
        val = float(override)
        if val < 0:
            raise ValueError(f"'{name}' doit être >= 0.")
        return val
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        raise ValueError(f"Variable d'environnement obligatoire manquante : {name}")
    val = float(raw.strip())
    if val < 0:
        raise ValueError(f"'{name}' doit être >= 0 (reçu: {val}).")
    return val


def load_retention_policy(
    *,
    bronze_days: Optional[int] = None,
    cdc_days: Optional[int] = None,
    quarantine_days: Optional[int] = None,
    reports_days: Optional[int] = None,
    vacuum_hours: Optional[float] = None,
) -> Dict[str, Any]:
    """Lit la politique de rétention configurée dans `.env`."""
    return {
        "bronze_days": _require_positive_int_env("RETENTION_BRONZE_DAYS", bronze_days),
        "cdc_bronze_days": _require_positive_int_env("RETENTION_CDC_BRONZE_DAYS", cdc_days),
        "quarantine_days": _require_positive_int_env("RETENTION_QUARANTINE_DAYS", quarantine_days),
        "reports_days": _require_positive_int_env("RETENTION_REPORTS_DAYS", reports_days),
        "vacuum_hours": _require_non_negative_float_env("RETENTION_VACUUM_HOURS", vacuum_hours),
    }


def _process_delta_retention(
    spark,
    *,
    path: str,
    ts_expr,
    cutoff_dt: datetime,
    apply: bool,
    vacuum_hours: float,
) -> Dict[str, Any]:
    from delta.tables import DeltaTable

    if not os.path.exists(path) or not DeltaTable.isDeltaTable(spark, path):
        return {"exists": False, "expired_rows": 0, "deleted_rows": 0, "vacuum_executed": False}

    df = spark.read.format("delta").load(path)
    cutoff_lit = F.lit(cutoff_dt.isoformat()).cast("timestamp")
    cond = ts_expr < cutoff_lit
    expired_count = int(df.filter(cond).count())

    deleted_rows = 0
    vacuum_executed = False
    if apply and expired_count > 0:
        dt = DeltaTable.forPath(spark, path)
        dt.delete(cond)
        if vacuum_hours < 168.0:
            spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "false")
        spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
        spark.conf.set("spark.databricks.delta.snapshotPartitions", "4")
        dt.vacuum(float(vacuum_hours))
        deleted_rows = expired_count
        vacuum_executed = True

    return {
        "exists": True,
        "expired_rows": expired_count,
        "deleted_rows": deleted_rows,
        "vacuum_executed": vacuum_executed,
    }


def _process_files_retention(
    directories: List[str],
    *,
    cutoff_dt: datetime,
    apply: bool,
) -> Dict[str, Any]:
    cutoff_ts = cutoff_dt.timestamp()
    expired_files: List[str] = []
    for d in directories:
        p = Path(d)
        if not p.exists():
            continue
        for item in p.iterdir():
            if item.is_file() and item.stat().st_mtime < cutoff_ts:
                expired_files.append(str(item))

    deleted_files = 0
    if apply:
        for fpath in expired_files:
            try:
                os.remove(fpath)
                deleted_files += 1
            except FileNotFoundError:
                pass
    return {"expired_files": len(expired_files), "deleted_files": deleted_files}


def run_retention(
    *,
    apply: bool = False,
    lakehouse_dir: str = "lakehouse",
    bronze_days: Optional[int] = None,
    cdc_days: Optional[int] = None,
    quarantine_days: Optional[int] = None,
    reports_days: Optional[int] = None,
    vacuum_hours: Optional[float] = None,
    now_utc: Optional[datetime] = None,
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    actor: str = "retention.py",
    spark=None,
) -> Dict[str, Any]:
    """Exécute la vérification ou la purge RGPD et journalise dans `governance_events`."""
    policy = load_retention_policy(
        bronze_days=bronze_days,
        cdc_days=cdc_days,
        quarantine_days=quarantine_days,
        reports_days=reports_days,
        vacuum_hours=vacuum_hours,
    )
    ref_now = now_utc or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)

    own_spark = spark is None
    sp = spark or get_spark(app_name="FraudLens-RGPD-Retention")

    try:
        bronze_res = _process_delta_retention(
            sp,
            path=os.path.join(lakehouse_dir, "bronze", "transactions"),
            ts_expr=F.coalesce(F.col("ingestion_timestamp"), F.col("kafka_timestamp")),
            cutoff_dt=ref_now - timedelta(days=policy["bronze_days"]),
            apply=apply,
            vacuum_hours=policy["vacuum_hours"],
        )
        cdc_res = _process_delta_retention(
            sp,
            path=os.path.join(lakehouse_dir, "bronze", "cdc", "events"),
            ts_expr=F.coalesce(F.col("ingestion_timestamp"), F.col("kafka_timestamp")),
            cutoff_dt=ref_now - timedelta(days=policy["cdc_bronze_days"]),
            apply=apply,
            vacuum_hours=policy["vacuum_hours"],
        )
        quarantine_res = _process_delta_retention(
            sp,
            path=os.path.join(lakehouse_dir, "silver", "quarantine"),
            ts_expr=F.to_timestamp(F.col("quarantined_at")),
            cutoff_dt=ref_now - timedelta(days=policy["quarantine_days"]),
            apply=apply,
            vacuum_hours=policy["vacuum_hours"],
        )
        reports_res = _process_files_retention(
            [
                os.path.join(lakehouse_dir, "quality_reports"),
                os.path.join(lakehouse_dir, "gold", "drift_reports"),
            ],
            cutoff_dt=ref_now - timedelta(days=policy["reports_days"]),
            apply=apply,
        )
    finally:
        if own_spark:
            sp.stop()

    affected = {
        "bronze_transactions": bronze_res,
        "bronze_cdc_events": cdc_res,
        "silver_quarantine": quarantine_res,
        "reports": reports_res,
        "policy": policy,
    }
    mode_label = "apply" if apply else "dry_run"
    ev_type = "retention_apply" if apply else "retention_dry_run"
    details = (
        f"Rétention RGPD ({mode_label}) : Bronze expirées={bronze_res['expired_rows']}, "
        f"CDC expirés={cdc_res['expired_rows']}, Quarantaine={quarantine_res['expired_rows']}, "
        f"Rapports={reports_res['expired_files']}."
    )

    with get_connection(dbname=dbname, search_path=search_path, role="batch") as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO governance_events (event_type, actor, mode, target_hash, affected_counts, details)
                    VALUES (%s, %s, %s, NULL, %s::jsonb, %s)
                    RETURNING event_id, created_at;
                    """,
                    (ev_type, actor, mode_label, json.dumps(affected), details),
                )
                row = cur.fetchone()

    return {
        "event_id": int(row["event_id"]),
        "mode": mode_label,
        "policy": policy,
        "results": affected,
        "details": details,
    }


def parse_args():
    parser = argparse.ArgumentParser(description="Politique de rétention RGPD FraudLens (DRY-RUN par défaut)")
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Applique réellement les suppressions et VACUUM (sans ce drapeau : DRY-RUN).",
    )
    parser.add_argument("--lakehouse-dir", default="lakehouse")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    out = run_retention(apply=args.apply, lakehouse_dir=args.lakehouse_dir)
    prefix = "[APPLY]" if args.apply else "[DRY-RUN]"
    print(f"{prefix} {out['details']} (event_id={out['event_id']})")
