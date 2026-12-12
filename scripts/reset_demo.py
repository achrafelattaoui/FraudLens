"""Remise à zéro contrôlée de la démonstration (PostgreSQL, mart applicatif Delta et CDC brut).

Usage :
    python -m scripts.reset_demo --confirm

Exigences de sécurité :
- Requiert l'argument explicite `--confirm`.
- Requiert `ENVIRONMENT=dev` dans l'environnement (.env).
- Conserve `analysts`, `model_settings` et toutes les tables de transactions (`bronze/transactions`,
  `silver/transactions`, `gold/features`, `gold/mart/fact_transactions`, etc.).
"""

import argparse
import os
from pathlib import Path
import shutil
import sys
from typing import Any, Dict, Optional

from dotenv import load_dotenv

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.common.db import get_connection

# Liste blanche stricte : uniquement les tables Delta du mart applicatif (JAMAIS les tables de transactions).
APP_MART_TABLES = (
    "dim_analyst",
    "fact_alerts",
    "fact_alert_events",
    "fact_escalations",
    "fact_escalation_events",
    "fact_notifications",
    "fact_access_log",
    "agg_analyst_activity",
    "agg_escalations_daily",
)

CDC_RESET_TABLES = (
    "alerts",
    "alert_events",
    "escalations",
    "escalation_events",
    "notifications",
)


def validate_reset_preconditions(*, confirm: bool, environment: Optional[str]) -> None:
    """Vérifie que --confirm est fourni et que ENVIRONMENT vaut exactement 'dev'."""
    if not confirm:
        raise PermissionError("Refus : l'option '--confirm' est obligatoire pour exécuter reset_demo.")
    env_val = (environment or "").strip()
    if env_val != "dev":
        raise PermissionError(
            f"Refus : reset_demo est autorisé uniquement lorsque ENVIRONMENT=dev (reçu : {env_val!r})."
        )


def reset_demo_tables(conn, *, confirm: bool, environment: Optional[str]) -> None:
    """Vide alerts, alert_events, escalations, escalation_events et notifications en conservant analysts et model_settings."""
    validate_reset_preconditions(confirm=confirm, environment=environment)
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE notifications, escalation_events, escalations, alert_events, alerts RESTART IDENTITY;")


def reset_app_mart_and_cdc(
    *,
    confirm: bool,
    environment: Optional[str],
    lakehouse_dir: str = "lakehouse",
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    resync: bool = True,
    spark=None,
) -> Dict[str, Any]:
    """Vide le mart applicatif Delta, son filigrane et les événements CDC bruts liés, puis resynchronise."""
    validate_reset_preconditions(confirm=confirm, environment=environment)

    mart_dir = Path(lakehouse_dir) / "gold" / "mart"
    cleared_mart_tables = []
    for tbl in APP_MART_TABLES:
        tpath = mart_dir / tbl
        if tpath.exists():
            shutil.rmtree(tpath)
            cleared_mart_tables.append(tbl)

    wm_path = mart_dir / "_app_watermarks.json"
    watermark_removed = False
    if wm_path.exists():
        wm_path.unlink()
        watermark_removed = True

    cdc_deleted_rows = 0
    cdc_path = Path(lakehouse_dir) / "bronze" / "cdc" / "events"
    own_spark = spark is None
    sp = spark
    try:
        if cdc_path.exists():
            from delta.tables import DeltaTable
            from pyspark.sql import functions as F
            from src.streaming.spark_session import get_spark

            sp = sp or get_spark(app_name="FraudLens-Reset-Demo")
            if DeltaTable.isDeltaTable(sp, str(cdc_path)):
                dt = DeltaTable.forPath(sp, str(cdc_path))
                cond = F.col("table_name").isin(list(CDC_RESET_TABLES))
                cdc_deleted_rows = int(sp.read.format("delta").load(str(cdc_path)).filter(cond).count())
                if cdc_deleted_rows > 0:
                    dt.delete(cond)
                    sp.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
                    sp.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "false")
                    sp.conf.set("spark.databricks.delta.snapshotPartitions", "4")
                    dt.vacuum(0.0)

        sync_summary = None
        if resync:
            from src.mart.sync_app_mart import sync_app_mart

            sync_summary = sync_app_mart(
                mart_dir=str(mart_dir),
                dbname=dbname,
                search_path=search_path,
                spark=sp,
            )
    finally:
        if own_spark and sp is not None:
            sp.stop()

    return {
        "cleared_mart_tables": cleared_mart_tables,
        "watermark_removed": watermark_removed,
        "cdc_deleted_rows": cdc_deleted_rows,
        "sync_summary": sync_summary,
    }


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Réinitialisation de la démonstration FraudLens (dev uniquement)")
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Confirmation explicite obligatoire pour vider alerts, alert_events, escalations, notifications et le mart applicatif.",
    )
    parser.add_argument(
        "--lakehouse-dir",
        default="lakehouse",
        help="Répertoire racine du Lakehouse Delta (défaut : lakehouse).",
    )
    parser.add_argument(
        "--pg-only",
        action="store_true",
        help="Ne réinitialise que PostgreSQL sans vider ni resynchroniser les tables Delta du mart applicatif.",
    )
    return parser.parse_args(argv)


def main(argv=None) -> int:
    load_dotenv()
    args = parse_args(argv)
    environment = os.getenv("ENVIRONMENT")
    try:
        validate_reset_preconditions(confirm=args.confirm, environment=environment)
        with get_connection() as conn:
            reset_demo_tables(conn, confirm=args.confirm, environment=environment)
        mart_res = None
        if not args.pg_only:
            mart_res = reset_app_mart_and_cdc(
                confirm=args.confirm,
                environment=environment,
                lakehouse_dir=args.lakehouse_dir,
                resync=True,
            )
    except PermissionError as exc:
        print(f"[REFUSÉ] {exc}", file=sys.stderr)
        return 2

    print(
        "[OK] Tables PostgreSQL vidées (notifications, escalation_events, escalations, alert_events, alerts) ; "
        "'analysts' et 'model_settings' conservées."
    )
    if mart_res is not None:
        print(
            f"[OK] Mart applicatif réinitialisé ({len(mart_res['cleared_mart_tables'])} tables), "
            f"filigrane supprimé={mart_res['watermark_removed']}, "
            f"événements CDC supprimés={mart_res['cdc_deleted_rows']}, resynchronisation effectuée."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
