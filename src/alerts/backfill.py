"""Rattrapage idempotent des alertes manquantes depuis lakehouse/gold/scores.

Usage : python -m src.alerts.backfill [--scores-path ...] [--model-alias staging-a1]

Lit les transactions de niveau "vérifier" ou "bloquer simulé" dans la table Delta
des scores et insère dans PostgreSQL celles qui n'ont pas encore d'alerte
(ON CONFLICT DO NOTHING via service.insert_alerts). label_vrai n'est jamais lu.
"""

import argparse
import logging
import os
import sys

from dotenv import load_dotenv

from src.alerts import service
from src.common.db import get_connection

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger("FraudLensAlertsBackfill")

BACKFILL_COLUMNS = ["transaction_id", "customer_pseudo_id", "type", "amount", "score",
                    "decision", "model_version", "settings_version"]


def run_backfill(scores_path: str, model_alias: str = None) -> int:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from src.streaming.spark_session import get_spark

    spark = get_spark(app_name="FraudLens-Alerts-Backfill")
    if not os.path.exists(scores_path) or not DeltaTable.isDeltaTable(spark, scores_path):
        logger.error("Table Delta des scores introuvable : %s", scores_path)
        return 1

    df = spark.read.format("delta").load(scores_path)
    if model_alias:
        df = df.filter(F.col("model_alias") == model_alias)
    if "settings_version" not in df.columns:
        df = df.withColumn("settings_version", F.lit(None).cast("int"))

    candidates = df.filter(F.col("decision").isin(*service.ALERT_DECISIONS)).select(*BACKFILL_COLUMNS)
    pdf = candidates.toPandas()
    logger.info("Transactions candidates (vérifier / bloquer simulé) dans %s : %d", scores_path, len(pdf))

    with get_connection(role="scoring") as conn:
        before = service.count_alerts(conn)
        created = service.insert_alerts(conn, pdf.to_dict("records"), source="backfill")
        after = service.count_alerts(conn)

    logger.info("Alertes avant : %d | créées : %d | après : %d", before, created, after)
    print(f"Backfill terminé : {created} alerte(s) créée(s), {len(pdf) - created} déjà présente(s), "
          f"total en base : {after}.")
    return 0


def parse_args():
    parser = argparse.ArgumentParser(description="Rattrapage idempotent des alertes depuis gold/scores")
    parser.add_argument("--scores-path", default=os.getenv("SCORES_DELTA_PATH", "lakehouse/gold/scores"))
    parser.add_argument("--model-alias", default=None, help="Filtre optionnel sur model_alias.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    sys.exit(run_backfill(args.scores_path, args.model_alias))
