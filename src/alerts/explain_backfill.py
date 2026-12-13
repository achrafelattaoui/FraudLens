"""Rattrapage des explications (XGBoost pred_contribs) pour les alertes existantes.

Usage : python -m src.alerts.explain_backfill [--model-alias staging-a1] [--force]

Lit les variables depuis lakehouse/gold/features sur transaction_id (sans jamais
lire label_vrai ni isFraud), calcule les contributions exactes via Booster.predict(pred_contribs=True),
vérifie l'écart maximal avec alerts.score et met à jour explanation / explanation_text.
"""

import argparse
import logging
import os
import sys

from dotenv import load_dotenv

from src.alerts import service
from src.alerts.explain import compute_xgboost_explanations
from src.common.db import get_connection
from src.streaming.scoring_job import load_registered_model_bundle, score_features_matrix

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger("FraudLensExplainBackfill")


def run_explain_backfill(
    gold_path: str,
    tracking_uri: str,
    model_name: str,
    model_alias: str,
    force: bool = False,
) -> int:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from src.streaming.spark_session import get_spark

    bundle = load_registered_model_bundle(tracking_uri=tracking_uri, model_name=model_name, model_alias=model_alias)
    active_features = bundle["active_features"]

    with get_connection(role="batch") as conn:
        with conn.cursor() as cur:
            where = "" if force else "WHERE explanation IS NULL OR explanation_text IS NULL"
            cur.execute(f"SELECT alert_id, transaction_id, type, amount, score FROM alerts {where} ORDER BY alert_id;")
            alerts_rows = [dict(r) for r in cur.fetchall()]

    if not alerts_rows:
        print("Aucune alerte à expliquer (toutes ont déjà une explication).")
        return 0

    spark = get_spark(app_name="FraudLens-Explain-Backfill")
    if not os.path.exists(gold_path) or not DeltaTable.isDeltaTable(spark, gold_path):
        logger.error("Table Delta Gold Features introuvable : %s", gold_path)
        return 1

    tx_ids = [int(a["transaction_id"]) for a in alerts_rows]
    select_cols = list(dict.fromkeys(["transaction_id", "step", "amount"] + active_features))
    gold_pdf = (
        spark.read.format("delta").load(gold_path)
        .filter(F.col("transaction_id").isin(tx_ids))
        .select(*select_cols)
        .toPandas()
        .drop_duplicates(subset=["transaction_id"], keep="last")
        .set_index("transaction_id")
    )

    missing = [tid for tid in tx_ids if tid not in gold_pdf.index]
    if missing:
        raise RuntimeError(f"Transactions absentes de {gold_path} : {missing[:5]}")

    ordered_pdf = gold_pdf.loc[tx_ids].reset_index()
    X = ordered_pdf[active_features].values.astype(float)
    recomputed_scores = score_features_matrix(bundle["model"], bundle["algo"], X)

    row_contexts = [
        {"step": int(row["step"]), "type": a["type"], "amount": float(a["amount"])}
        for row, a in zip(ordered_pdf.to_dict("records"), alerts_rows)
    ]
    explanations, max_diff = compute_xgboost_explanations(
        model=bundle["model"],
        X=X,
        active_features=active_features,
        scores=recomputed_scores,
        row_contexts=row_contexts,
    )

    stored_scores = [float(a["score"]) for a in alerts_rows]
    stored_diff = float(max(abs(float(r["explanation"]["reconstructed_score"]) - s)
                            for r, s in zip(explanations, stored_scores)))

    updates = [
        {
            "transaction_id": tid,
            "explanation": expl["explanation"],
            "explanation_text": expl["explanation_text"],
        }
        for tid, expl in zip(tx_ids, explanations)
    ]
    with get_connection(role="batch") as conn:
        updated = service.update_alert_explanations(conn, updates)

    print(
        f"Explications mises à jour : {updated} alerte(s) ({model_name}@{model_alias} v{bundle['version']}) | "
        f"écart max vs score modèle = {max_diff:.3e} | écart max vs score stocké = {stored_diff:.3e}"
    )
    return 0


def parse_args():
    parser = argparse.ArgumentParser(description="Backfill des explications TreeSHAP sur alerts")
    parser.add_argument("--gold-path", default=os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features"))
    parser.add_argument("--tracking-uri", default=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    parser.add_argument("--model-name", default=os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"))
    parser.add_argument("--model-alias", default="production")
    parser.add_argument("--force", action="store_true")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    sys.exit(run_explain_backfill(args.gold_path, args.tracking_uri, args.model_name, args.model_alias, args.force))
