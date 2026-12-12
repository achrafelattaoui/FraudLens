"""Job PySpark Batch - Construction du Data Mart analytique Gold v1 (FraudLens).

Agrège les données conformes Silver et les indicateurs Gold en trois tables Delta
idempotentes prêtes pour les tableaux de bord et l'audit décisionnel :
1. hourly_kpis          : indicateurs par (step, hour_of_day, type)
2. operation_type_kpis  : synthèse par (tranche_temporelle, type) pour suivi de dérive
3. customer_risk_summary: profilage agrégé par customer_pseudo_id (RGPD)
"""

import argparse
import logging
import os
import sys
from typing import Any, Tuple

from dotenv import load_dotenv
import numpy as np
import pandas as pd

from src.features.transaction_features import compute_transaction_features

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensMartJob")


def _is_spark_df(df: Any) -> bool:
    try:
        from pyspark.sql import DataFrame as SparkDataFrame
        return isinstance(df, SparkDataFrame)
    except ImportError:
        return False


def prepare_mart_source_df(df: Any) -> Any:
    """Garantit la présence des variables calculées (hour_of_day, orig_emptied, dest_balance_zero) sans conserver d'identifiants en clair."""
    needed = {"hour_of_day", "orig_emptied", "dest_balance_zero"}
    has_needed = needed.issubset(set(df.columns))
    res = df if has_needed else compute_transaction_features(df)

    forbidden_clear = [c for c in ("nameOrig", "nameDest") if c in res.columns]
    if forbidden_clear:
        res = res.drop(*forbidden_clear) if _is_spark_df(res) else res.drop(columns=forbidden_clear)
    return res


def build_hourly_kpis(df: Any) -> Any:
    """Agrège les indicateurs horaires par (step, hour_of_day, type)."""
    src = prepare_mart_source_df(df)

    if _is_spark_df(src):
        from pyspark.sql import functions as F

        return (
            src.groupBy("step", "hour_of_day", "type")
            .agg(
                F.count("*").cast("long").alias("nb_transactions"),
                F.sum(F.when(F.col("isFraud") == 1, 1).otherwise(0)).cast("long").alias("nb_frauds"),
                F.sum(F.when(F.col("isFlaggedFraud") == 1, 1).otherwise(0)).cast("long").alias("nb_flagged_rule"),
                F.sum("amount").cast("double").alias("total_amount"),
                F.sum(F.when(F.col("isFraud") == 1, F.col("amount")).otherwise(0.0)).cast("double").alias("fraud_amount"),
                F.avg("amount").cast("double").alias("avg_amount"),
                F.max("amount").cast("double").alias("max_amount"),
                F.sum(F.when(F.col("orig_emptied") == 1.0, 1).otherwise(0)).cast("long").alias("nb_orig_emptied"),
                F.sum(F.when(F.col("dest_balance_zero") == 1.0, 1).otherwise(0)).cast("long").alias("nb_dest_balance_zero"),
            )
            .withColumn(
                "fraud_rate",
                F.when(F.col("nb_transactions") > 0, F.col("nb_frauds") / F.col("nb_transactions")).otherwise(0.0),
            )
            .orderBy("step", "type")
        )

    pdf = src.copy()
    if pdf.empty:
        return pd.DataFrame(columns=[
            "step", "hour_of_day", "type", "nb_transactions", "nb_frauds",
            "nb_flagged_rule", "total_amount", "fraud_amount", "avg_amount",
            "max_amount", "nb_orig_emptied", "nb_dest_balance_zero", "fraud_rate",
        ])

    pdf["_is_fraud_flag"] = (pdf["isFraud"] == 1).astype(int)
    pdf["_is_rule_flag"] = (pdf["isFlaggedFraud"] == 1).astype(int) if "isFlaggedFraud" in pdf.columns else 0
    pdf["_fraud_amt"] = np.where(pdf["isFraud"] == 1, pdf["amount"].astype(float), 0.0)
    pdf["_orig_emptied_int"] = (pdf["orig_emptied"] == 1.0).astype(int)
    pdf["_dest_zero_int"] = (pdf["dest_balance_zero"] == 1.0).astype(int)

    grouped = (
        pdf.groupby(["step", "hour_of_day", "type"], as_index=False)
        .agg(
            nb_transactions=("amount", "count"),
            nb_frauds=("_is_fraud_flag", "sum"),
            nb_flagged_rule=("_is_rule_flag", "sum"),
            total_amount=("amount", "sum"),
            fraud_amount=("_fraud_amt", "sum"),
            avg_amount=("amount", "mean"),
            max_amount=("amount", "max"),
            nb_orig_emptied=("_orig_emptied_int", "sum"),
            nb_dest_balance_zero=("_dest_zero_int", "sum"),
        )
        .sort_values(["step", "type"])
        .reset_index(drop=True)
    )
    grouped["fraud_rate"] = np.where(
        grouped["nb_transactions"] > 0,
        grouped["nb_frauds"] / grouped["nb_transactions"],
        0.0,
    )
    return grouped


def build_operation_type_kpis(
    df: Any,
    train_end: int = 400,
    val_end: int = 550,
) -> Any:
    """Agrège les indicateurs par tranche temporelle et type d'opération."""
    src = prepare_mart_source_df(df)

    if _is_spark_df(src):
        from pyspark.sql import functions as F

        enriched = (
            src.withColumn(
                "tranche_temporelle",
                F.when(F.col("step") <= train_end, F.lit("Train"))
                .when(F.col("step") <= val_end, F.lit("Validation"))
                .otherwise(F.lit("Test")),
            )
            .withColumn(
                "tranche_ordre",
                F.when(F.col("step") <= train_end, F.lit(1))
                .when(F.col("step") <= val_end, F.lit(2))
                .otherwise(F.lit(3)),
            )
        )

        return (
            enriched.groupBy("tranche_ordre", "tranche_temporelle", "type")
            .agg(
                F.count("*").cast("long").alias("nb_transactions"),
                F.sum(F.when(F.col("isFraud") == 1, 1).otherwise(0)).cast("long").alias("nb_frauds"),
                F.sum("amount").cast("double").alias("total_amount"),
                F.sum(F.when(F.col("isFraud") == 1, F.col("amount")).otherwise(0.0)).cast("double").alias("fraud_amount"),
                F.sum(F.when(F.col("orig_emptied") == 1.0, 1).otherwise(0)).cast("long").alias("nb_orig_emptied"),
                F.sum(
                    F.when((F.col("orig_emptied") == 1.0) & (F.col("isFraud") == 1), 1).otherwise(0)
                ).cast("long").alias("nb_orig_emptied_frauds"),
            )
            .withColumn(
                "fraud_rate",
                F.when(F.col("nb_transactions") > 0, F.col("nb_frauds") / F.col("nb_transactions")).otherwise(0.0),
            )
            .withColumn(
                "avg_fraud_amount",
                F.when(F.col("nb_frauds") > 0, F.col("fraud_amount") / F.col("nb_frauds")).otherwise(0.0),
            )
            .orderBy("tranche_ordre", "type")
        )

    pdf = src.copy()
    if pdf.empty:
        return pd.DataFrame(columns=[
            "tranche_ordre", "tranche_temporelle", "type", "nb_transactions",
            "nb_frauds", "total_amount", "fraud_amount", "nb_orig_emptied",
            "nb_orig_emptied_frauds", "fraud_rate", "avg_fraud_amount",
        ])

    pdf["tranche_temporelle"] = np.where(
        pdf["step"] <= train_end,
        "Train",
        np.where(pdf["step"] <= val_end, "Validation", "Test"),
    )
    pdf["tranche_ordre"] = np.where(
        pdf["step"] <= train_end,
        1,
        np.where(pdf["step"] <= val_end, 2, 3),
    )
    pdf["_is_fraud_flag"] = (pdf["isFraud"] == 1).astype(int)
    pdf["_fraud_amt"] = np.where(pdf["isFraud"] == 1, pdf["amount"].astype(float), 0.0)
    pdf["_orig_emptied_int"] = (pdf["orig_emptied"] == 1.0).astype(int)
    pdf["_orig_emptied_fraud"] = ((pdf["orig_emptied"] == 1.0) & (pdf["isFraud"] == 1)).astype(int)

    grouped = (
        pdf.groupby(["tranche_ordre", "tranche_temporelle", "type"], as_index=False)
        .agg(
            nb_transactions=("amount", "count"),
            nb_frauds=("_is_fraud_flag", "sum"),
            total_amount=("amount", "sum"),
            fraud_amount=("_fraud_amt", "sum"),
            nb_orig_emptied=("_orig_emptied_int", "sum"),
            nb_orig_emptied_frauds=("_orig_emptied_fraud", "sum"),
        )
        .sort_values(["tranche_ordre", "type"])
        .reset_index(drop=True)
    )
    grouped["fraud_rate"] = np.where(
        grouped["nb_transactions"] > 0,
        grouped["nb_frauds"] / grouped["nb_transactions"],
        0.0,
    )
    grouped["avg_fraud_amount"] = np.where(
        grouped["nb_frauds"] > 0,
        grouped["fraud_amount"] / grouped["nb_frauds"],
        0.0,
    )
    return grouped


def build_customer_risk_summary(df: Any) -> Any:
    """Agrège l'historique et l'exposition au risque par customer_pseudo_id (RGPD)."""
    src = prepare_mart_source_df(df)

    if _is_spark_df(src):
        from pyspark.sql import functions as F

        return (
            src.groupBy("customer_pseudo_id")
            .agg(
                F.count("*").cast("long").alias("nb_transactions"),
                F.sum(F.when(F.col("isFraud") == 1, 1).otherwise(0)).cast("long").alias("nb_frauds"),
                F.sum("amount").cast("double").alias("total_amount"),
                F.sum(F.when(F.col("isFraud") == 1, F.col("amount")).otherwise(0.0)).cast("double").alias("fraud_amount"),
                F.max("amount").cast("double").alias("max_amount"),
                F.sum(F.when(F.col("orig_emptied") == 1.0, 1).otherwise(0)).cast("long").alias("nb_orig_emptied"),
                F.countDistinct("counterparty_pseudo_id").cast("long").alias("distinct_counterparties"),
                F.min("step").cast("int").alias("first_step"),
                F.max("step").cast("int").alias("last_step"),
            )
            .withColumn(
                "fraud_rate",
                F.when(F.col("nb_transactions") > 0, F.col("nb_frauds") / F.col("nb_transactions")).otherwise(0.0),
            )
        )

    pdf = src.copy()
    if pdf.empty:
        return pd.DataFrame(columns=[
            "customer_pseudo_id", "nb_transactions", "nb_frauds", "total_amount",
            "fraud_amount", "max_amount", "nb_orig_emptied", "distinct_counterparties",
            "first_step", "last_step", "fraud_rate",
        ])

    pdf["_is_fraud_flag"] = (pdf["isFraud"] == 1).astype(int)
    pdf["_fraud_amt"] = np.where(pdf["isFraud"] == 1, pdf["amount"].astype(float), 0.0)
    pdf["_orig_emptied_int"] = (pdf["orig_emptied"] == 1.0).astype(int)

    grouped = (
        pdf.groupby("customer_pseudo_id", as_index=False)
        .agg(
            nb_transactions=("amount", "count"),
            nb_frauds=("_is_fraud_flag", "sum"),
            total_amount=("amount", "sum"),
            fraud_amount=("_fraud_amt", "sum"),
            max_amount=("amount", "max"),
            nb_orig_emptied=("_orig_emptied_int", "sum"),
            distinct_counterparties=("counterparty_pseudo_id", "nunique"),
            first_step=("step", "min"),
            last_step=("step", "max"),
        )
        .sort_values("customer_pseudo_id")
        .reset_index(drop=True)
    )
    grouped["fraud_rate"] = np.where(
        grouped["nb_transactions"] > 0,
        grouped["nb_frauds"] / grouped["nb_transactions"],
        0.0,
    )
    return grouped


def get_mart_paths(mart_base_path: str) -> Tuple[str, str, str]:
    """Retourne les chemins des trois tables Delta du Data Mart v1."""
    return (
        os.path.join(mart_base_path, "hourly_kpis"),
        os.path.join(mart_base_path, "operation_type_kpis"),
        os.path.join(mart_base_path, "customer_risk_summary"),
    )


def run_mart_job(
    silver_path: str,
    gold_path: str,
    mart_base_path: str,
) -> None:
    """Exécute la construction idempotente du Data Mart Gold v1 depuis Silver et Gold Features."""
    if not os.path.exists(silver_path):
        logger.error("Table Delta Silver introuvable à : %s.", silver_path)
        sys.exit(1)

    from delta.tables import DeltaTable
    from pyspark.sql.functions import col
    from src.streaming.spark_session import get_spark

    spark = get_spark(app_name="FraudLens-Gold-DataMart")
    if not DeltaTable.isDeltaTable(spark, silver_path):
        logger.error("L'emplacement '%s' n'est pas une table Delta valide.", silver_path)
        sys.exit(1)

    silver_df = spark.read.format("delta").load(silver_path)
    total_silver = silver_df.count()
    if total_silver == 0:
        logger.warning("Table Silver vide. Aucun agrégat écrit.")
        return

    if os.path.exists(gold_path) and DeltaTable.isDeltaTable(spark, gold_path):
        gold_feats_df = spark.read.format("delta").load(gold_path).select(
            "transaction_id",
            "hour_of_day",
            "orig_emptied",
            "dest_balance_zero",
        )
        source_df = silver_df.join(gold_feats_df, on="transaction_id", how="inner")
    else:
        source_df = compute_transaction_features(silver_df)

    hourly_path, op_type_path, customer_path = get_mart_paths(mart_base_path)

    hourly_df = build_hourly_kpis(source_df)
    op_type_df = build_operation_type_kpis(source_df, train_end=400, val_end=550)
    customer_df = build_customer_risk_summary(source_df)

    hourly_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(hourly_path)
    op_type_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(op_type_path)
    customer_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(customer_path)

    n_hourly = spark.read.format("delta").load(hourly_path).count()
    n_op = spark.read.format("delta").load(op_type_path).count()
    n_cust = spark.read.format("delta").load(customer_path).count()

    logger.info("Data Mart v1 écrit avec succès depuis %d transactions Silver :", total_silver)
    logger.info("  • hourly_kpis           (%s) : %d lignes", hourly_path, n_hourly)
    logger.info("  • operation_type_kpis   (%s) : %d lignes", op_type_path, n_op)
    logger.info("  • customer_risk_summary (%s) : %d lignes", customer_path, n_cust)


def parse_args():
    parser = argparse.ArgumentParser(description="Construction du Data Mart analytique Gold v1 (FraudLens)")
    parser.add_argument("--silver-path", type=str, default=os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions"))
    parser.add_argument("--gold-path", type=str, default=os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features"))
    parser.add_argument("--mart-path", type=str, default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_mart_job(
        silver_path=args.silver_path,
        gold_path=args.gold_path,
        mart_base_path=args.mart_path,
    )
