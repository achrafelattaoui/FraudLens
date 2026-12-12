"""Job Batch PySpark - Génération de la table Gold des features (FraudLens).

Lit la table Delta Silver, applique le module de feature engineering partagé,
et persiste les variables prédictives dans la table Delta Gold à l'emplacement
'lakehouse/gold/features'. L'écriture est idempotente via MERGE sur transaction_id.
"""

import argparse
import logging
import os
import sys
from typing import Any, Tuple

from dotenv import load_dotenv

from src.features.transaction_features import (
    FEATURE_COLUMNS,
    LABEL_COLUMN,
    compute_transaction_features,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensFeaturesJob")


def split_by_step(df, train_end: int = 400, val_end: int = 550) -> Tuple[Any, Any, Any]:
    """Helper de découpage temporel respectant la chronologie financière de PaySim (step 1 à 743).

    Args:
        df: DataFrame contenant la colonne 'step'
        train_end: Dernière heure incluse dans le jeu d'entraînement (défaut : 400)
        val_end: Dernière heure incluse dans le jeu de validation (défaut : 550)

    Returns:
        (train_df, val_df, test_df)
    """
    # Détection Spark vs Pandas
    try:
        from pyspark.sql import DataFrame as SparkDataFrame
        if isinstance(df, SparkDataFrame):
            from pyspark.sql.functions import col
            train_df = df.filter(col("step") <= train_end)
            val_df = df.filter((col("step") > train_end) & (col("step") <= val_end))
            test_df = df.filter(col("step") > val_end)
            return train_df, val_df, test_df
    except ImportError:
        pass

    # Version Pandas
    train_df = df[df["step"] <= train_end].copy()
    val_df = df[(df["step"] > train_end) & (df["step"] <= val_end)].copy()
    test_df = df[df["step"] > val_end].copy()
    return train_df, val_df, test_df


def run_features_job(
    silver_path: str,
    gold_path: str,
    full: bool = False,
) -> None:
    """Exécute le pipeline de calcul des features Gold."""
    if not os.path.exists(silver_path):
        logger.error("Table Delta Silver introuvable à : %s. Exécutez d'abord silver_job.py.", silver_path)
        sys.exit(1)

    logger.info("Démarrage de la SparkSession...")
    from src.streaming.spark_session import get_spark
    spark = get_spark(app_name="FraudLens-Gold-Features")

    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, silver_path):
        logger.error("L'emplacement '%s' n'est pas une table Delta valide.", silver_path)
        sys.exit(1)

    logger.info("Lecture des transactions depuis Silver : %s", silver_path)
    silver_df = spark.read.format("delta").load(silver_path)
    total_silver = silver_df.count()

    if total_silver == 0:
        logger.warning("La table Silver est vide. Fin du traitement.")
        return

    logger.info("Application du module de features partagé sur %d transactions...", total_silver)
    # Calcul des features via le module unique sans état
    enriched_df = compute_transaction_features(silver_df)

    # Sélection stricte des colonnes Gold : transaction_id, step, FEATURE_COLUMNS, isFraud
    gold_columns = ["transaction_id", "step"] + FEATURE_COLUMNS + [LABEL_COLUMN]
    gold_df = enriched_df.select(*gold_columns)

    # Écriture dans la table Delta Gold
    is_gold_table = DeltaTable.isDeltaTable(spark, gold_path) if os.path.exists(gold_path) else False

    if full or not is_gold_table:
        mode_str = "Écrasement complet (--full)" if full else "Initialisation"
        logger.info("%s de la table Delta Gold : %s", mode_str, gold_path)
        gold_df.write.format("delta").mode("overwrite").save(gold_path)
        logger.info("Table Gold créée avec succès (%d lignes persistées).", total_silver)
    else:
        logger.info("Exécution du MERGE Delta Gold sur transaction_id : %s", gold_path)
        delta_gold = DeltaTable.forPath(spark, gold_path)
        (
            delta_gold.alias("target")
            .merge(
                gold_df.alias("source"),
                "target.transaction_id = source.transaction_id",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("MERGE Delta Gold terminé avec succès (idempotence garantie).")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Génération de la table Delta Gold des features (FraudLens)"
    )
    default_silver = os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions")
    default_gold = os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features")

    parser.add_argument("--silver-path", type=str, default=default_silver)
    parser.add_argument("--gold-path", type=str, default=default_gold)
    parser.add_argument(
        "--full",
        action="store_true",
        help="Reconstruit intégralement la table Gold en mode overwrite",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_features_job(
        silver_path=args.silver_path,
        gold_path=args.gold_path,
        full=args.full,
    )
