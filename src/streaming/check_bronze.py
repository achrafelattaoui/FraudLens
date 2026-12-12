"""Script d'inspection et de vérification de la table Delta Bronze.

Affiche la volumétrie, le schéma, des exemples de lignes brutes, vérifie
l'absence de doublons sur le couple (partition, offset), et liste l'historique
des transactions Delta Lake (Time Travel).
"""

import argparse
import logging
import os
import sys

from dotenv import load_dotenv

from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensCheckBronze")


def inspect_bronze_table(delta_path: str) -> None:
    """Lit et valide l'état de la table Delta Bronze."""
    if not os.path.exists(delta_path):
        logger.error(
            "Le répertoire Delta Bronze n'existe pas : %s. "
            "Avez-vous exécuté le job bronze_job.py au préalable ?",
            delta_path,
        )
        sys.exit(1)

    logger.info("Démarrage de la SparkSession pour inspection...")
    spark = get_spark(app_name="FraudLens-Check-Bronze")

    try:
        from delta.tables import DeltaTable
    except ImportError:
        logger.error("Le package 'delta-spark' n'est pas installé. Exécutez : pip install delta-spark==3.2.0")
        sys.exit(1)

    try:
        delta_table = DeltaTable.forPath(spark, delta_path)
    except Exception as e:
        logger.error("Impossible de charger la table Delta à l'emplacement '%s' : %s", delta_path, e)
        sys.exit(1)

    df = delta_table.toDF()

    # 1. Nombre total de lignes
    total_rows = df.count()
    print("\n" + "=" * 70)
    print(f"📊 INSPECTION DE LA TABLE DELTA BRONZE : {delta_path}")
    print("=" * 70)
    print(f"Nombre total d'enregistrements bruts : {total_rows}")

    # 2. Schéma des données
    print("\n📋 SCHÉMA DE LA TABLE BRONZE :")
    df.printSchema()

    # 3. Échantillon de 5 lignes
    print("\n🔍 ÉCHANTILLON DE 5 LIGNES BRUTES :")
    df.show(5, truncate=False)

    # 4. Vérification d'unicité sur (partition, offset)
    print("\n🛡️ CONTRÔLE D'INTÉGRITÉ (DÉDOUBLONNAGE SUR PARTITION, OFFSET) :")
    duplicates_df = (
        df.groupBy("partition", "offset")
        .count()
        .filter("count > 1")
    )
    duplicate_count = duplicates_df.count()
    if duplicate_count == 0:
        print("✅ Aucun doublon détecté : l'unicité (partition, offset) est respectée à 100%.")
    else:
        print(f"⚠️ ATTENTION : {duplicate_count} doublons détectés sur le couple (partition, offset) !")
        duplicates_df.show(10, truncate=False)

    # 5. Historique Delta Lake (Time Travel)
    print("\n⏳ HISTORIQUE DES COMMITS DELTA (TIME TRAVEL) :")
    history_df = delta_table.history()
    history_df.select("version", "timestamp", "userId", "operation", "operationMetrics").show(10, truncate=False)
    print("=" * 70 + "\n")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Inspecteur de la table Delta Bronze pour FraudLens"
    )
    default_path = os.getenv("BRONZE_DELTA_PATH", "lakehouse/bronze/transactions")
    parser.add_argument(
        "--path",
        type=str,
        default=default_path,
        help=f"Chemin vers la table Delta Bronze (défaut : {default_path})",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    inspect_bronze_table(delta_path=args.path)

