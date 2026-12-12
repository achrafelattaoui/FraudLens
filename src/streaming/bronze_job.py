"""Job PySpark Structured Streaming vers la couche Bronze (Delta Lake).

Consomme les événements bruts du topic Kafka 'transactions' et les persiste
sans altération ni parsing dans la table Delta Bronze immuable à l'emplacement
'lakehouse/bronze/transactions'.
"""

import argparse
import logging
import os
import sys

from dotenv import load_dotenv
from pyspark.sql.functions import col, current_timestamp, lit, to_date

from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensBronzeJob")


def run_bronze_streaming(
    bootstrap_servers: str,
    topic: str,
    output_path: str,
    checkpoint_path: str,
    once: bool,
    interval: int,
    starting_offsets: str = "earliest",
) -> None:
    """Démarre le job streaming pour ingérer les événements bruts Kafka dans Delta Bronze."""
    logger.info("Initialisation de la SparkSession...")
    spark = get_spark(app_name="FraudLens-Bronze-Ingestion")

    logger.info("Configuration de la lecture streaming depuis Kafka...")
    logger.info("Brokers : %s | Topic : %s | Starting Offsets : %s", bootstrap_servers, topic, starting_offsets)

    # 1. Lecture du flux brut depuis Apache Kafka
    kafka_stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2. Conservation stricte des données brutes (sans parsing ni altération)
    # RÈGLE ARCHITECTURALE : Bronze = brut et immuable. Pas de nettoyage, typage ou pseudonymisation.
    bronze_raw_df = (
        kafka_stream_df.select(
            col("key").cast("string").alias("key"),
            col("value").cast("string").alias("value"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("timestampType"),
        )
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source", lit("kafka"))
        .withColumn("ingestion_date", to_date(col("ingestion_timestamp")))
    )

    # 3. Configuration de l'écriture en Delta Lake avec partitionnement par date d'ingestion
    writer = (
        bronze_raw_df.writeStream.format("delta")
        .outputMode("append")
        .partitionBy("ingestion_date")
        .option("checkpointLocation", checkpoint_path)
    )

    # Gestion du déclencheur (Trigger) : disponible immédiatement (--once) ou micro-batch cadencé (--interval)
    if once:
        logger.info("Mode d'exécution : 'availableNow' (--once). Arrêt automatique une fois le flux ingéré.")
        writer = writer.trigger(availableNow=True)
    else:
        trigger_interval = f"{interval} seconds"
        logger.info("Mode d'exécution : continu (micro-batches toutes les %s).", trigger_interval)
        writer = writer.trigger(processingTime=trigger_interval)

    logger.info("Démarrage de l'écriture Delta Bronze vers : %s", output_path)
    logger.info("Répertoire des checkpoints : %s", checkpoint_path)

    query = writer.start(output_path)

    try:
        query.awaitTermination()
        logger.info("Job Bronze terminé avec succès.")
    except KeyboardInterrupt:
        logger.warning("Interruption manuelle (Ctrl+C). Arrêt du flux streaming...")
        query.stop()
    except Exception as e:
        logger.error("Erreur critique durant le job Bronze streaming : %s", e)
        query.stop()
        raise


def parse_args():
    parser = argparse.ArgumentParser(
        description="Job PySpark Structured Streaming - Ingestion brute vers Delta Lake Bronze (FraudLens)"
    )

    default_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    default_topic = os.getenv("KAFKA_TOPIC", "transactions")
    default_output = os.getenv("BRONZE_DELTA_PATH", "lakehouse/bronze/transactions")
    default_checkpoint = os.getenv("BRONZE_CHECKPOINT_PATH", "lakehouse/_checkpoints/bronze_transactions")

    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default=default_servers,
        help=f"Adresses des brokers Kafka (défaut : {default_servers})",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=default_topic,
        help=f"Nom du topic Kafka à consommer (défaut : {default_topic})",
    )
    parser.add_argument(
        "--output-path",
        type=str,
        default=default_output,
        help=f"Chemin de destination de la table Delta Bronze (défaut : {default_output})",
    )
    parser.add_argument(
        "--checkpoint-path",
        type=str,
        default=default_checkpoint,
        help=f"Chemin de stockage des checkpoints Spark (défaut : {default_checkpoint})",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Exécute le stream en mode trigger availableNow (traite les messages présents puis s'arrête)",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=5,
        help="Intervalle de micro-batch en secondes en mode continu (défaut : 5)",
    )
    parser.add_argument(
        "--starting-offsets",
        type=str,
        default="earliest",
        help="Décalage de lecture initial dans Kafka ('earliest' ou 'latest', défaut : earliest)",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_bronze_streaming(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        output_path=args.output_path,
        checkpoint_path=args.checkpoint_path,
        once=args.once,
        interval=args.interval,
        starting_offsets=args.starting_offsets,
    )

