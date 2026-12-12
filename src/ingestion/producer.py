"""Producteur d'événements transactionnels vers Apache Kafka pour FraudLens.

Lit le jeu de données PaySim par blocs (chunks), valide chaque enregistrement
avec Pydantic, et publie les messages JSON vers le topic Kafka 'transactions'
en utilisant l'identifiant émetteur (nameOrig) comme clé de partitionnement.
"""

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import sys
import time
from typing import Any, Dict, Optional

from dotenv import load_dotenv
import pandas as pd
from pydantic import ValidationError

from src.ingestion.schemas import TransactionSchema

# Chargement des variables d'environnement depuis .env
load_dotenv()

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensProducer")


def ensure_topic_exists(
    bootstrap_servers: str,
    topic_name: str,
    num_partitions: int = 3,
    replication_factor: int = 1,
) -> None:
    """Vérifie l'existence du topic Kafka cible et le crée si nécessaire (3 partitions, 1 réplique)."""
    try:
        from confluent_kafka.admin import AdminClient, NewTopic
    except ImportError:
        logger.error(
            "Le package 'confluent-kafka' n'est pas installé. "
            "Veuillez l'installer via : pip install confluent-kafka"
        )
        raise

    logger.info("Vérification de l'existence du topic '%s' sur %s...", topic_name, bootstrap_servers)
    admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})

    try:
        cluster_metadata = admin_client.list_topics(timeout=10.0)
    except Exception as e:
        logger.error("Impossible de joindre le broker Kafka (%s) : %s", bootstrap_servers, e)
        raise

    if topic_name not in cluster_metadata.topics or len(cluster_metadata.topics[topic_name].partitions) == 0:
        logger.info(
            "Le topic '%s' n'existe pas. Création automatique avec %d partitions et réplication %d...",
            topic_name,
            num_partitions,
            replication_factor,
        )
        new_topic = NewTopic(
            topic=topic_name,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
        )
        futures = admin_client.create_topics([new_topic])
        for t, future in futures.items():
            try:
                future.result()
                logger.info("Topic '%s' créé avec succès.", t)
            except Exception as e:
                # Si le topic a été créé en concurrence
                if "TopicExistsException" in str(e) or "already exists" in str(e).lower():
                    logger.info("Le topic '%s' existe déjà.", t)
                else:
                    logger.error("Erreur lors de la création du topic '%s' : %s", t, e)
                    raise
    else:
        current_partitions = len(cluster_metadata.topics[topic_name].partitions)
        logger.info(
            "Le topic '%s' existe déjà avec %d partition(s).",
            topic_name,
            current_partitions,
        )


def delivery_report(err, msg):
    """Callback appelé lors de l'acquittement ou de l'échec de publication d'un message."""
    if err is not None:
        logger.error("Échec de livraison du message : %s", err)


def log_rejected_transaction(
    log_file_path: str,
    line_number: int,
    raw_data: Dict[str, Any],
    error_message: str,
) -> None:
    """Enregistre les transactions invalides dans rejected.log sans interrompre le flux."""
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "line_number": line_number,
        "error": error_message,
        "raw_record": raw_data,
    }
    try:
        with open(log_file_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, default=str, ensure_ascii=False) + "\n")
    except Exception as e:
        logger.error("Erreur d'écriture dans %s : %s", log_file_path, e)


def run_producer(
    csv_file: str,
    topic: str,
    bootstrap_servers: str,
    rate: float,
    limit: Optional[int],
    chunk_size: int,
    rejected_log: str,
    min_step: Optional[int] = None,
) -> None:
    """Lit le fichier CSV par blocs, valide les lignes et publie dans Kafka."""
    try:
        from confluent_kafka import Producer
    except ImportError:
        logger.error("Le package 'confluent-kafka' est requis. Installez-le avec : pip install confluent-kafka")
        sys.exit(1)

    if not os.path.exists(csv_file):
        logger.error("Fichier source introuvable : %s", csv_file)
        sys.exit(1)

    # 1. Vérification et création idempotente du topic
    ensure_topic_exists(bootstrap_servers=bootstrap_servers, topic_name=topic)

    # 2. Initialisation du producteur Kafka
    producer_conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "fraudlens-transaction-generator",
        "acks": "all",  # Garantie de livraison
        "compression.type": "snappy",
    }
    producer = Producer(producer_conf)

    logger.info("Démarrage de la publication depuis '%s' vers le topic '%s'", csv_file, topic)
    logger.info(
        "Cadence visée : %s msg/sec | Limite max : %s messages | min_step : %s",
        rate if rate > 0 else "Maximale (sans pause)",
        limit if limit else "Aucune (tout le fichier)",
        min_step if min_step is not None else "Aucun",
    )

    total_read = 0
    total_published = 0
    total_rejected = 0
    delay_between_messages = (1.0 / rate) if rate > 0 else 0.0

    start_time = time.time()

    # 3. Lecture par blocs (chunks) avec Pandas
    try:
        for chunk in pd.read_csv(csv_file, chunksize=chunk_size):
            # Remplacement des NaN éventuels par des valeurs par défaut ou None
            chunk_records = chunk.where(pd.notnull(chunk), None).to_dict(orient="records")

            for row in chunk_records:
                total_read += 1
                line_number = total_read

                if min_step is not None:
                    try:
                        step_val = int(float(row.get("step")))
                    except (TypeError, ValueError):
                        step_val = -1
                    if step_val < min_step:
                        continue

                # Vérification de la limite globale demandée par l'utilisateur
                if limit is not None and total_published >= limit:
                    logger.info("Limite de %d messages atteinte. Fin de l'envoi.", limit)
                    break

                # Horodatage d'émission et assignation de l'identifiant reproductible
                row["transaction_id"] = line_number
                row["produced_at"] = datetime.now(timezone.utc).isoformat()

                # Conversion des types numériques si nécessaire
                try:
                    # =================================================================
                    # RÈGLE D'OR MLOPS :
                    # Le champ 'isFraud' est transporté dans le message UNIQUEMENT
                    # pour permettre la simulation différée du verdict analyste et
                    # l'évaluation de la vérité terrain (ground truth).
                    # Il ne doit JAMAIS servir de feature d'entrée pour le modèle ML !
                    # =================================================================
                    validated_tx = TransactionSchema(**row)
                except (ValidationError, Exception) as val_err:
                    total_rejected += 1
                    log_rejected_transaction(
                        log_file_path=rejected_log,
                        line_number=line_number,
                        raw_data=row,
                        error_message=str(val_err),
                    )
                    continue

                # Sérialisation JSON
                payload = validated_tx.model_dump_json()

                # Clé de partitionnement : nameOrig (regroupe les transactions d'un même compte)
                msg_key = validated_tx.nameOrig.encode("utf-8")

                # Publication dans Kafka (gestion BufferError si queue librdkafka pleine à --rate 0)
                while True:
                    try:
                        producer.produce(
                            topic=topic,
                            key=msg_key,
                            value=payload.encode("utf-8"),
                            on_delivery=delivery_report,
                        )
                        break
                    except BufferError:
                        producer.poll(0.1)
                total_published += 1

                # Poll pour déclencher les callbacks de livraison périodiques
                producer.poll(0)

                # Régulation de la cadence (rate limiting)
                if delay_between_messages > 0:
                    time.sleep(delay_between_messages)

                # Log de progression (tous les 50 000 messages à débit maximal, sinon 1 000)
                log_every = 50000 if rate <= 0 else 1000
                if total_published % log_every == 0:
                    elapsed = time.time() - start_time
                    speed = total_published / elapsed if elapsed > 0 else 0
                    logger.info(
                        "Progression : %d messages publiés (vitesse moyenne : %.1f msg/s, rejetés : %d)",
                        total_published,
                        speed,
                        total_rejected,
                    )

            if limit is not None and total_published >= limit:
                break

    except KeyboardInterrupt:
        logger.warning("Interruption utilisateur détectée (Ctrl+C). Arrêt propre du flux...")
    finally:
        logger.info("Vidage des files d'attente Kafka en cours (flush)...")
        producer.flush(timeout=15.0)

        elapsed = time.time() - start_time
        speed = total_published / elapsed if elapsed > 0 else 0.0
        logger.info("================ RÉSUMÉ DE L'EXÉCUTION ================")
        logger.info("Lignes lues du CSV      : %d", total_read)
        logger.info("Messages valides publiés: %d", total_published)
        logger.info("Lignes invalides rejetées: %d (consulter %s)", total_rejected, rejected_log)
        logger.info("Temps total écoulé      : %.2f secondes", elapsed)
        logger.info("Cadence moyenne réelle  : %.1f messages/seconde", speed)
        logger.info("=======================================================")


def parse_args():
    """Définition des options en ligne de commande avec valeurs par défaut lues dans .env."""
    parser = argparse.ArgumentParser(
        description="Générateur et producteur de transactions financières vers Kafka (Projet FraudLens)"
    )

    default_file = os.getenv("DATA_FILE", "data/raw/paysim.csv")
    default_topic = os.getenv("KAFKA_TOPIC", "transactions")
    default_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    default_rate = float(os.getenv("PRODUCER_RATE", "10"))
    default_chunk = int(os.getenv("CHUNK_SIZE", "5000"))
    default_rejected = os.getenv("REJECTED_LOG_FILE", "rejected.log")

    parser.add_argument(
        "--file",
        type=str,
        default=default_file,
        help=f"Chemin vers le fichier CSV PaySim (défaut : {default_file})",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=default_topic,
        help=f"Nom du topic Kafka cible (défaut : {default_topic})",
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default=default_servers,
        help=f"Adresses des brokers Kafka (défaut : {default_servers})",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=default_rate,
        help=f"Nombre de messages par seconde (défaut : {default_rate}, 0 pour débit max)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Nombre maximal de transactions à publier (défaut : tout le fichier)",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=default_chunk,
        help=f"Taille des blocs de lecture CSV en mémoire (défaut : {default_chunk})",
    )
    parser.add_argument(
        "--rejected-log",
        type=str,
        default=default_rejected,
        help=f"Fichier de journalisation des lignes rejetées (défaut : {default_rejected})",
    )
    parser.add_argument(
        "--min-step",
        type=int,
        default=None,
        help="Publie uniquement les transactions dont step >= min_step (conserve transaction_id d'origine)",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_producer(
        csv_file=args.file,
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        rate=args.rate,
        limit=args.limit,
        chunk_size=args.chunk_size,
        rejected_log=args.rejected_log,
        min_step=args.min_step,
    )

