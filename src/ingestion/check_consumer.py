"""Script de vérification de consommation Kafka pour FraudLens.

Lit N messages du topic 'transactions' et affiche leur contenu décodé,
permettant de valider le bon fonctionnement du producteur.
"""

import argparse
from datetime import datetime
import json
import logging
import os
import sys

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensConsumerCheck")


def consume_and_display(
    topic: str,
    bootstrap_servers: str,
    limit: int = 5,
    timeout: float = 10.0,
) -> None:
    """Consomme N messages depuis le topic Kafka et les affiche dans la console."""
    try:
        from confluent_kafka import Consumer, KafkaError
    except ImportError:
        logger.error("Le package 'confluent-kafka' est requis. Installez-le avec : pip install confluent-kafka")
        sys.exit(1)

    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"fraudlens-check-group-{datetime.now().timestamp()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }

    consumer = Consumer(conf)
    logger.info("Connexion à Kafka (%s)...", bootstrap_servers)
    consumer.subscribe([topic])
    logger.info("Abonnement au topic '%s'. En attente de messages (limite = %d)...", topic, limit)

    count = 0
    try:
        while count < limit:
            msg = consumer.poll(timeout=timeout)

            if msg is None:
                logger.warning("Aucun message reçu après %.1f secondes de veille. Fin de l'écoute.", timeout)
                break

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.info("Fin de partition atteinte pour %s [%d]", msg.topic(), msg.partition())
                else:
                    logger.error("Erreur Kafka reçue : %s", msg.error())
                continue

            count += 1
            key = msg.key().decode("utf-8") if msg.key() else "<None>"
            raw_val = msg.value().decode("utf-8") if msg.value() else ""

            try:
                parsed_json = json.loads(raw_val)
                formatted_body = json.dumps(parsed_json, indent=2, ensure_ascii=False)
            except Exception:
                formatted_body = raw_val

            print(f"\n==================== MESSAGE #{count} ====================")
            print(f"Topic     : {msg.topic()} | Partition : {msg.partition()} | Offset : {msg.offset()}")
            print(f"Key (Orig): {key}")
            print("Payload   :")
            print(formatted_body)
            print("=" * 50)

    except KeyboardInterrupt:
        logger.warning("Interruption manuelle (Ctrl+C).")
    finally:
        consumer.close()
        logger.info("Consommateur fermé. Total des messages visualisés : %d", count)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Vérificateur de consommation Kafka pour FraudLens (affiche N messages d'un topic)"
    )

    default_topic = os.getenv("KAFKA_TOPIC", "transactions")
    default_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="Nombre de messages à lire et afficher (défaut : 5)",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=default_topic,
        help=f"Nom du topic Kafka (défaut : {default_topic})",
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default=default_servers,
        help=f"Adresses des brokers Kafka (défaut : {default_servers})",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Délai d'attente maximum en secondes lors du polling (défaut : 10.0)",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    consume_and_display(
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        limit=args.limit,
        timeout=args.timeout,
    )

