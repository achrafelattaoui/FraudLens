"""Injecteur de messages invalides vers Apache Kafka pour tester la quarantaine Silver.

Publie une dizaine d'enregistrements malformés (JSON cassé, montants négatifs,
types inconnus, champs requis absents, doublons d'identifiants) permettant de
valider les filtres de qualité Great Expectations et la redirection en quarantaine.
"""

import argparse
from datetime import datetime, timezone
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
logger = logging.getLogger("FraudLensBadMessageInjector")


def generate_bad_messages():
    """Génère une liste de cas d'usage invalides ciblés."""
    now_iso = datetime.now(timezone.utc).isoformat()
    return [
        # 1. JSON corrompu / syntaxe illisible
        {
            "key": "CORRUPTED_01",
            "value": "{\"transaction_id\": 9901, \"step\": 1, \"amount\": 120.0, INVALID_JSON...",
            "desc": "JSON malformé (syntaxe brisée)",
        },
        # 2. Montant négatif (Règle bloquante)
        {
            "key": "C100000001",
            "value": json.dumps({
                "transaction_id": 9902,
                "step": 1,
                "type": "PAYMENT",
                "amount": -2500.0,
                "nameOrig": "C100000001",
                "oldbalanceOrg": 5000.0,
                "newbalanceOrig": 7500.0,
                "nameDest": "M900000001",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 0,
                "produced_at": now_iso,
            }),
            "desc": "Montant négatif (-2500.0)",
        },
        # 3. Type de transaction non répertorié dans PaySim (Règle bloquante)
        {
            "key": "C100000002",
            "value": json.dumps({
                "transaction_id": 9903,
                "step": 1,
                "type": "BITCOIN_PAYMENT",
                "amount": 350.0,
                "nameOrig": "C100000002",
                "oldbalanceOrg": 1000.0,
                "newbalanceOrig": 650.0,
                "nameDest": "M900000002",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 0,
                "produced_at": now_iso,
            }),
            "desc": "Type inconnu (BITCOIN_PAYMENT)",
        },
        # 4. Compte émetteur manquant / None (Règle bloquante)
        {
            "key": "MISSING_ORIG",
            "value": json.dumps({
                "transaction_id": 9904,
                "step": 1,
                "type": "TRANSFER",
                "amount": 10000.0,
                "nameOrig": None,
                "oldbalanceOrg": 10000.0,
                "newbalanceOrig": 0.0,
                "nameDest": "C900000003",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 10000.0,
                "isFraud": 0,
                "produced_at": now_iso,
            }),
            "desc": "Champ nameOrig manquant (None)",
        },
        # 5. Compte destinataire manquant / None (Règle bloquante)
        {
            "key": "C100000004",
            "value": json.dumps({
                "transaction_id": 9905,
                "step": 1,
                "type": "CASH_OUT",
                "amount": 420.0,
                "nameOrig": "C100000004",
                "oldbalanceOrg": 1000.0,
                "newbalanceOrig": 580.0,
                "nameDest": None,
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 0,
                "produced_at": now_iso,
            }),
            "desc": "Champ nameDest manquant (None)",
        },
        # 6. Step inférieur à 1 (Règle bloquante)
        {
            "key": "C100000005",
            "value": json.dumps({
                "transaction_id": 9906,
                "step": 0,
                "type": "PAYMENT",
                "amount": 55.0,
                "nameOrig": "C100000005",
                "oldbalanceOrg": 200.0,
                "newbalanceOrig": 145.0,
                "nameDest": "M900000005",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 0,
                "produced_at": now_iso,
            }),
            "desc": "Step invalide (step = 0 < 1)",
        },
        # 7. isFraud non binaire (Règle bloquante)
        {
            "key": "C100000006",
            "value": json.dumps({
                "transaction_id": 9907,
                "step": 2,
                "type": "TRANSFER",
                "amount": 900.0,
                "nameOrig": "C100000006",
                "oldbalanceOrg": 1000.0,
                "newbalanceOrig": 100.0,
                "nameDest": "C900000006",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 900.0,
                "isFraud": 99,
                "produced_at": now_iso,
            }),
            "desc": "isFraud invalide (isFraud = 99)",
        },
        # 8 & 9. Doublon de transaction_id dans le même lot (Règle bloquante)
        {
            "key": "C100000007",
            "value": json.dumps({
                "transaction_id": 9908,
                "step": 2,
                "type": "PAYMENT",
                "amount": 100.0,
                "nameOrig": "C100000007",
                "oldbalanceOrg": 500.0,
                "newbalanceOrig": 400.0,
                "nameDest": "M900000007",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 0,
                "produced_at": now_iso,
            }),
            "desc": "Transaction ID 9908 (occurrence 1)",
        },
        {
            "key": "C100000007",
            "value": json.dumps({
                "transaction_id": 9908,
                "step": 2,
                "type": "PAYMENT",
                "amount": 100.0,
                "nameOrig": "C100000007",
                "oldbalanceOrg": 500.0,
                "newbalanceOrig": 400.0,
                "nameDest": "M900000007",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 0,
                "produced_at": now_iso,
            }),
            "desc": "Transaction ID 9908 (doublon dans le lot)",
        },
        # 10. Incohérence des soldes (Règle NON bloquante : doit passer en Silver et être comptée dans le rapport)
        {
            "key": "C100000010",
            "value": json.dumps({
                "transaction_id": 9910,
                "step": 2,
                "type": "TRANSFER",
                "amount": 50000.0,
                "nameOrig": "C100000010",
                "oldbalanceOrg": 50000.0,
                "newbalanceOrig": 50000.0,  # Le solde n'a pas bougé malgré le transfert (signal de fraude typique PaySim)
                "nameDest": "C900000010",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 1,
                "produced_at": now_iso,
            }),
            "desc": "Incohérence de solde (signal non bloquant -> Doit entrer en Silver)",
        },
    ]


def inject_bad_messages(topic: str, bootstrap_servers: str) -> None:
    """Publie directement les messages de test vers Kafka."""
    try:
        from confluent_kafka import Producer
    except ImportError:
        logger.error("Package 'confluent-kafka' requis. pip install confluent-kafka")
        sys.exit(1)

    producer = Producer({"bootstrap.servers": bootstrap_servers, "client.id": "bad-message-injector"})
    bad_messages = generate_bad_messages()

    logger.info("Injection de %d messages d'anomalie vers le topic '%s'...", len(bad_messages), topic)

    for item in bad_messages:
        key_bytes = item["key"].encode("utf-8")
        val_bytes = item["value"].encode("utf-8")
        logger.info("Envoi : %s", item["desc"])
        producer.produce(topic=topic, key=key_bytes, value=val_bytes)
        producer.poll(0)

    producer.flush(timeout=10.0)
    logger.info("Injection terminée avec succès.")


def parse_args():
    parser = argparse.ArgumentParser(description="Injecteur de messages d'anomalie pour tester Silver et la quarantaine")
    default_topic = os.getenv("KAFKA_TOPIC", "transactions")
    default_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    parser.add_argument("--topic", type=str, default=default_topic)
    parser.add_argument("--bootstrap-servers", type=str, default=default_servers)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    inject_bad_messages(topic=args.topic, bootstrap_servers=args.bootstrap_servers)

