"""Configuration idempotente de la réplication PostgreSQL et du connecteur Debezium CDC.

- Crée un rôle PostgreSQL dédié à la réplication (mot de passe lu dans .env, jamais affiché).
- Accorde SELECT uniquement sur les 5 tables autorisées : alerts, alert_events,
  escalations, escalation_events, notifications (JAMAIS analysts).
- Crée la publication logique sur ces 5 tables uniquement.
- Enregistre et vérifie le connecteur Debezium via l'API REST Kafka Connect.
"""

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, Mapping

from dotenv import load_dotenv
from psycopg import sql
import requests

from src.common.db import get_connection, validate_identifier

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensCDCSetup")

CDC_CAPTURED_TABLES = (
    "alerts",
    "alert_events",
    "escalations",
    "escalation_events",
    "notifications",
)
FORBIDDEN_CDC_TABLES = frozenset({"analysts"})


def render_connector_config(template_path: str, env: Mapping[str, str]) -> Dict[str, Any]:
    """Rend le modèle JSON Debezium à partir des variables d'environnement sans secret codé en dur."""
    raw = Path(template_path).read_text(encoding="utf-8")
    required = {
        "CDC_CONNECTOR_NAME": env.get("CDC_CONNECTOR_NAME", "fraudlens-postgres-cdc"),
        "CDC_PG_USER": env["CDC_PG_USER"],
        "CDC_PG_PASSWORD": env["CDC_PG_PASSWORD"],
        "POSTGRES_DB": env.get("POSTGRES_DB", "fraudlens"),
        "CDC_TOPIC_PREFIX": env.get("CDC_TOPIC_PREFIX", "fraudlens_cdc"),
        "CDC_PUBLICATION_NAME": env.get("CDC_PUBLICATION_NAME", "fraudlens_cdc_pub"),
        "CDC_SLOT_NAME": env.get("CDC_SLOT_NAME", "fraudlens_cdc_slot"),
    }
    if not required["CDC_PG_PASSWORD"] or required["CDC_PG_PASSWORD"] == "CHANGE_ME_CDC_PG_PASSWORD":
        raise ValueError("CDC_PG_PASSWORD doit être défini avec une valeur aléatoire réelle dans .env.")

    for key, val in required.items():
        raw = raw.replace(f"${{{key}}}", str(val))

    cfg = json.loads(raw)
    table_include = str(cfg.get("config", {}).get("table.include.list", ""))
    included = {part.strip().split(".")[-1] for part in table_include.split(",") if part.strip()}
    if FORBIDDEN_CDC_TABLES.intersection(included):
        raise ValueError("Sécurité RGPD : la table 'analysts' ne doit JAMAIS figurer dans table.include.list.")
    expected = set(CDC_CAPTURED_TABLES)
    if included != expected:
        raise ValueError(f"table.include.list inattendu : {sorted(included)} != {sorted(expected)}")
    return cfg


def setup_postgres_cdc_role_and_publication(
    *,
    dbname: str | None = None,
    cdc_user: str,
    cdc_password: str,
    publication_name: str,
) -> None:
    """Crée le rôle de réplication dédié et la publication logique (hors analysts)."""
    validate_identifier(cdc_user)
    validate_identifier(publication_name)
    if not cdc_password or cdc_password == "CHANGE_ME_CDC_PG_PASSWORD":
        raise ValueError("CDC_PG_PASSWORD invalide ou non initialisé.")

    with get_connection(dbname=dbname, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (cdc_user,))
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL("CREATE ROLE {} WITH LOGIN REPLICATION PASSWORD {};").format(
                        sql.Identifier(cdc_user),
                        sql.Literal(cdc_password),
                    )
                )
            else:
                cur.execute(
                    sql.SQL("ALTER ROLE {} WITH LOGIN REPLICATION PASSWORD {};").format(
                        sql.Identifier(cdc_user),
                        sql.Literal(cdc_password),
                    )
                )

            cur.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {};").format(sql.Identifier(cdc_user)))
            cur.execute(sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {};").format(sql.Identifier(cdc_user)))
            for tbl in CDC_CAPTURED_TABLES:
                validate_identifier(tbl)
                cur.execute(
                    sql.SQL("GRANT SELECT ON TABLE public.{} TO {};").format(
                        sql.Identifier(tbl),
                        sql.Identifier(cdc_user),
                    )
                )
                cur.execute(
                    sql.SQL("ALTER TABLE public.{} REPLICA IDENTITY FULL;").format(sql.Identifier(tbl))
                )
            cur.execute(sql.SQL("REVOKE ALL ON TABLE public.analysts FROM {};").format(sql.Identifier(cdc_user)))

            table_sql = sql.SQL(", ").join(
                sql.SQL("public.{}").format(sql.Identifier(t)) for t in CDC_CAPTURED_TABLES
            )
            cur.execute("SELECT 1 FROM pg_publication WHERE pubname = %s;", (publication_name,))
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL("CREATE PUBLICATION {} FOR TABLE {};").format(
                        sql.Identifier(publication_name),
                        table_sql,
                    )
                )
            else:
                cur.execute(
                    sql.SQL("ALTER PUBLICATION {} SET TABLE {};").format(
                        sql.Identifier(publication_name),
                        table_sql,
                    )
                )
    logger.info(
        "PostgreSQL CDC prêt : rôle=%s (REPLICATION, SELECT sur %s), publication=%s (analysts exclue).",
        cdc_user,
        ", ".join(CDC_CAPTURED_TABLES),
        publication_name,
    )


def register_debezium_connector(
    *,
    connect_url: str,
    connector_payload: Dict[str, Any],
    timeout_s: int = 90,
) -> Dict[str, Any]:
    """Attend Kafka Connect, crée/met à jour le connecteur Debezium et vérifie l'état RUNNING."""
    base = connect_url.rstrip("/")
    name = str(connector_payload["name"])
    config = dict(connector_payload["config"])

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = requests.get(f"{base}/connectors", timeout=3)
            if r.status_code == 200:
                break
        except Exception:
            pass
        time.sleep(2)
    else:
        raise TimeoutError(f"Kafka Connect indisponible après {timeout_s}s sur {base}")

    r_put = requests.put(f"{base}/connectors/{name}/config", json=config, timeout=15)
    if r_put.status_code not in (200, 201):
        raise RuntimeError(f"Échec enregistrement connecteur Debezium ({r_put.status_code}) : {r_put.text}")

    status_data: Dict[str, Any] = {}
    status_deadline = time.time() + 45
    while time.time() < status_deadline:
        rs = requests.get(f"{base}/connectors/{name}/status", timeout=5)
        if rs.status_code == 200:
            status_data = rs.json()
            conn_state = status_data.get("connector", {}).get("state")
            tasks = status_data.get("tasks", [])
            if conn_state == "RUNNING" and tasks and all(t.get("state") == "RUNNING" for t in tasks):
                logger.info("Connecteur Debezium '%s' RUNNING (tâches=%d).", name, len(tasks))
                return status_data
            if any(t.get("state") == "FAILED" for t in tasks) or conn_state == "FAILED":
                raise RuntimeError(f"Connecteur Debezium en échec : {json.dumps(status_data, ensure_ascii=False)}")
        time.sleep(2)

    raise TimeoutError(f"Connecteur Debezium non RUNNING après 45s : {json.dumps(status_data, ensure_ascii=False)}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Initialise le rôle PG CDC, la publication et le connecteur Debezium")
    parser.add_argument("--connector-template", default="docker/debezium/postgres-connector.json")
    parser.add_argument("--connect-url", default=os.getenv("CDC_CONNECT_URL", "http://localhost:8083"))
    args = parser.parse_args()

    cdc_user = os.getenv("CDC_PG_USER", "fraudlens_cdc")
    cdc_password = os.getenv("CDC_PG_PASSWORD", "")
    publication_name = os.getenv("CDC_PUBLICATION_NAME", "fraudlens_cdc_pub")

    setup_postgres_cdc_role_and_publication(
        cdc_user=cdc_user,
        cdc_password=cdc_password,
        publication_name=publication_name,
    )
    payload = render_connector_config(args.connector_template, os.environ)
    status_data = register_debezium_connector(connect_url=args.connect_url, connector_payload=payload)
    print(f"Connecteur '{payload['name']}' actif : {status_data.get('connector', {}).get('state')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
