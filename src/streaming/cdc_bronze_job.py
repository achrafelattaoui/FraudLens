"""Consommation CDC Debezium -> Delta Bronze CDC -> Reconstruction du Data Mart applicatif.

Remplace `sync_app_mart` comme chemin principal (tandis que `sync_app_mart` reste disponible
en secours) :
1. Lit les 5 topics CDC Debezium (alerts, alert_events, escalations, escalation_events,
   notifications — JAMAIS analysts) en Structured Streaming (--once ou continu).
2. Écrit les événements bruts avec `ingestion_timestamp` dans Delta Bronze CDC
   (`lakehouse/bronze/cdc/events`).
3. Reconstruit l'état courant par clé primaire (dernier événement ordonné par
   (source_ts_ms, partition, offset), suppressions `op == 'd'` prises en compte)
   et fusionne/supprime vers `lakehouse/gold/mart` (sans PII ni mot de passe).
"""

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import sys
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from dotenv import load_dotenv
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.db import get_connection
from src.mart.sync_app_mart import (
    FORBIDDEN_PII_COLUMNS,
    _merge_delta_df,
    _normalize_timestamps,
    get_app_mart_schemas,
    load_watermarks,
    refresh_app_mart_aggregates,
    save_watermarks,
    sync_access_log,
    sync_dim_analyst,
)
from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensCDCJob")

CDC_TABLE_MAP: Dict[str, Tuple[str, str, str]] = {
    "alerts": ("fact_alerts", "alert_id", "alerts"),
    "alert_events": ("fact_alert_events", "event_id", "alert_events"),
    "escalations": ("fact_escalations", "escalation_id", "escalations"),
    "escalation_events": ("fact_escalation_events", "event_id", "escalation_events"),
    "notifications": ("fact_notifications", "notification_id", "notifications"),
}
FORBIDDEN_CDC_TABLES = frozenset({"analysts"})


def parse_debezium_timestamp(val: Any) -> Optional[pd.Timestamp]:
    """Convertit un horodatage Debezium (ISO-8601, microsecondes ou millisecondes) en UTC Timestamp."""
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    if isinstance(val, (int, float)):
        iv = int(val)
        # Debezium adaptive_time_microseconds ou connect : µs > 1e14, ms > 1e11
        if abs(iv) >= 10**14:
            return pd.to_datetime(iv, unit="us", utc=True)
        if abs(iv) >= 10**11:
            return pd.to_datetime(iv, unit="ms", utc=True)
        return pd.to_datetime(iv, unit="s", utc=True)
    return pd.to_datetime(str(val), utc=True, errors="coerce")


def decode_debezium_envelope(raw_value: Any) -> Optional[Dict[str, Any]]:
    """Décode un message JSON Debezium (avec ou sans enveloppe `payload`) et ignore les tombstones."""
    if raw_value is None:
        return None
    text = str(raw_value).strip()
    if not text:
        return None
    parsed = json.loads(text)
    if not isinstance(parsed, dict):
        return None
    if "payload" in parsed and isinstance(parsed["payload"], dict):
        return parsed["payload"]
    return parsed


def extract_table_name(topic: str) -> str:
    """Extrait le nom de table depuis un topic Debezium `<prefix>.<schema>.<table>`."""
    return str(topic).split(".")[-1]


def reconstruct_table_state(
    events: Iterable[Dict[str, Any]],
    *,
    pk_col: str,
) -> Tuple[List[Dict[str, Any]], List[Any]]:
    """Reconstruit l'état courant à partir d'événements Debezium (dernier événement par PK, deletes inclus).

    Retourne (active_rows, deleted_pks).
    """
    latest_by_pk: Dict[Any, Tuple[Tuple[int, int, int], str, Dict[str, Any]]] = {}

    for ev in events:
        payload = ev.get("envelope")
        if payload is None:
            payload = decode_debezium_envelope(ev.get("value"))
        if not payload:
            continue

        op = str(payload.get("op") or "").lower()
        if op not in ("r", "c", "u", "d"):
            continue

        after = payload.get("after")
        before = payload.get("before")
        row = before if op == "d" else after
        if not isinstance(row, dict) or pk_col not in row or row[pk_col] is None:
            continue

        pk_val = row[pk_col]
        src_meta = payload.get("source") if isinstance(payload.get("source"), dict) else {}
        src_ts = int(src_meta.get("ts_ms") or payload.get("ts_ms") or 0)
        part = int(ev.get("partition") or 0)
        off = int(ev.get("offset") or 0)
        order_key = (src_ts, part, off)

        prev = latest_by_pk.get(pk_val)
        if prev is None or order_key >= prev[0]:
            latest_by_pk[pk_val] = (order_key, op, row)

    active_rows: List[Dict[str, Any]] = []
    deleted_pks: List[Any] = []
    for pk_val, (_, op, row) in latest_by_pk.items():
        if op == "d":
            deleted_pks.append(pk_val)
        else:
            active_rows.append(dict(row))
    return active_rows, deleted_pks


def _resolve_analyst_id(login_val: Any, login_to_id: Dict[str, int]) -> Optional[int]:
    if login_val is None or (isinstance(login_val, float) and pd.isna(login_val)):
        return None
    key = str(login_val).strip()
    if not key:
        return None
    return login_to_id.get(key)


def _transform_cdc_rows_for_mart(
    table_name: str,
    rows: List[Dict[str, Any]],
    login_to_id: Dict[str, int],
) -> pd.DataFrame:
    """Aligne les colonnes CDC Debezium sur le schéma exact du Data Mart applicatif (sans PII)."""
    if not rows:
        return pd.DataFrame()

    raw_df = pd.DataFrame(rows)
    if table_name == "alerts":
        out = pd.DataFrame({
            "alert_id": raw_df["alert_id"].astype("int64"),
            "transaction_id": raw_df["transaction_id"].astype("int64"),
            "customer_pseudo_id": raw_df["customer_pseudo_id"].astype(str),
            "type": raw_df["type"].astype(str),
            "amount": raw_df["amount"].astype(float),
            "score": raw_df["score"].astype(float),
            "decision": raw_df["decision"].astype(str),
            "status": raw_df["status"].astype(str),
            "priority": raw_df["priority"].astype("int64"),
            "analyst_id": [_resolve_analyst_id(v, login_to_id) for v in raw_df.get("analyst", [None] * len(raw_df))],
            "verdict": raw_df["verdict"] if "verdict" in raw_df else None,
            "verdict_at": [parse_debezium_timestamp(v) for v in raw_df.get("verdict_at", [None] * len(raw_df))],
            "model_version": raw_df["model_version"] if "model_version" in raw_df else None,
            "settings_version": raw_df["settings_version"] if "settings_version" in raw_df else None,
            "escalated": raw_df["escalated"].astype(bool) if "escalated" in raw_df else False,
            "produced_at": [parse_debezium_timestamp(v) for v in raw_df.get("produced_at", [None] * len(raw_df))],
            "scored_at": [parse_debezium_timestamp(v) for v in raw_df.get("scored_at", [None] * len(raw_df))],
            "created_at": [parse_debezium_timestamp(v) for v in raw_df["created_at"]],
            "updated_at": [parse_debezium_timestamp(v) for v in raw_df.get("updated_at", raw_df["created_at"])],
        })
        return _normalize_timestamps(out, ["verdict_at", "produced_at", "scored_at", "created_at", "updated_at"])

    if table_name == "alert_events":
        out = pd.DataFrame({
            "event_id": raw_df["event_id"].astype("int64"),
            "alert_id": raw_df["alert_id"].astype("int64"),
            "old_status": raw_df["old_status"] if "old_status" in raw_df else None,
            "new_status": raw_df["new_status"].astype(str),
            "analyst_id": [_resolve_analyst_id(v, login_to_id) for v in raw_df.get("analyst", [None] * len(raw_df))],
            "source": raw_df["source"].astype(str),
            "created_at": [parse_debezium_timestamp(v) for v in raw_df["created_at"]],
        })
        return _normalize_timestamps(out, ["created_at"])

    if table_name == "escalations":
        out = pd.DataFrame({
            "escalation_id": raw_df["escalation_id"].astype("int64"),
            "alert_id": raw_df["alert_id"].astype("int64"),
            "reported_by": raw_df["reported_by"].astype("int64"),
            "reason": raw_df["reason"].astype(str),
            "status": raw_df["status"].astype(str),
            "handled_by": raw_df["handled_by"] if "handled_by" in raw_df else None,
            "admin_decision": raw_df["admin_decision"] if "admin_decision" in raw_df else None,
            "created_at": [parse_debezium_timestamp(v) for v in raw_df["created_at"]],
            "handled_at": [parse_debezium_timestamp(v) for v in raw_df.get("handled_at", [None] * len(raw_df))],
            "updated_at": [parse_debezium_timestamp(v) for v in raw_df.get("updated_at", raw_df["created_at"])],
        })
        return _normalize_timestamps(out, ["created_at", "handled_at", "updated_at"])

    if table_name == "escalation_events":
        out = pd.DataFrame({
            "event_id": raw_df["event_id"].astype("int64"),
            "escalation_id": raw_df["escalation_id"].astype("int64"),
            "actor_analyst_id": raw_df["actor_analyst_id"] if "actor_analyst_id" in raw_df else None,
            "action": raw_df["action"].astype(str),
            "old_status": raw_df["old_status"] if "old_status" in raw_df else None,
            "new_status": raw_df["new_status"] if "new_status" in raw_df else None,
            "created_at": [parse_debezium_timestamp(v) for v in raw_df["created_at"]],
        })
        return _normalize_timestamps(out, ["created_at"])

    if table_name == "notifications":
        out = pd.DataFrame({
            "notification_id": raw_df["notification_id"].astype("int64"),
            "recipient_analyst_id": raw_df["recipient_analyst_id"].astype("int64"),
            "escalation_id": raw_df["escalation_id"] if "escalation_id" in raw_df else None,
            "type": raw_df["type"].astype(str),
            "created_at": [parse_debezium_timestamp(v) for v in raw_df["created_at"]],
            "read_at": [parse_debezium_timestamp(v) for v in raw_df.get("read_at", [None] * len(raw_df))],
        })
        return _normalize_timestamps(out, ["created_at", "read_at"])

    raise ValueError(f"Table CDC non supportée : {table_name!r}")


def _ensure_empty_delta_table(spark, target_path: str, schema) -> None:
    from delta.tables import DeltaTable

    if not os.path.exists(target_path) or not DeltaTable.isDeltaTable(spark, target_path):
        os.makedirs(os.path.dirname(target_path) or ".", exist_ok=True)
        spark.createDataFrame([], schema=schema).write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(target_path)


def _apply_deletes(spark, target_path: str, pk_col: str, deleted_pks: List[Any]) -> int:
    from delta.tables import DeltaTable

    if not deleted_pks or not os.path.exists(target_path) or not DeltaTable.isDeltaTable(spark, target_path):
        return 0
    dt = DeltaTable.forPath(spark, target_path)
    clean_pks = [int(x) for x in deleted_pks if x is not None]
    if not clean_pks:
        return 0
    dt.delete(F.col(pk_col).isin(clean_pks))
    return len(clean_pks)


def apply_cdc_events_to_mart(
    spark,
    batch_events: List[Dict[str, Any]],
    *,
    mart_dir: str,
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
) -> Dict[str, Any]:
    """Reconstruit l'état courant depuis les événements CDC Bronze et met à jour le Data Mart."""
    schemas = get_app_mart_schemas()
    wm_path = os.path.join(mart_dir, "_app_watermarks.json")
    watermarks = load_watermarks(wm_path)

    grouped: Dict[str, List[Dict[str, Any]]] = {t: [] for t in CDC_TABLE_MAP}
    for ev in batch_events:
        tbl = str(ev.get("table_name") or extract_table_name(ev.get("topic", "")))
        if tbl in FORBIDDEN_CDC_TABLES:
            raise RuntimeError("Sécurité RGPD : table 'analysts' interdite dans le flux CDC.")
        if tbl in grouped:
            grouped[tbl].append(ev)

    candidate_logins = sorted(
        {
            str(ev["payload"].get("analyst"))
            for tbl in ("alerts", "alert_events")
            for ev in grouped[tbl]
            if isinstance(ev.get("payload"), dict) and ev["payload"].get("analyst")
        }
    )
    login_to_id: Dict[str, int] = {}
    summary: Dict[str, Dict[str, int]] = {}
    with get_connection(dbname=dbname, search_path=search_path, role="batch") as conn:
        with conn.cursor() as cur:
            for lg in candidate_logins:
                cur.execute("SELECT resolve_analyst_id(%s) AS analyst_id;", (lg,))
                row = cur.fetchone()
                if row and row["analyst_id"] is not None:
                    login_to_id[lg] = int(row["analyst_id"])

        # Met à jour dim_analyst (sans PII) et fact_access_log
        sync_dim_analyst(spark, conn, mart_dir=mart_dir, watermarks=watermarks)
        sync_access_log(spark, conn, mart_dir=mart_dir, watermarks=watermarks)

        for pg_tbl, (mart_tbl, pk_col, _) in CDC_TABLE_MAP.items():
            _, schema = schemas[mart_tbl]
            target_path = os.path.join(mart_dir, mart_tbl)
            active_rows, deleted_pks = reconstruct_table_state(grouped[pg_tbl], pk_col=pk_col)

            upserts = 0
            deletes = 0
            if active_rows:
                mart_pdf = _transform_cdc_rows_for_mart(pg_tbl, active_rows, login_to_id)
                bad_cols = FORBIDDEN_PII_COLUMNS.intersection(mart_pdf.columns)
                if bad_cols:
                    raise RuntimeError(f"Gouvernance RGPD : colonnes interdites détectées : {sorted(bad_cols)}")
                upserts = _merge_delta_df(spark, mart_pdf, target_path, pk_col, schema=schema)
            else:
                _ensure_empty_delta_table(spark, target_path, schema)

            if deleted_pks:
                deletes = _apply_deletes(spark, target_path, pk_col, deleted_pks)

            summary[mart_tbl] = {"upserts": upserts, "deletes": deletes}

        cnt_aa, cnt_ae, _ = refresh_app_mart_aggregates(spark, conn, mart_dir=mart_dir)
        summary["agg_analyst_activity"] = {"upserts": cnt_aa, "deletes": 0}
        summary["agg_escalations_daily"] = {"upserts": cnt_ae, "deletes": 0}

    watermarks["cdc_mart_synced_at"] = datetime.now(timezone.utc).isoformat()
    save_watermarks(wm_path, watermarks)
    return {"summary": summary, "mart_synced_at": watermarks["cdc_mart_synced_at"]}


def process_cdc_microbatch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    bronze_cdc_path: str,
    mart_dir: str,
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
) -> None:
    """Traite un micro-lot CDC : écriture Delta Bronze CDC puis reconstruction vers Gold Mart."""
    if batch_df.rdd.isEmpty():
        return

    spark = batch_df.sparkSession
    enriched = (
        batch_df.withColumn("table_name", F.element_at(F.split(F.col("topic"), "\\."), -1))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("ingestion_date", F.to_date(F.col("ingestion_timestamp")))
    )

    forbidden_cnt = enriched.filter(F.col("table_name").isin(list(FORBIDDEN_CDC_TABLES))).count()
    if forbidden_cnt > 0:
        raise RuntimeError("Sécurité RGPD : événement interdit détecté pour la table 'analysts'.")

    # 1. Écriture brute dans Delta Bronze CDC (append + table_name)
    (
        enriched.write.format("delta")
        .mode("append")
        .partitionBy("table_name")
        .save(bronze_cdc_path)
    )

    # 2. Reconstruction état courant -> Gold App Mart
    rows = (
        enriched.select("topic", "table_name", "partition", "offset", "value", "kafka_timestamp", "ingestion_timestamp")
        .collect()
    )
    events = [r.asDict(recursive=True) for r in rows]
    res = apply_cdc_events_to_mart(
        spark,
        events,
        mart_dir=mart_dir,
        dbname=dbname,
        search_path=search_path,
    )
    logger.info("Micro-lot CDC %d traité (%d événements) : %s", batch_id, len(events), res["summary"])


def _ensure_cdc_topics(bootstrap_servers: str, topics: Sequence[str]) -> None:
    """Crée idempotemment les topics CDC manquants (tables initialement vides)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10.0).topics.keys())
    missing = [NewTopic(t, num_partitions=1, replication_factor=1) for t in topics if t not in existing]
    if not missing:
        return
    futures = admin.create_topics(missing)
    for topic, fut in futures.items():
        try:
            fut.result(timeout=10.0)
            logger.info("Topic CDC pré-créé (table initialement vide) : %s", topic)
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                logger.warning("Impossible de créer le topic CDC %s : %s", topic, exc)


def run_cdc_streaming(
    *,
    bootstrap_servers: str,
    topic_prefix: str,
    bronze_cdc_path: str,
    checkpoint_path: str,
    mart_dir: str,
    once: bool = True,
    interval: int = 2,
    starting_offsets: str = "earliest",
) -> None:
    """Démarre la consommation CDC Debezium -> Delta Bronze CDC -> Data Mart applicatif."""
    topics = [f"{topic_prefix}.public.{tbl}" for tbl in CDC_TABLE_MAP]
    _ensure_cdc_topics(bootstrap_servers, topics)
    spark = get_spark(app_name="FraudLens-CDC-Bronze", shuffle_partitions=4)
    topics_csv = ",".join(topics)
    logger.info("Lecture CDC Kafka (%s) : %s", bootstrap_servers, topics_csv)

    stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topics_csv)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )

    writer = (
        stream_df.writeStream.option("checkpointLocation", checkpoint_path)
        .foreachBatch(
            lambda df, bid: process_cdc_microbatch(
                df,
                bid,
                bronze_cdc_path=bronze_cdc_path,
                mart_dir=mart_dir,
            )
        )
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{interval} seconds")

    query = writer.start()
    query.awaitTermination()
    logger.info("Job CDC Bronze terminé.")


def parse_args():
    parser = argparse.ArgumentParser(description="Ingestion CDC Debezium -> Delta Bronze CDC -> Gold Mart")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic-prefix", default=os.getenv("CDC_TOPIC_PREFIX", "fraudlens_cdc"))
    parser.add_argument("--bronze-cdc-path", default=os.getenv("CDC_BRONZE_PATH", "lakehouse/bronze/cdc/events"))
    parser.add_argument("--checkpoint-path", default=os.getenv("CDC_CHECKPOINT_PATH", "lakehouse/_checkpoints/cdc_bronze"))
    parser.add_argument("--mart-dir", default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    parser.add_argument("--once", action="store_true", help="Mode availableNow puis arrêt.")
    parser.add_argument("--interval", type=int, default=2)
    parser.add_argument("--starting-offsets", default="earliest")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_cdc_streaming(
        bootstrap_servers=args.bootstrap_servers,
        topic_prefix=args.topic_prefix,
        bronze_cdc_path=args.bronze_cdc_path,
        checkpoint_path=args.checkpoint_path,
        mart_dir=args.mart_dir,
        once=args.once,
        interval=args.interval,
        starting_offsets=args.starting_offsets,
    )
