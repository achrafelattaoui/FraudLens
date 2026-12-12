"""Synchronisation incrémentale et idempotente PostgreSQL -> Data Mart Delta Lake (`src/mart/sync_app_mart.py`).

Cette synchronisation par MERGE et filigrane (watermark) par table prépare le futur
remplacement par Debezium CDC (PostgreSQL wal_level=logical -> Kafka -> Delta).

Tables produites dans `lakehouse/gold/mart/` :
- `dim_analyst`            (analyst_id, role, active, created_at ; JAMAIS login/password_hash/tentatives/verrouillage)
- `fact_alerts`
- `fact_alert_events`
- `fact_escalations`
- `fact_escalation_events`
- `fact_notifications`
- `fact_access_log`
- `agg_analyst_activity`   (par analyst_id et par jour : traitées, confirmées, rejetées, délai moyen)
- `agg_escalations_daily`  (par jour)
"""

import argparse
import json
import logging
import os
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv
import pandas as pd

from src.common.db import get_connection

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("FraudLens-Sync-App-Mart")

FORBIDDEN_PII_COLUMNS = frozenset({
    "login",
    "password",
    "password_hash",
    "failed_attempts",
    "locked_until",
    "nameOrig",
    "nameDest",
})


def load_watermarks(wm_path: str) -> Dict[str, Any]:
    """Charge le fichier JSON des filigranes (watermarks) par table."""
    if not os.path.exists(wm_path):
        return {}
    with open(wm_path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_watermarks(wm_path: str, watermarks: Dict[str, Any]) -> None:
    """Sauvegarde les filigranes par table."""
    os.makedirs(os.path.dirname(wm_path) or ".", exist_ok=True)
    with open(wm_path, "w", encoding="utf-8") as f:
        json.dump(watermarks, f, indent=2, sort_keys=True)


def _merge_delta_df(spark, pdf: pd.DataFrame, target_path: str, pk_col: str, schema=None) -> int:
    """Écrit ou fusionne (MERGE) un DataFrame pandas dans une table Delta selon pk_col."""
    from delta.tables import DeltaTable

    if pdf.empty:
        if schema is not None and (not os.path.exists(target_path) or not DeltaTable.isDeltaTable(spark, target_path)):
            os.makedirs(os.path.dirname(target_path) or ".", exist_ok=True)
            empty_pdf = pd.DataFrame({f.name: pd.Series(dtype="object") for f in schema.fields})
            spark.createDataFrame(empty_pdf, schema=schema).write.format("delta").mode("overwrite").option(
                "overwriteSchema", "true"
            ).save(target_path)
        return 0
    bad_cols = FORBIDDEN_PII_COLUMNS.intersection(pdf.columns)
    if bad_cols:
        raise RuntimeError(f"Gouvernance RGPD : colonnes interdites détectées avant écriture Delta : {sorted(bad_cols)}")

    if schema is not None:
        from pyspark.sql.types import IntegerType, LongType

        clean_pdf = pdf.copy()
        for field in schema.fields:
            if field.name in clean_pdf.columns and isinstance(field.dataType, (LongType, IntegerType)):
                clean_pdf[field.name] = pd.Series(
                    [int(v) if pd.notna(v) else None for v in clean_pdf[field.name].tolist()],
                    index=clean_pdf.index,
                    dtype="object",
                )
        sdf = spark.createDataFrame(clean_pdf, schema=schema)
    else:
        sdf = spark.createDataFrame(pdf)
    os.makedirs(os.path.dirname(target_path) or ".", exist_ok=True)
    if not os.path.exists(target_path) or not DeltaTable.isDeltaTable(spark, target_path):
        sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)
    else:
        dt = DeltaTable.forPath(spark, target_path)
        if schema is not None:
            existing_fields = {f.name: f for f in dt.toDF().schema.fields}
            for field in schema.fields:
                ex_field = existing_fields.get(field.name)
                if ex_field is not None and (not ex_field.nullable) and field.nullable:
                    spark.sql(f"ALTER TABLE delta.`{target_path}` ALTER COLUMN {field.name} DROP NOT NULL")
        (
            dt.alias("tgt")
            .merge(sdf.alias("src"), f"tgt.{pk_col} = src.{pk_col}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    return int(len(pdf))


def _fetch_df(conn, sql: str, params: Tuple[Any, ...] = ()) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
        if not rows:
            cols = [desc.name for desc in cur.description] if cur.description else []
            return pd.DataFrame(columns=cols)
        return pd.DataFrame([dict(r) for r in rows])


def _normalize_timestamps(pdf: pd.DataFrame, ts_cols: List[str]) -> pd.DataFrame:
    if pdf.empty:
        return pdf
    out = pdf.copy()
    for c in ts_cols:
        if c in out.columns:
            out[c] = pd.to_datetime(out[c], utc=True, errors="coerce")
    return out


def get_app_mart_schemas() -> Dict[str, Tuple[str, Any]]:
    """Retourne {table_name: (pk_col, StructType)} partagé entre sync_app_mart et cdc_bronze_job."""
    from pyspark.sql.types import (
        BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType
    )

    return {
        "dim_analyst": (
            "analyst_id",
            StructType([
                StructField("analyst_id", LongType(), False),
                StructField("role", StringType(), False),
                StructField("active", BooleanType(), False),
                StructField("created_at", TimestampType(), False),
            ]),
        ),
        "fact_alerts": (
            "alert_id",
            StructType([
                StructField("alert_id", LongType(), False),
                StructField("transaction_id", LongType(), False),
                StructField("customer_pseudo_id", StringType(), False),
                StructField("type", StringType(), False),
                StructField("amount", DoubleType(), False),
                StructField("score", DoubleType(), False),
                StructField("decision", StringType(), False),
                StructField("status", StringType(), False),
                StructField("priority", IntegerType(), False),
                StructField("analyst_id", LongType(), True),
                StructField("verdict", StringType(), True),
                StructField("verdict_at", TimestampType(), True),
                StructField("model_version", StringType(), True),
                StructField("settings_version", IntegerType(), True),
                StructField("escalated", BooleanType(), False),
                StructField("produced_at", TimestampType(), True),
                StructField("scored_at", TimestampType(), True),
                StructField("created_at", TimestampType(), False),
                StructField("updated_at", TimestampType(), False),
            ]),
        ),
        "fact_alert_events": (
            "event_id",
            StructType([
                StructField("event_id", LongType(), False),
                StructField("alert_id", LongType(), False),
                StructField("old_status", StringType(), True),
                StructField("new_status", StringType(), False),
                StructField("analyst_id", LongType(), True),
                StructField("source", StringType(), False),
                StructField("created_at", TimestampType(), False),
            ]),
        ),
        "fact_escalations": (
            "escalation_id",
            StructType([
                StructField("escalation_id", LongType(), False),
                StructField("alert_id", LongType(), False),
                StructField("reported_by", LongType(), False),
                StructField("reason", StringType(), False),
                StructField("status", StringType(), False),
                StructField("handled_by", LongType(), True),
                StructField("admin_decision", StringType(), True),
                StructField("created_at", TimestampType(), False),
                StructField("handled_at", TimestampType(), True),
                StructField("updated_at", TimestampType(), False),
            ]),
        ),
        "fact_escalation_events": (
            "event_id",
            StructType([
                StructField("event_id", LongType(), False),
                StructField("escalation_id", LongType(), False),
                StructField("actor_analyst_id", LongType(), True),
                StructField("action", StringType(), False),
                StructField("old_status", StringType(), True),
                StructField("new_status", StringType(), True),
                StructField("created_at", TimestampType(), False),
            ]),
        ),
        "fact_notifications": (
            "notification_id",
            StructType([
                StructField("notification_id", LongType(), False),
                StructField("recipient_analyst_id", LongType(), False),
                StructField("escalation_id", LongType(), True),
                StructField("type", StringType(), False),
                StructField("created_at", TimestampType(), False),
                StructField("read_at", TimestampType(), True),
            ]),
        ),
        "fact_access_log": (
            "log_id",
            StructType([
                StructField("log_id", LongType(), False),
                StructField("analyst_id", LongType(), True),
                StructField("action", StringType(), False),
                StructField("resource", StringType(), False),
                StructField("result", StringType(), False),
                StructField("created_at", TimestampType(), False),
            ]),
        ),
    }


def sync_dim_analyst(spark, conn, *, mart_dir: str, watermarks: Dict[str, Any]) -> int:
    """Synchronise dim_analyst (sans PII/hash) vers Delta."""
    _, dim_schema = get_app_mart_schemas()["dim_analyst"]
    dim_analyst_pdf = _fetch_df(
        conn,
        "SELECT analyst_id, role, active, created_at FROM analysts ORDER BY analyst_id ASC;",
    )
    dim_analyst_pdf = _normalize_timestamps(dim_analyst_pdf, ["created_at"])
    cnt = _merge_delta_df(
        spark, dim_analyst_pdf, os.path.join(mart_dir, "dim_analyst"), "analyst_id", schema=dim_schema
    )
    if not dim_analyst_pdf.empty:
        watermarks["dim_analyst"] = int(dim_analyst_pdf["analyst_id"].max())
    return cnt


def sync_access_log(spark, conn, *, mart_dir: str, watermarks: Dict[str, Any]) -> int:
    """Synchronise fact_access_log vers Delta de façon incrémentale."""
    _, fact_al_schema = get_app_mart_schemas()["fact_access_log"]
    al_wm = int(watermarks.get("fact_access_log", 0))
    fact_al_pdf = _fetch_df(
        conn,
        """
        SELECT log_id, analyst_id, action, resource, result, created_at
        FROM access_log
        WHERE log_id > %s
        ORDER BY log_id ASC;
        """,
        (al_wm,),
    )
    fact_al_pdf = _normalize_timestamps(fact_al_pdf, ["created_at"])
    cnt = _merge_delta_df(
        spark, fact_al_pdf, os.path.join(mart_dir, "fact_access_log"), "log_id", schema=fact_al_schema
    )
    if not fact_al_pdf.empty:
        watermarks["fact_access_log"] = int(fact_al_pdf["log_id"].max())
    return cnt


def refresh_app_mart_aggregates(spark, conn, *, mart_dir: str) -> Tuple[int, int, pd.DataFrame]:
    """Recalcule agg_analyst_activity et agg_escalations_daily dans mart_dir."""
    agg_analyst_pdf = _fetch_df(
        conn,
        """
        WITH taken AS (
            SELECT alert_id, MIN(created_at) AS taken_at
            FROM alert_events
            WHERE new_status = 'en_cours'
            GROUP BY alert_id
        )
        SELECT
            an.analyst_id,
            DATE(COALESCE(a.verdict_at, a.created_at)) AS activity_day,
            COUNT(*) FILTER (WHERE a.status IN ('confirmée', 'rejetée')) AS traitees,
            COUNT(*) FILTER (WHERE a.status = 'confirmée') AS confirmees,
            COUNT(*) FILTER (WHERE a.status = 'rejetée') AS rejetees,
            AVG(EXTRACT(EPOCH FROM (a.verdict_at - t.taken_at)))
                FILTER (WHERE a.verdict_at IS NOT NULL AND t.taken_at IS NOT NULL) AS delai_moyen_s
        FROM alerts a
        JOIN analysts an ON an.login = a.analyst
        LEFT JOIN taken t ON t.alert_id = a.alert_id
        WHERE a.status IN ('confirmée', 'rejetée')
        GROUP BY an.analyst_id, DATE(COALESCE(a.verdict_at, a.created_at))
        ORDER BY activity_day DESC, an.analyst_id ASC;
        """,
    )
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    agg_analyst_schema = StructType([
        StructField("analyst_id", LongType(), False),
        StructField("activity_day", StringType(), False),
        StructField("traitees", LongType(), False),
        StructField("confirmees", LongType(), False),
        StructField("rejetees", LongType(), False),
        StructField("delai_moyen_s", DoubleType(), True),
    ])
    agg_analyst_path = os.path.join(mart_dir, "agg_analyst_activity")
    os.makedirs(agg_analyst_path, exist_ok=True)
    if agg_analyst_pdf.empty:
        agg_analyst_pdf = pd.DataFrame({
            "analyst_id": pd.Series(dtype="int64"),
            "activity_day": pd.Series(dtype="object"),
            "traitees": pd.Series(dtype="int64"),
            "confirmees": pd.Series(dtype="int64"),
            "rejetees": pd.Series(dtype="int64"),
            "delai_moyen_s": pd.Series(dtype="float64"),
        })
    else:
        agg_analyst_pdf["activity_day"] = agg_analyst_pdf["activity_day"].astype(str)
        agg_analyst_pdf["delai_moyen_s"] = agg_analyst_pdf["delai_moyen_s"].astype(float)
    spark.createDataFrame(agg_analyst_pdf, schema=agg_analyst_schema).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(agg_analyst_path)

    agg_esc_pdf = _fetch_df(
        conn,
        """
        SELECT
            DATE(created_at) AS escalation_day,
            COUNT(*) AS nb_escalations,
            COUNT(*) FILTER (WHERE reason = 'fraude_confirmée') AS fraude_confirmee,
            COUNT(*) FILTER (WHERE reason = 'signalement_manuel') AS signalement_manuel,
            COUNT(*) FILTER (WHERE status = 'traitée') AS traitees,
            COUNT(*) FILTER (WHERE status IN ('reçue', 'en_traitement')) AS en_attente
        FROM escalations
        GROUP BY DATE(created_at)
        ORDER BY escalation_day DESC;
        """,
    )
    agg_esc_schema = StructType([
        StructField("escalation_day", StringType(), False),
        StructField("nb_escalations", LongType(), False),
        StructField("fraude_confirmee", LongType(), False),
        StructField("signalement_manuel", LongType(), False),
        StructField("traitees", LongType(), False),
        StructField("en_attente", LongType(), False),
    ])
    agg_esc_path = os.path.join(mart_dir, "agg_escalations_daily")
    if agg_esc_pdf.empty:
        agg_esc_pdf = pd.DataFrame({
            "escalation_day": pd.Series(dtype="object"),
            "nb_escalations": pd.Series(dtype="int64"),
            "fraude_confirmee": pd.Series(dtype="int64"),
            "signalement_manuel": pd.Series(dtype="int64"),
            "traitees": pd.Series(dtype="int64"),
            "en_attente": pd.Series(dtype="int64"),
        })
    else:
        agg_esc_pdf["escalation_day"] = agg_esc_pdf["escalation_day"].astype(str)
    spark.createDataFrame(agg_esc_pdf, schema=agg_esc_schema).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(agg_esc_path)
    return int(len(agg_analyst_pdf)), int(len(agg_esc_pdf)), agg_analyst_pdf


def sync_app_mart(
    *,
    mart_dir: str = "lakehouse/gold/mart",
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    spark=None,
) -> Dict[str, Any]:
    """Synchronise de façon incrémentale et idempotente les tables applicatives PostgreSQL vers Delta."""
    from delta.tables import DeltaTable
    from src.streaming.spark_session import get_spark

    spark = spark or get_spark(app_name="FraudLens-Sync-App-Mart")
    wm_path = os.path.join(mart_dir, "_app_watermarks.json")
    watermarks = load_watermarks(wm_path)
    merged_counts: Dict[str, int] = {}

    with get_connection(dbname=dbname, search_path=search_path) as conn:
        schemas = get_app_mart_schemas()
        # 1. dim_analyst (JAMAIS login, password_hash, failed_attempts, locked_until)
        merged_counts["dim_analyst"] = sync_dim_analyst(spark, conn, mart_dir=mart_dir, watermarks=watermarks)

        # 2. fact_alerts (modifiable -> filigrane updated_at + MERGE)
        _, fact_alerts_schema = schemas["fact_alerts"]
        alerts_wm = watermarks.get("fact_alerts_updated_at")
        if alerts_wm:
            fact_alerts_pdf = _fetch_df(
                conn,
                """
                SELECT a.alert_id, a.transaction_id, a.customer_pseudo_id, a.type, a.amount,
                       a.score, a.decision, a.status, a.priority, an.analyst_id,
                       a.verdict, a.verdict_at, a.model_version, a.settings_version,
                       a.escalated, a.produced_at, a.scored_at, a.created_at, a.updated_at
                FROM alerts a
                LEFT JOIN analysts an ON an.login = a.analyst
                WHERE a.updated_at > %s
                ORDER BY a.alert_id ASC;
                """,
                (alerts_wm,),
            )
        else:
            fact_alerts_pdf = _fetch_df(
                conn,
                """
                SELECT a.alert_id, a.transaction_id, a.customer_pseudo_id, a.type, a.amount,
                       a.score, a.decision, a.status, a.priority, an.analyst_id,
                       a.verdict, a.verdict_at, a.model_version, a.settings_version,
                       a.escalated, a.produced_at, a.scored_at, a.created_at, a.updated_at
                FROM alerts a
                LEFT JOIN analysts an ON an.login = a.analyst
                ORDER BY a.alert_id ASC;
                """,
            )
        fact_alerts_pdf = _normalize_timestamps(
            fact_alerts_pdf, ["verdict_at", "produced_at", "scored_at", "created_at", "updated_at"]
        )
        merged_counts["fact_alerts"] = _merge_delta_df(
            spark, fact_alerts_pdf, os.path.join(mart_dir, "fact_alerts"), "alert_id", schema=fact_alerts_schema
        )
        if not fact_alerts_pdf.empty:
            watermarks["fact_alerts"] = int(fact_alerts_pdf["alert_id"].max())
            watermarks["fact_alerts_updated_at"] = fact_alerts_pdf["updated_at"].max().isoformat()

        # 3. fact_alert_events (immuable -> filigrane event_id)
        ev_wm = int(watermarks.get("fact_alert_events", 0))
        _, fact_ev_schema = schemas["fact_alert_events"]
        fact_ev_pdf = _fetch_df(
            conn,
            """
            SELECT e.event_id, e.alert_id, e.old_status, e.new_status,
                   an.analyst_id, e.source, e.created_at
            FROM alert_events e
            LEFT JOIN analysts an ON an.login = e.analyst
            WHERE e.event_id > %s
            ORDER BY e.event_id ASC;
            """,
            (ev_wm,),
        )
        fact_ev_pdf = _normalize_timestamps(fact_ev_pdf, ["created_at"])
        merged_counts["fact_alert_events"] = _merge_delta_df(
            spark, fact_ev_pdf, os.path.join(mart_dir, "fact_alert_events"), "event_id", schema=fact_ev_schema
        )
        if not fact_ev_pdf.empty:
            watermarks["fact_alert_events"] = int(fact_ev_pdf["event_id"].max())

        # 4. fact_escalations (modifiable -> filigrane updated_at + MERGE)
        _, fact_esc_schema = schemas["fact_escalations"]
        esc_wm = watermarks.get("fact_escalations_updated_at")
        if esc_wm:
            fact_esc_pdf = _fetch_df(
                conn,
                """
                SELECT escalation_id, alert_id, reported_by, reason, status,
                       handled_by, admin_decision, created_at, handled_at, updated_at
                FROM escalations
                WHERE updated_at > %s
                ORDER BY escalation_id ASC;
                """,
                (esc_wm,),
            )
        else:
            fact_esc_pdf = _fetch_df(
                conn,
                """
                SELECT escalation_id, alert_id, reported_by, reason, status,
                       handled_by, admin_decision, created_at, handled_at, updated_at
                FROM escalations
                ORDER BY escalation_id ASC;
                """,
            )
        fact_esc_pdf = _normalize_timestamps(fact_esc_pdf, ["created_at", "handled_at", "updated_at"])
        merged_counts["fact_escalations"] = _merge_delta_df(
            spark, fact_esc_pdf, os.path.join(mart_dir, "fact_escalations"), "escalation_id", schema=fact_esc_schema
        )
        if not fact_esc_pdf.empty:
            watermarks["fact_escalations"] = int(fact_esc_pdf["escalation_id"].max())
            watermarks["fact_escalations_updated_at"] = fact_esc_pdf["updated_at"].max().isoformat()

        # 5. fact_escalation_events (immuable -> filigrane event_id)
        ee_wm = int(watermarks.get("fact_escalation_events", 0))
        _, fact_ee_schema = schemas["fact_escalation_events"]
        fact_ee_pdf = _fetch_df(
            conn,
            """
            SELECT event_id, escalation_id, actor_analyst_id, action,
                   old_status, new_status, created_at
            FROM escalation_events
            WHERE event_id > %s
            ORDER BY event_id ASC;
            """,
            (ee_wm,),
        )
        fact_ee_pdf = _normalize_timestamps(fact_ee_pdf, ["created_at"])
        merged_counts["fact_escalation_events"] = _merge_delta_df(
            spark, fact_ee_pdf, os.path.join(mart_dir, "fact_escalation_events"), "event_id", schema=fact_ee_schema
        )
        if not fact_ee_pdf.empty:
            watermarks["fact_escalation_events"] = int(fact_ee_pdf["event_id"].max())

        # 6. fact_notifications
        _, fact_notif_schema = schemas["fact_notifications"]
        fact_notif_pdf = _fetch_df(
            conn,
            """
            SELECT notification_id, recipient_analyst_id, escalation_id, type, created_at, read_at
            FROM notifications
            ORDER BY notification_id ASC;
            """,
        )
        fact_notif_pdf = _normalize_timestamps(fact_notif_pdf, ["created_at", "read_at"])
        merged_counts["fact_notifications"] = _merge_delta_df(
            spark, fact_notif_pdf, os.path.join(mart_dir, "fact_notifications"), "notification_id", schema=fact_notif_schema
        )
        if not fact_notif_pdf.empty:
            watermarks["fact_notifications"] = int(fact_notif_pdf["notification_id"].max())

        # 7. fact_access_log (immuable -> filigrane log_id)
        merged_counts["fact_access_log"] = sync_access_log(spark, conn, mart_dir=mart_dir, watermarks=watermarks)

        # 8 & 9. agg_analyst_activity et agg_escalations_daily
        cnt_aa, cnt_ae, agg_analyst_pdf = refresh_app_mart_aggregates(spark, conn, mart_dir=mart_dir)
        merged_counts["agg_analyst_activity"] = cnt_aa
        merged_counts["agg_escalations_daily"] = cnt_ae

    save_watermarks(wm_path, watermarks)

    table_totals: Dict[str, int] = {}
    for tbl in (
        "dim_analyst",
        "fact_alerts",
        "fact_alert_events",
        "fact_escalations",
        "fact_escalation_events",
        "fact_notifications",
        "fact_access_log",
        "agg_analyst_activity",
        "agg_escalations_daily",
    ):
        p = os.path.join(mart_dir, tbl)
        table_totals[tbl] = spark.read.format("delta").load(p).count() if DeltaTable.isDeltaTable(spark, p) else 0

    print("\n--- SYNCHRONISATION DATA MART APPLICATIF (PostgreSQL -> Delta) ---")
    for tbl, tot in table_totals.items():
        print(f"• {tbl:<24} : total={tot:,} (lignes traitées sur ce run={merged_counts.get(tbl, 0):,})")
    if not agg_analyst_pdf.empty:
        print("\n--- agg_analyst_activity ---")
        print(agg_analyst_pdf.to_string(index=False))

    return {"merged_counts": merged_counts, "table_totals": table_totals, "watermarks": watermarks}


def parse_args():
    parser = argparse.ArgumentParser(description="Synchronisation incrémentale PostgreSQL -> Data Mart Delta")
    parser.add_argument("--mart-dir", type=str, default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    sync_app_mart(mart_dir=args.mart_dir)
