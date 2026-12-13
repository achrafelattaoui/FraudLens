"""Procédure d'effacement RGPD de bout en bout (`python -m src.governance.erase --customer-id <ID>`).

Sécurité stricte :
- N'affiche, ne journalise et ne persiste JAMAIS l'identifiant client en clair ni son
  pseudonyme HMAC (`pseudo`) : seule l'empreinte HMAC-SHA256 dédiée (`target_hash`, calculée
  via `ERASURE_HMAC_KEY`) est enregistrée dans `governance_events`.
- Supprime les données correspondantes dans Bronze (`transactions` JSON brut et
  `cdc/events`), Silver (`transactions`, `quarantine`), Gold (`features`, `scores`,
  `batch_scores`, `scores_reconciled`, `mart/*`), ainsi que PostgreSQL `mart.*`.
- Anonymise les alertes (`alerts.customer_pseudo_id`, `alerts.comment`) et les
  commentaires libres des signalements (`escalations.comment`, `escalations.admin_comment`),
  tout en conservant les journaux immuables (`alert_events`, `escalation_events`, sans
  commentaire libre).

Fondement et limites documentés :
- Base légale : la lutte contre la fraude (intérêt légitime / obligation légale) justifie
  une conservation limitée et la traçabilité d'audit immuable ; les commentaires libres
  sont purgés des tables modifiables et des événements CDC bruts Bronze, mais les journaux
  immuables PostgreSQL (`alert_events`, `escalation_events`) ne peuvent être réécrits par
  l'application (protégés par déclencheur SQL).
"""

import argparse
import hashlib
import hmac
import json
import os
from typing import Any, Dict, Iterable, List, Optional, Set

from dotenv import load_dotenv
from pyspark.sql import functions as F

from src.common.db import get_connection
from src.streaming.pseudonymization import pseudonymize_identifier
from src.streaming.spark_session import get_spark

load_dotenv()


def get_erasure_hmac_key() -> bytes:
    """Lit la clé HMAC-SHA256 dédiée à l'empreinte d'effacement (sans jamais l'afficher)."""
    raw = os.getenv("ERASURE_HMAC_KEY")
    if not raw or not raw.strip():
        raise ValueError("Variable d'environnement obligatoire manquante : ERASURE_HMAC_KEY")
    val = raw.strip()
    if val.startswith("CHANGE_ME"):
        raise ValueError("ERASURE_HMAC_KEY contient encore une valeur d'exemple : configurez une clé aléatoire.")
    return val.encode("utf-8")


def compute_erasure_target_hash(customer_id: str, erasure_key: Optional[bytes] = None) -> str:
    """Calcule l'empreinte HMAC-SHA256 dédiée d'un identifiant client pour governance_events."""
    key = erasure_key if erasure_key is not None else get_erasure_hmac_key()
    return hmac.new(key, customer_id.encode("utf-8"), hashlib.sha256).hexdigest()


def _require_erasure_marker(override: Optional[str] = None) -> str:
    if override is not None and override.strip():
        return override.strip()
    raw = os.getenv("RETENTION_ERASURE_MARKER")
    if not raw or not raw.strip():
        raise ValueError("Variable d'environnement obligatoire manquante : RETENTION_ERASURE_MARKER")
    return raw.strip()


def _get_vacuum_hours(override: Optional[float] = None) -> float:
    if override is not None:
        return float(override)
    raw = os.getenv("RETENTION_VACUUM_HOURS")
    if raw is None or not raw.strip():
        raise ValueError("Variable d'environnement obligatoire manquante : RETENTION_VACUUM_HOURS")
    return float(raw.strip())


def _delta_delete_where(spark, path: str, condition, *, vacuum_hours: float) -> int:
    """Supprime les lignes répondant à `condition` dans une table Delta et exécute VACUUM."""
    from delta.tables import DeltaTable

    if condition is None or not os.path.exists(path) or not DeltaTable.isDeltaTable(spark, path):
        return 0
    df = spark.read.format("delta").load(path)
    matched = int(df.filter(condition).count())
    if matched > 0:
        dt = DeltaTable.forPath(spark, path)
        dt.delete(condition)
        if vacuum_hours < 168.0:
            spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "false")
        spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
        spark.conf.set("spark.databricks.delta.snapshotPartitions", "4")
        dt.vacuum(float(vacuum_hours))
    return matched


def _collect_distinct_ints(df, col_name: str) -> Set[int]:
    if col_name not in df.columns:
        return set()
    rows = df.select(F.col(col_name)).where(F.col(col_name).isNotNull()).distinct().collect()
    out: Set[int] = set()
    for r in rows:
        try:
            out.add(int(r[0]))
        except (TypeError, ValueError):
            pass
    return out


def erase_customer(
    customer_id: str,
    *,
    lakehouse_dir: str = "lakehouse",
    actor: str = "erase.py",
    erasure_marker: Optional[str] = None,
    vacuum_hours: Optional[float] = None,
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    bi_schema: Optional[str] = None,
    spark=None,
) -> Dict[str, Any]:
    """Efface ou anonymise toutes les traces d'un client de bout en bout."""
    clean_id = (customer_id or "").strip()
    if not clean_id:
        raise ValueError("Identifiant client vide : impossible d'exécuter l'effacement RGPD.")

    marker = _require_erasure_marker(erasure_marker)
    vac_hours = _get_vacuum_hours(vacuum_hours)
    pseudo = pseudonymize_identifier(clean_id)
    if not pseudo:
        raise ValueError("Échec du calcul de pseudonyme HMAC pour l'effacement.")

    target_hash = compute_erasure_target_hash(clean_id)
    anon_pseudo = f"{marker}:{target_hash[:12]}"
    redacted_comment = f"[{marker}]"

    counts: Dict[str, int] = {}
    pg_tx_ids: Set[int] = set()
    pg_alert_ids: Set[int] = set()

    # 1. Identifier et anonymiser dans PostgreSQL (alerts, escalations) + nettoyer mart.* PG
    pg_schema = bi_schema or os.getenv("POSTGRES_BI_SCHEMA", "mart")
    with get_connection(dbname=dbname, search_path=search_path, role="batch") as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT alert_id, transaction_id FROM alerts WHERE customer_pseudo_id = %s;",
                    (pseudo,),
                )
                for row in cur.fetchall():
                    pg_alert_ids.add(int(row["alert_id"]))
                    if row["transaction_id"] is not None:
                        pg_tx_ids.add(int(row["transaction_id"]))

                cur.execute(
                    """
                    UPDATE alerts
                    SET customer_pseudo_id = %s,
                        comment = CASE WHEN comment IS NOT NULL THEN %s ELSE NULL END
                    WHERE customer_pseudo_id = %s;
                    """,
                    (anon_pseudo, redacted_comment, pseudo),
                )
                counts["pg_alerts_anonymized"] = int(cur.rowcount or 0)

                if pg_alert_ids:
                    cur.execute(
                        """
                        UPDATE escalations
                        SET comment = CASE WHEN comment IS NOT NULL THEN %s ELSE NULL END,
                            admin_comment = CASE WHEN admin_comment IS NOT NULL THEN %s ELSE NULL END
                        WHERE alert_id = ANY(%s);
                        """,
                        (redacted_comment, redacted_comment, sorted(pg_alert_ids)),
                    )
                    counts["pg_escalations_anonymized"] = int(cur.rowcount or 0)
                else:
                    counts["pg_escalations_anonymized"] = 0

                # Nettoyage optionnel des tables de restitution BI PostgreSQL (schéma mart)
                for pg_tbl, key_col, key_vals in [
                    ("fact_alerts", "customer_pseudo_id", [pseudo]),
                    ("customer_risk_summary", "customer_pseudo_id", [pseudo]),
                    ("dim_customer", "customer_key", [pseudo]),
                    ("fact_transactions", "customer_key", [pseudo]),
                ]:
                    cur.execute("SELECT to_regclass(%s) AS reg;", (f"{pg_schema}.{pg_tbl}",))
                    if cur.fetchone()["reg"] is not None:
                        cur.execute(
                            f"DELETE FROM {pg_schema}.{pg_tbl} WHERE {key_col} = ANY(%s);",
                            (key_vals,),
                        )
                        counts[f"pg_mart_{pg_tbl}_deleted"] = int(cur.rowcount or 0)

                if pg_alert_ids:
                    cur.execute("SELECT to_regclass(%s) AS reg;", (f"{pg_schema}.fact_escalations",))
                    if cur.fetchone()["reg"] is not None:
                        cur.execute(
                            f"DELETE FROM {pg_schema}.fact_escalations WHERE alert_id = ANY(%s);",
                            (sorted(pg_alert_ids),),
                        )
                        counts["pg_mart_fact_escalations_deleted"] = int(cur.rowcount or 0)

    # 2. Suppression physique dans Delta Lake (Bronze, Bronze CDC, Silver, Gold, Mart)
    own_spark = spark is None
    sp = spark or get_spark(app_name="FraudLens-RGPD-Erasure")
    try:
        from delta.tables import DeltaTable

        tx_ids: Set[int] = set(pg_tx_ids)
        alert_ids: Set[int] = set(pg_alert_ids)

        # Collecter tous les transaction_id associés dans Silver/Gold avant suppression
        silver_path = os.path.join(lakehouse_dir, "silver", "transactions")
        if os.path.exists(silver_path) and DeltaTable.isDeltaTable(sp, silver_path):
            sdf = sp.read.format("delta").load(silver_path)
            s_cond = F.lit(False)
            if "customer_pseudo_id" in sdf.columns:
                s_cond = s_cond | (F.col("customer_pseudo_id") == F.lit(pseudo))
            if "counterparty_pseudo_id" in sdf.columns:
                s_cond = s_cond | (F.col("counterparty_pseudo_id") == F.lit(pseudo))
            tx_ids.update(_collect_distinct_ints(sdf.filter(s_cond), "transaction_id"))

        features_path = os.path.join(lakehouse_dir, "gold", "features")
        if os.path.exists(features_path) and DeltaTable.isDeltaTable(sp, features_path):
            fdf = sp.read.format("delta").load(features_path)
            if "customer_pseudo_id" in fdf.columns:
                tx_ids.update(
                    _collect_distinct_ints(fdf.filter(F.col("customer_pseudo_id") == F.lit(pseudo)), "transaction_id")
                )

        # Collecter les alert_id éventuels présents dans Bronze CDC
        cdc_path = os.path.join(lakehouse_dir, "bronze", "cdc", "events")
        if os.path.exists(cdc_path) and DeltaTable.isDeltaTable(sp, cdc_path):
            cdf = sp.read.format("delta").load(cdc_path)
            pseudo_match = (
                (F.get_json_object(F.col("value"), "$.after.customer_pseudo_id") == F.lit(pseudo))
                | (F.get_json_object(F.col("value"), "$.payload.after.customer_pseudo_id") == F.lit(pseudo))
                | (F.get_json_object(F.col("value"), "$.before.customer_pseudo_id") == F.lit(pseudo))
                | (F.get_json_object(F.col("value"), "$.payload.before.customer_pseudo_id") == F.lit(pseudo))
            )
            cdc_alert_id = F.coalesce(
                F.get_json_object(F.col("value"), "$.after.alert_id"),
                F.get_json_object(F.col("value"), "$.payload.after.alert_id"),
                F.get_json_object(F.col("value"), "$.before.alert_id"),
                F.get_json_object(F.col("value"), "$.payload.before.alert_id"),
            ).cast("bigint")
            matched_cdc_alerts = cdf.filter(pseudo_match).select(cdc_alert_id.alias("aid")).where(F.col("aid").isNotNull()).collect()
            for r in matched_cdc_alerts:
                alert_ids.add(int(r["aid"]))

        tx_list = sorted(tx_ids)
        alert_list = sorted(alert_ids)

        # 2a. Bronze transactions (JSON brut avec nameOrig / nameDest en clair)
        bronze_tx_path = os.path.join(lakehouse_dir, "bronze", "transactions")
        if os.path.exists(bronze_tx_path) and DeltaTable.isDeltaTable(sp, bronze_tx_path):
            b_cond = (
                (F.col("key") == F.lit(clean_id))
                | (F.get_json_object(F.col("value"), "$.nameOrig") == F.lit(clean_id))
                | (F.get_json_object(F.col("value"), "$.nameDest") == F.lit(clean_id))
            )
            counts["delta_bronze_transactions"] = _delta_delete_where(sp, bronze_tx_path, b_cond, vacuum_hours=vac_hours)
        else:
            counts["delta_bronze_transactions"] = 0

        # 2b. Bronze CDC events (événements bruts alerts / alert_events / escalations / notifications)
        if os.path.exists(cdc_path) and DeltaTable.isDeltaTable(sp, cdc_path):
            cdc_alert_id_expr = F.coalesce(
                F.get_json_object(F.col("value"), "$.after.alert_id"),
                F.get_json_object(F.col("value"), "$.payload.after.alert_id"),
                F.get_json_object(F.col("value"), "$.before.alert_id"),
                F.get_json_object(F.col("value"), "$.payload.before.alert_id"),
            ).cast("bigint")
            cdc_cond = (
                (F.get_json_object(F.col("value"), "$.after.customer_pseudo_id") == F.lit(pseudo))
                | (F.get_json_object(F.col("value"), "$.payload.after.customer_pseudo_id") == F.lit(pseudo))
                | (F.get_json_object(F.col("value"), "$.before.customer_pseudo_id") == F.lit(pseudo))
                | (F.get_json_object(F.col("value"), "$.payload.before.customer_pseudo_id") == F.lit(pseudo))
            )
            if alert_list:
                cdc_cond = cdc_cond | cdc_alert_id_expr.isin(alert_list)
            counts["delta_bronze_cdc_events"] = _delta_delete_where(sp, cdc_path, cdc_cond, vacuum_hours=vac_hours)
        else:
            counts["delta_bronze_cdc_events"] = 0

        # 2c. Silver transactions & quarantine
        if os.path.exists(silver_path) and DeltaTable.isDeltaTable(sp, silver_path):
            sdf = sp.read.format("delta").load(silver_path)
            s_cond = F.lit(False)
            if "customer_pseudo_id" in sdf.columns:
                s_cond = s_cond | (F.col("customer_pseudo_id") == F.lit(pseudo))
            if "counterparty_pseudo_id" in sdf.columns:
                s_cond = s_cond | (F.col("counterparty_pseudo_id") == F.lit(pseudo))
            if tx_list and "transaction_id" in sdf.columns:
                s_cond = s_cond | F.col("transaction_id").isin(tx_list)
            counts["delta_silver_transactions"] = _delta_delete_where(sp, silver_path, s_cond, vacuum_hours=vac_hours)
        else:
            counts["delta_silver_transactions"] = 0

        quarantine_path = os.path.join(lakehouse_dir, "silver", "quarantine")
        if os.path.exists(quarantine_path) and DeltaTable.isDeltaTable(sp, quarantine_path):
            qdf = sp.read.format("delta").load(quarantine_path)
            q_cond = None
            for cname in ("customer_pseudo_id", "nameOrig", "nameDest"):
                if cname in qdf.columns:
                    val = pseudo if "pseudo" in cname else clean_id
                    c_part = F.col(cname) == F.lit(val)
                    q_cond = c_part if q_cond is None else (q_cond | c_part)
            for jcol in ("raw_payload", "raw_json", "record_json"):
                if jcol in qdf.columns:
                    j_part = (
                        (F.get_json_object(F.col(jcol), "$.nameOrig") == F.lit(clean_id))
                        | (F.get_json_object(F.col(jcol), "$.nameDest") == F.lit(clean_id))
                    )
                    q_cond = j_part if q_cond is None else (q_cond | j_part)
            counts["delta_silver_quarantine"] = _delta_delete_where(sp, quarantine_path, q_cond, vacuum_hours=vac_hours)
        else:
            counts["delta_silver_quarantine"] = 0

        # 2d. Gold & Mart Delta
        gold_specs = [
            ("delta_gold_features", os.path.join(lakehouse_dir, "gold", "features"), ["customer_pseudo_id"], True, False),
            ("delta_gold_scores", os.path.join(lakehouse_dir, "gold", "scores"), ["customer_pseudo_id"], True, False),
            ("delta_gold_batch_scores", os.path.join(lakehouse_dir, "gold", "batch_scores"), ["customer_pseudo_id"], True, False),
            ("delta_gold_scores_reconciled", os.path.join(lakehouse_dir, "gold", "scores_reconciled"), ["customer_pseudo_id"], True, False),
            ("delta_mart_dim_customer", os.path.join(lakehouse_dir, "gold", "mart", "dim_customer"), ["customer_key"], False, False),
            ("delta_mart_customer_risk_summary", os.path.join(lakehouse_dir, "gold", "mart", "customer_risk_summary"), ["customer_pseudo_id", "customer_key"], False, False),
            ("delta_mart_fact_transactions", os.path.join(lakehouse_dir, "gold", "mart", "fact_transactions"), ["customer_key", "customer_pseudo_id"], True, False),
            ("delta_mart_fact_alerts", os.path.join(lakehouse_dir, "gold", "mart", "fact_alerts"), ["customer_pseudo_id"], True, True),
            ("delta_mart_fact_escalations", os.path.join(lakehouse_dir, "gold", "mart", "fact_escalations"), [], False, True),
            ("delta_mart_fact_alert_events", os.path.join(lakehouse_dir, "gold", "mart", "fact_alert_events"), [], False, True),
        ]
        for stat_key, tpath, pseudo_cols, match_tx, match_alert in gold_specs:
            if not os.path.exists(tpath) or not DeltaTable.isDeltaTable(sp, tpath):
                counts[stat_key] = 0
                continue
            tdf = sp.read.format("delta").load(tpath)
            t_cond = None
            for pc in pseudo_cols:
                if pc in tdf.columns:
                    p_part = F.col(pc) == F.lit(pseudo)
                    t_cond = p_part if t_cond is None else (t_cond | p_part)
            if match_tx and tx_list and "transaction_id" in tdf.columns:
                tx_part = F.col("transaction_id").isin(tx_list)
                t_cond = tx_part if t_cond is None else (t_cond | tx_part)
            if match_alert and alert_list and "alert_id" in tdf.columns:
                al_part = F.col("alert_id").isin(alert_list)
                t_cond = al_part if t_cond is None else (t_cond | al_part)
            counts[stat_key] = _delta_delete_where(sp, tpath, t_cond, vacuum_hours=vac_hours)
    finally:
        if own_spark:
            sp.stop()

    # 3. Journaliser dans governance_events (SANS identifiant en clair ni pseudonyme HMAC)
    details = (
        "Effacement RGPD exécuté (empreinte HMAC-SHA256 dédiée ERASURE_HMAC_KEY uniquement). "
        "Fondement : prévention de la fraude (conservation limitée) ; "
        "Limites : alert_events et escalation_events restent immuables sans commentaire libre dans PostgreSQL."
    )
    with get_connection(dbname=dbname, search_path=search_path, role="batch") as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO governance_events (event_type, actor, mode, target_hash, affected_counts, details)
                    VALUES ('erasure', %s, 'apply', %s, %s::jsonb, %s)
                    RETURNING event_id, created_at;
                    """,
                    (actor, target_hash, json.dumps(counts), details),
                )
                row = cur.fetchone()

    return {
        "event_id": int(row["event_id"]),
        "target_hash": target_hash,
        "affected_counts": counts,
        "details": details,
    }


def parse_args():
    parser = argparse.ArgumentParser(description="Effacement RGPD de bout en bout FraudLens")
    parser.add_argument("--customer-id", required=True, help="Identifiant client en clair à effacer (jamais affiché).")
    parser.add_argument("--lakehouse-dir", default="lakehouse")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    res = erase_customer(args.customer_id, lakehouse_dir=args.lakehouse_dir)
    print(
        f"[OK] Effacement RGPD terminé (target_hash={res['target_hash']}, event_id={res['event_id']}) : "
        f"{json.dumps(res['affected_counts'], ensure_ascii=False)}"
    )
