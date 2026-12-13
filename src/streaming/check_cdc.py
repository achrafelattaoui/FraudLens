"""Contrôle complet de la chaîne CDC Debezium -> Delta Bronze -> Data Mart applicatif.

Vérifie ([OK] / [ÉCHEC], code de sortie non nul en cas d'erreur) :
- Rôle PostgreSQL et publication logique limités aux 5 tables (analysts exclue).
- Connecteur Debezium actif (RUNNING) sans analysts ni secret.
- Delta Bronze CDC présente avec horodatage d'ingestion et sans donnée secrète.
- Comptes du Data Mart identiques à PostgreSQL et aucune colonne PII/secrète.
- Présence d'un changement côté API dans le mart et mesure du délai de propagation.
"""

import argparse
from datetime import datetime, timezone
import json
import os
import sys
from typing import Any, Dict, Optional

from dotenv import load_dotenv
import requests

from src.common.db import get_connection
from src.mart.check_app_mart import check_app_mart
from src.mart.sync_app_mart import FORBIDDEN_PII_COLUMNS, load_watermarks
from src.streaming.cdc_bronze_job import (
    CDC_TABLE_MAP,
    FORBIDDEN_CDC_TABLES,
    decode_debezium_envelope,
    parse_debezium_timestamp,
)
from src.streaming.cdc_setup import CDC_CAPTURED_TABLES
from src.streaming.spark_session import get_spark

load_dotenv()


def check_cdc(
    *,
    bronze_cdc_path: str = "lakehouse/bronze/cdc/events",
    mart_dir: str = "lakehouse/gold/mart",
    connect_url: str = "http://localhost:8083",
    connector_name: str = "fraudlens-postgres-cdc",
    publication_name: str = "fraudlens_cdc_pub",
    cdc_user: str = "fraudlens_cdc",
    verify_alert_id: Optional[int] = None,
    expected_status: Optional[str] = None,
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    skip_connect_http: bool = False,
    spark=None,
) -> int:
    """Exécute les contrôles CDC de bout en bout et retourne 0 si tout réussit, 1 sinon."""
    from delta.tables import DeltaTable

    spark = spark or get_spark(app_name="FraudLens-Check-CDC", shuffle_partitions=2)
    failures = 0

    def _ok(msg: str) -> None:
        print(f"[OK] {msg}")

    def _fail(msg: str) -> None:
        nonlocal failures
        failures += 1
        print(f"[ÉCHEC] {msg}")

    print("\n" + "=" * 90)
    print("CONTRÔLE CDC DEBEZIUM : POSTGRESQL -> KAFKA CONNECT -> DELTA BRONZE -> GOLD MART")
    print("=" * 90)

    # 1. Publication et privilèges PostgreSQL (hors analysts)
    with get_connection(dbname=dbname, search_path=search_path, role="batch") as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT tablename FROM pg_publication_tables WHERE pubname = %s ORDER BY tablename;",
                (publication_name,),
            )
            pub_tables = [str(r["tablename"]) for r in cur.fetchall()]
            if not pub_tables:
                _fail(f"Publication PostgreSQL '{publication_name}' absente ou vide.")
            elif FORBIDDEN_CDC_TABLES.intersection(pub_tables):
                _fail(f"Sécurité : table interdite dans la publication '{publication_name}' : {pub_tables}")
            elif set(pub_tables) == set(CDC_CAPTURED_TABLES):
                _ok(f"Publication '{publication_name}' limitée aux 5 tables autorisées (analysts exclue).")
            else:
                _fail(f"Tables inattendues dans '{publication_name}' : {pub_tables}")

            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (cdc_user,))
            if cur.fetchone() is None:
                _fail(f"Rôle PostgreSQL CDC '{cdc_user}' introuvable.")
            else:
                cur.execute(
                    "SELECT has_table_privilege(%s, 'public.analysts', 'SELECT') AS has_sel;",
                    (cdc_user,),
                )
                has_sel = bool(cur.fetchone()["has_sel"])
                if has_sel:
                    _fail(f"Sécurité : le rôle '{cdc_user}' a accès SELECT sur 'analysts' !")
                else:
                    _ok(f"Rôle '{cdc_user}' sans aucun accès sur 'analysts'.")

    # 2. Connecteur Debezium REST API
    if not skip_connect_http:
        base = connect_url.rstrip("/")
        try:
            rs = requests.get(f"{base}/connectors/{connector_name}/status", timeout=5)
            rc = requests.get(f"{base}/connectors/{connector_name}/config", timeout=5)
            if rs.status_code != 200 or rc.status_code != 200:
                _fail(f"Connecteur Debezium '{connector_name}' indisponible ({rs.status_code}).")
            else:
                st_data = rs.json()
                cfg_data = rc.json()
                c_state = st_data.get("connector", {}).get("state")
                t_states = [t.get("state") for t in st_data.get("tasks", [])]
                if c_state == "RUNNING" and t_states and all(s == "RUNNING" for s in t_states):
                    _ok(f"Connecteur Debezium '{connector_name}' RUNNING ({len(t_states)} tâche(s)).")
                else:
                    _fail(f"Connecteur Debezium '{connector_name}' non RUNNING : {st_data}")

                tbl_inc = str(cfg_data.get("table.include.list", ""))
                if "analysts" in tbl_inc:
                    _fail("Sécurité : 'analysts' détectée dans table.include.list !")
                else:
                    _ok("Configuration Debezium : 'analysts' absente de table.include.list.")
        except Exception as exc:
            _fail(f"Erreur requête Kafka Connect ({base}) : {exc}")

    # 3. Delta Bronze CDC
    if not os.path.exists(bronze_cdc_path) or not DeltaTable.isDeltaTable(spark, bronze_cdc_path):
        _fail(f"Table Delta Bronze CDC absente : {bronze_cdc_path}")
    else:
        bronze_df = spark.read.format("delta").load(bronze_cdc_path)
        b_cnt = bronze_df.count()
        if "ingestion_timestamp" not in bronze_df.columns:
            _fail("Colonne 'ingestion_timestamp' absente de Delta Bronze CDC.")
        else:
            null_ts = bronze_df.filter(bronze_df["ingestion_timestamp"].isNull()).count()
            if null_ts == 0 and b_cnt > 0:
                _ok(f"Delta Bronze CDC présente : {b_cnt:,} événements bruts avec ingestion_timestamp.")
            else:
                _fail(f"Delta Bronze CDC invalide (total={b_cnt}, ingestion_timestamp null={null_ts}).")

        analysts_cnt = bronze_df.filter(bronze_df["table_name"] == "analysts").count()
        pw_hits = bronze_df.filter(bronze_df["value"].contains("password_hash")).count()
        if analysts_cnt == 0 and pw_hits == 0:
            _ok("Sécurité Bronze CDC : 0 événement 'analysts' et 0 mention de 'password_hash'.")
        else:
            _fail(f"Sécurité Bronze CDC compromise : analysts={analysts_cnt}, password_hash={pw_hits}.")

    # 4. Cohérence comptes PostgreSQL vs Gold Mart (5 tables CDC) + RGPD
    with get_connection(dbname=dbname, search_path=search_path, role="batch") as conn:
        with conn.cursor() as cur:
            for _, (mart_tbl, _, pg_tbl) in CDC_TABLE_MAP.items():
                cur.execute(f"SELECT COUNT(*) AS cnt FROM {pg_tbl};")
                pg_cnt = int(cur.fetchone()["cnt"])
                mp = os.path.join(mart_dir, mart_tbl)
                if not os.path.exists(mp) or not DeltaTable.isDeltaTable(spark, mp):
                    _fail(f"Table mart manquante : {mp}")
                    continue
                mdf = spark.read.format("delta").load(mp)
                mcnt = mdf.count()
                if mcnt == pg_cnt:
                    _ok(f"CDC Mart {mart_tbl} == PostgreSQL {pg_tbl} ({mcnt:,} lignes).")
                else:
                    _fail(f"CDC Mart {mart_tbl} ({mcnt:,}) != PostgreSQL {pg_tbl} ({pg_cnt:,}).")

                bad_cols = FORBIDDEN_PII_COLUMNS.intersection(mdf.columns)
                if bad_cols:
                    _fail(f"RGPD {mart_tbl} : colonnes interdites présentes : {sorted(bad_cols)}")

            # 5. Vérification changement API & mesure du délai CDC
            wm = load_watermarks(os.path.join(mart_dir, "_app_watermarks.json"))
            mart_synced_ts = parse_debezium_timestamp(wm.get("cdc_mart_synced_at"))

            if verify_alert_id is not None:
                cur.execute("SELECT status, updated_at FROM alerts WHERE alert_id = %s;", (int(verify_alert_id),))
                pg_row = cur.fetchone()
                if pg_row is None:
                    _fail(f"Alerte {verify_alert_id} introuvable dans PostgreSQL.")
                else:
                    fa_rows = (
                        spark.read.format("delta")
                        .load(os.path.join(mart_dir, "fact_alerts"))
                        .filter(f"alert_id = {int(verify_alert_id)}")
                        .collect()
                    )
                    if not fa_rows:
                        _fail(f"Alerte {verify_alert_id} absente de fact_alerts.")
                    else:
                        mart_status = str(fa_rows[0]["status"])
                        pg_status = str(pg_row["status"])
                        target_status = expected_status or pg_status
                        if mart_status == target_status == pg_status:
                            _ok(f"Changement API visible dans le mart : alert_id={verify_alert_id} status='{mart_status}'.")
                        else:
                            _fail(
                                f"Désaccord statut alert_id={verify_alert_id} : "
                                f"mart='{mart_status}', pg='{pg_status}', attendu='{target_status}'."
                            )

                        # Mesure du délai : updated_at PG -> ingestion Bronze CDC & mart_synced_at
                        pg_upd = parse_debezium_timestamp(pg_row["updated_at"])
                        if os.path.exists(bronze_cdc_path) and DeltaTable.isDeltaTable(spark, bronze_cdc_path):
                            b_alerts = (
                                spark.read.format("delta")
                                .load(bronze_cdc_path)
                                .filter("table_name = 'alerts'")
                                .select("value", "ingestion_timestamp")
                                .collect()
                            )
                            matched_ing_ts = []
                            for r in b_alerts:
                                env = decode_debezium_envelope(r["value"])
                                if not env:
                                    continue
                                after = env.get("after") or {}
                                if after.get("alert_id") == int(verify_alert_id) and after.get("status") == mart_status:
                                    matched_ing_ts.append(parse_debezium_timestamp(r["ingestion_timestamp"]))
                            if matched_ing_ts and pg_upd is not None:
                                ing_ts = max(matched_ing_ts)
                                delay_bronze = max(0.0, (ing_ts - pg_upd).total_seconds())
                                print(
                                    f"• Délai PostgreSQL -> Bronze CDC (alert_id={verify_alert_id}) : "
                                    f"{delay_bronze:.3f} s"
                                )
                            if mart_synced_ts is not None and pg_upd is not None:
                                delay_mart = max(0.0, (mart_synced_ts - pg_upd).total_seconds())
                                print(
                                    f"• Délai PostgreSQL -> Mart Delta (alert_id={verify_alert_id})  : "
                                    f"{delay_mart:.3f} s"
                                )

    # Mesure du dernier délai CDC global en Bronze CDC
    if os.path.exists(bronze_cdc_path) and DeltaTable.isDeltaTable(spark, bronze_cdc_path):
        latest_events = (
            spark.read.format("delta")
            .load(bronze_cdc_path)
            .orderBy("ingestion_timestamp", ascending=False)
            .limit(20)
            .select("table_name", "value", "ingestion_timestamp")
            .collect()
        )
        delays = []
        for r in latest_events:
            env = decode_debezium_envelope(r["value"])
            if not env:
                continue
            src = env.get("source") if isinstance(env.get("source"), dict) else {}
            src_ts = parse_debezium_timestamp(src.get("ts_ms") or env.get("ts_ms"))
            ing_ts = parse_debezium_timestamp(r["ingestion_timestamp"])
            if src_ts is not None and ing_ts is not None:
                delays.append(max(0.0, (ing_ts - src_ts).total_seconds()))
        if delays:
            print(
                f"• Délai Debezium -> Bronze CDC sur les derniers événements : "
                f"médiane={sorted(delays)[len(delays)//2]:.3f} s | max={max(delays):.3f} s"
            )

    # Contrôle complet app mart (agrégats + intégrité référentielle)
    app_rc = check_app_mart(mart_dir=mart_dir, dbname=dbname, search_path=search_path, spark=spark)
    if app_rc != 0:
        failures += 1

    print("=" * 90)
    if failures == 0:
        print("[OK] Tous les contrôles CDC Debezium ont réussi.")
    else:
        print(f"[ÉCHEC] {failures} contrôle(s) CDC ont échoué.")
    print("=" * 90 + "\n")
    return 0 if failures == 0 else 1


def parse_args():
    parser = argparse.ArgumentParser(description="Vérification CDC Debezium -> Bronze -> Gold Mart")
    parser.add_argument("--bronze-cdc-path", default=os.getenv("CDC_BRONZE_PATH", "lakehouse/bronze/cdc/events"))
    parser.add_argument("--mart-dir", default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    parser.add_argument("--connect-url", default=os.getenv("CDC_CONNECT_URL", "http://localhost:8083"))
    parser.add_argument("--connector-name", default=os.getenv("CDC_CONNECTOR_NAME", "fraudlens-postgres-cdc"))
    parser.add_argument("--publication-name", default=os.getenv("CDC_PUBLICATION_NAME", "fraudlens_cdc_pub"))
    parser.add_argument("--cdc-user", default=os.getenv("CDC_PG_USER", "fraudlens_cdc"))
    parser.add_argument("--verify-alert-id", type=int, default=None)
    parser.add_argument("--expected-status", type=str, default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    sys.exit(
        check_cdc(
            bronze_cdc_path=args.bronze_cdc_path,
            mart_dir=args.mart_dir,
            connect_url=args.connect_url,
            connector_name=args.connector_name,
            publication_name=args.publication_name,
            cdc_user=args.cdc_user,
            verify_alert_id=args.verify_alert_id,
            expected_status=args.expected_status,
        )
    )
