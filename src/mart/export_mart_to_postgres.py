"""Export idempotent du Data Mart Delta Lake (`lakehouse/gold/mart` & `model_performance`) vers PostgreSQL (schéma `mart`).

Permet d'alimenter les outils BI (Apache Superset, Grafana, ou tableau de bord BI intégré)
sans exposer aucun identifiant client en clair ni donnée d'authentification.
"""

import argparse
from datetime import datetime
import logging
import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

from dotenv import load_dotenv
import pandas as pd
from psycopg import sql

from src.common.db import get_connection, validate_identifier
from src.mart.sync_app_mart import FORBIDDEN_PII_COLUMNS
from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("FraudLens-Export-Mart-PG")

# Mapping Delta table -> (relative path inside gold_dir, SQL ordering/limit)
DEFAULT_MART_TABLES: Tuple[str, ...] = (
    "hourly_kpis",
    "operation_type_kpis",
    "customer_risk_summary",
    "dim_time",
    "dim_type",
    "dim_customer",
    "dim_decision",
    "dim_analyst",
    "cube_kpis",
    "agg_analyst_activity",
    "agg_escalations_daily",
    "fact_alerts",
    "fact_transactions",
)


def _pg_type_for_series(series: pd.Series, col_name: str) -> str:
    """Déduit le type PostgreSQL sûr pour une colonne pandas."""
    if pd.api.types.is_bool_dtype(series):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(series):
        return "BIGINT"
    if pd.api.types.is_float_dtype(series):
        return "DOUBLE PRECISION"
    if pd.api.types.is_datetime64_any_dtype(series):
        return "TIMESTAMPTZ"
    if col_name.endswith("_id") and col_name != "customer_pseudo_id":
        return "BIGINT"
    return "TEXT"


def _clean_pdf_for_pg(pdf: pd.DataFrame, table_name: str) -> Tuple[pd.DataFrame, List[str]]:
    """Valide l'absence de PII interdite et normalise les valeurs nulles / dates pour psycopg."""
    bad_cols = FORBIDDEN_PII_COLUMNS.intersection(pdf.columns)
    if bad_cols:
        raise RuntimeError(
            f"Gouvernance RGPD : colonnes interdites détectées dans {table_name} : {sorted(bad_cols)}"
        )

    out = pdf.copy()
    col_types: List[str] = []
    for col in out.columns:
        validate_identifier(col)
        col_types.append(_pg_type_for_series(out[col], col))
        if pd.api.types.is_datetime64_any_dtype(out[col]):
            out[col] = pd.to_datetime(out[col], utc=True, errors="coerce")
            out[col] = out[col].apply(lambda v: None if pd.isna(v) else v.to_pydatetime())
        elif pd.api.types.is_float_dtype(out[col]) or pd.api.types.is_integer_dtype(out[col]):
            out[col] = out[col].astype("object").where(pd.notna(out[col]), None)
        else:
            out[col] = out[col].apply(
                lambda v: None if (v is None or (isinstance(v, float) and pd.isna(v))) else (
                    v.isoformat() if isinstance(v, datetime) else v
                )
            )
    return out, col_types


def write_dataframe_to_pg_table(
    conn,
    *,
    schema_name: str,
    table_name: str,
    pdf: pd.DataFrame,
) -> int:
    """Remplace idempotemment le contenu d'une table `schema_name.table_name` dans une transaction."""
    validate_identifier(schema_name)
    validate_identifier(table_name)
    clean_pdf, col_types = _clean_pdf_for_pg(pdf, table_name)

    cols = list(clean_pdf.columns)
    col_defs = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(pg_t))
        for c, pg_t in zip(cols, col_types)
    )
    placeholders = sql.SQL(", ").join(sql.SQL("%s") for _ in cols)
    col_idents = sql.SQL(", ").join(sql.Identifier(c) for c in cols)
    fq_table = sql.SQL("{}.{}").format(sql.Identifier(schema_name), sql.Identifier(table_name))

    records = [tuple(row) for row in clean_pdf.itertuples(index=False, name=None)]

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position;
                """,
                (schema_name, table_name),
            )
            existing_cols = [r["column_name"] for r in cur.fetchall()]
            if existing_cols == cols:
                cur.execute(sql.SQL("DELETE FROM {};").format(fq_table))
            else:
                cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s;", (schema_name,))
                if cur.fetchone() is None:
                    cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {};").format(sql.Identifier(schema_name)))
                cur.execute(sql.SQL("DROP TABLE IF EXISTS {} CASCADE;").format(fq_table))
                cur.execute(sql.SQL("CREATE TABLE {} ({});").format(fq_table, col_defs))
            if records:
                insert_stmt = sql.SQL("INSERT INTO {} ({}) VALUES ({});").format(
                    fq_table, col_idents, placeholders
                )
                cur.executemany(insert_stmt, records)
    return len(records)


def _read_delta_for_pg(
    spark,
    delta_path: str,
    *,
    table_name: str,
    fact_limit: int,
    allowed_customer_keys: Optional[Sequence[str]] = None,
    allowed_pseudo_ids: Optional[Sequence[str]] = None,
) -> Optional[pd.DataFrame]:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not os.path.exists(delta_path) or not DeltaTable.isDeltaTable(spark, delta_path):
        return None
    df = spark.read.format("delta").load(delta_path)
    if table_name == "fact_transactions":
        order_cols = [c for c in ("step", "transaction_id") if c in df.columns]
        if order_cols:
            df = df.orderBy([F.col(c).desc() if c == "step" else F.col(c).asc() for c in order_cols])
        df = df.limit(int(fact_limit))
    elif table_name == "dim_customer":
        if allowed_customer_keys is not None:
            keys = [str(k) for k in allowed_customer_keys if k is not None]
            df = df.filter(F.col("customer_key").isin(keys)) if keys else df.limit(0)
        elif df.count() > fact_limit:
            df = df.orderBy(F.col("customer_key").desc()).limit(int(fact_limit))
    elif table_name == "customer_risk_summary":
        if allowed_pseudo_ids is not None:
            pids = [str(p) for p in allowed_pseudo_ids if p is not None]
            df = df.filter(F.col("customer_pseudo_id").isin(pids)) if pids else df.limit(0)
        elif df.count() > fact_limit:
            df = df.orderBy(F.col("total_amount").desc(), F.col("customer_pseudo_id").asc()).limit(int(fact_limit))
    return df.toPandas()


def export_mart_to_postgres(
    *,
    mart_dir: str = "lakehouse/gold/mart",
    perf_path: str = "lakehouse/gold/model_performance",
    schema_name: str = "mart",
    fact_limit: int = 10000,
    dbname: Optional[str] = None,
    spark=None,
) -> Dict[str, int]:
    """Exporte idempotemment les tables Delta Gold Mart + model_performance vers PostgreSQL.

    Échantillonne d'abord `fact_transactions` (bornée à `fact_limit`), puis filtre `dim_customer`
    et `customer_risk_summary` sur les clients présents dans cet échantillon pour garantir
    l'intégrité référentielle dans PostgreSQL.
    """
    validate_identifier(schema_name)
    spark = spark or get_spark(app_name="FraudLens-Export-Mart-PG", shuffle_partitions=4)

    # 1. Échantillonner fact_transactions en premier pour extraire les customer_key associés
    fact_pdf = _read_delta_for_pg(
        spark,
        os.path.join(mart_dir, "fact_transactions"),
        table_name="fact_transactions",
        fact_limit=fact_limit,
    )
    sampled_customer_keys: Optional[List[str]] = None
    if fact_pdf is not None and "customer_key" in fact_pdf.columns:
        sampled_customer_keys = sorted({str(k) for k in fact_pdf["customer_key"].dropna().tolist()})

    dim_cust_pdf = _read_delta_for_pg(
        spark,
        os.path.join(mart_dir, "dim_customer"),
        table_name="dim_customer",
        fact_limit=fact_limit,
        allowed_customer_keys=sampled_customer_keys,
    )
    if fact_pdf is not None and dim_cust_pdf is not None and "customer_key" in fact_pdf.columns:
        missing_keys = set(fact_pdf["customer_key"].dropna().astype(str)) - set(
            dim_cust_pdf["customer_key"].dropna().astype(str)
        )
        if missing_keys:
            raise RuntimeError(
                f"Intégrité référentielle rompue dans l'export BI : {len(missing_keys)} customer_key absents de dim_customer."
            )

    sampled_pseudo_ids: Optional[List[str]] = None
    if dim_cust_pdf is not None and "customer_pseudo_id" in dim_cust_pdf.columns:
        sampled_pseudo_ids = sorted({str(p) for p in dim_cust_pdf["customer_pseudo_id"].dropna().tolist()})

    preloaded: Dict[str, Optional[pd.DataFrame]] = {
        "fact_transactions": fact_pdf,
        "dim_customer": dim_cust_pdf,
    }
    table_sources: List[Tuple[str, str]] = [
        (tbl, os.path.join(mart_dir, tbl)) for tbl in DEFAULT_MART_TABLES
    ]
    table_sources.append(("model_performance", perf_path))

    counts: Dict[str, int] = {}
    with get_connection(dbname=dbname, autocommit=True, role="batch") as conn:
        for tbl_name, path in table_sources:
            if tbl_name in preloaded:
                pdf = preloaded[tbl_name]
            else:
                pdf = _read_delta_for_pg(
                    spark,
                    path,
                    table_name=tbl_name,
                    fact_limit=fact_limit,
                    allowed_customer_keys=sampled_customer_keys,
                    allowed_pseudo_ids=sampled_pseudo_ids,
                )
            if pdf is None:
                logger.warning("Table Delta absente, ignorée pour l'export PostgreSQL : %s", path)
                continue
            exported = write_dataframe_to_pg_table(
                conn,
                schema_name=schema_name,
                table_name=tbl_name,
                pdf=pdf,
            )
            counts[tbl_name] = exported
            logger.info("Exporté %s.%s : %d ligne(s).", schema_name, tbl_name, exported)

    return counts


def get_bi_dashboard_overview(conn, *, schema_name: str = "mart") -> Dict[str, Any]:
    """Lit les KPI métier depuis le schéma PostgreSQL `mart` et les tables opérationnelles."""
    validate_identifier(schema_name)

    def _query(sql_stmt: Any, params: Sequence[Any] = ()) -> List[Dict[str, Any]]:
        try:
            with conn.cursor() as cur:
                cur.execute(sql_stmt, params)
                rows = cur.fetchall()
            out: List[Dict[str, Any]] = []
            for r in rows:
                item = {}
                for k, v in dict(r).items():
                    if hasattr(v, "isoformat"):
                        item[k] = v.isoformat()
                    else:
                        item[k] = v
                out.append(item)
            return out
        except Exception:
            if not conn.autocommit:
                conn.rollback()
            return []

    schema_ident = sql.Identifier(schema_name)
    global_totals_rows = _query(
        sql.SQL(
            """
            SELECT nb_transactions, nb_frauds, total_amount, fraud_amount
            FROM {}.{}
            WHERE grp_type = 1 AND grp_tranche = 1 AND grp_decision = 1
            LIMIT 1;
            """
        ).format(schema_ident, sql.Identifier("cube_kpis"))
    )
    if not global_totals_rows:
        global_totals_rows = _query(
            sql.SQL(
                """
                SELECT COALESCE(SUM(nb_transactions), 0) AS nb_transactions,
                       COALESCE(SUM(nb_frauds), 0) AS nb_frauds,
                       COALESCE(SUM(total_amount), 0) AS total_amount,
                       COALESCE(SUM(fraud_amount), 0) AS fraud_amount
                FROM {}.{};
                """
            ).format(schema_ident, sql.Identifier("operation_type_kpis"))
        )
    global_totals = global_totals_rows[0] if global_totals_rows else {
        "nb_transactions": 0, "nb_frauds": 0, "total_amount": 0.0, "fraud_amount": 0.0
    }

    fraud_by_type = _query(
        sql.SQL(
            """
            SELECT type,
                   SUM(nb_transactions) AS nb_transactions,
                   SUM(nb_frauds) AS nb_frauds,
                   ROUND((SUM(nb_frauds)::numeric / NULLIF(SUM(nb_transactions), 0))::numeric, 6)::double precision AS fraud_rate,
                   SUM(total_amount) AS total_amount,
                   SUM(fraud_amount) AS fraud_amount
            FROM {}.{}
            GROUP BY type
            ORDER BY fraud_rate DESC, type ASC;
            """
        ).format(schema_ident, sql.Identifier("operation_type_kpis"))
    )
    cube_by_type_period = _query(
        sql.SQL(
            """
            SELECT type, tranche_temporelle, nb_transactions, nb_frauds, total_amount, fraud_amount
            FROM {}.{}
            WHERE grp_type = 0 AND grp_tranche = 0 AND grp_decision = 1
            ORDER BY type ASC, tranche_temporelle ASC;
            """
        ).format(schema_ident, sql.Identifier("cube_kpis"))
    )
    hourly_kpis = _query(
        sql.SQL(
            """
            SELECT hour_of_day,
                   SUM(nb_transactions) AS nb_transactions,
                   SUM(nb_frauds) AS nb_frauds,
                   SUM(total_amount) AS total_amount,
                   SUM(fraud_amount) AS fraud_amount
            FROM {}.{}
            GROUP BY hour_of_day
            ORDER BY hour_of_day ASC;
            """
        ).format(schema_ident, sql.Identifier("hourly_kpis"))
    )
    model_perf = _query(
        sql.SQL(
            """
            SELECT period, day_index, nb_transactions, nb_frauds, nb_flagged,
                   precision, recall, pr_auc, business_cost_um, labels_source
            FROM {}.{}
            ORDER BY day_index ASC;
            """
        ).format(schema_ident, sql.Identifier("model_performance"))
    )
    sample_stats_rows = _query(
        sql.SQL(
            """
            SELECT (SELECT COUNT(*) FROM {}.{}) AS fact_sample_count,
                   (SELECT COUNT(*) FROM {}.{}) AS dim_customer_count;
            """
        ).format(schema_ident, sql.Identifier("fact_transactions"), schema_ident, sql.Identifier("dim_customer"))
    )
    sample_stats = sample_stats_rows[0] if sample_stats_rows else {"fact_sample_count": 0, "dim_customer_count": 0}
    fact_sample_preview = _query(
        sql.SQL(
            """
            SELECT f.transaction_id, f.step, f.type, f.tranche_temporelle, f.decision,
                   f.amount, f.score, d.customer_pseudo_id
            FROM {}.{} f
            JOIN {}.{} d ON d.customer_key = f.customer_key
            ORDER BY f.step DESC, f.transaction_id ASC
            LIMIT 25;
            """
        ).format(schema_ident, sql.Identifier("fact_transactions"), schema_ident, sql.Identifier("dim_customer"))
    )
    analyst_activity = _query(
        sql.SQL(
            """
            SELECT analyst_id, activity_day, traitees, confirmees, rejetees, delai_moyen_s
            FROM {}.{}
            ORDER BY activity_day DESC, analyst_id ASC;
            """
        ).format(schema_ident, sql.Identifier("agg_analyst_activity"))
    )
    escalations_daily = _query(
        sql.SQL(
            """
            SELECT escalation_day, nb_escalations, fraude_confirmee, signalement_manuel, traitees, en_attente
            FROM {}.{}
            ORDER BY escalation_day DESC;
            """
        ).format(schema_ident, sql.Identifier("agg_escalations_daily"))
    )
    alerts_summary = _query(
        """
        SELECT decision, status, COUNT(*) AS nb_alerts, COALESCE(SUM(amount), 0) AS exposed_amount
        FROM alerts
        GROUP BY decision, status
        ORDER BY decision ASC, status ASC;
        """
    )
    escalations_summary = _query(
        """
        SELECT status, COALESCE(admin_decision, 'en_attente') AS admin_decision, COUNT(*) AS nb_escalations
        FROM escalations
        GROUP BY status, COALESCE(admin_decision, 'en_attente')
        ORDER BY status ASC;
        """
    )

    return {
        "schema": schema_name,
        "currency_unit": "unités monétaires",
        "global_totals": global_totals,
        "sample_label": "échantillon de 10 000 transactions",
        "sample_stats": sample_stats,
        "fact_sample_preview": fact_sample_preview,
        "fraud_by_type": fraud_by_type,
        "cube_by_type_period": cube_by_type_period,
        "hourly_kpis": hourly_kpis,
        "alerts_summary": alerts_summary,
        "model_performance": model_perf,
        "escalations_daily": escalations_daily,
        "escalations_summary": escalations_summary,
        "analyst_activity": analyst_activity,
    }


def parse_args():
    parser = argparse.ArgumentParser(description="Exporte le Data Mart Gold vers PostgreSQL (schéma mart)")
    parser.add_argument("--mart-dir", default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    parser.add_argument("--perf-path", default=os.getenv("MODEL_PERFORMANCE_DELTA_PATH", "lakehouse/gold/model_performance"))
    parser.add_argument("--schema", default=os.getenv("POSTGRES_BI_SCHEMA", "mart"))
    parser.add_argument("--fact-limit", type=int, default=10000)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    res = export_mart_to_postgres(
        mart_dir=args.mart_dir,
        perf_path=args.perf_path,
        schema_name=args.schema,
        fact_limit=args.fact_limit,
    )
    print("\n--- EXPORT MART DELTA -> POSTGRESQL ---")
    for tbl, cnt in res.items():
        print(f"• {args.schema}.{tbl:<24} : {cnt:,} ligne(s)")
