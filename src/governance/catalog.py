"""Catalogue léger de métadonnées généré automatiquement (`python -m src.governance.catalog`).

Remarque d'architecture : OpenMetadata n'est pas déployé dans cet environnement.
Ce module inspecte directement les tables Delta Lake (`lakehouse/`) et les tables
PostgreSQL (`public` et `mart`), extrait les descriptions de `docs/data_dictionary.md`,
classe chaque colonne (`personnelle`, `pseudonymisée`, `non personnelle`), documente
le lignage (`Bronze -> Silver -> Gold -> Mart -> Tableaux de bord`), puis persiste le
catalogue dans `catalog_tables` / `catalog_columns` (PostgreSQL) et `docs/catalog.md`.
"""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv

from src.common.db import get_connection
from src.streaming.spark_session import get_spark

load_dotenv()

PERSONAL_COLUMN_NAMES = frozenset({
    "nameorig",
    "namedest",
    "login",
    "password",
    "password_hash",
    "comment",
    "admin_comment",
    "value",
    "raw_json",
    "payload_json",
    "key",
})

PSEUDO_COLUMN_NAMES = frozenset({
    "customer_pseudo_id",
    "counterparty_pseudo_id",
    "customer_key",
    "target_hash",
})

LINEAGE_RULES: Dict[str, Tuple[str, str, str]] = {
    "delta.bronze.transactions": ("bronze", "Kafka topic `transactions`", "Silver (`silver.transactions`, `silver.quarantine`)"),
    "delta.bronze.cdc_events": ("bronze", "PostgreSQL WAL via Debezium (`fraudlens_cdc.public.*`)", "Gold Mart (`mart.fact_*`)"),
    "delta.silver.transactions": ("silver", "Bronze (`bronze.transactions`) + Great Expectations", "Gold Features (`gold.features`), Mart v1 (`hourly_kpis`, `operation_type_kpis`, `customer_risk_summary`)"),
    "delta.silver.quarantine": ("silver", "Bronze (`bronze.transactions`) — rejets GX", "Rétention / Purge RGPD"),
    "delta.gold.features": ("gold", "Silver (`silver.transactions`)", "Entraînement ML, Batch Scoring (`gold.batch_scores`), Étoile Mart (`mart.fact_transactions`), Drift (`drift_reports`)"),
    "delta.gold.scores": ("gold", "Kafka `transactions_live` via `scoring_job.py`", "Réconciliation Lambda (`gold.scores_reconciled`), Alertes PostgreSQL"),
    "delta.gold.batch_scores": ("gold", "Gold Features (`gold.features`) via `run_batch.py`", "Réconciliation (`gold.scores_reconciled`), Évaluation (`gold.model_performance`), Étoile Mart (`mart.fact_transactions`), Drift"),
    "delta.gold.scores_reconciled": ("gold", "Gold Scores (rapide) + Gold Batch Scores", "Contrôle cohérence Lambda (`check_batch.py`)"),
    "delta.gold.model_performance": ("gold", "Gold Batch Scores + étiquettes simulées", "PostgreSQL `mart.model_performance`, UI Admin & BI"),
}


def parse_data_dictionary(dict_path: str = "docs/data_dictionary.md") -> Dict[str, str]:
    """Extrait les descriptions de colonnes depuis `docs/data_dictionary.md`."""
    descriptions: Dict[str, str] = {}
    if not os.path.exists(dict_path):
        return descriptions
    text = Path(dict_path).read_text(encoding="utf-8")
    row_re = re.compile(r"^\|\s*`([^`]+)`\s*\|\s*`?[^|`]+`?\s*\|\s*([^|]+)\|")
    for line in text.splitlines():
        m = row_re.match(line.strip())
        if m:
            col = m.group(1).strip()
            desc = re.sub(r"\s+", " ", m.group(2)).strip()
            descriptions.setdefault(col, desc)
    return descriptions


def classify_column_pii(col_name: str, *, table_name: str = "") -> str:
    """Classe une colonne : 'personnelle', 'pseudonymisée' ou 'non personnelle'."""
    low = (col_name or "").strip().lower()
    if low in PSEUDO_COLUMN_NAMES:
        return "pseudonymisée"
    if low in PERSONAL_COLUMN_NAMES:
        # `key` ou `value` en Bronze / CDC contiennent la charge brute (PII potentielle)
        return "personnelle"
    if "pseudo" in low:
        return "pseudonymisée"
    if any(tok in low for tok in ("email", "phone", "password", "nameorig", "namedest")):
        return "personnelle"
    if table_name.endswith("alerts") and low == "comment":
        return "personnelle"
    return "non personnelle"


def _infer_delta_specs(lakehouse_dir: str = "lakehouse") -> List[Tuple[str, str]]:
    """Découvre toutes les tables Delta existantes sous `lakehouse/`."""
    specs: List[Tuple[str, str]] = []
    known = [
        ("delta.bronze.transactions", os.path.join(lakehouse_dir, "bronze", "transactions")),
        ("delta.bronze.cdc_events", os.path.join(lakehouse_dir, "bronze", "cdc", "events")),
        ("delta.silver.transactions", os.path.join(lakehouse_dir, "silver", "transactions")),
        ("delta.silver.quarantine", os.path.join(lakehouse_dir, "silver", "quarantine")),
        ("delta.gold.features", os.path.join(lakehouse_dir, "gold", "features")),
        ("delta.gold.scores", os.path.join(lakehouse_dir, "gold", "scores")),
        ("delta.gold.batch_scores", os.path.join(lakehouse_dir, "gold", "batch_scores")),
        ("delta.gold.scores_reconciled", os.path.join(lakehouse_dir, "gold", "scores_reconciled")),
        ("delta.gold.model_performance", os.path.join(lakehouse_dir, "gold", "model_performance")),
    ]
    mart_root = os.path.join(lakehouse_dir, "gold", "mart")
    if os.path.isdir(mart_root):
        for entry in sorted(os.listdir(mart_root)):
            if entry.startswith("_"):
                continue
            p = os.path.join(mart_root, entry)
            if os.path.isdir(os.path.join(p, "_delta_log")):
                known.append((f"delta.mart.{entry}", p))
    for name, path in known:
        if os.path.isdir(os.path.join(path, "_delta_log")):
            specs.append((name, path.replace("\\", "/")))
    return specs


def _lineage_for_table(table_name: str, layer: str) -> Tuple[str, str]:
    if table_name in LINEAGE_RULES:
        return LINEAGE_RULES[table_name][1], LINEAGE_RULES[table_name][2]
    if layer == "mart" and table_name.startswith("delta.mart."):
        short = table_name.split(".")[-1]
        if short in ("dim_analyst", "fact_alerts", "fact_alert_events", "fact_escalations", "fact_escalation_events", "fact_notifications", "agg_analyst_activity", "agg_escalations_daily"):
            return "PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events", f"PostgreSQL mart.{short} -> Tableaux de bord BI"
        return "delta.silver.transactions + delta.gold.features + delta.gold.batch_scores", f"PostgreSQL mart.{short} -> Tableaux de bord BI"
    if table_name.startswith("pg.mart."):
        short = table_name.split(".")[-1]
        return f"delta.mart.{short} (export_mart_to_postgres.py)", "Page BI Streamlit / Grafana / Modèle Superset"
    if table_name == "pg.public.alerts":
        return "scoring_job.py / API FastAPI", "Debezium CDC -> delta.mart.fact_alerts & Grafana"
    if table_name == "pg.public.pipeline_metrics":
        return "scoring_job.py (par micro-lot)", "Grafana (FraudLens - Supervision Pipeline)"
    if table_name == "pg.public.drift_reports":
        return "drift_report.py (Evidently)", "UI Admin & Grafana"
    return "Couche applicative / Orchestration", "Audit interne / API / Grafana"


def scan_and_publish_catalog(
    *,
    lakehouse_dir: str = "lakehouse",
    dict_path: str = "docs/data_dictionary.md",
    output_md: str = "docs/catalog.md",
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    actor: str = "catalog.py",
    spark=None,
) -> Dict[str, Any]:
    """Parcourt Delta et PostgreSQL, écrit `catalog_tables` / `catalog_columns` et génère `docs/catalog.md`."""
    from delta.tables import DeltaTable

    col_descriptions = parse_data_dictionary(dict_path)
    table_records: List[Dict[str, Any]] = []
    column_records: List[Dict[str, Any]] = []

    delta_specs = _infer_delta_specs(lakehouse_dir)
    if delta_specs:
        spark = spark or get_spark(app_name="FraudLens-Data-Catalog", shuffle_partitions=2)
        for tbl_name, path in delta_specs:
            if not DeltaTable.isDeltaTable(spark, path):
                continue
            df = spark.read.format("delta").load(path)
            cnt = int(df.count())
            layer = LINEAGE_RULES[tbl_name][0] if tbl_name in LINEAGE_RULES else "mart"
            up, down = _lineage_for_table(tbl_name, layer)
            last_ts: Optional[datetime] = None
            try:
                hist_row = DeltaTable.forPath(spark, path).history(1).select("timestamp").collect()
                if hist_row:
                    ts = hist_row[0]["timestamp"]
                    last_ts = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts
            except Exception:
                last_ts = None

            table_records.append({
                "storage_kind": "delta",
                "layer": layer,
                "table_name": tbl_name,
                "location": path,
                "row_count": cnt,
                "last_updated_at": last_ts,
                "description": f"Table Delta Lake ({layer}) : {tbl_name}",
                "lineage_upstream": up,
                "lineage_downstream": down,
            })
            for field in df.schema.fields:
                column_records.append({
                    "table_name": tbl_name,
                    "column_name": field.name,
                    "data_type": field.dataType.simpleString(),
                    "pii_classification": classify_column_pii(field.name, table_name=tbl_name),
                    "description": col_descriptions.get(field.name, ""),
                })

    with get_connection(dbname=dbname, search_path=search_path, autocommit=True, role="batch") as conn:
        schemas_to_scan = [search_path] if search_path else ["public", "mart"]
        pg_tables: List[Tuple[str, str]] = []
        with conn.cursor() as cur:
            for sch in schemas_to_scan:
                cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_type = 'BASE TABLE'
                    ORDER BY table_name ASC;
                    """,
                    (sch,),
                )
                for r in cur.fetchall():
                    pg_tables.append((sch, str(r["table_name"])))

            for sch, tname in pg_tables:
                fq = f'"{sch}"."{tname}"'
                cur.execute(f"SELECT COUNT(*) AS cnt FROM {fq};")
                cnt = int(cur.fetchone()["cnt"])
                cur.execute(
                    """
                    SELECT a.attname AS column_name,
                           pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type
                    FROM pg_catalog.pg_attribute a
                    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = %s
                      AND c.relname = %s
                      AND a.attnum > 0
                      AND NOT a.attisdropped
                    ORDER BY a.attnum ASC;
                    """,
                    (sch, tname),
                )
                cols = cur.fetchall()
                full_name = f"pg.{sch}.{tname}" if not search_path else f"pg.public.{tname}"
                layer = "mart" if sch == "mart" else "operationnel"
                up, down = _lineage_for_table(full_name, layer)
                table_records.append({
                    "storage_kind": "postgresql",
                    "layer": layer,
                    "table_name": full_name,
                    "location": f"postgresql://{sch}.{tname}",
                    "row_count": cnt,
                    "last_updated_at": datetime.now(timezone.utc),
                    "description": f"Table PostgreSQL ({sch}) : {tname}",
                    "lineage_upstream": up,
                    "lineage_downstream": down,
                })
                for c in cols:
                    cname = str(c["column_name"])
                    column_records.append({
                        "table_name": full_name,
                        "column_name": cname,
                        "data_type": str(c["data_type"]),
                        "pii_classification": classify_column_pii(cname, table_name=full_name),
                        "description": col_descriptions.get(cname, ""),
                    })

        # Persister dans PostgreSQL (catalog_tables / catalog_columns) + governance_events
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("DELETE FROM catalog_columns;")
                cur.execute("DELETE FROM catalog_tables;")
                for t in table_records:
                    cur.execute(
                        """
                        INSERT INTO catalog_tables (
                            storage_kind, layer, table_name, location, row_count,
                            last_updated_at, description, lineage_upstream, lineage_downstream, scanned_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW());
                        """,
                        (
                            t["storage_kind"], t["layer"], t["table_name"], t["location"], t["row_count"],
                            t["last_updated_at"], t["description"], t["lineage_upstream"], t["lineage_downstream"],
                        ),
                    )
                cur.executemany(
                    """
                    INSERT INTO catalog_columns (
                        table_name, column_name, data_type, pii_classification, description
                    ) VALUES (%s, %s, %s, %s, %s);
                    """,
                    [
                        (c["table_name"], c["column_name"], c["data_type"], c["pii_classification"], c["description"])
                        for c in column_records
                    ],
                )

                pii_counts: Dict[str, int] = {"personnelle": 0, "pseudonymisée": 0, "non personnelle": 0}
                for c in column_records:
                    pii_counts[c["pii_classification"]] = pii_counts.get(c["pii_classification"], 0) + 1

                summary = {"tables": len(table_records), "columns": len(column_records), "pii": pii_counts}
                cur.execute(
                    """
                    INSERT INTO governance_events (event_type, actor, mode, affected_counts, details)
                    VALUES ('catalog_scan', %s, 'apply', %s::jsonb, %s);
                    """,
                    (
                        actor,
                        json.dumps(summary),
                        f"Scan catalogue léger terminé ({len(table_records)} tables, {len(column_records)} colonnes).",
                    ),
                )

    if output_md:
        _write_catalog_markdown(output_md, table_records, column_records)

    return {
        "openmetadata_deployed": False,
        "tables_count": len(table_records),
        "columns_count": len(column_records),
        "output_md": output_md,
        "tables": table_records,
    }


def _write_catalog_markdown(
    output_md: str,
    tables: List[Dict[str, Any]],
    columns: List[Dict[str, Any]],
) -> None:
    """Génère la documentation Markdown `docs/catalog.md` à partir de l'inventaire scanné."""
    os.makedirs(os.path.dirname(output_md) or ".", exist_ok=True)
    cols_by_table: Dict[str, List[Dict[str, Any]]] = {}
    for c in columns:
        cols_by_table.setdefault(c["table_name"], []).append(c)

    lines: List[str] = [
        "# Catalogue léger des données — FraudLens",
        "",
        "> [!NOTE]",
        "> **OpenMetadata n'est pas déployé** dans cette infrastructure (contrainte de ressources locales). Ce catalogue est généré automatiquement par [catalog.py](file:///C:/Users/USER/Downloads/RedFlag/src/governance/catalog.py) à partir des schémas réels Delta Lake et PostgreSQL et du dictionnaire [data_dictionary.md](file:///C:/Users/USER/Downloads/RedFlag/docs/data_dictionary.md).",
        "",
        f"Dernière génération UTC : `{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}` — **{len(tables)} tables**, **{len(columns)} colonnes**.",
        "",
        "## 1. Inventaire des tables et lignage",
        "",
        "| Table | Stockage | Couche | Lignes | Dernière MÀJ | Amont | Aval |",
        "| :--- | :--- | :--- | ---: | :--- | :--- | :--- |",
    ]
    for t in tables:
        lu = t["last_updated_at"].strftime("%Y-%m-%d %H:%M") if t["last_updated_at"] else "—"
        lines.append(
            f"| `{t['table_name']}` | {t['storage_kind']} | {t['layer']} | {t['row_count']:,} | {lu} | {t['lineage_upstream']} | {t['lineage_downstream']} |"
        )

    lines.extend(["", "## 2. Classification RGPD des colonnes", ""])
    for t in tables:
        tname = t["table_name"]
        lines.extend([
            f"### `{tname}` (`{t['row_count']:,}` lignes)",
            "",
            "| Colonne | Type | Classification RGPD | Description |",
            "| :--- | :--- | :--- | :--- |",
        ])
        for c in cols_by_table.get(tname, []):
            desc = (c["description"] or "—").replace("|", "\\|")
            lines.append(f"| `{c['column_name']}` | `{c['data_type']}` | **{c['pii_classification']}** | {desc} |")
        lines.append("")

    Path(output_md).write_text("\n".join(lines), encoding="utf-8")


def parse_args():
    parser = argparse.ArgumentParser(description="Catalogue léger automatisé FraudLens")
    parser.add_argument("--lakehouse-dir", default="lakehouse")
    parser.add_argument("--output-md", default="docs/catalog.md")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    res = scan_and_publish_catalog(lakehouse_dir=args.lakehouse_dir, output_md=args.output_md)
    print(
        f"[OK] Catalogue léger généré (OpenMetadata non déployé) : "
        f"{res['tables_count']} tables, {res['columns_count']} colonnes -> PostgreSQL + {res['output_md']}"
    )
