"""Job PySpark Structured Streaming vers la couche Silver (Delta Lake).

Consomme la table Delta Bronze, parse et type le JSON, valide les règles
qualité Great Expectations (rejet des règles bloquantes vers la quarantaine,
conservation des alertes de solde comme signaux métier), pseudonymise les
identifiants via HMAC-SHA256, et déduplique via MERGE Delta sur transaction_id.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
import sys
from typing import Any, Dict, List, Tuple

from dotenv import load_dotenv
import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.streaming.pseudonymization import get_hmac_secret_key, pseudonymize_identifier
from src.streaming.quality_validator import QualityValidator
from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensSilverJob")

# Schéma explicite du payload JSON de la transaction
TRANSACTION_PAYLOAD_SCHEMA = StructType([
    StructField("transaction_id", LongType(), True),
    StructField("step", IntegerType(), True),
    StructField("type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("nameOrig", StringType(), True),
    StructField("oldbalanceOrg", DoubleType(), True),
    StructField("newbalanceOrig", DoubleType(), True),
    StructField("nameDest", StringType(), True),
    StructField("oldbalanceDest", DoubleType(), True),
    StructField("newbalanceDest", DoubleType(), True),
    StructField("isFraud", IntegerType(), True),
    StructField("isFlaggedFraud", IntegerType(), True),
    StructField("produced_at", StringType(), True),
])


def write_quality_report(report_dir: str, report: Dict[str, Any]) -> None:
    """Enregistre le rapport d'audit qualité du micro-batch dans lakehouse/quality_reports/."""
    os.makedirs(report_dir, exist_ok=True)
    batch_id = report.get("batch_id", 0)
    ts_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    file_name = f"quality_report_batch_{batch_id}_{ts_str}.json"
    file_path = os.path.join(report_dir, file_name)

    try:
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)
        logger.info("Rapport qualité enregistré : %s", file_path)
    except Exception as e:
        logger.error("Échec d'écriture du rapport qualité : %s", e)


SILVER_SPARK_SCHEMA = StructType([
    StructField("transaction_id", LongType(), True),
    StructField("step", IntegerType(), True),
    StructField("type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("oldbalanceOrg", DoubleType(), True),
    StructField("newbalanceOrig", DoubleType(), True),
    StructField("oldbalanceDest", DoubleType(), True),
    StructField("newbalanceDest", DoubleType(), True),
    StructField("isFraud", IntegerType(), True),
    StructField("isFlaggedFraud", IntegerType(), True),
    StructField("produced_at", TimestampType(), True),
    StructField("customer_pseudo_id", StringType(), True),
    StructField("counterparty_pseudo_id", StringType(), True),
    StructField("silver_processed_at", TimestampType(), True),
])


def _spark_hmac_sha256_expr(col_expr, secret_key: bytes):
    """Expression Spark SQL native calculant HMAC-SHA256 exact (RFC 2104), sans worker Python."""
    key_norm = hashlib.sha256(secret_key).digest() if len(secret_key) > 64 else secret_key
    key_padded = key_norm.ljust(64, b"\x00")
    ipad = bytes(b ^ 0x36 for b in key_padded)
    opad = bytes(b ^ 0x5c for b in key_padded)
    trimmed = F.trim(col_expr.cast("string"))
    inner_hex = F.sha2(F.concat(F.lit(ipad), F.encode(trimmed, "UTF-8")), 256)
    outer_hex = F.sha2(F.concat(F.lit(opad), F.unhex(inner_hex)), 256)
    return F.when(col_expr.isNotNull() & (F.length(trimmed) > 0), outer_hex).otherwise(F.lit(None).cast("string"))


def _process_hybrid_scale_batch(
    *,
    spark,
    valid_syntax_df: DataFrame,
    batch_id: int,
    record_count: int,
    corrupted_count: int,
    quarantine_rows: List[Dict[str, Any]],
    silver_path: str,
    quarantine_path: str,
    validator: QualityValidator,
    secret_key: bytes,
    gx_sample_size: int,
    now_iso: str,
) -> Tuple[int, int, int, Dict[str, Any]]:
    """Validation déterministe Spark SQL sur 100 % des lignes + Great Expectations sur échantillon."""
    from delta.tables import DeltaTable

    # 1. Déduplication intra-lot déterministe sur transaction_id (offset croissant)
    win = Window.partitionBy("transaction_id").orderBy(F.col("_bronze_offset").asc_nulls_last())
    ranked = valid_syntax_df.withColumn(
        "_dup_rn",
        F.when(F.col("transaction_id").isNotNull(), F.row_number().over(win)).otherwise(F.lit(1)),
    )
    dedup_df = ranked.filter(F.col("_dup_rn") == 1).drop("_dup_rn")
    total_eval = int(dedup_df.count())
    intra_dups = max(0, int(valid_syntax_df.count()) - total_eval)

    # 2. Contrôles déterministes Spark SQL (règles bloquantes de silver_expectations.json) sur 100 % des lignes
    valid_types = ("PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT")
    blocking_ok = (
        F.col("transaction_id").isNotNull()
        & F.col("step").isNotNull()
        & F.col("type").isNotNull()
        & F.col("amount").isNotNull()
        & F.col("nameOrig").isNotNull()
        & F.col("nameDest").isNotNull()
        & F.col("type").isin(*valid_types)
        & (F.col("amount") >= F.lit(0.0))
        & (F.col("step") >= F.lit(1))
        & F.col("isFraud").isin(0, 1)
    )

    sql_valid_df = dedup_df.filter(blocking_ok)
    sql_bad_df = dedup_df.filter(~blocking_ok)
    bad_cnt = int(sql_bad_df.count())

    all_quarantine = list(quarantine_rows)
    if bad_cnt > 0:
        bad_records = sql_bad_df.limit(5000).toPandas().to_dict(orient="records")
        for r in bad_records:
            reasons = []
            for req in ("transaction_id", "step", "type", "amount", "nameOrig", "nameDest"):
                if r.get(req) is None or pd.isna(r.get(req)):
                    reasons.append(f"{req}_null")
            if r.get("type") not in valid_types:
                reasons.append("unknown_transaction_type")
            if r.get("amount") is not None and pd.notnull(r.get("amount")) and float(r["amount"]) < 0.0:
                reasons.append("negative_amount")
            if r.get("step") is not None and pd.notnull(r.get("step")) and int(r["step"]) < 1:
                reasons.append("step_less_than_1")
            if r.get("isFraud") not in (0, 1):
                reasons.append("isFraud_not_binary")
            all_quarantine.append({
                "partition": int(r.get("_bronze_partition") or 0),
                "offset": int(r.get("_bronze_offset") or 0),
                "rejection_reason": "; ".join(reasons) or "spark_sql_blocking_failure",
                "batch_id": int(batch_id),
                "quarantined_at": now_iso,
                "masked_payload": json.dumps(
                    {"transaction_id": r.get("transaction_id"), "step": r.get("step"), "type": r.get("type")},
                    default=str,
                    ensure_ascii=False,
                ),
            })

    if all_quarantine:
        spark.createDataFrame(pd.DataFrame(all_quarantine)).write.format("delta").mode("append").save(quarantine_path)

    # 3. Cohérence des soldes sur 100 % des lignes en Spark SQL (non bloquante)
    expected_new = F.when(F.col("type") == F.lit("CASH_IN"), F.col("oldbalanceOrg") + F.col("amount")).otherwise(
        F.col("oldbalanceOrg") - F.col("amount")
    )
    inconsistent_expr = F.abs(expected_new - F.col("newbalanceOrig")) > F.lit(0.01)
    by_type_rows = (
        dedup_df.filter(F.col("type").isNotNull())
        .groupBy("type")
        .agg(
            F.count("*").alias("total"),
            F.sum(F.when(inconsistent_expr, 1).otherwise(0)).alias("inconsistent"),
        )
        .collect()
    )
    inconsistent_by_type = {
        str(r["type"]): {
            "total": int(r["total"]),
            "inconsistent": int(r["inconsistent"] or 0),
            "rate": round(int(r["inconsistent"] or 0) / int(r["total"]), 4) if int(r["total"]) > 0 else 0.0,
        }
        for r in by_type_rows
    }

    # 4. Great Expectations en pandas sur un échantillon borné de chaque micro-lot
    sample_frac = min(1.0, (gx_sample_size * 1.15) / max(1, total_eval))
    sample_pdf = (
        valid_syntax_df.sample(withReplacement=False, fraction=sample_frac, seed=42)
        .limit(gx_sample_size)
        .toPandas()
    )
    _, _, gx_report = validator.validate_batch(df=sample_pdf, batch_id=batch_id, secret_key=secret_key)

    # 5. Pseudonymisation HMAC-SHA256 native en Spark SQL (RFC 2104, sans worker Python) + suppression PII
    silver_spark_df = (
        sql_valid_df
        .withColumn("customer_pseudo_id", _spark_hmac_sha256_expr(F.col("nameOrig"), secret_key))
        .withColumn("counterparty_pseudo_id", _spark_hmac_sha256_expr(F.col("nameDest"), secret_key))
        .drop("nameOrig", "nameDest", "_bronze_partition", "_bronze_offset")
        .withColumn("silver_processed_at", F.current_timestamp())
    )
    valid_cnt = int(total_eval - bad_cnt)
    num_inserted = 0
    merge_dups = 0
    if valid_cnt > 0:
        if not DeltaTable.isDeltaTable(spark, silver_path):
            logger.info("Initialisation rapide de Delta Silver (%d lignes valides) : %s", valid_cnt, silver_path)
            silver_spark_df.write.format("delta").mode("append").save(silver_path)
            num_inserted = valid_cnt
        else:
            delta_silver = DeltaTable.forPath(spark, silver_path)
            (
                delta_silver.alias("target")
                .merge(silver_spark_df.alias("source"), "target.transaction_id = source.transaction_id")
                .whenNotMatchedInsertAll()
                .execute()
            )
            try:
                metrics = delta_silver.history(1).select("operationMetrics").collect()[0]["operationMetrics"]
                num_inserted = int(metrics.get("numTargetRowsInserted", valid_cnt))
            except Exception:
                num_inserted = valid_cnt
            merge_dups = max(0, valid_cnt - num_inserted)

    quality_report = {
        "batch_id": int(batch_id),
        "timestamp": now_iso,
        "validation_mode": "hybride (100% Spark SQL déterministe + Great Expectations sur échantillon)",
        "gx_sample_size": int(gx_sample_size),
        "gx_sample_evaluated": int(len(sample_pdf)),
        "total_records": int(record_count),
        "intra_batch_duplicates": int(intra_dups),
        "records_evaluated": int(total_eval),
        "corrupted_json_count": int(corrupted_count),
        "valid_records": int(valid_cnt),
        "quarantined_records": int(corrupted_count + bad_cnt),
        "num_target_rows_inserted": int(num_inserted),
        "merge_ignored_duplicates": int(merge_dups),
        "inconsistent_balance_by_type_full_spark_sql": inconsistent_by_type,
        "gx_sample_report": {
            "rates_per_rule": gx_report.get("rates_per_rule", {}),
            "inconsistent_balance_by_type": gx_report.get("inconsistent_balance_by_type", {}),
        },
    }
    return valid_cnt, len(all_quarantine), num_inserted, quality_report


def process_micro_batch(
    batch_df: DataFrame,
    batch_id: int,
    silver_path: str,
    quarantine_path: str,
    reports_dir: str,
    validator: QualityValidator,
    secret_key: bytes,
    gx_sample_size: int = 0,
) -> None:
    """Traite un micro-batch de la couche Bronze vers Silver."""
    record_count = batch_df.count()
    if record_count == 0:
        logger.info("Micro-batch #%d vide. Aucun traitement requis.", batch_id)
        return

    logger.info("Traitement du micro-batch #%d (%d enregistrements bruts)...", batch_id, record_count)
    spark = batch_df.sparkSession

    # 1. Parsing du JSON brut avec schéma explicite
    parsed_df = batch_df.select(
        col("partition").alias("_bronze_partition"),
        col("offset").alias("_bronze_offset"),
        col("value").alias("_raw_value"),
        from_json(col("value"), TRANSACTION_PAYLOAD_SCHEMA).alias("payload"),
    )

    # 2. Détection des JSON illisibles (syntaxe invalide)
    corrupted_df = parsed_df.filter(col("payload").isNull())
    corrupted_count = corrupted_df.count()

    quarantine_rows: List[Dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()

    if corrupted_count > 0:
        logger.warning("%d message(s) avec JSON illisible détecté(s) -> Quarantaine directe.", corrupted_count)
        for row in corrupted_df.collect():
            quarantine_rows.append({
                "partition": int(row["_bronze_partition"]),
                "offset": int(row["_bronze_offset"]),
                "rejection_reason": "malformed_unparseable_json",
                "batch_id": int(batch_id),
                "quarantined_at": now_iso,
                "masked_payload": None,  # RÈGLE : partition, offset, motif et horodatage uniquement, JAMAIS de valeur brute
            })

    # 3. Extraction et typage des colonnes valides
    valid_syntax_df = (
        parsed_df.filter(col("payload").isNotNull())
        .select(
            col("_bronze_partition"),
            col("_bronze_offset"),
            col("payload.transaction_id").cast(LongType()).alias("transaction_id"),
            col("payload.step").cast(IntegerType()).alias("step"),
            col("payload.type").cast(StringType()).alias("type"),
            col("payload.amount").cast(DoubleType()).alias("amount"),
            col("payload.nameOrig").cast(StringType()).alias("nameOrig"),
            col("payload.oldbalanceOrg").cast(DoubleType()).alias("oldbalanceOrg"),
            col("payload.newbalanceOrig").cast(DoubleType()).alias("newbalanceOrig"),
            col("payload.nameDest").cast(StringType()).alias("nameDest"),
            col("payload.oldbalanceDest").cast(DoubleType()).alias("oldbalanceDest"),
            col("payload.newbalanceDest").cast(DoubleType()).alias("newbalanceDest"),
            # isFraud est conservé comme étiquette, JAMAIS comme feature
            col("payload.isFraud").cast(IntegerType()).alias("isFraud"),
            col("payload.isFlaggedFraud").cast(IntegerType()).alias("isFlaggedFraud"),
            to_timestamp(col("payload.produced_at")).alias("produced_at"),
        )
    )

    # Mode hybride à grande échelle : Spark SQL déterministe sur 100 % + GX pandas sur échantillon
    if gx_sample_size > 0 and record_count > gx_sample_size:
        valid_cnt, quar_cnt, _, quality_report = _process_hybrid_scale_batch(
            spark=spark,
            valid_syntax_df=valid_syntax_df,
            batch_id=batch_id,
            record_count=record_count,
            corrupted_count=corrupted_count,
            quarantine_rows=quarantine_rows,
            silver_path=silver_path,
            quarantine_path=quarantine_path,
            validator=validator,
            secret_key=secret_key,
            gx_sample_size=gx_sample_size,
            now_iso=now_iso,
        )
        write_quality_report(reports_dir, quality_report)
        logger.info(
            "Micro-batch #%d terminé en mode hybride (Valides: %d, Rejetés: %d, GX échantillon: %d).",
            batch_id, valid_cnt, quar_cnt, quality_report["gx_sample_evaluated"],
        )
        return

    # Conversion en Pandas pour l'application des règles Great Expectations (petits lots)
    pdf = valid_syntax_df.toPandas()

    # 4. Validation qualité (règles bloquantes vs non bloquantes)
    valid_pdf, ge_quarantine_records, quality_report = validator.validate_batch(
        df=pdf,
        batch_id=batch_id,
        secret_key=secret_key,
    )

    # Fusion des quarantaines (JSON corrompus + échecs Great Expectations)
    all_quarantine_records = quarantine_rows + ge_quarantine_records
    quality_report["corrupted_json_count"] = corrupted_count
    quality_report["quarantined_records"] = len(all_quarantine_records)
    quality_report["valid_records"] = len(valid_pdf)

    # 5. Écriture des rejets en quarantaine (Delta) sans identifiants en clair
    if all_quarantine_records:
        quarantine_df = spark.createDataFrame(all_quarantine_records)
        quarantine_df.write.format("delta").mode("append").save(quarantine_path)
        logger.info("%d enregistrement(s) écrit(s) dans la table de quarantaine : %s", len(all_quarantine_records), quarantine_path)

    num_target_rows_inserted = 0
    merge_ignored_duplicates = 0

    # 6. Pseudonymisation RGPD et suppression des identifiants en clair dans Silver
    if not valid_pdf.empty:
        # Application HMAC déterministe
        valid_pdf["customer_pseudo_id"] = valid_pdf["nameOrig"].apply(
            lambda x: pseudonymize_identifier(x, secret_key)
        )
        valid_pdf["counterparty_pseudo_id"] = valid_pdf["nameDest"].apply(
            lambda x: pseudonymize_identifier(x, secret_key)
        )

        # SUPPRESSION STRICTE DES IDENTIFIANTS EN CLAIR
        valid_pdf = valid_pdf.drop(columns=["nameOrig", "nameDest", "_bronze_partition", "_bronze_offset"])

        # Timestamp de traitement Silver
        valid_pdf["silver_processed_at"] = datetime.now(timezone.utc)

        # Reconversion en Spark DataFrame
        silver_spark_df = spark.createDataFrame(valid_pdf)

        # 7. Déduplication par MERGE Delta sur transaction_id (Idempotence)
        from delta.tables import DeltaTable

        if not DeltaTable.isDeltaTable(spark, silver_path):
            logger.info("Initialisation de la table Delta Silver à l'emplacement : %s", silver_path)
            silver_spark_df.write.format("delta").mode("append").save(silver_path)
            num_target_rows_inserted = len(valid_pdf)
        else:
            delta_silver = DeltaTable.forPath(spark, silver_path)
            (
                delta_silver.alias("target")
                .merge(
                    silver_spark_df.alias("source"),
                    "target.transaction_id = source.transaction_id",
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
            try:
                metrics = delta_silver.history(1).select("operationMetrics").collect()[0]["operationMetrics"]
                num_target_rows_inserted = int(metrics.get("numTargetRowsInserted", len(valid_pdf)))
            except Exception as e:
                logger.warning("Impossible de lire operationMetrics Delta : %s", e)
                num_target_rows_inserted = len(valid_pdf)

            merge_ignored_duplicates = max(0, len(valid_pdf) - num_target_rows_inserted)
            logger.info(
                "MERGE Delta Silver exécuté avec succès (Insérés: %d, Doublons MERGE ignorés: %d).",
                num_target_rows_inserted,
                merge_ignored_duplicates,
            )

    # 8. Enrichissement du rapport qualité avec les métriques du MERGE et écriture
    quality_report["num_target_rows_inserted"] = num_target_rows_inserted
    quality_report["merge_ignored_duplicates"] = merge_ignored_duplicates
    write_quality_report(reports_dir, quality_report)

    logger.info("Micro-batch #%d terminé avec succès (Valides: %d, Rejetés: %d).", batch_id, len(valid_pdf), len(all_quarantine_records))


def run_silver_streaming(
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    checkpoint_path: str,
    reports_dir: str,
    once: bool,
    interval: int,
    max_files_per_trigger: int = 1,
    gx_sample_size: int = 0,
) -> None:
    """Démarre le job streaming de la couche Bronze vers la couche Silver."""
    # Vérification impérative de la clé HMAC (échoue sans l'afficher si absente)
    secret_key = get_hmac_secret_key()

    if not os.path.exists(bronze_path):
        logger.error("Table Delta Bronze introuvable : %s. Exécutez d'abord bronze_job.py.", bronze_path)
        sys.exit(1)

    logger.info("Démarrage de la SparkSession Silver...")
    spark = get_spark(app_name="FraudLens-Silver-Processing")

    logger.info("Initialisation de la suite Great Expectations...")
    validator = QualityValidator()

    logger.info("Lecture streaming depuis la table Delta Bronze : %s (maxFilesPerTrigger=%d)", bronze_path, max_files_per_trigger)
    bronze_stream = (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", max_files_per_trigger)
        .load(bronze_path)
    )

    writer = (
        bronze_stream.writeStream.foreachBatch(
            lambda df, b_id: process_micro_batch(
                batch_df=df,
                batch_id=b_id,
                silver_path=silver_path,
                quarantine_path=quarantine_path,
                reports_dir=reports_dir,
                validator=validator,
                secret_key=secret_key,
                gx_sample_size=gx_sample_size,
            )
        )
        .option("checkpointLocation", checkpoint_path)
    )

    if once:
        logger.info("Exécution en mode 'availableNow' (--once).")
        writer = writer.trigger(availableNow=True)
    else:
        trigger_interval = f"{interval} seconds"
        logger.info("Exécution en mode continu (--interval %s).", trigger_interval)
        writer = writer.trigger(processingTime=trigger_interval)

    query = writer.start()

    try:
        query.awaitTermination()
        logger.info("Job Silver terminé avec succès.")
    except KeyboardInterrupt:
        logger.warning("Interruption manuelle (Ctrl+C). Arrêt du job Silver...")
        query.stop()
    except Exception as e:
        logger.error("Erreur critique durant le job Silver : %s", e)
        query.stop()
        raise


def parse_args():
    parser = argparse.ArgumentParser(
        description="Job PySpark Structured Streaming - Couche Silver Delta Lake & Great Expectations (FraudLens)"
    )

    default_bronze = os.getenv("BRONZE_DELTA_PATH", "lakehouse/bronze/transactions")
    default_silver = os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions")
    default_quarantine = os.getenv("SILVER_QUARANTINE_PATH", "lakehouse/silver/quarantine")
    default_checkpoint = os.getenv("SILVER_CHECKPOINT_PATH", "lakehouse/_checkpoints/silver_transactions")
    default_reports = os.getenv("QUALITY_REPORTS_PATH", "lakehouse/quality_reports")

    parser.add_argument("--bronze-path", type=str, default=default_bronze)
    parser.add_argument("--silver-path", type=str, default=default_silver)
    parser.add_argument("--quarantine-path", type=str, default=default_quarantine)
    parser.add_argument("--checkpoint-path", type=str, default=default_checkpoint)
    parser.add_argument("--reports-dir", type=str, default=default_reports)
    parser.add_argument("--once", action="store_true", help="Mode availableNow")
    parser.add_argument("--interval", type=int, default=5, help="Intervalle micro-batch en secondes")
    parser.add_argument(
        "--max-files-per-trigger",
        type=int,
        default=1,
        help="Nombre maximal de fichiers Bronze traités par micro-batch (défaut : 1)",
    )
    parser.add_argument(
        "--gx-sample-size",
        type=int,
        default=0,
        help="Si > 0 et lot > seuil : contrôles déterministes Spark SQL sur 100 % et Great Expectations sur cet échantillon.",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_silver_streaming(
        bronze_path=args.bronze_path,
        silver_path=args.silver_path,
        quarantine_path=args.quarantine_path,
        checkpoint_path=args.checkpoint_path,
        reports_dir=args.reports_dir,
        once=args.once,
        interval=args.interval,
        max_files_per_trigger=args.max_files_per_trigger,
        gx_sample_size=args.gx_sample_size,
    )

