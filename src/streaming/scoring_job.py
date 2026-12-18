"""Job PySpark Structured Streaming (Voie Rapide) — Scoring en temps réel FraudLens.

Lit le topic Kafka (défaut 'transactions_live') en Structured Streaming :
1. Parse le payload JSON avec TRANSACTION_PAYLOAD_SCHEMA.
2. Effectue une validation légère (champs non nuls, type PaySim connu, montants >= 0) ;
   oriente les lignes invalides vers 'lakehouse/speed/invalid' sans identifiant en clair.
3. Pseudonymise nameOrig et nameDest avec la fonction HMAC partagée (identique à Silver),
   supprime les identifiants en clair, puis calcule les features via compute_transaction_features
   directement sur le DataFrame Spark du micro-lot (même code que le batch).
4. Convertit le micro-lot en Pandas côté driver (toPandas), score avec le modèle MLflow chargé
   une seule fois depuis le registre par alias (staging ou staging-a1), et applique la décision
   à 3 niveaux basée sur les tags MLflow (ou surcharges CLI).
5. Persiste de manière idempotente (MERGE Delta sur transaction_id) dans 'lakehouse/gold/scores',
   en conservant isFraud dans 'label_vrai' (jamais utilisé pour le scoring).
"""

import argparse
from datetime import datetime, timezone
import hashlib
import hmac
import json
import logging
import os
import sys
import time
from typing import Any, Dict, List, Optional, Tuple
import uuid

from dotenv import load_dotenv
import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.alerts import service as alert_service
from src.alerts.explain import compute_xgboost_explanations
from src.common.db import get_connection
from src.features.transaction_features import FEATURE_COLUMNS, LABEL_COLUMN, compute_transaction_features
from src.ingestion.producer import ensure_topic_exists
from src.streaming.pseudonymization import get_hmac_secret_key
from src.streaming.silver_job import TRANSACTION_PAYLOAD_SCHEMA
from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensScoringJob")

VALID_TYPES: Tuple[str, ...] = ("CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER")

SCORES_SCHEMA = StructType([
    StructField("transaction_id", LongType(), False),
    StructField("step", IntegerType(), False),
    StructField("type", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("customer_pseudo_id", StringType(), False),
    StructField("score", DoubleType(), False),
    StructField("decision", StringType(), False),
    StructField("model_version", StringType(), False),
    StructField("model_alias", StringType(), False),
    StructField("produced_at", TimestampType(), False),
    StructField("scored_at", TimestampType(), False),
    StructField("latency_ms", DoubleType(), False),
    StructField("label_vrai", IntegerType(), False),
    StructField("settings_version", IntegerType(), True),
    StructField("job_started_at", TimestampType(), True),
])

# Colonnes transmises au service d'alertes (jamais label_vrai)
ALERT_SOURCE_COLUMNS = [
    "transaction_id", "customer_pseudo_id", "type", "amount", "score",
    "decision", "model_version", "settings_version", "explanation", "explanation_text",
    "produced_at", "scored_at",
]


def _load_settings_from_postgres() -> Optional[Dict[str, Any]]:
    """Lit la dernière version des seuils dans model_settings (PostgreSQL)."""
    with get_connection(role="scoring") as conn:
        return alert_service.get_active_settings(conn)


def resolve_active_thresholds(
    model_bundle: Dict[str, Any],
    settings_loader=None,
) -> Tuple[float, float, Optional[int], str]:
    """Seuils actifs pour un micro-lot : (seuil_bas, seuil_haut, settings_version, source).

    Priorité : options CLI explicites > dernière version de model_settings > repli sur
    les tags MLflow (avec avertissement) si PostgreSQL est indisponible ou vide.
    """
    mlflow_low = float(model_bundle["low_threshold"])
    mlflow_high = float(model_bundle["high_threshold"])
    if model_bundle.get("thresholds_overridden"):
        return mlflow_low, mlflow_high, None, "options CLI"

    loader = settings_loader or _load_settings_from_postgres
    try:
        settings = loader()
    except Exception as exc:  # PostgreSQL indisponible : le scoring continue
        first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
        logger.warning(
            "PostgreSQL indisponible pour lire model_settings (%s: %s) : repli sur les seuils "
            "des tags MLflow (bas=%.6f, haut=%.6f).",
            type(exc).__name__, first_line, mlflow_low, mlflow_high,
        )
        return mlflow_low, mlflow_high, None, "tags MLflow (repli)"

    if settings is None:
        logger.warning(
            "model_settings est vide : repli sur les seuils des tags MLflow (bas=%.6f, haut=%.6f).",
            mlflow_low, mlflow_high,
        )
        return mlflow_low, mlflow_high, None, "tags MLflow (repli)"

    low_thr = float(settings["low_threshold"])
    high_thr = float(settings["high_threshold"])
    if low_thr > high_thr:
        raise ValueError(f"model_settings v{settings['version']} incohérent : bas {low_thr} > haut {high_thr}.")
    return low_thr, high_thr, int(settings["version"]), "model_settings"


def insert_alerts_safely(out_pdf: pd.DataFrame, batch_id: int, source: str = "scoring_job") -> Optional[int]:
    """Insère les alertes du micro-lot ; journalise l'erreur sans interrompre le scoring."""
    candidates = out_pdf[out_pdf["decision"].isin(alert_service.ALERT_DECISIONS)]
    if candidates.empty:
        return 0
    records = candidates[ALERT_SOURCE_COLUMNS].to_dict("records")
    try:
        with get_connection(role="scoring") as conn:
            return alert_service.insert_alerts(conn, records, source=source)
    except Exception as exc:
        first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
        logger.error(
            "Micro-lot #%d : insertion de %d alerte(s) impossible (%s: %s). Le scoring continue ; "
            "lancer 'python -m src.alerts.backfill' pour rattraper.",
            batch_id, len(records), type(exc).__name__, first_line,
        )
        return None


def compute_kafka_lag(
    bootstrap_servers: str,
    max_offsets_by_partition: Dict[Tuple[str, int], int],
) -> int:
    """Calcule le retard Kafka total (messages non encore consommés) sur les partitions du lot."""
    if not bootstrap_servers or not max_offsets_by_partition:
        return 0
    try:
        from confluent_kafka import Consumer, TopicPartition
    except ImportError:
        return 0

    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"fraudlens-lag-probe-{uuid.uuid4().hex[:8]}",
        "enable.auto.commit": False,
    }
    consumer = None
    try:
        consumer = Consumer(conf)
        total_lag = 0
        for (topic_name, part_id), max_off in max_offsets_by_partition.items():
            tp = TopicPartition(str(topic_name), int(part_id))
            _, high_watermark = consumer.get_watermark_offsets(tp, timeout=2.0, cached=False)
            if high_watermark is not None and high_watermark > 0:
                total_lag += max(0, int(high_watermark) - 1 - int(max_off))
        return int(total_lag)
    except Exception as exc:
        logger.debug("Calcul lag Kafka ignoré (%s: %s)", type(exc).__name__, exc)
        return 0
    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception:
                pass


def insert_pipeline_metric_safely(metric_row: Dict[str, Any]) -> None:
    """Enregistre les métriques du micro-lot dans pipeline_metrics sans jamais interrompre le scoring."""
    try:
        with get_connection(autocommit=True, role="scoring") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO pipeline_metrics (
                        batch_id, topic, model_version, model_alias, settings_version,
                        rows_scored, alerts_created, spark_ms, explain_ms, pg_ms,
                        delta_ms, total_ms, throughput_tps,
                        alert_latency_median_ms, alert_latency_p95_ms, kafka_lag
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                    """,
                    (
                        int(metric_row["batch_id"]),
                        str(metric_row["topic"]),
                        metric_row.get("model_version"),
                        metric_row.get("model_alias"),
                        metric_row.get("settings_version"),
                        int(metric_row["rows_scored"]),
                        int(metric_row["alerts_created"]),
                        float(metric_row["spark_ms"]),
                        float(metric_row["explain_ms"]),
                        float(metric_row["pg_ms"]),
                        float(metric_row["delta_ms"]),
                        float(metric_row["total_ms"]),
                        float(metric_row["throughput_tps"]),
                        metric_row.get("alert_latency_median_ms"),
                        metric_row.get("alert_latency_p95_ms"),
                        int(metric_row.get("kafka_lag", 0)),
                    ),
                )
    except Exception as exc:
        first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
        logger.warning(
            "Micro-lot #%s : écriture pipeline_metrics impossible (%s: %s).",
            metric_row.get("batch_id"), type(exc).__name__, first_line,
        )


def ensure_scores_settings_version_column(spark, scores_path: str) -> None:
    """Ajoute settings_version et job_started_at à une table Delta gold/scores existante si absents."""
    from delta.tables import DeltaTable

    if not os.path.exists(scores_path) or not DeltaTable.isDeltaTable(spark, scores_path):
        return
    existing_cols = set(spark.read.format("delta").load(scores_path).columns)
    abs_path = os.path.abspath(scores_path).replace("\\", "/")
    if "settings_version" not in existing_cols:
        spark.sql(f"ALTER TABLE delta.`{abs_path}` ADD COLUMNS (settings_version INT)")
        logger.info("Colonne settings_version ajoutée à la table Delta %s.", scores_path)
    if "job_started_at" not in existing_cols:
        spark.sql(f"ALTER TABLE delta.`{abs_path}` ADD COLUMNS (job_started_at TIMESTAMP)")
        logger.info("Colonne job_started_at ajoutée à la table Delta %s.", scores_path)


def classify_decision(score: float, low_threshold: float, high_threshold: float) -> str:
    """Applique la décision métier à 3 niveaux à partir des seuils bas et haut."""
    if score >= high_threshold:
        return "bloquer simulé"
    if score >= low_threshold:
        return "vérifier"
    return "laisser passer"


def compute_latency_ms(produced_at_val: Any, scored_at_dt: datetime) -> float:
    """Calcule la latence de bout en bout (scored_at - produced_at) en millisecondes."""
    ts = pd.to_datetime(produced_at_val, utc=True, errors="coerce")
    if pd.isna(ts):
        return 0.0
    diff_ms = (scored_at_dt - ts.to_pydatetime()).total_seconds() * 1000.0
    return float(max(0.0, diff_ms))


def score_features_matrix(model: Any, algo: str, X: np.ndarray) -> np.ndarray:
    """Retourne les probabilités / scores de fraude pour la matrice de features."""
    if hasattr(model, "predict_proba"):
        return np.asarray(model.predict_proba(X)[:, 1], dtype=float)
    if algo == "iforest":
        return np.asarray(-model.decision_function(X), dtype=float)
    return np.asarray(model.predict(X), dtype=float)


def load_registered_model_bundle(
    tracking_uri: str,
    model_name: str,
    model_alias: str = "production",
    low_threshold_override: Optional[float] = None,
    high_threshold_override: Optional[float] = None,
) -> Dict[str, Any]:
    """Charge uniquement le modèle enregistré sous l'alias 'production' et refuse tout autre alias ou absence."""
    import mlflow
    from mlflow.tracking import MlflowClient

    if model_alias != "production":
        raise ValueError(
            f"Alias '{model_alias}' interdit en exécution : seul l'alias 'production' est autorisé "
            f"(staging, staging-a1 et challenger sont archivés)."
        )

    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient()

    try:
        mv = client.get_model_version_by_alias(model_name, "production")
    except Exception as exc:
        raise RuntimeError(
            f"Refus de démarrage : l'alias 'production' est absent sur '{model_name}' ({tracking_uri}). "
            f"Exécutez 'python -m src.models.select_production' d'abord."
        ) from exc
    run = client.get_run(mv.run_id)
    params = run.data.params
    tags = run.data.tags
    metrics = run.data.metrics

    algo = params.get("model_name", "xgboost")
    active_features: List[str] = json.loads(
        params.get("active_features", json.dumps(FEATURE_COLUMNS))
    )
    if LABEL_COLUMN in active_features:
        raise ValueError(f"Sécurité anti-fuite : '{LABEL_COLUMN}' interdit dans active_features.")

    low_thr = (
        float(low_threshold_override)
        if low_threshold_override is not None
        else float(tags.get("threshold_low_verify", metrics.get("selected_threshold", 0.5)))
    )
    high_thr = (
        float(high_threshold_override)
        if high_threshold_override is not None
        else float(tags.get("threshold_high_block", low_thr))
    )
    if low_thr > high_thr:
        raise ValueError(
            f"Le seuil bas ({low_thr}) ne peut pas dépasser le seuil haut ({high_thr})."
        )

    model_uri = f"models:/{model_name}@{model_alias}"
    source_uri = str(getattr(mv, "source", "") or "")
    if os.name == "posix" and "/mlruns/" in source_uri and not os.path.exists(source_uri.replace("file://", "")):
        rel = source_uri.split("/mlruns/", 1)[1]
        local_model_dir = os.path.abspath(os.path.join("mlruns", rel))
        if os.path.exists(local_model_dir):
            model_uri = local_model_dir
    if algo == "xgboost":
        import mlflow.xgboost
        model = mlflow.xgboost.load_model(model_uri)
    else:
        import mlflow.sklearn
        model = mlflow.sklearn.load_model(model_uri)

    feature_config = tags.get("feature_config") or (
        "complet" if len(active_features) == len(FEATURE_COLUMNS) else "A1"
    )
    return {
        "model": model,
        "algo": algo,
        "version": str(mv.version),
        "alias": model_alias,
        "run_id": mv.run_id,
        "feature_config": feature_config,
        "active_features": active_features,
        "low_threshold": low_thr,
        "high_threshold": high_thr,
        "metrics": {k: float(v) for k, v in metrics.items()},
    }


def set_portable_mlflow_experiment(tracking_uri: str, experiment_name: str) -> None:
    """Configure l'expérience MLflow en conteneur Linux si artifact_location vient de Windows."""
    import mlflow

    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.tracking.MlflowClient()
    exp = client.get_experiment_by_name(experiment_name)
    if os.name == "posix" and exp is not None and ":/" in str(exp.artifact_location):
        alt_name = f"{experiment_name}_container"
        if client.get_experiment_by_name(alt_name) is None:
            mlflow.create_experiment(alt_name, artifact_location=os.path.abspath("mlruns"))
        mlflow.set_experiment(alt_name)
    else:
        mlflow.set_experiment(experiment_name)


def _build_light_validation_condition():
    """Expression Spark SQL de validation légère pour la voie rapide."""
    return (
        F.col("payload").isNotNull()
        & F.col("payload.transaction_id").isNotNull()
        & F.col("payload.step").isNotNull()
        & (F.col("payload.step") >= 0)
        & F.col("payload.type").isin(*VALID_TYPES)
        & F.col("payload.amount").isNotNull()
        & (F.col("payload.amount") >= 0.0)
        & F.col("payload.nameOrig").isNotNull()
        & (F.length(F.trim(F.col("payload.nameOrig"))) > 0)
        & F.col("payload.oldbalanceOrg").isNotNull()
        & (F.col("payload.oldbalanceOrg") >= 0.0)
        & F.col("payload.newbalanceOrig").isNotNull()
        & (F.col("payload.newbalanceOrig") >= 0.0)
        & F.col("payload.nameDest").isNotNull()
        & (F.length(F.trim(F.col("payload.nameDest"))) > 0)
        & F.col("payload.oldbalanceDest").isNotNull()
        & (F.col("payload.oldbalanceDest") >= 0.0)
        & F.col("payload.newbalanceDest").isNotNull()
        & (F.col("payload.newbalanceDest") >= 0.0)
        & F.col("payload.isFraud").isin(0, 1)
        & F.col("payload.produced_at").isNotNull()
    )


def pseudonymize_series_hmac(series: pd.Series, secret_key: bytes) -> pd.Series:
    """Pseudonymise une Series pandas côté driver via hmac standard (identique à Silver, sans UDF Spark)."""
    return series.map(
        lambda val: None
        if val is None or not str(val).strip()
        else hmac.new(secret_key, str(val).strip().encode("utf-8"), hashlib.sha256).hexdigest()
    )


def get_or_create_txn_app_id(checkpoint_path: str, model_alias: str) -> str:
    """Construit et persiste un txnAppId unique lié au répertoire du checkpoint.

    Si le checkpoint est conservé au redémarrage, le même txnAppId garantit
    l'idempotence via txnVersion = batch_id. Si le checkpoint est supprimé alors
    que la table Delta existe toujours, un nouvel identifiant est généré pour
    qu'aucune écriture de lot (batch_id=0, 1, ...) ne soit ignorée silencieusement.
    """
    os.makedirs(checkpoint_path, exist_ok=True)
    id_file = os.path.join(checkpoint_path, "_txn_app_id")
    if os.path.exists(id_file):
        existing = open(id_file, "r", encoding="utf-8").read().strip()
        if existing:
            return existing
    app_id = f"fraudlens-{model_alias}-{uuid.uuid4().hex[:12]}"
    with open(id_file, "w", encoding="utf-8") as fh:
        fh.write(app_id)
    return app_id


def _record_delta_commit_timing(scores_path: str, batch_id: int, scored_at_dt: datetime, delta_commit_ms: float) -> None:
    """Enregistre la durée mesurée du commit Delta pour le calcul de latence jusqu'à Delta."""
    os.makedirs(scores_path, exist_ok=True)
    timing_file = os.path.join(scores_path, "_delta_commit_timings.jsonl")
    entry = {
        "batch_id": int(batch_id),
        "scored_at": scored_at_dt.isoformat(),
        "delta_commit_ms": float(delta_commit_ms),
    }
    with open(timing_file, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\n")


def write_scores_to_delta(
    spark,
    scores_spark_df: DataFrame,
    scores_path: str,
    *,
    write_mode: str,
    batch_id: int,
    txn_app_id: str,
    coalesce_single: bool = True,
) -> Tuple[int, float, float]:
    """Écrit les scores dans Delta et retourne (lignes_insérées, dedup_read_ms, commit_ms)."""
    from delta.tables import DeltaTable

    t_start = time.perf_counter()
    dedup_read_ms = 0.0
    n_rows = scores_spark_df.count() if write_mode == "merge" else None
    write_df = scores_spark_df.coalesce(1) if coalesce_single else scores_spark_df

    if write_mode == "txn_idempotent":
        (
            write_df.write.format("delta")
            .mode("append")
            .option("txnAppId", txn_app_id)
            .option("txnVersion", str(batch_id))
            .save(scores_path)
        )
        commit_ms = (time.perf_counter() - t_start) * 1000.0
        return -1, dedup_read_ms, commit_ms

    if os.path.exists(scores_path) and DeltaTable.isDeltaTable(spark, scores_path):
        if write_mode == "merge":
            delta_scores = DeltaTable.forPath(spark, scores_path)
            (
                delta_scores.alias("target")
                .merge(
                    scores_spark_df.alias("source"),
                    "target.transaction_id = source.transaction_id",
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
            commit_ms = (time.perf_counter() - t_start) * 1000.0
            try:
                op_metrics = delta_scores.history(1).select("operationMetrics").collect()[0]["operationMetrics"]
                return int(op_metrics.get("numTargetRowsInserted", n_rows or 0)), dedup_read_ms, commit_ms
            except Exception:
                return (n_rows or 0), dedup_read_ms, commit_ms

        # append_antijoin : sépare lecture des IDs existants et commit Delta
        existing_ids = set(
            spark.read.format("delta").load(scores_path).select("transaction_id").toPandas()["transaction_id"].tolist()
        )
        t_after_read = time.perf_counter()
        dedup_read_ms = (t_after_read - t_start) * 1000.0
        filtered_df = (
            write_df.filter(~F.col("transaction_id").isin(list(existing_ids)))
            if existing_ids else write_df
        )
        filtered_df.write.format("delta").mode("append").save(scores_path)
        commit_ms = (time.perf_counter() - t_after_read) * 1000.0
        return -1, dedup_read_ms, commit_ms

    write_df.write.format("delta").mode("append").save(scores_path)
    commit_ms = (time.perf_counter() - t_start) * 1000.0
    return -1, dedup_read_ms, commit_ms


def score_micro_batch(
    batch_df: DataFrame,
    batch_id: int,
    model_bundle: Dict[str, Any],
    secret_key: bytes,
    scores_path: str,
    invalid_path: str,
    write_mode: str = "txn_idempotent",
    job_started_at: Optional[datetime] = None,
    txn_app_id: Optional[str] = None,
    alert_inserter=None,
    delta_writer=None,
    bootstrap_servers: Optional[str] = None,
    metrics_recorder=None,
) -> int:
    """Traite, valide, enrichit et score un micro-lot Kafka côté driver (foreachBatch)."""
    t0 = time.perf_counter()
    if batch_df.isEmpty():
        logger.info("Micro-lot #%d vide.", batch_id)
        return 0

    spark = batch_df.sparkSession
    parsed_df = batch_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), TRANSACTION_PAYLOAD_SCHEMA).alias("payload"),
    )

    valid_cond = _build_light_validation_condition()
    invalid_raw = parsed_df.filter(~valid_cond)
    if not invalid_raw.isEmpty():
        # Aucun identifiant en clair (nameOrig/nameDest exclus) ni JSON brut dans speed/invalid
        invalid_out = invalid_raw.select(
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("payload.transaction_id").alias("transaction_id"),
            F.col("payload.step").alias("step"),
            F.col("payload.type").alias("type"),
            F.col("payload.amount").alias("amount"),
            F.col("payload.produced_at").alias("produced_at"),
            F.lit("validation_legere_echouee").alias("invalid_reason"),
            F.current_timestamp().alias("recorded_at"),
        )
        n_invalid = invalid_out.count()
        invalid_out.write.format("delta").mode("append").save(invalid_path)
        logger.warning("Micro-lot #%d : %d ligne(s) invalide(s) écrite(s) dans %s.", batch_id, n_invalid, invalid_path)

    valid_raw = parsed_df.filter(valid_cond).select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "payload.*",
    )
    if valid_raw.isEmpty():
        return 0

    # Calcul des features sur le DataFrame Spark du lot via le module partagé (aucun UDF)
    enriched_spark_df = compute_transaction_features(valid_raw)

    active_features: List[str] = model_bundle["active_features"]
    cols_for_driver = list(dict.fromkeys([
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "transaction_id",
        "step",
        "type",
        "amount",
        "nameOrig",
        "produced_at",
        LABEL_COLUMN,
    ] + active_features))

    batch_pdf = enriched_spark_df.select(*cols_for_driver).toPandas()
    if batch_pdf.empty:
        return 0
    t_spark = time.perf_counter()

    max_offsets_by_partition: Dict[Tuple[str, int], int] = {}
    if {"kafka_topic", "kafka_partition", "kafka_offset"}.issubset(batch_pdf.columns):
        grouped_offs = batch_pdf.groupby(["kafka_topic", "kafka_partition"], dropna=True)["kafka_offset"].max()
        for (tp_name, p_id), max_off in grouped_offs.items():
            max_offsets_by_partition[(str(tp_name), int(p_id))] = int(max_off)
        batch_pdf = batch_pdf.drop(columns=["kafka_topic", "kafka_partition", "kafka_offset"])

    # Pseudonymisation HMAC côté driver en pandas, puis suppression immédiate de nameOrig
    batch_pdf["customer_pseudo_id"] = pseudonymize_series_hmac(batch_pdf["nameOrig"], secret_key)
    batch_pdf = batch_pdf.drop(columns=["nameOrig"])

    # Déduplication intra-lot par transaction_id pour garantir l'unicité avant écriture
    batch_pdf = batch_pdf.drop_duplicates(subset=["transaction_id"], keep="last").reset_index(drop=True)

    X_batch = batch_pdf[active_features].values.astype(float)
    scores = score_features_matrix(model_bundle["model"], model_bundle["algo"], X_batch)
    t_score = time.perf_counter()

    scored_at_dt = datetime.now(timezone.utc)
    started_dt = job_started_at or scored_at_dt
    low_thr, high_thr, settings_version, thresholds_source = resolve_active_thresholds(model_bundle)
    t_thresh = time.perf_counter()

    produced_ts = pd.to_datetime(batch_pdf["produced_at"], utc=True)
    latencies_ms = [compute_latency_ms(p, scored_at_dt) for p in batch_pdf["produced_at"]]
    decisions = [classify_decision(float(s), low_thr, high_thr) for s in scores]

    out_pdf = pd.DataFrame({
        "transaction_id": batch_pdf["transaction_id"].astype("int64"),
        "step": batch_pdf["step"].astype("int32"),
        "type": batch_pdf["type"].astype(str),
        "amount": batch_pdf["amount"].astype("float64"),
        "customer_pseudo_id": batch_pdf["customer_pseudo_id"].astype(str),
        "score": np.asarray(scores, dtype="float64"),
        "decision": decisions,
        "model_version": model_bundle["version"],
        "model_alias": model_bundle["alias"],
        "produced_at": produced_ts.dt.tz_convert(None),
        "scored_at": pd.Timestamp(scored_at_dt).tz_convert(None),
        "latency_ms": np.asarray(latencies_ms, dtype="float64"),
        "label_vrai": batch_pdf[LABEL_COLUMN].astype("int32"),
        "settings_version": pd.Series([settings_version] * len(batch_pdf), dtype="object"),
        "job_started_at": pd.Timestamp(started_dt).tz_convert(None),
    })

    # 1. Explications TreeSHAP (pred_contribs) uniquement pour les alertes du lot
    t_explain_start = time.perf_counter()
    alert_mask = out_pdf["decision"].isin(alert_service.ALERT_DECISIONS).values
    out_pdf["explanation"] = None
    out_pdf["explanation_text"] = None
    explain_max_diff = 0.0
    if np.any(alert_mask) and model_bundle["algo"] == "xgboost":
        alert_indices = np.where(alert_mask)[0]
        ctx_rows = batch_pdf.iloc[alert_indices][["step", "type", "amount"]].to_dict("records")
        expl_list, explain_max_diff = compute_xgboost_explanations(
            model=model_bundle["model"],
            X=X_batch[alert_indices],
            active_features=active_features,
            scores=np.asarray(scores, dtype=float)[alert_indices],
            row_contexts=ctx_rows,
        )
        for pos, expl in zip(alert_indices, expl_list):
            out_pdf.at[pos, "explanation"] = expl["explanation"]
            out_pdf.at[pos, "explanation_text"] = expl["explanation_text"]
    t_explain = time.perf_counter()

    # 2. Alertes PostgreSQL AVANT l'écriture Delta des scores (erreur journalisée, scoring non interrompu)
    alert_pdf = out_pdf.copy()
    alert_pdf["produced_at"] = produced_ts.dt.to_pydatetime()
    alert_pdf["scored_at"] = scored_at_dt
    inserter = alert_inserter or insert_alerts_safely
    created_alerts = inserter(alert_pdf, batch_id)
    pg_done_dt = datetime.now(timezone.utc)
    t_pg = time.perf_counter()

    alert_lat_median_ms: Optional[float] = None
    alert_lat_p95_ms: Optional[float] = None
    if np.any(alert_mask):
        alert_latencies = [
            compute_latency_ms(p, pg_done_dt)
            for p in alert_pdf.loc[alert_mask, "produced_at"]
        ]
        if alert_latencies:
            alert_lat_median_ms = float(np.median(alert_latencies))
            alert_lat_p95_ms = float(np.percentile(alert_latencies, 95))

    # 3. Écriture Delta des scores
    delta_pdf = out_pdf.drop(columns=["explanation", "explanation_text"])
    scores_spark_df = spark.createDataFrame(delta_pdf, schema=SCORES_SCHEMA)
    writer_fn = delta_writer or write_scores_to_delta
    written_cnt, dedup_read_ms, delta_commit_ms = writer_fn(
        spark,
        scores_spark_df,
        scores_path,
        write_mode=write_mode,
        batch_id=batch_id,
        txn_app_id=txn_app_id or f"fraudlens-{model_bundle['alias']}",
    )
    if delta_writer is None:
        _record_delta_commit_timing(scores_path, batch_id, scored_at_dt, delta_commit_ms)
    n_inserted = len(out_pdf) if written_cnt < 0 else written_cnt
    t_delta = time.perf_counter()

    logger.info(
        "Micro-lot #%d scoré (%d tx, %d insérées, mode=%s) via %s@%s (v%s) "
        "[seuils %.6f / %.6f, source=%s, sv=%s] | temps(ms): spark=%.0f score=%.0f thresh=%.0f explain=%.0f pg=%.0f "
        "dedup_read=%.0f delta_commit=%.0f delta=%.0f total=%.0f",
        batch_id,
        len(out_pdf),
        n_inserted,
        write_mode,
        "fraudlens-detector",
        model_bundle["alias"],
        model_bundle["version"],
        low_thr,
        high_thr,
        thresholds_source,
        settings_version,
        (t_spark - t0) * 1000.0,
        (t_score - t_spark) * 1000.0,
        (t_thresh - t_score) * 1000.0,
        (t_explain - t_explain_start) * 1000.0,
        (t_pg - t_explain) * 1000.0,
        dedup_read_ms,
        delta_commit_ms,
        (t_delta - t_pg) * 1000.0,
        (t_delta - t0) * 1000.0,
    )
    if created_alerts is not None and created_alerts > 0:
        logger.info(
            "Micro-lot #%d : %d alerte(s) créée(s) avant Delta avec explications (écart max pred_contribs=%.3e).",
            batch_id, created_alerts, explain_max_diff,
        )

    should_record_metrics = metrics_recorder is not None or (alert_inserter is None and delta_writer is None)
    if should_record_metrics:
        total_ms = (t_delta - t0) * 1000.0
        topic_label = (
            next(iter(max_offsets_by_partition))[0]
            if max_offsets_by_partition
            else os.getenv("KAFKA_TOPIC_LIVE", "transactions_live")
        )
        lag_val = (
            compute_kafka_lag(bootstrap_servers, max_offsets_by_partition)
            if bootstrap_servers and max_offsets_by_partition
            else 0
        )
        metric_payload = {
            "batch_id": int(batch_id),
            "topic": topic_label,
            "model_version": str(model_bundle.get("version") or ""),
            "model_alias": str(model_bundle.get("alias") or ""),
            "settings_version": settings_version,
            "rows_scored": int(len(out_pdf)),
            "alerts_created": int(created_alerts or 0),
            "spark_ms": float((t_spark - t0) * 1000.0),
            "explain_ms": float((t_explain - t_explain_start) * 1000.0),
            "pg_ms": float((t_pg - t_explain) * 1000.0),
            "delta_ms": float((t_delta - t_pg) * 1000.0),
            "total_ms": float(total_ms),
            "throughput_tps": float(len(out_pdf) / (total_ms / 1000.0)) if total_ms > 0 else 0.0,
            "alert_latency_median_ms": alert_lat_median_ms,
            "alert_latency_p95_ms": alert_lat_p95_ms,
            "kafka_lag": int(lag_val),
        }
        recorder = metrics_recorder or insert_pipeline_metric_safely
        recorder(metric_payload)

    return n_inserted


def run_scoring_streaming(
    bootstrap_servers: str,
    topic: str,
    tracking_uri: str,
    model_name: str,
    model_alias: str,
    scores_path: str,
    invalid_path: str,
    checkpoint_path: str,
    once: bool,
    interval: int,
    starting_offsets: str = "earliest",
    low_threshold: Optional[float] = None,
    high_threshold: Optional[float] = None,
    max_offsets_per_trigger: Optional[int] = 2000,
    stop_file: Optional[str] = None,
    shuffle_partitions: int = 4,
    write_mode: str = "txn_idempotent",
) -> None:
    """Lance le job Structured Streaming de scoring sur le topic Kafka cible."""
    secret_key = get_hmac_secret_key()
    job_started_at = datetime.now(timezone.utc)

    model_bundle = load_registered_model_bundle(
        tracking_uri=tracking_uri,
        model_name=model_name,
        model_alias=model_alias,
        low_threshold_override=low_threshold,
        high_threshold_override=high_threshold,
    )
    model_bundle["thresholds_overridden"] = low_threshold is not None or high_threshold is not None
    logger.info(
        "Modèle chargé une fois : %s@%s (v%s, algo=%s, %d features, seuil_bas=%.6f, seuil_haut=%.6f)",
        model_name,
        model_bundle["alias"],
        model_bundle["version"],
        model_bundle["algo"],
        len(model_bundle["active_features"]),
        model_bundle["low_threshold"],
        model_bundle["high_threshold"],
    )

    ensure_topic_exists(bootstrap_servers=bootstrap_servers, topic_name=topic)

    spark = get_spark(app_name=f"FraudLens-Speed-Scoring-{model_alias}", shuffle_partitions=shuffle_partitions)
    ensure_scores_settings_version_column(spark, scores_path)
    init_low, init_high, init_sv, init_src = resolve_active_thresholds(model_bundle)
    logger.info(
        "Seuils actifs au démarrage (relus à chaque micro-lot) : bas=%.6f, haut=%.6f, source=%s, settings_version=%s",
        init_low, init_high, init_src, init_sv,
    )
    total_scored_state = {"count": 0}

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
    )
    if max_offsets_per_trigger is not None and max_offsets_per_trigger > 0:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))

    kafka_stream = reader.load()
    txn_app_id = get_or_create_txn_app_id(checkpoint_path, model_alias)
    logger.info("txnAppId lié au checkpoint (%s) : %s", checkpoint_path, txn_app_id)

    def _foreach_batch_handler(batch_df: DataFrame, batch_id: int) -> None:
        inserted = score_micro_batch(
            batch_df=batch_df,
            batch_id=batch_id,
            model_bundle=model_bundle,
            secret_key=secret_key,
            scores_path=scores_path,
            invalid_path=invalid_path,
            write_mode=write_mode,
            job_started_at=job_started_at,
            txn_app_id=txn_app_id,
            bootstrap_servers=bootstrap_servers,
        )
        if inserted > 0:
            total_scored_state["count"] += inserted
            logger.info("Progression cumulée Delta scores : %d transactions scorées.", total_scored_state["count"])

    writer = (
        kafka_stream.writeStream
        .foreachBatch(_foreach_batch_handler)
        .option("checkpointLocation", checkpoint_path)
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{interval} seconds")

    if stop_file and os.path.exists(stop_file):
        os.remove(stop_file)

    query = writer.start()
    last_logged_batch_id = -1
    try:
        if once or not stop_file:
            query.awaitTermination()
            lp = query.lastProgress
            if lp and lp.get("numInputRows", 0) > 0:
                logger.info("lastProgress durationMs (batch #%s, rows=%s) : %s",
                            lp.get("batchId"), lp.get("numInputRows"), lp.get("durationMs"))
        else:
            while query.isActive:
                query.awaitTermination(timeout=2)
                lp = query.lastProgress
                if lp and lp.get("batchId", -1) > last_logged_batch_id and lp.get("numInputRows", 0) > 0:
                    last_logged_batch_id = int(lp["batchId"])
                    logger.info("lastProgress durationMs (batch #%d, rows=%d) : %s",
                                last_logged_batch_id, lp.get("numInputRows", 0), lp.get("durationMs"))
                if os.path.exists(stop_file):
                    logger.info("Signal d'arrêt détecté (%s). Arrêt propre du flux streaming...", stop_file)
                    query.stop()
                    try:
                        os.remove(stop_file)
                    except OSError:
                        pass
                    break
        logger.info("Job scoring en streaming terminé avec succès (total scoré : %d).", total_scored_state["count"])
    except KeyboardInterrupt:
        logger.warning("Interruption manuelle détectée. Arrêt propre du flux...")
        query.stop()


def parse_args():
    parser = argparse.ArgumentParser(description="Job Structured Streaming - Voie rapide FraudLens")
    default_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    default_uri = os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
    default_scores = os.getenv("SCORES_DELTA_PATH", "lakehouse/gold/scores")
    default_invalid = os.getenv("SPEED_INVALID_PATH", "lakehouse/speed/invalid")

    parser.add_argument("--bootstrap-servers", type=str, default=default_servers)
    parser.add_argument("--topic", type=str, default="transactions_live")
    parser.add_argument("--tracking-uri", type=str, default=default_uri)
    parser.add_argument("--model-name", type=str, default="fraudlens-detector")
    parser.add_argument("--model-alias", type=str, default="production")
    parser.add_argument("--scores-path", type=str, default=default_scores)
    parser.add_argument("--invalid-path", type=str, default=default_invalid)
    parser.add_argument("--checkpoint-path", type=str, default=None)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=int, default=2)
    parser.add_argument("--starting-offsets", type=str, default="earliest")
    parser.add_argument("--low-threshold", type=float, default=None)
    parser.add_argument("--high-threshold", type=float, default=None)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=2000)
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    parser.add_argument(
        "--write-mode",
        type=str,
        default="txn_idempotent",
        choices=["txn_idempotent", "append_antijoin", "merge"],
    )
    parser.add_argument("--stop-file", type=str, default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    ckpt = args.checkpoint_path or os.getenv(
        "SPEED_CHECKPOINT_PATH", f"lakehouse/_checkpoints/speed_scores_{args.model_alias}"
    )
    stop_f = args.stop_file or f"lakehouse/_checkpoints/stop_{args.model_alias}"
    run_scoring_streaming(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        tracking_uri=args.tracking_uri,
        model_name=args.model_name,
        model_alias=args.model_alias,
        scores_path=args.scores_path,
        invalid_path=args.invalid_path,
        checkpoint_path=ckpt,
        once=args.once,
        interval=args.interval,
        starting_offsets=args.starting_offsets,
        low_threshold=args.low_threshold,
        high_threshold=args.high_threshold,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
        stop_file=stop_f,
        shuffle_partitions=args.shuffle_partitions,
        write_mode=args.write_mode,
    )
