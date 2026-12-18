"""Constructeur de SparkSession locale configurée pour Apache Kafka et Delta Lake.

Ce module initialise Spark avec les extensions Delta et les connecteurs nécessaires
au streaming en respectant l'architecture de données de FraudLens.
"""

import atexit
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import uuid
from pyspark.sql import SparkSession

_PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _resolve_spark_local_base() -> Path:
    """Retourne le répertoire racine pour spark.local.dir (.spark_tmp/ dans le dépôt si accessible)."""
    env_dir = (os.getenv("SPARK_LOCAL_DIR") or "").strip()
    if env_dir:
        base = Path(env_dir)
        base.mkdir(parents=True, exist_ok=True)
        return base

    repo_tmp = _PROJECT_ROOT / ".spark_tmp"
    try:
        repo_tmp.mkdir(parents=True, exist_ok=True)
        probe = repo_tmp / f".write_probe_{os.getpid()}"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        return repo_tmp
    except OSError:
        fb = Path(tempfile.gettempdir()) / "fraudlens_spark_tmp"
        fb.mkdir(parents=True, exist_ok=True)
        return fb


def cleanup_old_spark_tmp(base_dir: Path, max_age_seconds: int = 86400) -> int:
    """Supprime au démarrage les sous-répertoires .spark_tmp/ plus vieux d'un jour (arrêts brutaux)."""
    if not base_dir.exists():
        return 0
    cutoff = time.time() - max_age_seconds
    removed = 0
    for entry in base_dir.iterdir():
        try:
            if entry.stat().st_mtime < cutoff:
                if entry.is_dir():
                    shutil.rmtree(entry, ignore_errors=True)
                else:
                    entry.unlink(missing_ok=True)
                removed += 1
        except OSError:
            continue
    return removed


def get_spark(app_name: str = "FraudLens-SparkSession", shuffle_partitions: int = 4) -> SparkSession:
    """Construit et retourne une SparkSession locale configurée pour Delta Lake et Kafka.

    Packages Scala 2.12 / Spark 3.5.x :
    - org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
    - io.delta:delta-spark_2.12:3.2.0
    """
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    base_tmp = _resolve_spark_local_base()
    cleanup_old_spark_tmp(base_tmp, max_age_seconds=86400)
    session_tmp = base_tmp / f"run_{os.getpid()}_{uuid.uuid4().hex[:8]}"
    session_tmp.mkdir(parents=True, exist_ok=True)
    atexit.register(shutil.rmtree, session_tmp, True)

    packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        "io.delta:delta-spark_2.12:3.2.0",
    ]
    packages_str = ",".join(packages)

    eff_partitions = int(os.getenv("SPARK_SHUFFLE_PARTITIONS") or shuffle_partitions)
    driver_mem = (os.getenv("SPARK_DRIVER_MEMORY") or "").strip()

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.local.dir", str(session_tmp))
        .config("spark.ui.enabled", "false")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.network.timeout", "300s")
        .config("spark.driver.extraJavaOptions", "-Djava.net.preferIPv4Stack=true")
        .config("spark.jars.packages", packages_str)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config("spark.sql.session.timeZone", "UTC")
        # Optimisations locales de shuffle, snapshot Delta et mémoire
        .config("spark.sql.shuffle.partitions", str(eff_partitions))
        .config("spark.default.parallelism", str(eff_partitions))
        .config("spark.databricks.delta.snapshotPartitions", str(eff_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config(
            "spark.sql.parquet.compression.codec",
            os.getenv("SPARK_PARQUET_COMPRESSION", "snappy"),
        )
    )
    if driver_mem:
        builder = builder.config("spark.driver.memory", driver_mem)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
