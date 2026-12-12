"""Constructeur de SparkSession locale configurée pour Apache Kafka et Delta Lake.

Ce module initialise Spark avec les extensions Delta et les connecteurs nécessaires
au streaming en respectant l'architecture de données de FraudLens.
"""

import os
import sys
from pyspark.sql import SparkSession


def get_spark(app_name: str = "FraudLens-SparkSession", shuffle_partitions: int = 4) -> SparkSession:
    """Construit et retourne une SparkSession locale configurée pour Delta Lake et Kafka.

    Packages Scala 2.12 / Spark 3.5.x :
    - org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
    - io.delta:delta-spark_2.12:3.2.0
    """
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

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
        # Optimisations locales de shuffle et mémoire
        .config("spark.sql.shuffle.partitions", str(eff_partitions))
        .config("spark.default.parallelism", str(eff_partitions))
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

