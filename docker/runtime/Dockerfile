# syntax=docker/dockerfile:1
# Réutilise l'image socle locale fraudlens-airflow:latest (/opt/fraudlens-venv + Java 17)
# afin d'éviter la duplication de plusieurs Go de dépendances PySpark/Torch sur disque.
FROM fraudlens-airflow:latest

USER root
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/java-17 \
    SPARK_LOCAL_IP=127.0.0.1 \
    PATH="/opt/fraudlens-venv/bin:${PATH}"

RUN mkdir -p /app /root/.ivy2 && /opt/fraudlens-venv/bin/pip install --no-cache-dir psycopg_pool==3.3.4
WORKDIR /app
ENTRYPOINT []
