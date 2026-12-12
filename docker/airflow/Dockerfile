# syntax=docker/dockerfile:1
FROM apache/airflow:2.10.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sf /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17 \
    && python3 -m venv /opt/fraudlens-venv \
    && mkdir -p /home/airflow/.ivy2 \
    && chown -R airflow:root /opt/fraudlens-venv /home/airflow/.ivy2

ENV JAVA_HOME=/usr/lib/jvm/java-17
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
COPY --chown=airflow:root requirements-monitoring.txt /tmp/requirements-monitoring.txt

# Garde l'environnement Airflow intact (SQLAlchemy 1.4.x) ; installe uniquement
# psycopg3 + python-dotenv pour les callbacks DAG, puis les dépendances projet
# dans /opt/fraudlens-venv avec cache pip BuildKit et retries réseau.
RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000,gid=0 \
    pip install --retries 10 --timeout 120 "psycopg[binary]==3.3.9" "python-dotenv==1.0.1" \
    && python -c "import airflow, sqlalchemy; assert sqlalchemy.__version__.startswith('1.'), sqlalchemy.__version__" \
    && /opt/fraudlens-venv/bin/pip install --upgrade pip \
    && /opt/fraudlens-venv/bin/pip install --retries 10 --timeout 120 \
        -r /tmp/requirements.txt -r /tmp/requirements-monitoring.txt \
    && /opt/fraudlens-venv/bin/python -c "import pyspark, delta, xgboost, mlflow, evidently, psycopg; print('venv_ok')"

USER root
RUN mkdir -p /opt/airflow/project && chown -R airflow:root /opt/airflow/project
USER airflow
