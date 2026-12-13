"""DAG Airflow quotidien FraudLens (`dags/fraudlens_batch.py`).

Enchaîne de façon déterministe et sans promotion automatique de modèle :
bronze_job -> silver_job -> features_job -> batch_score -> reconcile -> evaluate ->
drift_report -> retrain (sans --promote) -> mart -> sync_app_mart -> [check_batch, check_app_mart]

En cas d'échec d'une tâche, le callback écrit une entrée `'failed'` dans `batch_runs`
et insère une notification `'dag_echec'` pour chaque administrateur actif dans PostgreSQL.
"""

from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.getenv("FRAUDLENS_PROJECT_DIR", "/opt/airflow/project")
PYTHON_BIN = os.getenv("FRAUDLENS_PYTHON", "/opt/fraudlens-venv/bin/python")


def on_task_failure_callback(context):
    """Journalise l'échec dans batch_runs et notifie chaque administrateur actif."""
    from src.common.db import get_connection

    ti = context.get("task_instance")
    task_id = ti.task_id if ti else "unknown_task"
    dag_id = context.get("dag").dag_id if context.get("dag") else "fraudlens_batch"
    exc = context.get("exception")
    err_msg = f"[{dag_id}.{task_id}] {str(exc)[:500]}"

    try:
        with get_connection(autocommit=True, role="batch") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_runs (step_name, status, finished_at, rows_processed, error_message)
                    VALUES (%s, 'failed', NOW(), 0, %s);
                    """,
                    (f"airflow:{task_id}", err_msg),
                )
                cur.execute("SELECT analyst_id FROM analysts WHERE role = 'admin' AND active = TRUE;")
                for adm in cur.fetchall():
                    cur.execute(
                        """
                        INSERT INTO notifications (recipient_analyst_id, escalation_id, type)
                        VALUES (%s, NULL, 'dag_echec');
                        """,
                        (int(adm["analyst_id"]),),
                    )
    except Exception:
        pass


default_args = {
    "owner": "fraudlens",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_task_failure_callback,
}

with DAG(
    dag_id="fraudlens_batch",
    default_args=default_args,
    description="Pipeline quotidien batch Lambda + surveillance dérive Evidently + marts Delta",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["fraudlens", "lambda", "batch"],
) as dag:

    bronze_job = BashOperator(
        task_id="bronze_job",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.streaming.bronze_job --once",
    )

    silver_job = BashOperator(
        task_id="silver_job",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.streaming.silver_job --once",
    )

    features_job = BashOperator(
        task_id="features_job",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.streaming.features_job",
    )

    batch_score = BashOperator(
        task_id="batch_score",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.batch.run_batch --steps score",
    )

    reconcile = BashOperator(
        task_id="reconcile",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.batch.run_batch --steps reconcile",
    )

    evaluate = BashOperator(
        task_id="evaluate",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.batch.run_batch --steps evaluate",
    )

    drift_report = BashOperator(
        task_id="drift_report",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.monitoring.drift_report",
    )

    retrain = BashOperator(
        task_id="retrain",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.batch.run_batch --steps retrain",
    )

    mart = BashOperator(
        task_id="mart",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.batch.run_batch --steps mart",
    )

    sync_app_mart = BashOperator(
        task_id="sync_app_mart",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.mart.sync_app_mart",
    )

    check_batch = BashOperator(
        task_id="check_batch",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.batch.check_batch",
    )

    check_app_mart = BashOperator(
        task_id="check_app_mart",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.mart.check_app_mart",
    )

    (
        bronze_job
        >> silver_job
        >> features_job
        >> batch_score
        >> reconcile
        >> evaluate
        >> drift_report
        >> retrain
        >> mart
        >> sync_app_mart
        >> [check_batch, check_app_mart]
    )
