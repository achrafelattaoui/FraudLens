"""Tests unitaires et d'intégration du DAG Airflow `dags/fraudlens_batch.py`.

Vérifie la structure du DAG (dépendances, catchup désactivé, aucune promotion automatique)
et le callback d'échec (`batch_runs` + `notifications` dans la base de test séparée).
"""

from contextlib import contextmanager
import importlib.util
from pathlib import Path
import sys
import types

from src.alerts import service


def _load_dag_module(monkeypatch):
    """Charge dags/fraudlens_batch.py avec un stub minimal si apache-airflow n'est pas installé localement."""
    dag_path = Path(__file__).resolve().parents[1] / "dags" / "fraudlens_batch.py"

    if "airflow" not in sys.modules:
        airflow_mod = types.ModuleType("airflow")
        operators_mod = types.ModuleType("airflow.operators")
        bash_mod = types.ModuleType("airflow.operators.bash")

        class _FakeDAG:
            def __init__(self, dag_id, default_args=None, description="", schedule=None, start_date=None, catchup=True, max_active_runs=1, tags=None):
                self.dag_id = dag_id
                self.default_args = default_args or {}
                self.description = description
                self.schedule = schedule
                self.start_date = start_date
                self.catchup = catchup
                self.max_active_runs = max_active_runs
                self.tags = tags or []
                self.tasks = {}

            def __enter__(self):
                _FakeDAG._current = self
                return self

            def __exit__(self, exc_type, exc, tb):
                _FakeDAG._current = None

        class _FakeBashOperator:
            def __init__(self, task_id, bash_command):
                self.task_id = task_id
                self.bash_command = bash_command
                self.downstream_task_ids = set()
                if getattr(_FakeDAG, "_current", None) is not None:
                    _FakeDAG._current.tasks[task_id] = self

            def __rshift__(self, other):
                targets = other if isinstance(other, list) else [other]
                for t in targets:
                    self.downstream_task_ids.add(t.task_id)
                return other

        airflow_mod.DAG = _FakeDAG
        bash_mod.BashOperator = _FakeBashOperator
        monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
        monkeypatch.setitem(sys.modules, "airflow.operators", operators_mod)
        monkeypatch.setitem(sys.modules, "airflow.operators.bash", bash_mod)

    spec = importlib.util.spec_from_file_location("fraudlens_batch_dag_under_test", dag_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def test_dag_structure_and_no_auto_promote(monkeypatch):
    """Vérifie le calendrier, catchup=False, la chaîne des tâches et l'absence de --promote."""
    mod = _load_dag_module(monkeypatch)
    dag = mod.dag
    assert dag.dag_id == "fraudlens_batch"
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.max_active_runs == 1

    expected_chain = [
        ("bronze_job", {"silver_job"}),
        ("silver_job", {"features_job"}),
        ("features_job", {"batch_score"}),
        ("batch_score", {"reconcile"}),
        ("reconcile", {"evaluate"}),
        ("evaluate", {"drift_report"}),
        ("drift_report", {"retrain"}),
        ("retrain", {"mart"}),
        ("mart", {"sync_app_mart"}),
        ("sync_app_mart", {"check_batch", "check_app_mart"}),
    ]
    for tid, expected_down in expected_chain:
        task = dag.tasks[tid]
        assert expected_down.issubset(set(task.downstream_task_ids)), f"{tid} -> {task.downstream_task_ids}"

    assert "--promote" not in dag.tasks["retrain"].bash_command
    assert "--once" in dag.tasks["bronze_job"].bash_command
    assert "--once" in dag.tasks["silver_job"].bash_command


def test_on_task_failure_callback_logs_batch_run_and_notifies_active_admins(monkeypatch, migrated_conn):
    """En cas d'échec, écrit batch_runs ('failed') et notifie uniquement les administrateurs actifs."""
    mod = _load_dag_module(monkeypatch)

    adm_active = service.create_user(migrated_conn, login="adm_dag_ok", password="DagAdminPass!2026", role="admin")
    adm_inactive = service.create_user(migrated_conn, login="adm_dag_off", password="DagAdminPass!2026", role="admin")
    service.update_user_admin(migrated_conn, target_analyst_id=adm_inactive["analyst_id"], active=False)
    service.create_user(migrated_conn, login="an_dag", password="DagAnalystPass!2026", role="analyst")

    @contextmanager
    def _fake_get_connection(autocommit=False, **_kwargs):
        yield migrated_conn

    monkeypatch.setattr("src.common.db.get_connection", _fake_get_connection)

    class _FakeTI:
        task_id = "silver_job"

    class _FakeDAGObj:
        dag_id = "fraudlens_batch"

    mod.on_task_failure_callback(
        {
            "task_instance": _FakeTI(),
            "dag": _FakeDAGObj(),
            "exception": RuntimeError("Erreur simulée GE"),
        }
    )

    with migrated_conn.cursor() as cur:
        cur.execute("SELECT step_name, status, error_message FROM batch_runs WHERE step_name = 'airflow:silver_job'")
        rows = cur.fetchall()
        assert len(rows) == 1
        assert rows[0]["status"] == "failed"
        assert "Erreur simulée GE" in rows[0]["error_message"]

    notifs_active = service.list_notifications_admin(migrated_conn, adm_active["analyst_id"], unread_only=True)
    assert len(notifs_active) == 1
    assert notifs_active[0]["type"] == "dag_echec"
    notifs_inactive = service.list_notifications_admin(migrated_conn, adm_inactive["analyst_id"], unread_only=True)
    assert len(notifs_inactive) == 0
