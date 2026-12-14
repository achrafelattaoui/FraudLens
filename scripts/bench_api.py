"""Benchmark de charge HTTP de l'API FraudLens (20 utilisateurs concurrents, 60 s).

Compare la configuration sans pool / grand lot (`PG_USE_POOL=0`, `limit=200`)
à la configuration avec pool `psycopg_pool` + pagination + index (`PG_USE_POOL=1`, `limit=50`)
sur une base PostgreSQL temporaire isolée (`fraudlens_bench`) avec les rôles
à privilèges minimaux (`fraudlens_auth` et `fraudlens_api`), sans polluer la base de dev.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Tuple

import numpy as np
import psycopg
from psycopg import sql
from psycopg.rows import dict_row
import requests

from scripts.migrate_db import apply_migrations
from src.alerts import service
from src.common.db import get_postgres_conninfo, validate_identifier
from src.governance.db_roles import apply_role_passwords_and_grants


def _percentile(values: List[float], q: float) -> float:
    if not values:
        return 0.0
    return float(np.percentile(np.array(values, dtype=float), q))


def _ensure_bench_db(bench_db: str) -> None:
    validate_identifier(bench_db)
    admin_info = get_postgres_conninfo(dbname="postgres")
    with psycopg.connect(admin_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid();",
                (bench_db,),
            )
            cur.execute(sql.SQL("DROP DATABASE IF EXISTS {};").format(sql.Identifier(bench_db)))
            cur.execute(sql.SQL("CREATE DATABASE {};").format(sql.Identifier(bench_db)))

    info = get_postgres_conninfo(dbname=bench_db)
    with psycopg.connect(info, row_factory=dict_row) as conn:
        apply_migrations(
            conn,
            migrations_dir=Path("docker/postgres/migrations"),
            tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
            model_name=os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
            model_alias=os.getenv("DEFAULT_MODEL_ALIAS", "production"),
            seed_settings=False,
        )
        service.apply_threshold_settings(
            conn, low_threshold=0.05, high_threshold=0.80, author="bench", reason="Init bench"
        )
    apply_role_passwords_and_grants(dbname=bench_db, search_path="public")


def _drop_bench_db(bench_db: str) -> None:
    validate_identifier(bench_db)
    admin_info = get_postgres_conninfo(dbname="postgres")
    with psycopg.connect(admin_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid();",
                (bench_db,),
            )
            cur.execute(sql.SQL("DROP DATABASE IF EXISTS {};").format(sql.Identifier(bench_db)))


def _seed_bench_data(bench_db: str, *, n_users: int, n_alerts: int) -> Tuple[List[Tuple[str, str]], Tuple[str, str], List[int]]:
    info = get_postgres_conninfo(dbname=bench_db)
    users: List[Tuple[str, str]] = []
    admin_creds = ("bench_admin", "BenchRootStrongPass!2026#1")
    with psycopg.connect(info, row_factory=dict_row) as conn:
        service.create_user(conn, login=admin_creds[0], password=admin_creds[1], role="admin")
        for i in range(n_users):
            login = f"bench_an_{i:02d}"
            pw = f"BenchWorkerPass!2026#{i:02d}"
            service.create_user(conn, login=login, password=pw, role="analyst")
            users.append((login, pw))

        rows = []
        for idx in range(n_alerts):
            rows.append(
                {
                    "transaction_id": 8800000 + idx,
                    "customer_pseudo_id": f"{idx:064x}",
                    "type": "TRANSFER" if idx % 2 == 0 else "CASH_OUT",
                    "amount": float(5000 + (idx % 200) * 100),
                    "score": 0.995 if idx % 3 == 0 else 0.986,
                    "decision": "bloquer simulé" if idx % 3 == 0 else "vérifier",
                    "model_version": "3",
                    "settings_version": 1,
                    "explanation": {"top_features": [{"feature": "amount", "value": 5000.0, "contribution": 1.2}]},
                    "explanation_text": "Facteurs de risque : montant élevé.",
                }
            )
        service.insert_alerts(conn, rows, source="bench")
        alert_ids = [a["alert_id"] for a in service.list_alerts(conn, limit=n_alerts)]
    return users, admin_creds, alert_ids


def _wait_health(url: str, timeout_s: float = 25.0) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        try:
            r = requests.get(url, timeout=1.5)
            if r.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.25)
    raise RuntimeError(f"Service non prêt : {url}")


def _run_phase(
    *,
    label: str,
    bench_db: str,
    use_pool: bool,
    page_limit: int,
    n_users: int,
    duration_s: float,
    auth_port: int,
    api_port: int,
    users: List[Tuple[str, str]],
    admin_creds: Tuple[str, str],
    alert_ids: List[int],
) -> Dict[str, Any]:
    env = os.environ.copy()
    env["POSTGRES_DB"] = bench_db
    env["PG_USE_POOL"] = "1" if use_pool else "0"
    env["PG_POOL_MIN_SIZE"] = "2"
    env["PG_POOL_MAX_SIZE"] = "16"
    env["LOGIN_RATE_LIMIT_PER_MINUTE"] = "10000"
    env["ENVIRONMENT"] = "prod"

    auth_url = f"http://127.0.0.1:{auth_port}"
    api_url = f"http://127.0.0.1:{api_port}"

    with ExitStack() as stack:
        auth_proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "src.auth.app:get_auth_app", "--factory", "--host", "127.0.0.1", "--port", str(auth_port), "--log-level", "warning"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        stack.callback(auth_proc.terminate)
        api_proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "src.api.app:get_app", "--factory", "--host", "127.0.0.1", "--port", str(api_port), "--log-level", "warning"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        stack.callback(api_proc.terminate)

        _wait_health(f"{auth_url}/health")
        _wait_health(f"{api_url}/health")

        adm_tok = requests.post(
            f"{auth_url}/auth/login",
            json={"login": admin_creds[0], "password": admin_creds[1], "actor_type": "admin"},
            timeout=10.0,
        ).json()["access_token"]

        lock = threading.Lock()
        lat_all: List[float] = []
        lat_non_login: List[float] = []
        lat_login: List[float] = []
        by_op: Dict[str, List[float]] = {"login": [], "list": [], "detail": [], "take": [], "stats": []}
        errors = 0
        total_reqs = 0
        next_alert_idx = 0

        stop_at = time.perf_counter() + duration_s

        def _worker(worker_id: int) -> None:
            nonlocal errors, total_reqs, next_alert_idx
            login, pw = users[worker_id % len(users)]
            sess = requests.Session()
            # Connexion initiale
            t0 = time.perf_counter()
            r0 = sess.post(f"{auth_url}/auth/login", json={"login": login, "password": pw, "actor_type": "analyst"}, timeout=10.0)
            ms0 = (time.perf_counter() - t0) * 1000.0
            with lock:
                total_reqs += 1
                lat_all.append(ms0)
                lat_login.append(ms0)
                by_op["login"].append(ms0)
                if r0.status_code != 200:
                    errors += 1
                    return
            tok = r0.json()["access_token"]
            hdr = {"Authorization": f"Bearer {tok}"}

            step_i = 0
            while time.perf_counter() < stop_at:
                step_i += 1
                # 1. Liste d'alertes paginée
                t = time.perf_counter()
                r = sess.get(f"{api_url}/alerts", headers=hdr, params={"limit": page_limit, "offset": 0}, timeout=10.0)
                ms = (time.perf_counter() - t) * 1000.0
                with lock:
                    total_reqs += 1
                    lat_all.append(ms)
                    lat_non_login.append(ms)
                    by_op["list"].append(ms)
                    if r.status_code >= 400:
                        errors += 1

                # 2. Détail d'une alerte
                aid = alert_ids[random.randrange(len(alert_ids))]
                t = time.perf_counter()
                r = sess.get(f"{api_url}/alerts/{aid}", headers=hdr, timeout=10.0)
                ms = (time.perf_counter() - t) * 1000.0
                with lock:
                    total_reqs += 1
                    lat_all.append(ms)
                    lat_non_login.append(ms)
                    by_op["detail"].append(ms)
                    if r.status_code not in (200, 404):
                        errors += 1

                # 3. Prise en charge si encore des alertes disponibles
                with lock:
                    take_aid = alert_ids[next_alert_idx] if next_alert_idx < len(alert_ids) else None
                    if take_aid is not None:
                        next_alert_idx += 1
                if take_aid is not None:
                    t = time.perf_counter()
                    r = sess.post(f"{api_url}/alerts/{take_aid}/take", headers=hdr, json={}, timeout=10.0)
                    ms = (time.perf_counter() - t) * 1000.0
                    with lock:
                        total_reqs += 1
                        lat_all.append(ms)
                        lat_non_login.append(ms)
                        by_op["take"].append(ms)
                        if r.status_code not in (200, 409):
                            errors += 1

                # 4. Statistiques (personnelles + admin périodiquement)
                use_admin_stats = (step_i % 4 == 0)
                stats_url = f"{api_url}/stats" if use_admin_stats else f"{api_url}/stats/me"
                stats_hdr = {"Authorization": f"Bearer {adm_tok}"} if use_admin_stats else hdr
                t = time.perf_counter()
                r = sess.get(stats_url, headers=stats_hdr, timeout=10.0)
                ms = (time.perf_counter() - t) * 1000.0
                with lock:
                    total_reqs += 1
                    lat_all.append(ms)
                    lat_non_login.append(ms)
                    by_op["stats"].append(ms)
                    if r.status_code >= 400:
                        errors += 1

        t_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=n_users) as ex:
            for wid in range(n_users):
                ex.submit(_worker, wid)
        elapsed = time.perf_counter() - t_start

        for proc in (api_proc, auth_proc):
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()

    return {
        "label": label,
        "use_pool": use_pool,
        "page_limit": page_limit,
        "elapsed_s": round(elapsed, 2),
        "total_requests": total_reqs,
        "errors": errors,
        "error_rate_pct": round((errors / total_reqs) * 100.0, 2) if total_reqs else 0.0,
        "rps": round(total_reqs / elapsed, 2) if elapsed > 0 else 0.0,
        "non_login_p50_ms": round(_percentile(lat_non_login, 50), 2),
        "non_login_p95_ms": round(_percentile(lat_non_login, 95), 2),
        "non_login_p99_ms": round(_percentile(lat_non_login, 99), 2),
        "login_p50_ms": round(_percentile(lat_login, 50), 2),
        "login_p95_ms": round(_percentile(lat_login, 95), 2),
        "op_p95_ms": {k: round(_percentile(v, 95), 2) for k, v in by_op.items() if v},
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Benchmark API FraudLens (20 utilisateurs concurrents, 60 s).")
    parser.add_argument("--users", type=int, default=20)
    parser.add_argument("--duration", type=float, default=60.0)
    parser.add_argument("--bench-db", default="fraudlens_bench")
    args = parser.parse_args(argv)

    print(f"Préparation base isolée {args.bench_db}...")
    _ensure_bench_db(args.bench_db)
    try:
        users, admin_creds, alert_ids = _seed_bench_data(args.bench_db, n_users=args.users, n_alerts=2500)
        print(f"Données de benchmark injectées : {len(users)} analystes, {len(alert_ids)} alertes.")

        before = _run_phase(
            label="AVANT (sans pool PG, limit=200)",
            bench_db=args.bench_db,
            use_pool=False,
            page_limit=200,
            n_users=args.users,
            duration_s=args.duration,
            auth_port=18011,
            api_port=18010,
            users=users,
            admin_creds=admin_creds,
            alert_ids=alert_ids[:1200],
        )
        after = _run_phase(
            label="APRÈS (psycopg_pool + pagination limit=50 + index)",
            bench_db=args.bench_db,
            use_pool=True,
            page_limit=50,
            n_users=args.users,
            duration_s=args.duration,
            auth_port=18021,
            api_port=18020,
            users=users,
            admin_creds=admin_creds,
            alert_ids=alert_ids[1200:],
        )

        print("\n" + "=" * 88)
        print(f"BENCHMARK API ({args.users} utilisateurs concurrents x {args.duration:.0f} s)")
        print("=" * 88)
        for res in (before, after):
            print(f"[{res['label']}]")
            print(
                f"  requêtes={res['total_requests']} | débit={res['rps']} req/s | erreurs={res['errors']} ({res['error_rate_pct']}%)"
            )
            print(
                f"  hors connexion : p50={res['non_login_p50_ms']} ms | p95={res['non_login_p95_ms']} ms | p99={res['non_login_p99_ms']} ms"
            )
            print(f"  connexion (scrypt) : p50={res['login_p50_ms']} ms | p95={res['login_p95_ms']} ms")
            print(f"  p95 par opération (ms) : {res['op_p95_ms']}")
        print("=" * 88)
    finally:
        _drop_bench_db(args.bench_db)
        print(f"Base temporaire {args.bench_db} supprimée.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
