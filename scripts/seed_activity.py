"""Simulation d'activité réaliste sur les alertes via l'API REST uniquement.

Lit les identifiants fictifs dans `.demo_credentials.local` (jamais affichés),
s'authentifie auprès du microservice Auth puis traite des alertes via l'API
(`take`, `confirm`, `reject`, `escalate`) en suivant l'étiquette simulée avec
~5 % d'erreurs volontaires. Aucun accès SQL direct.

Usage :
    python -m scripts.seed_activity --max-actions 25
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import time
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
import requests

from src.api.security import is_dev_environment

load_dotenv()

DEFAULT_CREDS_FILE = Path(".demo_credentials.local")
ACTIVE_SEED_ANALYSTS = [
    "youssef.elamrani",
    "salma.benjelloun",
    "karim.bennani",
    "omar.chraibi",
    "hajar.alaoui",
]


def _load_simulation_labels() -> Dict[str, int]:
    """Lit `transaction_id -> isFraud` en lecture seule depuis `gold/features` (si présent)."""
    gold_path = os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features")
    if not Path(gold_path, "_delta_log").exists():
        return {}
    try:
        from deltalake import DeltaTable

        df = DeltaTable(gold_path).to_pandas(columns=["transaction_id", "isFraud"])
        return {str(tid): int(lbl) for tid, lbl in zip(df["transaction_id"], df["isFraud"])}
    except Exception:
        return {}


def _login_via_auth(auth_url: str, login: str, password: str, actor_type: str) -> str:
    resp = requests.post(
        f"{auth_url}/auth/login",
        json={"login": login, "password": password, "actor_type": actor_type},
        timeout=(3.0, 10.0),
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Échec connexion API pour {login} ({resp.status_code}).")
    return str(resp.json()["access_token"])


def _replay_if_needed(api_url: str, admin_token: str, min_alerts: int) -> None:
    headers = {"Authorization": f"Bearer {admin_token}"}
    r = requests.get(
        f"{api_url}/alerts",
        headers=headers,
        params={"status": "nouvelle", "limit": 100},
        timeout=(3.0, 10.0),
    )
    if r.status_code != 200:
        return
    current = len(r.json().get("alerts") or [])
    if current >= min_alerts:
        return

    print(f"Seulement {current} alerte(s) 'nouvelle' : rejeu de 200 transactions de test...")
    topic = os.getenv("KAFKA_TOPIC_LIVE", "transactions_live")
    default_file = "data/raw/paysim.csv" if Path("data/raw/paysim.csv").exists() else "data/raw/sample_paysim.csv"
    input_file = os.getenv("DEMO_REPLAY_FILE", default_file)
    cmd = [
        os.getenv("FRAUDLENS_PYTHON", ".venv\\Scripts\\python.exe"),
        "-m",
        "src.ingestion.producer",
        "--file",
        input_file,
        "--topic",
        topic,
        "--rate",
        "50",
        "--limit",
        "200",
    ]
    if Path(input_file).name == "paysim.csv":
        cmd.extend(["--min-step", "551"])
    subprocess.run(cmd, check=False)
    # Attente courte que le scoring insère de nouvelles alertes
    for _ in range(10):
        time.sleep(2)
        r2 = requests.get(
            f"{api_url}/alerts",
            headers=headers,
            params={"status": "nouvelle", "limit": 100},
            timeout=(3.0, 10.0),
        )
        if r2.status_code == 200 and len(r2.json().get("alerts") or []) >= min_alerts:
            break


def seed_activity(
    *,
    creds_path: Path = DEFAULT_CREDS_FILE,
    max_actions: int = 25,
    min_alerts: int = 10,
) -> Dict[str, Any]:
    """Exécute la simulation d'activité analyste & admin via l'API."""
    if not is_dev_environment():
        raise RuntimeError("Refusé : seed_activity ne s'exécute qu'en ENVIRONMENT=dev.")
    if not creds_path.exists():
        raise RuntimeError(f"Fichier {creds_path} introuvable. Exécutez d'abord python -m src.api.setup_demo_accounts.")

    creds = json.loads(creds_path.read_text(encoding="utf-8"))
    auth_url = os.getenv("FRAUDLENS_AUTH_URL", "http://127.0.0.1:8001").rstrip("/")
    api_url = os.getenv("FRAUDLENS_API_URL", "http://127.0.0.1:8000").rstrip("/")

    admin_entry = creds.get("hamza.elouazzani") or {}
    if not admin_entry.get("password"):
        raise RuntimeError("Identifiants hamza.elouazzani absents de .demo_credentials.local.")
    admin_token = _login_via_auth(auth_url, "hamza.elouazzani", admin_entry["password"], "admin")

    _replay_if_needed(api_url, admin_token, min_alerts=min_alerts)

    # Récupération des alertes 'nouvelle' via l'API
    admin_headers = {"Authorization": f"Bearer {admin_token}"}
    r_alerts = requests.get(
        f"{api_url}/alerts",
        headers=admin_headers,
        params={"status": "nouvelle", "limit": min(200, max(50, max_actions * 2))},
        timeout=(3.0, 10.0),
    )
    r_alerts.raise_for_status()
    alerts = r_alerts.json().get("alerts") or []

    # Connexion des 5 analystes actifs (sans toucher à imane.tazi qui garde must_change_password=True)
    analyst_tokens: Dict[str, str] = {}
    activity: Dict[str, Dict[str, int]] = {}
    for login in ACTIVE_SEED_ANALYSTS:
        entry = creds.get(login) or {}
        if not entry.get("password"):
            continue
        analyst_tokens[login] = _login_via_auth(auth_url, login, entry["password"], "analyst")
        activity[login] = {"prises": 0, "confirmees": 0, "rejetees": 0, "signalees": 0}

    if not analyst_tokens:
        raise RuntimeError("Aucun analyste actif disponible dans .demo_credentials.local.")

    labels = _load_simulation_labels()
    analyst_list = list(analyst_tokens.keys())
    actions_done = 0

    for idx, alert in enumerate(alerts):
        if actions_done >= max_actions:
            break
        aid = int(alert["alert_id"])
        tid = str(alert.get("transaction_id") or "")
        login = analyst_list[idx % len(analyst_list)]
        h_an = {"Authorization": f"Bearer {analyst_tokens[login]}"}

        r_take = requests.post(f"{api_url}/alerts/{aid}/take", headers=h_an, timeout=(3.0, 10.0))
        if r_take.status_code != 200:
            continue
        activity[login]["prises"] += 1

        # Étiquette simulée (fallback sur décision 'bloquer simulé') avec ~5 % d'erreurs volontaires
        sim_fraud = labels.get(tid, 1 if str(alert.get("decision") or "").lower().startswith("bloquer") else 0)
        if idx % 20 == 19:
            sim_fraud = 1 - sim_fraud

        if sim_fraud == 1:
            r_v = requests.post(
                f"{api_url}/alerts/{aid}/confirm",
                headers=h_an,
                json={"comment": "simulation"},
                timeout=(3.0, 10.0),
            )
            if r_v.status_code == 200:
                activity[login]["confirmees"] += 1
        else:
            r_v = requests.post(
                f"{api_url}/alerts/{aid}/reject",
                headers=h_an,
                json={"comment": "simulation"},
                timeout=(3.0, 10.0),
            )
            if r_v.status_code == 200:
                activity[login]["rejetees"] += 1
                if idx % 7 == 0:
                    r_esc = requests.post(
                        f"{api_url}/alerts/{aid}/escalate",
                        headers=h_an,
                        json={"comment": "simulation"},
                        timeout=(3.0, 10.0),
                    )
                    if r_esc.status_code == 200:
                        activity[login]["signalees"] += 1

        actions_done += 1

    # Traitement de quelques signalements en attente par l'administrateur principal
    handled_escalations = 0
    r_escs = requests.get(f"{api_url}/admin/escalations", headers=admin_headers, timeout=(3.0, 10.0))
    if r_escs.status_code == 200:
        for esc in (r_escs.json().get("escalations") or []):
            if handled_escalations >= 2:
                break
            if esc.get("status") != "reçue":
                continue
            eid = int(esc["escalation_id"])
            dec = "blocage_confirmé" if esc.get("reason") == "fraude_confirmée" else "à_investiguer"
            r_h = requests.post(
                f"{api_url}/admin/escalations/{eid}/handle",
                headers=admin_headers,
                json={"admin_decision": dec, "admin_comment": "simulation"},
                timeout=(3.0, 10.0),
            )
            if r_h.status_code == 200:
                handled_escalations += 1

    return {
        "actions_done": actions_done,
        "handled_escalations": handled_escalations,
        "activity_by_analyst": activity,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulation d'activité réaliste FraudLens via l'API.")
    parser.add_argument("--max-actions", type=int, default=25, help="Nombre maximal d'alertes traitées.")
    parser.add_argument("--min-alerts", type=int, default=10, help="Seuil minimal d'alertes nouvelles avant rejeu.")
    parser.add_argument("--creds-file", default=str(DEFAULT_CREDS_FILE), help="Chemin du fichier local d'identifiants.")
    args = parser.parse_args()

    res = seed_activity(
        creds_path=Path(args.creds_file),
        max_actions=args.max_actions,
        min_alerts=args.min_alerts,
    )
    print(f"Simulation terminée : {res['actions_done']} alerte(s) traitée(s), {res['handled_escalations']} signalement(s) traité(s).")
    print(f"{'Analyste':<22} {'Prises':>6} {'Confirmées':>10} {'Rejetées':>8} {'Signalées':>9}")
    print("-" * 60)
    for login, stats in res["activity_by_analyst"].items():
        print(
            f"{login:<22} {stats['prises']:>6} {stats['confirmees']:>10} "
            f"{stats['rejetees']:>8} {stats['signalees']:>9}"
        )


if __name__ == "__main__":
    main()
