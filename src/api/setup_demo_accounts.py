"""Création idempotente et purge anonymisée des comptes fictifs de démonstration.

TOUS LES COMPTES CRÉÉS PAR CE MODULE SONT FICTIFS.
Refuse de s'exécuter hors `ENVIRONMENT=dev`.
Les mots de passe générés aléatoirement (>= 16 caractères) sont écrits uniquement
dans `.demo_credentials.local` (ignoré par Git, droits restreints par `icacls`)
et ne sont JAMAIS affichés dans la console ou les journaux.

Usage :
    python -m src.api.setup_demo_accounts
    python -m src.api.setup_demo_accounts --purge-demo
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import getpass
import json
import os
from pathlib import Path
import secrets
import string
import subprocess
from typing import Any, Callable, Dict, List, Optional

from dotenv import load_dotenv
import requests

from src.alerts import service
from src.api.security import is_dev_environment
from src.common.db import get_connection

load_dotenv()

DEFAULT_CREDS_FILE = Path(".demo_credentials.local")


@dataclass(frozen=True)
class DemoAccountSpec:
    login: str
    display_name: str
    role: str
    target_status: str  # "active", "pending", "disabled"
    must_change_password: bool = False
    note: Optional[str] = None


# Comptes strictement fictifs pour démonstration locale uniquement
DEMO_ACCOUNTS: List[DemoAccountSpec] = [
    DemoAccountSpec("hamza.elouazzani", "Hamza El Ouazzani", "admin", "active", False),
    DemoAccountSpec("nadia.elidrissi", "Nadia El Idrissi", "admin", "active", False),
    DemoAccountSpec("youssef.elamrani", "Youssef El Amrani", "analyst", "active", False),
    DemoAccountSpec("salma.benjelloun", "Salma Benjelloun", "analyst", "active", False),
    DemoAccountSpec("karim.bennani", "Karim Bennani", "analyst", "active", False),
    DemoAccountSpec("imane.tazi", "Imane Tazi", "analyst", "active", True),
    DemoAccountSpec("omar.chraibi", "Omar Chraibi", "analyst", "active", False),
    DemoAccountSpec("hajar.alaoui", "Hajar Alaoui", "analyst", "active", False),
    DemoAccountSpec(
        "mehdi.lahlou",
        "Mehdi Lahlou",
        "analyst",
        "pending",
        False,
        note="Demande équipe surveillance paiements (compte fictif démo)",
    ),
    DemoAccountSpec(
        "khadija.berrada",
        "Khadija Berrada",
        "analyst",
        "pending",
        False,
        note="Demande équipe conformité fraude (compte fictif démo)",
    ),
    DemoAccountSpec("anass.fassi", "Anass Fassi", "analyst", "disabled", False),
]


def _require_dev_environment() -> None:
    if not is_dev_environment():
        raise RuntimeError(
            "Refusé : setup_demo_accounts ne s'exécute qu'en ENVIRONMENT=dev."
        )


def generate_compliant_password(login: str, length: int = 18) -> str:
    """Génère un mot de passe aléatoire (>= 16 caractères) conforme à la politique."""
    eff_len = max(16, int(length))
    uppers = string.ascii_uppercase
    lowers = string.ascii_lowercase
    digits = string.digits
    specials = "!@#$%^&*-_=+"
    all_chars = uppers + lowers + digits + specials

    while True:
        chars = [
            secrets.choice(uppers),
            secrets.choice(uppers),
            secrets.choice(lowers),
            secrets.choice(lowers),
            secrets.choice(digits),
            secrets.choice(digits),
            secrets.choice(specials),
            secrets.choice(specials),
        ]
        chars.extend(secrets.choice(all_chars) for _ in range(eff_len - len(chars)))
        secrets.SystemRandom().shuffle(chars)
        pw = "".join(chars)
        try:
            service.validate_password_policy(pw, login=login)
            return pw
        except ValueError:
            continue


def _restrict_file_permissions(path: Path) -> None:
    """Restreint les droits du fichier de secrets locaux à l'utilisateur courant."""
    if os.name == "nt":
        user = getpass.getuser().strip()
        if user:
            subprocess.run(
                ["icacls", str(path), "/inheritance:r", "/grant:r", f"{user}:(R,W)"],
                capture_output=True,
                text=True,
                check=False,
            )
    else:
        os.chmod(path, 0o600)


def _load_creds(creds_path: Path) -> Dict[str, Dict[str, Any]]:
    if not creds_path.exists():
        return {}
    try:
        data = json.loads(creds_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_creds(creds_path: Path, creds: Dict[str, Dict[str, Any]]) -> None:
    creds_path.write_text(json.dumps(creds, ensure_ascii=False, indent=2), encoding="utf-8")
    _restrict_file_permissions(creds_path)


def _default_http_call(
    method: str,
    url: str,
    *,
    headers: Optional[Dict[str, str]] = None,
    json_body: Optional[Dict[str, Any]] = None,
) -> requests.Response:
    return requests.request(
        method=method.upper(),
        url=url,
        headers=headers,
        json=json_body,
        timeout=(3.0, 10.0),
    )


def _open_db(dbname: Optional[str], conn_factory: Optional[Callable[[], Any]]):
    from contextlib import contextmanager

    @contextmanager
    def _cm():
        if conn_factory is not None:
            yield conn_factory()
        else:
            with get_connection(dbname=dbname, autocommit=False) as c:
                yield c

    return _cm()


def _ensure_bootstrap_admin(
    *,
    auth_url: str,
    creds: Dict[str, Dict[str, Any]],
    http_fn: Callable[..., Any],
    dbname: Optional[str],
    conn_factory: Optional[Callable[[], Any]] = None,
) -> str:
    """Garantit l'existence de hamza.elouazzani et retourne un jeton JWT admin."""
    spec = DEMO_ACCOUNTS[0]
    pw = (creds.get(spec.login) or {}).get("password") or generate_compliant_password(spec.login)

    resp = http_fn(
        "POST",
        f"{auth_url}/auth/login",
        json_body={"login": spec.login, "password": pw, "actor_type": "admin"},
    )
    if resp.status_code == 200:
        creds[spec.login] = {
            "login": spec.login,
            "display_name": spec.display_name,
            "role": spec.role,
            "status": spec.target_status,
            "must_change_password": False,
            "password": pw,
        }
        return resp.json()["access_token"], False

    # Bootstrap initial du premier administrateur si absent ou sans mot de passe local connu
    with _open_db(dbname, conn_factory) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT analyst_id FROM analysts WHERE login = %s;", (spec.login,))
            existing = cur.fetchone()
        if existing is None:
            service.create_user(
                conn,
                login=spec.login,
                display_name=spec.display_name,
                password=pw,
                role="admin",
                must_change_password=False,
            )
        else:
            pw_hash = service.hash_password(pw)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE analysts
                    SET password_hash = %s,
                        role = 'admin',
                        status = 'active',
                        active = TRUE,
                        must_change_password = FALSE,
                        failed_attempts = 0,
                        locked_until = NULL
                    WHERE login = %s;
                    """,
                    (pw_hash, spec.login),
                )
        if conn_factory is None:
            conn.commit()

    resp2 = http_fn(
        "POST",
        f"{auth_url}/auth/login",
        json_body={"login": spec.login, "password": pw, "actor_type": "admin"},
    )
    if resp2.status_code != 200:
        raise RuntimeError(f"Impossible d'authentifier l'administrateur de démonstration ({resp2.status_code}).")

    creds[spec.login] = {
        "login": spec.login,
        "display_name": spec.display_name,
        "role": spec.role,
        "status": spec.target_status,
        "must_change_password": False,
        "password": pw,
    }
    return resp2.json()["access_token"], True


def setup_demo_accounts(
    *,
    auth_base_url: Optional[str] = None,
    creds_path: Path = DEFAULT_CREDS_FILE,
    dbname: Optional[str] = None,
    http_fn: Callable[..., Any] = _default_http_call,
    conn_factory: Optional[Callable[[], Any]] = None,
) -> Dict[str, Any]:
    """Crée de façon idempotente les 11 comptes fictifs de démonstration via le service Auth."""
    _require_dev_environment()
    auth_url = (auth_base_url or os.getenv("FRAUDLENS_AUTH_URL", "http://127.0.0.1:8001")).rstrip("/")
    creds = _load_creds(creds_path)

    admin_token, admin_created = _ensure_bootstrap_admin(
        auth_url=auth_url, creds=creds, http_fn=http_fn, dbname=dbname, conn_factory=conn_factory
    )
    admin_headers = {"Authorization": f"Bearer {admin_token}"}

    # Réauthentification récente pour les actions sensibles (désactivation anass.fassi)
    hamza_pw = creds[DEMO_ACCOUNTS[0].login]["password"]
    reauth_resp = http_fn("POST", f"{auth_url}/auth/reauth", headers=admin_headers, json_body={"password": hamza_pw})
    if reauth_resp.status_code != 200:
        raise RuntimeError(f"Échec /auth/reauth ({reauth_resp.status_code}).")

    list_resp = http_fn("GET", f"{auth_url}/admin/users", headers=admin_headers)
    if list_resp.status_code != 200:
        raise RuntimeError(f"Échec GET /admin/users ({list_resp.status_code}).")
    existing_by_login: Dict[str, Dict[str, Any]] = {
        u["login"]: u for u in (list_resp.json().get("users") or [])
    }

    created = 1 if admin_created else 0
    existing_count = 0 if admin_created else 1
    summary_rows: List[Dict[str, Any]] = []

    for spec in DEMO_ACCOUNTS:
        if spec.login == DEMO_ACCOUNTS[0].login:
            summary_rows.append(
                {"login": spec.login, "role": spec.role, "status": spec.target_status, "must_change_password": spec.must_change_password}
            )
            continue

        cur_user = existing_by_login.get(spec.login)
        if cur_user is not None:
            if spec.target_status == "disabled" and cur_user.get("active"):
                r_dis = http_fn(
                    "PATCH",
                    f"{auth_url}/admin/users/{cur_user['analyst_id']}",
                    headers=admin_headers,
                    json_body={"active": False},
                )
                if r_dis.status_code != 200:
                    raise RuntimeError(f"Échec désactivation de {spec.login} ({r_dis.status_code}).")
                cur_user["status"] = "disabled"
                cur_user["active"] = False
                if spec.login in creds:
                    creds[spec.login]["status"] = "disabled"
            existing_count += 1
            if not (creds.get(spec.login) or {}).get("password"):
                pw_heal = generate_compliant_password(spec.login)
                with _open_db(dbname, conn_factory) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "UPDATE analysts SET password_hash = %s, must_change_password = %s WHERE login = %s;",
                            (service.hash_password(pw_heal), spec.must_change_password, spec.login),
                        )
                    if conn_factory is None:
                        conn.commit()
                creds[spec.login] = {
                    "login": spec.login,
                    "display_name": spec.display_name,
                    "role": cur_user.get("role", spec.role),
                    "status": cur_user.get("status", spec.target_status),
                    "must_change_password": bool(spec.must_change_password),
                    "password": pw_heal,
                }
            summary_rows.append(
                {
                    "login": spec.login,
                    "role": cur_user.get("role", spec.role),
                    "status": cur_user.get("status", spec.target_status),
                    "must_change_password": bool(cur_user.get("must_change_password", spec.must_change_password)),
                }
            )
            continue

        pw = (creds.get(spec.login) or {}).get("password") or generate_compliant_password(spec.login)

        if spec.target_status == "pending":
            r_reg = http_fn(
                "POST",
                f"{auth_url}/auth/register",
                json_body={
                    "login": spec.login,
                    "display_name": spec.display_name,
                    "password": pw,
                    "registration_note": spec.note,
                },
            )
            if r_reg.status_code not in (200, 202):
                raise RuntimeError(f"Échec /auth/register pour {spec.login} ({r_reg.status_code}).")
        else:
            r_crt = http_fn(
                "POST",
                f"{auth_url}/admin/users",
                headers=admin_headers,
                json_body={
                    "login": spec.login,
                    "display_name": spec.display_name,
                    "password": pw,
                    "role": spec.role,
                    "must_change_password": spec.must_change_password,
                },
            )
            if r_crt.status_code not in (200, 201):
                raise RuntimeError(f"Échec POST /admin/users pour {spec.login} ({r_crt.status_code}).")
            new_user = r_crt.json().get("user") or r_crt.json()
            if spec.target_status == "disabled":
                r_dis = http_fn(
                    "PATCH",
                    f"{auth_url}/admin/users/{new_user['analyst_id']}",
                    headers=admin_headers,
                    json_body={"active": False},
                )
                if r_dis.status_code != 200:
                    raise RuntimeError(f"Échec désactivation de {spec.login} ({r_dis.status_code}).")

        created += 1
        creds[spec.login] = {
            "login": spec.login,
            "display_name": spec.display_name,
            "role": spec.role,
            "status": spec.target_status,
            "must_change_password": spec.must_change_password,
            "password": pw,
        }
        summary_rows.append(
            {
                "login": spec.login,
                "role": spec.role,
                "status": spec.target_status,
                "must_change_password": spec.must_change_password,
            }
        )

    _save_creds(creds_path, creds)
    return {
        "credentials_file": str(creds_path),
        "created": created,
        "existing": existing_count,
        "accounts": summary_rows,
    }


def purge_demo_accounts(
    *,
    creds_path: Path = DEFAULT_CREDS_FILE,
    dbname: Optional[str] = None,
    conn_factory: Optional[Callable[[], Any]] = None,
) -> Dict[str, Any]:
    """Désactive et anonymise les comptes de démonstration (aucune suppression physique)."""
    _require_dev_environment()
    demo_logins = [s.login for s in DEMO_ACCOUNTS]
    anonymized = 0
    with _open_db(dbname, conn_factory) as conn:
        with conn.cursor() as cur:
            for login in demo_logins:
                cur.execute("SELECT analyst_id FROM analysts WHERE login = %s;", (login,))
                row = cur.fetchone()
                if not row:
                    continue
                aid = int(row["analyst_id"] if isinstance(row, dict) else row[0])
                random_hash = service.hash_password(generate_compliant_password(f"purged_{aid}", length=24))
                cur.execute(
                    """
                    UPDATE analysts
                    SET active = FALSE,
                        status = 'disabled',
                        display_name = %s,
                        registration_note = NULL,
                        password_hash = %s,
                        must_change_password = TRUE
                    WHERE analyst_id = %s;
                    """,
                    (f"Compte démo purgé #{aid}", random_hash, aid),
                )
                anonymized += 1
        if conn_factory is None:
            conn.commit()
    if creds_path.exists():
        creds_path.unlink()
    return {"anonymized": anonymized, "credentials_removed": not creds_path.exists()}


def main() -> None:
    parser = argparse.ArgumentParser(description="Gestion des comptes fictifs de démonstration FraudLens.")
    parser.add_argument("--purge-demo", action="store_true", help="Désactive et anonymise les comptes de démonstration.")
    parser.add_argument("--creds-file", default=str(DEFAULT_CREDS_FILE), help="Chemin du fichier local des identifiants.")
    args = parser.parse_args()

    creds_path = Path(args.creds_file)
    if args.purge_demo:
        res = purge_demo_accounts(creds_path=creds_path)
        print(f"Purge démonstration terminée : {res['anonymized']} compte(s) désactivé(s) et anonymisé(s).")
        return

    res = setup_demo_accounts(creds_path=creds_path)
    print(f"Fichier d'identifiants (permissions restreintes) : {res['credentials_file']}")
    print(f"Comptes créés : {res['created']} | déjà présents : {res['existing']}")
    print(f"{'Identifiant':<22} {'Rôle':<10} {'Statut':<10} {'Changement MDP'}")
    print("-" * 60)
    for row in res["accounts"]:
        print(f"{row['login']:<22} {row['role']:<10} {row['status']:<10} {row['must_change_password']}")


if __name__ == "__main__":
    main()
