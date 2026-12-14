"""Gestion idempotente des rôles PostgreSQL à privilèges minimaux.

Crée ou met à jour les mots de passe des 4 rôles applicatifs
(``fraudlens_scoring``, ``fraudlens_api``, ``fraudlens_batch``, ``fraudlens_grafana``)
à partir du fichier ``.env``, sans jamais afficher ni journaliser les secrets.
"""

import argparse
import os
from pathlib import Path
import secrets
import sys
from typing import Dict, Mapping, Optional, Tuple

from dotenv import load_dotenv
from psycopg import sql

from src.common.db import get_connection, validate_identifier

ROLE_ENV_SPECS: Dict[str, Tuple[str, str, str, str]] = {
    "auth": ("AUTH_PG_USER", "fraudlens_auth", "AUTH_PG_PASSWORD", "CHANGE_ME_AUTH_PG_PASSWORD"),
    "scoring": ("SCORING_PG_USER", "fraudlens_scoring", "SCORING_PG_PASSWORD", "CHANGE_ME_SCORING_PG_PASSWORD"),
    "api": ("API_PG_USER", "fraudlens_api", "API_PG_PASSWORD", "CHANGE_ME_API_PG_PASSWORD"),
    "batch": ("BATCH_PG_USER", "fraudlens_batch", "BATCH_PG_PASSWORD", "CHANGE_ME_BATCH_PG_PASSWORD"),
    "grafana": ("GRAFANA_PG_USER", "fraudlens_grafana", "GRAFANA_PG_PASSWORD", "CHANGE_ME_GRAFANA_PG_PASSWORD"),
}


def ensure_role_env_secrets(env_path: Path = Path(".env")) -> Dict[str, str]:
    """Ajoute au besoin les identifiants des rôles dans .env avec mots de passe aléatoires.

    Ne retourne ni n'affiche aucun mot de passe ; retourne uniquement le statut par variable.
    """
    if not env_path.exists():
        raise FileNotFoundError(f"Fichier d'environnement introuvable : {env_path}")

    lines = env_path.read_text(encoding="utf-8").splitlines()
    existing: Dict[str, int] = {}
    values: Dict[str, str] = {}
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        existing[k.strip()] = idx
        values[k.strip()] = v.strip()

    status: Dict[str, str] = {}
    for role_key, (u_var, u_default, p_var, p_placeholder) in ROLE_ENV_SPECS.items():
        if not values.get(u_var):
            if u_var in existing:
                lines[existing[u_var]] = f"{u_var}={u_default}"
            else:
                lines.append(f"{u_var}={u_default}")
            status[u_var] = "initialisé"
        else:
            status[u_var] = "conservé"

        cur_pwd = values.get(p_var, "")
        if not cur_pwd or cur_pwd == p_placeholder or cur_pwd.startswith("CHANGE_ME_"):
            new_pwd = secrets.token_urlsafe(24)
            if p_var in existing:
                lines[existing[p_var]] = f"{p_var}={new_pwd}"
            else:
                lines.append(f"{p_var}={new_pwd}")
            status[p_var] = "généré"
        else:
            status[p_var] = "conservé"

    env_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return status


def apply_role_passwords_and_grants(
    *,
    dbname: Optional[str] = None,
    search_path: Optional[str] = None,
    env: Optional[Mapping[str, str]] = None,
    mart_schema: str = "mart",
) -> Dict[str, str]:
    """Applique les mots de passe des rôles et resynchronise les droits (y compris mart.*)."""
    load_dotenv(override=True)
    src_env = env or os.environ
    validate_identifier(mart_schema)

    role_creds: Dict[str, Tuple[str, str]] = {}
    for role_key, (u_var, u_default, p_var, p_placeholder) in ROLE_ENV_SPECS.items():
        u = (src_env.get(u_var) or u_default).strip()
        p = (src_env.get(p_var) or "").strip()
        validate_identifier(u)
        if not p or p == p_placeholder or p.startswith("CHANGE_ME_"):
            raise ValueError(f"Variable '{p_var}' absente ou égale à la valeur d'exemple.")
        role_creds[role_key] = (u, p)

    result: Dict[str, str] = {}
    with get_connection(dbname=dbname, search_path=search_path, autocommit=True) as conn:
        with conn.cursor() as cur:
            for role_key, (u, p) in role_creds.items():
                cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (u,))
                if cur.fetchone() is None:
                    cur.execute(
                        sql.SQL(
                            "CREATE ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD {};"
                        ).format(sql.Identifier(u), sql.Literal(p))
                    )
                    result[u] = "créé"
                else:
                    cur.execute(
                        sql.SQL(
                            "ALTER ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD {};"
                        ).format(sql.Identifier(u), sql.Literal(p))
                    )
                    result[u] = "mot_de_passe_mis_a_jour"

            # Assure les droits à jour sur le schéma mart (même après un export ultérieur)
            cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s;", (mart_schema,))
            if cur.fetchone() is not None:
                auth_u = role_creds["auth"][0]
                scoring_u = role_creds["scoring"][0]
                api_u = role_creds["api"][0]
                batch_u = role_creds["batch"][0]
                grafana_u = role_creds["grafana"][0]
                cur.execute(sql.SQL("REVOKE CREATE ON SCHEMA {} FROM PUBLIC;").format(sql.Identifier(mart_schema)))
                for u in (auth_u, scoring_u, api_u, batch_u, grafana_u):
                    cur.execute(sql.SQL("REVOKE ALL ON SCHEMA {} FROM {};").format(sql.Identifier(mart_schema), sql.Identifier(u)))
                    cur.execute(sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {};").format(sql.Identifier(mart_schema), sql.Identifier(u)))
                cur.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}, {}, {};").format(
                    sql.Identifier(mart_schema), sql.Identifier(api_u), sql.Identifier(batch_u), sql.Identifier(grafana_u)
                ))
                cur.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}, {};").format(
                    sql.Identifier(mart_schema), sql.Identifier(api_u), sql.Identifier(grafana_u)
                ))
                cur.execute(sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {} TO {};").format(
                    sql.Identifier(mart_schema), sql.Identifier(batch_u)
                ))
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Initialise et applique les rôles PostgreSQL à privilèges minimaux.")
    parser.add_argument("--init-env", action="store_true", help="Génère les mots de passe manquants dans .env.")
    parser.add_argument("--dbname", default=None, help="Base cible (défaut: POSTGRES_DB).")
    args = parser.parse_args(argv)

    if args.init_env:
        env_status = ensure_role_env_secrets()
        print("Statut .env (sans secret) :", env_status)

    applied = apply_role_passwords_and_grants(dbname=args.dbname)
    print("Rôles PostgreSQL configurés (sans secret) :", applied)
    return 0


if __name__ == "__main__":
    sys.exit(main())
