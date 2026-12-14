"""Provisionnement interactif et masqué des comptes de démonstration FraudLens.

Crée (mots de passe saisis en mode masqué via getpass, jamais affichés) :
- deux administrateurs (principal et secours),
- deux analystes (un créé directement, un via demande d'inscription approuvée).
"""

import argparse
import getpass
import sys

from dotenv import load_dotenv

from src.alerts import service
from src.common.db import get_connection

load_dotenv()


def _prompt_password(label: str) -> str:
    while True:
        pw = getpass.getpass(f"{label} (12 caractères min.) : ")
        cf = getpass.getpass("Confirmation : ")
        if pw != cf:
            print("Les deux saisies ne correspondent pas. Réessayez.")
            continue
        return pw


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Création interactive des comptes de démonstration FraudLens.")
    parser.add_argument("--admin1", default="admin_principal")
    parser.add_argument("--admin2", default="admin_secours")
    parser.add_argument("--analyst1", default="analyst_soc1")
    parser.add_argument("--analyst2", default="analyst_inscrit")
    args = parser.parse_args(argv)

    with get_connection(role="auth") as conn:
        existing_logins = {u["login"]: u for u in service.list_users(conn)}

        if args.admin1 not in existing_logins:
            pw1 = _prompt_password(f"Mot de passe pour l'administrateur principal ({args.admin1})")
            adm1 = service.create_user(
                conn, login=args.admin1, display_name="Administrateur Principal", password=pw1, role="admin", must_change_password=False
            )
            print(f"[OK] Administrateur principal créé : {adm1['login']} (id={adm1['analyst_id']}).")
        else:
            adm1 = existing_logins[args.admin1]
            print(f"[OK] Administrateur principal déjà présent : {adm1['login']}.")

        if args.admin2 not in existing_logins:
            pw2 = _prompt_password(f"Mot de passe pour l'administrateur de secours ({args.admin2})")
            adm2 = service.create_user(
                conn,
                login=args.admin2,
                display_name="Administrateur Secours",
                password=pw2,
                role="admin",
                must_change_password=True,
                approved_by=adm1["analyst_id"],
            )
            print(f"[OK] Administrateur de secours créé : {adm2['login']} (id={adm2['analyst_id']}, changement au 1er login).")
        else:
            print(f"[OK] Administrateur de secours déjà présent : {args.admin2}.")

        if args.analyst1 not in existing_logins:
            pw3 = _prompt_password(f"Mot de passe pour l'analyste direct ({args.analyst1})")
            an1 = service.create_user(
                conn,
                login=args.analyst1,
                display_name="Analyste SOC 1",
                password=pw3,
                role="analyst",
                must_change_password=True,
                approved_by=adm1["analyst_id"],
            )
            print(f"[OK] Analyste direct créé : {an1['login']} (id={an1['analyst_id']}).")
        else:
            print(f"[OK] Analyste direct déjà présent : {args.analyst1}.")

        if args.analyst2 not in existing_logins:
            pw4 = _prompt_password(f"Mot de passe pour l'analyste via demande d'inscription ({args.analyst2})")
            service.register_analyst_request(
                conn,
                login=args.analyst2,
                display_name="Analyste Inscrit",
                password=pw4,
                registration_note="Demande de démonstration",
                rate_limit_per_hour=100,
            )
            pending = [r for r in service.list_registrations(conn, status_filter="pending") if r["login"] == args.analyst2]
            if not pending:
                raise RuntimeError(f"Demande introuvable pour {args.analyst2}.")
            service.approve_registration(
                conn,
                target_analyst_id=pending[0]["analyst_id"],
                admin_id=adm1["analyst_id"],
                admin_login=adm1["login"],
            )
            print(f"[OK] Demande d'inscription enregistrée puis approuvée au rôle analyste : {args.analyst2}.")
        else:
            print(f"[OK] Analyste inscrit déjà présent : {args.analyst2}.")

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur : {exc}")
        sys.exit(1)
