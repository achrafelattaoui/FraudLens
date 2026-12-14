"""Commande technique de secours : déverrouille et réinitialise le mot de passe d'un administrateur."""

import argparse
import getpass
import os
import sys

from dotenv import load_dotenv

from src.alerts import service
from src.common.db import get_connection

load_dotenv()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Réinitialisation de secours d'un administrateur FraudLens.")
    parser.add_argument("--login", help="Login du compte administrateur à déverrouiller.")
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Confirmation explicite obligatoire hors ENVIRONMENT=dev.",
    )
    parser.add_argument(
        "--no-force-change",
        action="store_true",
        help="Ne pas exiger un changement de mot de passe à la prochaine connexion.",
    )
    args = parser.parse_args(argv)

    env = os.getenv("ENVIRONMENT", "").strip().lower()
    if env != "dev" and not args.confirm:
        print("Refus : ENVIRONMENT != dev. Passez --confirm explicitement pour cette commande de secours.")
        return 1

    login = (args.login or input("Login administrateur : ")).strip()
    if not login:
        print("Erreur : le login est obligatoire.")
        return 1

    password = getpass.getpass("Nouveau mot de passe (12 caractères min.) : ")
    confirm = getpass.getpass("Confirmation du mot de passe : ")
    if password != confirm:
        print("Erreur : les deux mots de passe ne correspondent pas.")
        return 1

    with get_connection(role="auth") as conn:
        user = service.reset_admin_password_cli(
            conn,
            login=login,
            new_password=password,
            actor="cli_reset_admin_password",
            must_change_password=not args.no_force_change,
        )
    print(
        f"Administrateur déverrouillé et réinitialisé : analyst_id={user['analyst_id']}, "
        f"login={user['login']}, status={user['status']}, must_change_password={user['must_change_password']}."
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur : {exc}")
        sys.exit(1)
