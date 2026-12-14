"""Script CLI interactif de création du premier administrateur (saisie masquée, aucun compte par défaut)."""

import getpass
import sys

from dotenv import load_dotenv

from src.alerts import service
from src.common.db import get_connection

load_dotenv()


def main() -> int:
    login = input("Login administrateur : ").strip()
    if not login:
        print("Erreur : le login est obligatoire.")
        return 1
    password = getpass.getpass("Mot de passe (12 caractères min.) : ")
    confirm = getpass.getpass("Confirmation du mot de passe : ")
    if password != confirm:
        print("Erreur : les deux mots de passe ne correspondent pas.")
        return 1

    with get_connection(role="auth") as conn:
        user = service.create_user(
            conn,
            login=login,
            display_name=login,
            password=password,
            role="admin",
            must_change_password=False,
        )
    print(f"Administrateur créé : analyst_id={user['analyst_id']}, login={user['login']}, role={user['role']}.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur : {exc}")
        sys.exit(1)
