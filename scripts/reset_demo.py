"""Remise à zéro contrôlée des tables de démonstration (alerts et alert_events).

Usage :
    python -m scripts.reset_demo --confirm

Exigences de sécurité :
- Requiert l'argument explicite `--confirm`.
- Requiert `ENVIRONMENT=dev` dans l'environnement (.env).
- Conserve `analysts` et `model_settings` intacts.
"""

import argparse
import os
from pathlib import Path
import sys
from typing import Optional

from dotenv import load_dotenv

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.common.db import get_connection


def validate_reset_preconditions(*, confirm: bool, environment: Optional[str]) -> None:
    """Vérifie que --confirm est fourni et que ENVIRONMENT vaut exactement 'dev'."""
    if not confirm:
        raise PermissionError("Refus : l'option '--confirm' est obligatoire pour exécuter reset_demo.")
    env_val = (environment or "").strip()
    if env_val != "dev":
        raise PermissionError(
            f"Refus : reset_demo est autorisé uniquement lorsque ENVIRONMENT=dev (reçu : {env_val!r})."
        )


def reset_demo_tables(conn, *, confirm: bool, environment: Optional[str]) -> None:
    """Vide alerts et alert_events (TRUNCATE ... RESTART IDENTITY) en conservant analysts et model_settings."""
    validate_reset_preconditions(confirm=confirm, environment=environment)
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE notifications, escalation_events, escalations, alert_events, alerts RESTART IDENTITY;")


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Réinitialisation des tables alerts et alert_events (dev uniquement)")
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Confirmation explicite obligatoire pour vider alerts et alert_events.",
    )
    return parser.parse_args(argv)


def main(argv=None) -> int:
    load_dotenv()
    args = parse_args(argv)
    environment = os.getenv("ENVIRONMENT")
    try:
        validate_reset_preconditions(confirm=args.confirm, environment=environment)
        with get_connection() as conn:
            reset_demo_tables(conn, confirm=args.confirm, environment=environment)
    except PermissionError as exc:
        print(f"[REFUSÉ] {exc}", file=sys.stderr)
        return 2

    print("[OK] Tables 'alerts' et 'alert_events' vidées (TRUNCATE ... RESTART IDENTITY). "
          "'analysts' et 'model_settings' conservées.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
