"""Console minimale de traitement des alertes (DÉVELOPPEMENT UNIQUEMENT, sans authentification).

Usage :
    python -m src.cli.console list [--status S] [--decision D] [--limit N]
    python -m src.cli.console show ID
    python -m src.cli.console take ID --analyst NOM
    python -m src.cli.console confirm ID [--comment TEXTE]
    python -m src.cli.console reject ID --comment TEXTE
    python -m src.cli.console history ID
    python -m src.cli.console stats
    python -m src.cli.console events [--limit N]

La console n'appelle que src.alerts.service (aucune logique métier ici) et
enregistre source = 'console' dans alert_events. Seuls les identifiants
pseudonymisés sont affichés. L'API ajoutera l'authentification et les rôles.
"""

import argparse
import json
import os
import sys
from typing import Any, Dict, List

from dotenv import load_dotenv
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from src.alerts import service
from src.common.db import get_connection

load_dotenv()

CONSOLE_SOURCE = "console"
CURRENCY_LABEL = "unités monétaires"
DECISION_STYLE = {service.DECISION_BLOCK: "bold red", service.DECISION_VERIFY: "yellow"}

console = Console(width=int(os.getenv("CONSOLE_WIDTH", "160")))


def _banner() -> None:
    console.print(Panel(
        "[bold]MODE DÉVELOPPEMENT, SANS AUTHENTIFICATION[/bold]\n"
        "Console réservée au développement. Actions journalisées avec source = 'console'.",
        style="bold magenta", box=box.DOUBLE,
    ))


def _short(pseudo_id: Any, n: int = 12) -> str:
    s = "" if pseudo_id is None else str(pseudo_id)
    return f"{s[:n]}…" if len(s) > n else s


def _fmt_amount(v: Any) -> str:
    return f"{float(v):,.2f} {CURRENCY_LABEL}".replace(",", " ")


def _fmt_ts(v: Any) -> str:
    return "—" if v is None else v.strftime("%Y-%m-%d %H:%M:%S")


def _print_alerts(rows: List[Dict[str, Any]], title: str) -> None:
    table = Table(title=title, box=box.SIMPLE_HEAVY)
    for col in ("rang", "alert_id", "transaction_id", "client (pseudo)", "type", "montant",
                "score", "décision", "statut", "analyste", "modèle", "seuils"):
        table.add_column(col, justify="right" if col in ("rang", "alert_id", "transaction_id", "score") else "left")
    for rank, a in enumerate(rows, start=1):
        style = DECISION_STYLE.get(a["decision"], "")
        table.add_row(
            str(rank), str(a["alert_id"]), str(a["transaction_id"]), _short(a["customer_pseudo_id"]),
            a["type"], _fmt_amount(a["amount"]), f"{a['score']:.6f}",
            f"[{style}]{a['decision']}[/{style}]" if style else a["decision"],
            a["status"], a["analyst"] or "—", f"v{a['model_version']}",
            "—" if a["settings_version"] is None else f"v{a['settings_version']}",
        )
    console.print(table)


def cmd_list(conn, args) -> int:
    rows = service.list_alerts(conn, status=args.status, decision=args.decision, limit=args.limit)
    total = service.count_alerts(conn)
    _print_alerts(rows, f"File d'alertes priorisée ({len(rows)} affichée(s) / {total} en base)")
    return 0


def cmd_show(conn, args) -> int:
    a = service.get_alert(conn, args.alert_id)
    table = Table(title=f"Détail de l'alerte {a['alert_id']}", box=box.SIMPLE_HEAVY, show_header=False)
    table.add_column("champ", style="bold")
    table.add_column("valeur")
    fields = [
        ("alert_id", a["alert_id"]), ("transaction_id", a["transaction_id"]),
        ("client (pseudonyme HMAC)", a["customer_pseudo_id"]), ("type", a["type"]),
        ("montant", _fmt_amount(a["amount"])), ("score", f"{a['score']:.8f}"),
        ("décision", a["decision"]), ("priorité", a["priority"]), ("statut", a["status"]),
        ("analyste", a["analyst"] or "—"), ("verdict", a["verdict"] or "—"),
        ("verdict le", _fmt_ts(a["verdict_at"])), ("commentaire", a["comment"] or "—"),
        ("version du modèle", f"v{a['model_version']}"),
        ("version des seuils", "—" if a["settings_version"] is None else f"v{a['settings_version']}"),
        ("explication", "—" if a["explanation"] is None else json.dumps(a["explanation"], ensure_ascii=False)),
        ("explication (texte)", a["explanation_text"] or "—"), ("créée le", _fmt_ts(a["created_at"])),
    ]
    for k, v in fields:
        table.add_row(k, str(v))
    console.print(table)
    return 0


def _print_result(a: Dict[str, Any], action: str) -> None:
    console.print(f"[green]{action}[/green] : alerte {a['alert_id']} -> statut '{a['status']}' "
                  f"(analyste : {a['analyst'] or '—'}, verdict : {a['verdict'] or '—'})")


def cmd_take(conn, args) -> int:
    _print_result(service.take_alert(conn, args.alert_id, args.analyst, source=CONSOLE_SOURCE,
                                     comment=args.comment), "Prise en charge")
    return 0


def cmd_confirm(conn, args) -> int:
    _print_result(service.confirm_alert(conn, args.alert_id, source=CONSOLE_SOURCE,
                                        analyst=args.analyst, comment=args.comment), "Confirmée")
    return 0


def cmd_reject(conn, args) -> int:
    _print_result(service.reject_alert(conn, args.alert_id, comment=args.comment, source=CONSOLE_SOURCE,
                                       analyst=args.analyst), "Rejetée")
    return 0


def _print_events(rows: List[Dict[str, Any]], title: str) -> None:
    table = Table(title=title, box=box.SIMPLE_HEAVY)
    for col in ("event_id", "alert_id", "horodatage", "ancien statut", "nouveau statut", "analyste", "source"):
        table.add_column(col)
    for e in rows:
        table.add_row(str(e["event_id"]), str(e["alert_id"]), _fmt_ts(e["created_at"]), e["old_status"] or "—",
                      e["new_status"], e["analyst"] or "—", e["source"])
    console.print(table)


def cmd_history(conn, args) -> int:
    _print_events(service.get_history(conn, args.alert_id), f"Historique de l'alerte {args.alert_id}")
    return 0


def cmd_events(conn, args) -> int:
    rows = service.list_events(conn)
    shown = rows[-args.limit:] if args.limit else rows
    _print_events(shown, f"Journal alert_events ({len(shown)} affiché(s) / {len(rows)} au total)")
    return 0


def cmd_stats(conn, args) -> int:
    s = service.get_stats(conn)
    t = Table(title=f"Statistiques des alertes (total : {s['total']})", box=box.SIMPLE_HEAVY)
    t.add_column("indicateur")
    t.add_column("valeur", justify="right")
    for st, n in s["by_status"].items():
        t.add_row(f"statut '{st}'", str(n))
    for d, n in s["by_decision"].items():
        t.add_row(f"décision '{d}'", str(n))
    avg = s["avg_handling_seconds"]
    t.add_row("délai moyen de traitement (prise -> verdict)",
              "—" if avg is None else f"{avg:.1f} s ({s['closed_with_handling_time']} alerte(s) clôturée(s))")
    console.print(t)
    if s["workload"]:
        w = Table(title="Charge par analyste", box=box.SIMPLE_HEAVY)
        for col in ("analyste", "en_cours", "confirmées", "rejetées"):
            w.add_column(col)
        for row in s["workload"]:
            w.add_row(row["analyst"], str(row["en_cours"]), str(row["confirmees"]), str(row["rejetees"]))
        console.print(w)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Console de développement FraudLens (sans authentification)")
    sub = p.add_subparsers(dest="command", required=True)

    sp = sub.add_parser("list", help="File d'alertes priorisée")
    sp.add_argument("--status", choices=list(service.ALL_STATUSES))
    sp.add_argument("--decision", choices=list(service.ALERT_DECISIONS))
    sp.add_argument("--limit", type=int, default=None)
    sp.set_defaults(func=cmd_list)

    for name, func in (("show", cmd_show), ("history", cmd_history)):
        sp = sub.add_parser(name)
        sp.add_argument("alert_id", type=int)
        sp.set_defaults(func=func)

    sp = sub.add_parser("take")
    sp.add_argument("alert_id", type=int)
    sp.add_argument("--analyst", required=True)
    sp.add_argument("--comment", default=None)
    sp.set_defaults(func=cmd_take)

    sp = sub.add_parser("confirm")
    sp.add_argument("alert_id", type=int)
    sp.add_argument("--analyst", default=None)
    sp.add_argument("--comment", default=None)
    sp.set_defaults(func=cmd_confirm)

    sp = sub.add_parser("reject")
    sp.add_argument("alert_id", type=int)
    sp.add_argument("--comment", required=True)
    sp.add_argument("--analyst", default=None)
    sp.set_defaults(func=cmd_reject)

    sp = sub.add_parser("stats")
    sp.set_defaults(func=cmd_stats)

    sp = sub.add_parser("events", help="Contenu du journal alert_events")
    sp.add_argument("--limit", type=int, default=None)
    sp.set_defaults(func=cmd_events)
    return p


def main(argv=None) -> int:
    env = os.getenv("ENVIRONMENT", "").strip().lower()
    if env != "dev":
        console.print(
            "[bold red]Refus[/bold red] : la console sans authentification ne démarre qu'avec ENVIRONMENT=dev."
        )
        return 1
    args = build_parser().parse_args(argv)
    _banner()
    try:
        with get_connection() as conn:
            return args.func(conn, args)
    except service.InvalidTransitionError as exc:
        console.print(f"[bold red]Refusé[/bold red] : {exc}")
        return 2
    except service.AlertError as exc:
        console.print(f"[bold red]Erreur[/bold red] : {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
