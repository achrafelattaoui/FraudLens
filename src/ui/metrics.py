"""Source unique de calcul et de formatage des indicateurs UI FraudLens.

Aucune page de `src/ui/pages/` ne doit recalculer un indicateur localement :
tous les KPIs passent par les fonctions de ce module.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Optional


def fraud_rate_pct(fraud_count: int, total_count: int) -> float:
    """Calcule le taux de fraude en pourcentage [0..100]."""
    if total_count <= 0:
        return 0.0
    return round((100.0 * float(fraud_count)) / float(total_count), 4)


def normalize_rate_pct(raw_rate: Any) -> float:
    """Normalise un taux (proportion [0..1] ou déjà en %) vers un pourcentage."""
    val = float(raw_rate or 0.0)
    return val * 100.0 if val <= 1.0 else val


def exposed_amount_um(rows: Iterable[Dict[str, Any]], *, field: str = "amount") -> float:
    """Additionne les montants exposés en unités monétaires."""
    return sum(float(r.get(field) or 0.0) for r in rows)


def confirmation_rate_pct(confirmed_count: int, rejected_count: int) -> float:
    """Calcule le taux de confirmation (%) sur les alertes tranchées."""
    decided = int(confirmed_count) + int(rejected_count)
    if decided <= 0:
        return 0.0
    return round((100.0 * float(confirmed_count)) / float(decided), 1)


def avg_handling_minutes(alerts_or_rows: Iterable[Dict[str, Any]]) -> float:
    """Calcule le délai moyen de traitement en minutes à partir de created_at -> verdict_at."""
    durations = []
    for row in alerts_or_rows:
        for key in ("handling_minutes", "avg_handling_minutes"):
            if key in row and row[key] is not None:
                try:
                    val = float(row[key])
                    if val >= 0:
                        durations.append(val)
                        break
                except (TypeError, ValueError):
                    pass
        else:
            c_raw = row.get("taken_at") or row.get("created_at")
            v_raw = row.get("verdict_at")
            if not c_raw or not v_raw:
                continue
            try:
                c_dt = datetime.fromisoformat(str(c_raw).replace("Z", "+00:00"))
                v_dt = datetime.fromisoformat(str(v_raw).replace("Z", "+00:00"))
                diff = (v_dt - c_dt).total_seconds() / 60.0
                if diff >= 0:
                    durations.append(diff)
            except Exception:
                continue
    if not durations:
        return 0.0
    return round(sum(durations) / len(durations), 1)


def handling_minutes_from_stats(
    stats: Optional[Dict[str, Any]],
    rows: Iterable[Dict[str, Any]],
) -> float:
    """Retourne le délai moyen en minutes depuis `/stats/me` (`avg_handling_seconds`) ou les lignes."""
    if stats and stats.get("avg_handling_seconds") is not None:
        try:
            sec = max(0.0, float(stats["avg_handling_seconds"]))
            return round(sec / 60.0, 1)
        except (TypeError, ValueError):
            pass
    return avg_handling_minutes(rows)


def pending_alerts_count(alerts: Iterable[Dict[str, Any]]) -> int:
    """Compte les alertes au statut `nouvelle`."""
    return sum(1 for a in alerts if str(a.get("status") or "") == "nouvelle")


def in_progress_alerts_count(alerts: Iterable[Dict[str, Any]]) -> int:
    """Compte les alertes au statut `en_cours`."""
    return sum(1 for a in alerts if str(a.get("status") or "") == "en_cours")


def treated_today_count(alerts: Iterable[Dict[str, Any]], *, today_utc: Optional[str] = None) -> int:
    """Compte les alertes confirmées ou rejetées à la date du jour (UTC)."""
    day_prefix = today_utc or datetime.now(timezone.utc).date().isoformat()
    return sum(
        1
        for a in alerts
        if str(a.get("status") or "") in ("confirmée", "rejetée")
        and str(a.get("verdict_at") or "").startswith(day_prefix)
    )


def suspect_transactions_count(alerts_summary: Iterable[Dict[str, Any]]) -> int:
    """Compte le total des alertes/transactions suspectes depuis un résumé agrégé."""
    return sum(int(r.get("nb_alertes", r.get("count", 0)) or 0) for r in alerts_summary)


def format_int(value: Any) -> str:
    """Formate un entier avec séparateur espace."""
    return f"{int(value or 0):,}".replace(",", " ")


def format_um(value: Any, *, decimals: int = 0) -> str:
    """Formate un montant en unités monétaires (jamais de symbole €)."""
    fmt = f"{float(value or 0.0):,.{decimals}f}".replace(",", " ")
    return f"{fmt} unités monétaires"
