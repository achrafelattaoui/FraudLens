"""Client HTTP et constantes d'interface pour Streamlit (aucune logique métier).

Les appels d'authentification et comptes passent par le microservice Auth
(FRAUDLENS_AUTH_URL) et les appels métier par l'API FastAPI (FRAUDLENS_API_URL).
"""

import os
from typing import Any, Dict, List, Optional, Tuple

import requests


def get_api_base_url() -> str:
    """Retourne l'URL de base de l'API FastAPI depuis l'environnement."""
    return os.getenv("FRAUDLENS_API_URL", "http://127.0.0.1:8000").rstrip("/")


def get_auth_base_url() -> str:
    """Retourne l'URL de base du microservice d'authentification depuis l'environnement."""
    return os.getenv("FRAUDLENS_AUTH_URL", "http://127.0.0.1:8001").rstrip("/")


def auth_request(
    method: str,
    path: str,
    *,
    token: Optional[str] = None,
    json_body: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, Any]] = None,
    timeout: float = 15.0,
) -> Dict[str, Any]:
    """Exécute un appel HTTP vers le microservice Auth avec gestion 401/403."""
    return api_request(
        method,
        path,
        token=token,
        json_body=json_body,
        params=params,
        base_url=get_auth_base_url(),
        timeout=timeout,
    )


class ApiSessionExpiredError(Exception):
    """Le jeton JWT a expiré ou est invalide (HTTP 401)."""


class ApiPermissionDeniedError(Exception):
    """Accès refusé par l'API (HTTP 403)."""


class ApiRequestError(Exception):
    """Erreur HTTP renvoyée par l'API."""


def api_request(
    method: str,
    path: str,
    *,
    token: Optional[str] = None,
    json_body: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, Any]] = None,
    base_url: Optional[str] = None,
    timeout: float = 15.0,
) -> Dict[str, Any]:
    """Exécute un appel HTTP vers l'API FastAPI avec gestion 401/403."""
    url = f"{(base_url or get_api_base_url()).rstrip('/')}{path}"
    headers: Dict[str, str] = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    resp = requests.request(
        method=method.upper(),
        url=url,
        headers=headers,
        json=json_body,
        params=params,
        timeout=timeout,
    )
    if resp.status_code == 401:
        detail = _extract_detail(resp, "Session expirée ou jeton invalide.")
        raise ApiSessionExpiredError(detail)
    if resp.status_code == 403:
        detail = _extract_detail(resp, "Accès refusé.")
        raise ApiPermissionDeniedError(detail)
    if resp.status_code >= 400:
        detail = _extract_detail(resp, f"Erreur API ({resp.status_code}).")
        raise ApiRequestError(detail)
    return resp.json() if resp.content else {}


def _extract_detail(resp: requests.Response, fallback: str) -> str:
    try:
        data = resp.json()
        if isinstance(data, dict) and "detail" in data:
            return str(data["detail"])
    except Exception:
        pass
    return fallback


def allowed_page_keys_for_role(role: str) -> List[str]:
    """Retourne deux ensembles strictement disjoints de pages selon le rôle ('analyst' ou 'admin')."""
    if role == "admin":
        return [
            "admin_dashboard",
            "admin_users",
            "admin_registrations",
            "admin_security",
            "admin_system",
            "admin_escalations",
            "admin_settings",
            "admin_catalog",
            "admin_governance",
            "account",
        ]
    return [
        "analyst_dashboard",
        "analyst_models",
        "analyst_alerts",
        "analyst_bi",
        "analyst_escalations",
        "analyst_stats",
        "analyst_history",
        "account",
    ]


def ensure_admin_role(user: Optional[Dict[str, Any]]) -> Tuple[bool, str]:
    """Vérification côté interface : refuse l'ouverture d'une page admin à un non-admin."""
    if not user:
        return False, "Authentification requise."
    if user.get("role") != "admin":
        return False, "Accès refusé : cette page est réservée à l'administrateur."
    return True, ""


def ensure_analyst_role(user: Optional[Dict[str, Any]]) -> Tuple[bool, str]:
    """Vérification côté interface : refuse l'ouverture d'une page analytique à un non-analyste."""
    if not user:
        return False, "Authentification requise."
    if user.get("role") != "analyst":
        return False, "Accès refusé : cette page est réservée à l'analyste."
    return True, ""


# Six scénarios prédéfinis modifiables pour le banc d'essai
BANC_ESSAI_SCENARIOS: Dict[str, Dict[str, Any]] = {
    "1. Transfert suspect nocturne (montant élevé)": {
        "step": 579,
        "type": "TRANSFER",
        "amount": 250000.0,
        "oldbalanceOrg": 250000.0,
        "newbalanceOrig": 0.0,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
    },
    "2. Retrait espèces intégral (CASH_OUT)": {
        "step": 602,
        "type": "CASH_OUT",
        "amount": 180000.0,
        "oldbalanceOrg": 180000.0,
        "newbalanceOrig": 0.0,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
    },
    "3. Paiement courant (PAYMENT faible montant)": {
        "step": 610,
        "type": "PAYMENT",
        "amount": 45.50,
        "oldbalanceOrg": 1200.0,
        "newbalanceOrig": 1154.50,
        "oldbalanceDest": 500.0,
        "newbalanceDest": 545.50,
    },
    "4. Dépôt espèces (CASH_IN)": {
        "step": 612,
        "type": "CASH_IN",
        "amount": 5000.0,
        "oldbalanceOrg": 2000.0,
        "newbalanceOrig": 7000.0,
        "oldbalanceDest": 15000.0,
        "newbalanceDest": 10000.0,
    },
    "5. Débit bancaire modéré (DEBIT)": {
        "step": 615,
        "type": "DEBIT",
        "amount": 320.0,
        "oldbalanceOrg": 4500.0,
        "newbalanceOrig": 4180.0,
        "oldbalanceDest": 8000.0,
        "newbalanceDest": 8320.0,
    },
    "6. Transfert vers destinataire à solde nul (critique)": {
        "step": 627,
        "type": "TRANSFER",
        "amount": 950000.0,
        "oldbalanceOrg": 950000.0,
        "newbalanceOrig": 0.0,
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
    },
}
