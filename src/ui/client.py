"""Client HTTP et constantes d'interface pour Streamlit (aucune logique métier).

Les appels d'authentification et comptes passent par le microservice Auth
(FRAUDLENS_AUTH_URL) et les appels métier par l'API FastAPI (FRAUDLENS_API_URL).
"""

import os
import time
from typing import Any, Dict, List, Optional, Tuple, Union

import requests


def get_http_timeouts() -> Tuple[float, float]:
    """Retourne (connect_timeout, read_timeout) en secondes (défaut 3 s / 10 s)."""
    c_to = float(os.getenv("FRAUDLENS_HTTP_CONNECT_TIMEOUT", "3.0"))
    r_to = float(os.getenv("FRAUDLENS_HTTP_READ_TIMEOUT", "10.0"))
    return (max(0.5, c_to), max(1.0, r_to))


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
    timeout: Optional[Union[float, Tuple[float, float]]] = None,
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
    """Erreur HTTP 4xx renvoyée par l'API."""

    def __init__(self, message: str, *, request_id: Optional[str] = None, status_code: Optional[int] = None):
        super().__init__(message)
        self.request_id = request_id
        self.status_code = status_code


class ApiServiceUnavailableError(Exception):
    """Erreur réseau, délai dépassé ou erreur 5xx d'un microservice."""

    def __init__(self, message: str, *, request_id: Optional[str] = None, status_code: Optional[int] = None):
        super().__init__(message)
        self.request_id = request_id
        self.status_code = status_code


def api_request(
    method: str,
    path: str,
    *,
    token: Optional[str] = None,
    json_body: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, Any]] = None,
    base_url: Optional[str] = None,
    timeout: Optional[Union[float, Tuple[float, float]]] = None,
) -> Dict[str, Any]:
    """Exécute un appel HTTP vers l'API FastAPI avec retries GET (2 max) et gestion d'erreurs."""
    url = f"{(base_url or get_api_base_url()).rstrip('/')}{path}"
    headers: Dict[str, str] = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    method_up = method.upper()
    effective_timeout = timeout if timeout is not None else get_http_timeouts()
    max_retries = 2 if method_up == "GET" else 0
    backoff_base = 0.3

    last_resp: Optional[requests.Response] = None

    for attempt in range(max_retries + 1):
        try:
            resp = requests.request(
                method=method_up,
                url=url,
                headers=headers,
                json=json_body,
                params=params,
                timeout=effective_timeout,
            )
            last_resp = resp
            if resp.status_code < 500:
                break
            if attempt < max_retries:
                time.sleep(backoff_base * (2**attempt))
                continue
        except requests.RequestException as exc:
            if attempt < max_retries:
                time.sleep(backoff_base * (2**attempt))
                continue
            raise ApiServiceUnavailableError(
                "Le service est momentanément indisponible. Nouvelle tentative automatique…"
            ) from exc

    assert last_resp is not None
    req_id = _extract_request_id(last_resp)

    if last_resp.status_code == 401:
        detail = _extract_detail(last_resp, "Session expirée ou jeton invalide.")
        raise ApiSessionExpiredError(detail)
    if last_resp.status_code == 403:
        detail = _extract_detail(last_resp, "Accès refusé.")
        raise ApiPermissionDeniedError(detail)
    if last_resp.status_code >= 500:
        raise ApiServiceUnavailableError(
            "Le service est momentanément indisponible. Nouvelle tentative automatique…",
            request_id=req_id,
            status_code=last_resp.status_code,
        )
    if last_resp.status_code >= 400:
        detail = _extract_detail(last_resp, f"Erreur API ({last_resp.status_code}).")
        raise ApiRequestError(detail, request_id=req_id, status_code=last_resp.status_code)
    return last_resp.json() if last_resp.content else {}


def _extract_request_id(resp: requests.Response) -> Optional[str]:
    hdr = getattr(resp, "headers", None)
    if hdr and isinstance(hdr, dict) or (hdr is not None and hasattr(hdr, "get")):
        rid = hdr.get("X-Request-ID") or hdr.get("x-request-id")
        if rid:
            return str(rid)
    try:
        data = resp.json()
        if isinstance(data, dict) and data.get("request_id"):
            return str(data["request_id"])
    except Exception:
        pass
    return None


def _extract_detail(resp: requests.Response, fallback: str) -> str:
    try:
        data = resp.json()
        if isinstance(data, dict):
            if "message" in data and data["message"]:
                return str(data["message"])
            if "detail" in data and data["detail"]:
                return str(data["detail"])
    except Exception:
        pass
    return fallback


def probe_services_health() -> Dict[str, Any]:
    """Interroge `/health/ready` sur Auth et API sans lever d'exception."""
    results: Dict[str, Dict[str, Any]] = {}
    for key, base in (("auth", get_auth_base_url()), ("api", get_api_base_url())):
        try:
            r = requests.request(method="GET", url=f"{base}/health/ready", timeout=(2.0, 3.0))
            if r.status_code == 200:
                results[key] = {"ok": True, "status": "ok", "detail": "Prêt"}
            else:
                results[key] = {"ok": False, "status": "degraded", "detail": f"HTTP {r.status_code}"}
        except Exception:
            results[key] = {"ok": False, "status": "down", "detail": "Injoignable"}

    auth_ok = results["auth"]["ok"]
    api_ok = results["api"]["ok"]
    if auth_ok and api_ok:
        overall = "ok"
    elif auth_ok or api_ok:
        overall = "degraded"
    else:
        overall = "down"
    return {"overall": overall, "auth": results["auth"], "api": results["api"]}


def probe_demo_status() -> bool:
    """Vérifie sans exception si l'environnement de démonstration est actif."""
    try:
        r = requests.request(
            method="GET",
            url=f"{get_auth_base_url()}/auth/demo-status",
            timeout=(1.5, 2.5),
        )
        if r.status_code == 200 and isinstance(r.json(), dict):
            return bool(r.json().get("demo_mode", False))
    except Exception:
        pass
    return False


def allowed_page_keys_for_role(role: str) -> List[str]:
    """Retourne deux ensembles strictement disjoints de pages selon le rôle ('analyst' ou 'admin')."""
    if role == "admin":
        return [
            "admin_pilotage",
            "admin_etat_systeme",
            "admin_modele_derive",
            "admin_fraudes_signalees",
            "admin_toutes_alertes",
            "admin_seuils_operationnels",
            "admin_explorer_transactions",
            "admin_tendances_fraude",
            "admin_gestion_donnees",
            "admin_utilisateurs",
            "admin_demandes_inscription",
            "admin_activite_equipe",
            "admin_securite_journaux",
            "admin_catalogue_donnees",
            "admin_conformite_rgpd",
            "admin_mon_compte",
        ]
    return [
        "analyst_mes_alertes",
        "analyst_mes_signalements",
        "analyst_mon_historique",
        "analyst_explorer_transactions",
        "analyst_tendances_fraude",
        "analyst_comprendre_modele",
        "analyst_banc_dessai",
        "analyst_mon_activite",
        "analyst_mon_compte",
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
