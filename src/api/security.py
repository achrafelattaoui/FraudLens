"""Utilitaires JWT et validation stricte de la configuration de sécurité API."""

from datetime import datetime, timedelta, timezone
import os
import secrets
from typing import Any, Dict

from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import jwt

load_dotenv()

EXAMPLE_JWT_SECRET = "CHANGE_ME_JWT_SECRET_HEX_32_BYTES_EXAMPLE"
JWT_ALGORITHM = "HS256"


def is_dev_environment() -> bool:
    """Indique si ENVIRONMENT=dev (autorise /docs, /openapi.json et la console dev)."""
    return os.getenv("ENVIRONMENT", "").strip().lower() == "dev"


def get_login_rate_limit_per_minute() -> int:
    """Retourne la limite de tentatives de connexion par minute (LOGIN_RATE_LIMIT_PER_MINUTE)."""
    raw = os.getenv("LOGIN_RATE_LIMIT_PER_MINUTE", "30").strip()
    val = int(raw)
    if val <= 0:
        raise RuntimeError("LOGIN_RATE_LIMIT_PER_MINUTE doit être strictement positif.")
    return val


def install_security_middleware(app: FastAPI) -> None:
    """Ajoute les en-têtes HTTP de sécurité et masque toute exception non gérée (sans fuite de détail)."""

    @app.middleware("http")
    async def _security_headers_middleware(request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault("X-Frame-Options", "DENY")
        path = request.url.path
        if not path.startswith(("/docs", "/redoc", "/openapi.json", "/health")):
            response.headers["Cache-Control"] = "no-store"
            response.headers["Pragma"] = "no-cache"
        return response

    @app.exception_handler(Exception)
    async def _generic_server_error_handler(request: Request, exc: Exception):
        return JSONResponse(
            status_code=500,
            content={"detail": "Erreur interne du serveur."},
        )


def get_jwt_secret() -> str:
    """Retourne JWT_SECRET ; refuse de démarrer s'il est absent ou égal à la valeur d'exemple."""
    secret = os.getenv("JWT_SECRET", "").strip()
    if not secret:
        raise RuntimeError("JWT_SECRET manquant : l'API refuse de démarrer.")
    if secret == EXAMPLE_JWT_SECRET:
        raise RuntimeError(
            "JWT_SECRET égal à la valeur d'exemple de .env.example : l'API refuse de démarrer."
        )
    return secret


def get_jwt_expire_minutes() -> int:
    """Retourne la durée de validité des jetons JWT en minutes (JWT_EXPIRE_MINUTES)."""
    raw = os.getenv("JWT_EXPIRE_MINUTES", "30").strip()
    val = int(raw)
    if val <= 0:
        raise RuntimeError("JWT_EXPIRE_MINUTES doit être strictement positif.")
    return val


def get_reauth_ttl_minutes() -> int:
    """Retourne la fenêtre de réauthentification récente en minutes (REAUTH_TTL_MINUTES)."""
    raw = os.getenv("REAUTH_TTL_MINUTES", "5").strip()
    val = int(raw)
    if val <= 0:
        raise RuntimeError("REAUTH_TTL_MINUTES doit être strictement positif.")
    return val


def get_max_active_admins() -> int:
    """Retourne le plafond d'administrateurs actifs (MAX_ACTIVE_ADMINS)."""
    raw = os.getenv("MAX_ACTIVE_ADMINS", "3").strip()
    val = int(raw)
    if val <= 0:
        raise RuntimeError("MAX_ACTIVE_ADMINS doit être strictement positif.")
    return val


def get_register_rate_limit_per_hour() -> int:
    """Retourne la limite globale d'inscriptions par heure (REGISTER_RATE_LIMIT_PER_HOUR)."""
    raw = os.getenv("REGISTER_RATE_LIMIT_PER_HOUR", "5").strip()
    val = int(raw)
    if val <= 0:
        raise RuntimeError("REGISTER_RATE_LIMIT_PER_HOUR doit être strictement positif.")
    return val


def create_access_token(
    user: Dict[str, Any],
    *,
    secret: str,
    expire_minutes: int,
) -> str:
    """Signe un jeton JWT HS256 contenant jti unique, sub (analyst_id), login et role."""
    now = datetime.now(timezone.utc)
    payload = {
        "jti": secrets.token_hex(16),
        "sub": str(user["analyst_id"]),
        "login": user["login"],
        "role": user["role"],
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=expire_minutes)).timestamp()),
    }
    return jwt.encode(payload, secret, algorithm=JWT_ALGORITHM)


def decode_access_token(token: str, *, secret: str) -> Dict[str, Any]:
    """Décode et vérifie un jeton JWT HS256 (signature et expiration)."""
    return jwt.decode(token, secret, algorithms=[JWT_ALGORITHM])
