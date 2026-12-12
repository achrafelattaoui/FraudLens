"""Utilitaires JWT et validation stricte de la configuration de sécurité API."""

from datetime import datetime, timedelta, timezone
import os
from typing import Any, Dict

from dotenv import load_dotenv
import jwt

load_dotenv()

EXAMPLE_JWT_SECRET = "CHANGE_ME_JWT_SECRET_HEX_32_BYTES_EXAMPLE"
JWT_ALGORITHM = "HS256"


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


def create_access_token(
    user: Dict[str, Any],
    *,
    secret: str,
    expire_minutes: int,
) -> str:
    """Signe un jeton JWT HS256 contenant sub (analyst_id), login et role."""
    now = datetime.now(timezone.utc)
    payload = {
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
