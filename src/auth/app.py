"""Microservice dédié à l'authentification JWT et à l'administration des comptes (`src/auth/app.py`).

Isolé du microservice métier (`src/api/app.py`) et exécuté avec le rôle PostgreSQL
à privilèges minimaux `fraudlens_auth` (seul rôle autorisé à lire `password_hash`,
`failed_attempts`, `locked_until` et à modifier `analysts`).
Toute logique métier reste centralisée dans `src/alerts/service.py`.
"""

from contextlib import contextmanager
import os
from typing import Any, Callable, Dict, Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import jwt
from pydantic import BaseModel, Field

from src.alerts import service
from src.api.security import (
    create_access_token,
    decode_access_token,
    get_jwt_expire_minutes,
    get_jwt_secret,
)
from src.common.db import get_connection

load_dotenv()

bearer_scheme = HTTPBearer(auto_error=False)


class LoginRequest(BaseModel):
    login: str
    password: str


class ChangePasswordRequest(BaseModel):
    current_password: Optional[str] = None
    new_password: str = Field(..., min_length=12)


class CreateUserRequest(BaseModel):
    login: str = Field(..., min_length=1)
    password: str = Field(..., min_length=12)
    role: str = Field(..., pattern="^(analyst|admin)$")
    must_change_password: bool = True


class UpdateUserRequest(BaseModel):
    active: Optional[bool] = None
    role: Optional[str] = Field(default=None, pattern="^(analyst|admin)$")
    reset_password: Optional[str] = Field(default=None, min_length=12)


def create_auth_app(
    *,
    dbname: Optional[str] = None,
    conn_factory: Optional[Callable[[], Any]] = None,
) -> FastAPI:
    """Construit le microservice FastAPI d'authentification après validation stricte de JWT_SECRET."""
    jwt_secret = get_jwt_secret()
    jwt_expire_minutes = get_jwt_expire_minutes()

    app = FastAPI(title="FraudLens Auth", version="1.0.0")
    ui_origin = os.getenv("FRAUDLENS_UI_ORIGIN", "http://127.0.0.1:8501").strip()
    allowed_origins = [o.strip() for o in ui_origin.split(",") if o.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=allowed_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PATCH"],
        allow_headers=["Authorization", "Content-Type"],
    )

    @contextmanager
    def _open_conn():
        if conn_factory is not None:
            yield conn_factory()
        else:
            with get_connection(dbname=dbname, role="auth") as conn:
                yield conn

    def get_db():
        with _open_conn() as conn:
            yield conn

    def _safe_log(conn, *, analyst_id: Optional[int], action: str, resource: str, result: str) -> None:
        try:
            service.log_access(conn, analyst_id=analyst_id, action=action, resource=resource, result=result)
        except Exception:
            pass

    def get_current_user(
        credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
        conn=Depends(get_db),
    ) -> Dict[str, Any]:
        if credentials is None or not credentials.credentials:
            _safe_log(conn, analyst_id=None, action="auth", resource="auth", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Authentification requise.")
        try:
            payload = decode_access_token(credentials.credentials, secret=jwt_secret)
            analyst_id = int(payload["sub"])
        except (jwt.PyJWTError, KeyError, ValueError):
            _safe_log(conn, analyst_id=None, action="auth_token", resource="auth", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Jeton invalide ou expiré.")

        user = service.get_user_by_id(conn, analyst_id)
        if user is None or not user["active"]:
            _safe_log(
                conn,
                analyst_id=user["analyst_id"] if user else None,
                action="auth_user",
                resource="auth",
                result="refusé",
            )
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Compte introuvable ou désactivé.")
        return user

    def require_ready_user(
        user: Dict[str, Any] = Depends(get_current_user),
        conn=Depends(get_db),
    ) -> Dict[str, Any]:
        if user.get("must_change_password"):
            _safe_log(
                conn,
                analyst_id=user["analyst_id"],
                action="password_change_required",
                resource="auth",
                result="refusé",
            )
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Changement de mot de passe obligatoire avant toute action.",
            )
        return user

    def require_admin(
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ) -> Dict[str, Any]:
        if user["role"] != "admin":
            _safe_log(
                conn,
                analyst_id=user["analyst_id"],
                action="admin_access",
                resource="admin:users",
                result="refusé",
            )
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Accès réservé à l'administrateur.")
        return user

    @app.get("/health")
    def healthcheck_route(conn=Depends(get_db)):
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS ok;")
            ok = cur.fetchone() is not None
        return {"status": "ok", "postgres": ok, "auth": "ok"}

    @app.post("/auth/login")
    def login(body: LoginRequest, conn=Depends(get_db)):
        try:
            user = service.authenticate_user(conn, login=body.login, password=body.password)
        except service.AccountLockedError as exc:
            _safe_log(conn, analyst_id=None, action="login", resource=f"user:{body.login}", result="refusé")
            raise HTTPException(status_code=status.HTTP_423_LOCKED, detail=str(exc))
        except service.AccountDisabledError as exc:
            _safe_log(conn, analyst_id=None, action="login", resource=f"user:{body.login}", result="refusé")
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))
        except service.AuthenticationError as exc:
            _safe_log(conn, analyst_id=None, action="login", resource=f"user:{body.login}", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=str(exc))

        token = create_access_token(user, secret=jwt_secret, expire_minutes=jwt_expire_minutes)
        _safe_log(
            conn,
            analyst_id=user["analyst_id"],
            action="login",
            resource=f"user:{user['analyst_id']}",
            result="autorisé",
        )
        return {"access_token": token, "token_type": "bearer", "user": user}

    @app.post("/auth/change-password")
    def change_password(
        body: ChangePasswordRequest,
        user: Dict[str, Any] = Depends(get_current_user),
        conn=Depends(get_db),
    ):
        try:
            updated = service.change_user_password(
                conn,
                analyst_id=user["analyst_id"],
                current_password=body.current_password,
                new_password=body.new_password,
                require_current=not bool(user["must_change_password"]),
            )
        except (service.AuthenticationError, ValueError) as exc:
            _safe_log(conn, analyst_id=user["analyst_id"], action="change_password", resource="auth", result="refusé")
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(conn, analyst_id=user["analyst_id"], action="change_password", resource="auth", result="autorisé")
        return {"user": updated}

    @app.get("/auth/me")
    def me(user: Dict[str, Any] = Depends(get_current_user)):
        return {
            "analyst_id": user["analyst_id"],
            "login": user["login"],
            "role": user["role"],
            "active": user["active"],
            "must_change_password": user["must_change_password"],
        }

    @app.get("/admin/users")
    def admin_list_users_route(admin: Dict[str, Any] = Depends(require_admin), conn=Depends(get_db)):
        users = service.list_users(conn)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="list_users", resource="admin:users", result="autorisé")
        return {"users": users}

    @app.post("/admin/users", status_code=status.HTTP_201_CREATED)
    def admin_create_user_route(
        body: CreateUserRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            created = service.create_user(
                conn,
                login=body.login,
                password=body.password,
                role=body.role,
                must_change_password=body.must_change_password,
            )
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(
            conn,
            analyst_id=admin["analyst_id"],
            action="create_user",
            resource=f"user:{created['analyst_id']}",
            result="autorisé",
        )
        return created

    @app.patch("/admin/users/{target_id}")
    def admin_update_user_route(
        target_id: int,
        body: UpdateUserRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            updated = service.update_user_admin(
                conn,
                target_analyst_id=target_id,
                active=body.active,
                role=body.role,
                reset_password=body.reset_password,
            )
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(
            conn,
            analyst_id=admin["analyst_id"],
            action="update_user",
            resource=f"user:{target_id}",
            result="autorisé",
        )
        return updated

    return app


def get_auth_app() -> FastAPI:
    return create_auth_app()
