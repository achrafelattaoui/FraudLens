"""Microservice dédié à l'authentification JWT, à l'inscription et aux comptes (`src/auth/app.py`).

Isolé du microservice métier (`src/api/app.py`) et exécuté avec le rôle PostgreSQL
à privilèges minimaux `fraudlens_auth`. Toute logique métier reste centralisée dans
`src/alerts/service.py`.
"""

from contextlib import contextmanager
from datetime import datetime, timezone
import os
from typing import Any, Callable, Dict, Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import jwt
from pydantic import BaseModel, ConfigDict, Field

from src.alerts import service
from src.api.security import (
    create_access_token,
    decode_access_token,
    get_jwt_expire_minutes,
    get_jwt_secret,
    get_reauth_ttl_minutes,
    install_security_middleware,
    is_dev_environment,
)
from src.common.db import get_connection

load_dotenv()

bearer_scheme = HTTPBearer(auto_error=False)


class LoginRequest(BaseModel):
    login: str = Field(..., min_length=1, max_length=64)
    password: str = Field(..., min_length=1, max_length=256)
    actor_type: str = Field(..., pattern="^(analyst|admin)$")


class RegisterRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    login: str = Field(..., min_length=3, max_length=32, pattern=r"^[a-zA-Z][a-zA-Z0-9._-]{2,31}$")
    display_name: str = Field(..., min_length=2, max_length=80)
    password: str = Field(..., min_length=12, max_length=128)
    registration_note: Optional[str] = Field(default=None, max_length=200)


class ReauthRequest(BaseModel):
    password: str = Field(..., min_length=1, max_length=256)


class ChangePasswordRequest(BaseModel):
    current_password: Optional[str] = Field(default=None, max_length=256)
    new_password: str = Field(..., min_length=12, max_length=128)


class CreateUserRequest(BaseModel):
    login: str = Field(..., min_length=3, max_length=32, pattern=r"^[a-zA-Z][a-zA-Z0-9._-]{2,31}$")
    display_name: Optional[str] = Field(default=None, max_length=80)
    password: str = Field(..., min_length=12, max_length=128)
    role: str = Field(default="analyst", pattern="^(analyst|admin)$")
    must_change_password: bool = True


class CreateAdminRequest(BaseModel):
    login: str = Field(..., min_length=3, max_length=32, pattern=r"^[a-zA-Z][a-zA-Z0-9._-]{2,31}$")
    display_name: Optional[str] = Field(default=None, max_length=80)


class UpdateUserRequest(BaseModel):
    active: Optional[bool] = None
    role: Optional[str] = Field(default=None, pattern="^(analyst|admin)$")
    display_name: Optional[str] = Field(default=None, max_length=120)
    reset_password: Optional[str] = Field(default=None, min_length=12, max_length=128)


class RejectRegistrationRequest(BaseModel):
    reason: str = Field(..., min_length=3, max_length=300)


def create_auth_app(
    *,
    dbname: Optional[str] = None,
    conn_factory: Optional[Callable[[], Any]] = None,
) -> FastAPI:
    """Construit le microservice FastAPI d'authentification après validation stricte de JWT_SECRET."""
    jwt_secret = get_jwt_secret()
    jwt_expire_minutes = get_jwt_expire_minutes()
    reauth_ttl_minutes = get_reauth_ttl_minutes()
    max_list_limit = max(1, int(os.getenv("API_LIST_MAX_LIMIT", "200")))

    is_dev = is_dev_environment()
    app = FastAPI(
        title="FraudLens Auth",
        version="1.1.0",
        docs_url="/docs" if is_dev else None,
        redoc_url="/redoc" if is_dev else None,
        openapi_url="/openapi.json" if is_dev else None,
    )
    install_security_middleware(app)
    ui_origin = os.getenv("FRAUDLENS_UI_ORIGIN", "http://127.0.0.1:8501").strip()
    allowed_origins = [o.strip() for o in ui_origin.split(",") if o.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=allowed_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PATCH", "DELETE"],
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
            jti = str(payload.get("jti") or "").strip()
            exp_ts = int(payload["exp"])
            if not jti:
                raise ValueError("jti manquant")
        except (jwt.PyJWTError, KeyError, ValueError):
            _safe_log(conn, analyst_id=None, action="auth_token", resource="auth", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Jeton invalide ou expiré.")

        if service.is_token_revoked(conn, jti):
            _safe_log(conn, analyst_id=analyst_id, action="auth_revoked_token", resource="auth", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Jeton révoqué (session déconnectée).")

        user = service.get_user_by_id(conn, analyst_id)
        if user is None or not user["active"] or user.get("status") != "active":
            _safe_log(
                conn,
                analyst_id=user["analyst_id"] if user else None,
                action="auth_user",
                resource="auth",
                result="refusé",
            )
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Compte introuvable ou désactivé.")
        user["token_jti"] = jti
        user["token_exp"] = exp_ts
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

    def require_reauth(
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ) -> Dict[str, Any]:
        try:
            service.assert_recent_reauth(admin, ttl_minutes=reauth_ttl_minutes)
        except service.ReauthRequiredError as exc:
            _safe_log(
                conn,
                analyst_id=admin["analyst_id"],
                action="reauth_required",
                resource="auth:reauth",
                result="refusé",
            )
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))
        return admin

    @app.get("/health")
    def healthcheck_route(conn=Depends(get_db)):
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS ok;")
            ok = cur.fetchone() is not None
        return {"status": "ok", "postgres": ok, "auth": "ok"}

    @app.get("/health/ready")
    def readiness_route():
        pg_ok = False
        try:
            with _open_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1 AS ok;")
                    pg_ok = cur.fetchone() is not None
        except Exception:
            pg_ok = False
        if not pg_ok:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Base de données indisponible.",
            )
        return {"status": "ready", "postgres": True, "auth": "ok"}

    @app.get("/auth/demo-status")
    def demo_status_route():
        if not is_dev_environment():
            return {"demo_mode": False, "demo_accounts_count": 0}
        demo_logins = (
            "hamza.elouazzani",
            "nadia.elidrissi",
            "youssef.elamrani",
            "salma.benjelloun",
            "karim.bennani",
            "imane.tazi",
            "omar.chraibi",
            "hajar.alaoui",
        )
        cnt = 0
        try:
            with _open_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*)::int AS cnt FROM analysts WHERE login = ANY(%s) AND active = TRUE;",
                        (list(demo_logins),),
                    )
                    row = cur.fetchone()
                    if isinstance(row, dict):
                        cnt = int(row.get("cnt", 0) or 0)
                    elif row:
                        cnt = int(row[0] or 0)
        except Exception:
            cnt = 0
        return {"demo_mode": cnt > 0, "demo_accounts_count": cnt}

    @app.post("/auth/login")
    def login(body: LoginRequest, conn=Depends(get_db)):
        try:
            user = service.authenticate_user(
                conn,
                login=body.login,
                password=body.password,
                actor_type=body.actor_type,
            )
        except service.RateLimitExceededError as exc:
            _safe_log(conn, analyst_id=None, action="login_rate_limit", resource="auth:login", result="refusé")
            raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=str(exc))
        except service.AccountLockedError as exc:
            _safe_log(conn, analyst_id=None, action="login", resource=f"user:{body.login}", result="refusé")
            raise HTTPException(status_code=status.HTTP_423_LOCKED, detail=str(exc))
        except (service.AccountPendingError, service.AccountRejectedError, service.AccountDisabledError) as exc:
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

    @app.post("/auth/register", status_code=status.HTTP_202_ACCEPTED)
    def register(body: RegisterRequest, conn=Depends(get_db)):
        try:
            res = service.register_analyst_request(
                conn,
                login=body.login,
                display_name=body.display_name,
                password=body.password,
                registration_note=body.registration_note,
            )
        except service.RateLimitExceededError as exc:
            _safe_log(conn, analyst_id=None, action="register_rate_limit", resource="auth:register", result="refusé")
            raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail=str(exc))
        except ValueError as exc:
            _safe_log(conn, analyst_id=None, action="register_invalid", resource="auth:register", result="refusé")
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        return {"message": res["message"]}

    @app.post("/auth/reauth")
    def reauth(
        body: ReauthRequest,
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            res = service.reauthenticate_user(conn, analyst_id=user["analyst_id"], password=body.password)
        except service.AuthenticationError as exc:
            _safe_log(conn, analyst_id=user["analyst_id"], action="reauth", resource="auth:reauth", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=str(exc))
        _safe_log(conn, analyst_id=user["analyst_id"], action="reauth", resource="auth:reauth", result="autorisé")
        return {"reauthenticated": True, "ttl_minutes": reauth_ttl_minutes, "reauth_at": res["reauth_at"]}

    @app.post("/auth/logout")
    def logout(user: Dict[str, Any] = Depends(get_current_user), conn=Depends(get_db)):
        exp_dt = datetime.fromtimestamp(int(user["token_exp"]), tz=timezone.utc)
        service.revoke_token(
            conn,
            jti=user["token_jti"],
            analyst_id=user["analyst_id"],
            expires_at=exp_dt,
            reason="logout",
        )
        _safe_log(conn, analyst_id=user["analyst_id"], action="logout", resource=f"user:{user['analyst_id']}", result="autorisé")
        return {"status": "logged_out"}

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
            "display_name": user.get("display_name"),
            "role": user["role"],
            "active": user["active"],
            "status": user.get("status"),
            "must_change_password": user["must_change_password"],
            "last_login_at": user.get("last_login_at"),
            "password_changed_at": user.get("password_changed_at"),
            "reauthenticated": service.is_recent_reauth(user, ttl_minutes=reauth_ttl_minutes),
        }

    @app.get("/admin/users")
    def admin_list_users_route(
        limit: int = Query(default=100, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        users = service.list_users(conn, limit=limit, offset=offset)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="list_users", resource="admin:users", result="autorisé")
        return {"users": users, "count": len(users), "limit": limit, "offset": offset}

    @app.post("/admin/users", status_code=status.HTTP_201_CREATED)
    def admin_create_user_route(
        body: CreateUserRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        if body.role == "admin":
            try:
                service.assert_recent_reauth(admin, ttl_minutes=reauth_ttl_minutes)
            except service.ReauthRequiredError as exc:
                _safe_log(conn, analyst_id=admin["analyst_id"], action="create_admin_reauth", resource="admin:users", result="refusé")
                raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))
        try:
            created = service.create_user(
                conn,
                login=body.login,
                display_name=body.display_name,
                password=body.password,
                role=body.role,
                must_change_password=body.must_change_password,
                approved_by=admin["analyst_id"],
            )
        except service.AdminProtectionError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        except Exception:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Impossible de créer ce compte.")
        _safe_log(
            conn,
            analyst_id=admin["analyst_id"],
            action="create_user",
            resource=f"user:{created['analyst_id']}",
            result="autorisé",
        )
        return created

    @app.post("/admin/users/admins", status_code=status.HTTP_201_CREATED)
    def admin_create_admin_route(
        body: CreateAdminRequest,
        admin: Dict[str, Any] = Depends(require_reauth),
        conn=Depends(get_db),
    ):
        try:
            res = service.create_admin_by_admin(
                conn,
                login=body.login,
                display_name=body.display_name,
                actor_admin_id=admin["analyst_id"],
                actor_admin_login=admin["login"],
            )
        except service.AdminProtectionError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        except Exception:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Impossible de créer l'administrateur.")
        _safe_log(
            conn,
            analyst_id=admin["analyst_id"],
            action="create_admin",
            resource=f"user:{res['user']['analyst_id']}",
            result="autorisé",
        )
        return res

    @app.patch("/admin/users/{target_id}")
    def admin_update_user_route(
        target_id: int,
        body: UpdateUserRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        if body.role is not None:
            try:
                service.assert_recent_reauth(admin, ttl_minutes=reauth_ttl_minutes)
            except service.ReauthRequiredError as exc:
                _safe_log(conn, analyst_id=admin["analyst_id"], action="update_role_reauth", resource=f"user:{target_id}", result="refusé")
                raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))
        try:
            updated = service.update_user_admin(
                conn,
                target_analyst_id=target_id,
                actor_admin_id=admin["analyst_id"],
                actor_admin_login=admin["login"],
                active=body.active,
                role=body.role,
                display_name=body.display_name,
                reset_password=body.reset_password,
            )
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except service.AdminProtectionError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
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

    @app.delete("/admin/users/{target_id}")
    def admin_delete_user_route(
        target_id: int,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            res = service.delete_user_admin(
                conn,
                target_analyst_id=target_id,
                actor_admin_id=admin["analyst_id"],
                actor_admin_login=admin["login"],
            )
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except service.AdminProtectionError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        except Exception:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Compte référencé par des traces d'audit : désactivation requise à la place de la suppression.",
            )
        _safe_log(
            conn,
            analyst_id=admin["analyst_id"],
            action="delete_user",
            resource=f"user:{target_id}",
            result="autorisé",
        )
        return res

    @app.get("/admin/registrations")
    def admin_list_registrations_route(
        status_filter: str = Query(default="pending", alias="status"),
        limit: int = Query(default=100, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            rows = service.list_registrations(conn, status_filter=status_filter, limit=limit, offset=offset)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="list_registrations", resource="admin:registrations", result="autorisé")
        return {"registrations": rows, "count": len(rows), "limit": limit, "offset": offset}

    @app.post("/admin/registrations/{target_id}/approve")
    def admin_approve_registration_route(
        target_id: int,
        admin: Dict[str, Any] = Depends(require_reauth),
        conn=Depends(get_db),
    ):
        try:
            res = service.approve_registration(
                conn,
                target_analyst_id=target_id,
                admin_id=admin["analyst_id"],
                admin_login=admin["login"],
            )
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except service.InvalidTransitionError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="approve_registration", resource=f"registration:{target_id}", result="autorisé")
        return res

    @app.post("/admin/registrations/{target_id}/reject")
    def admin_reject_registration_route(
        target_id: int,
        body: RejectRegistrationRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            res = service.reject_registration(
                conn,
                target_analyst_id=target_id,
                admin_id=admin["analyst_id"],
                admin_login=admin["login"],
                reason=body.reason,
            )
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except service.InvalidTransitionError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="reject_registration", resource=f"registration:{target_id}", result="autorisé")
        return res

    @app.get("/admin/security/users")
    def admin_security_users_route(admin: Dict[str, Any] = Depends(require_admin), conn=Depends(get_db)):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT analyst_id, login, display_name, role, status, active,
                       failed_attempts, locked_until, last_login_at, must_change_password
                FROM analysts
                ORDER BY analyst_id ASC
                """
            )
            cols = [d.name for d in cur.description]
            raw_rows = cur.fetchall()
            users_sec = [
                dict(r) if isinstance(r, dict) else dict(zip(cols, r))
                for r in raw_rows
            ]
            for row in users_sec:
                for dt_col in ("locked_until", "last_login_at"):
                    if hasattr(row.get(dt_col), "isoformat"):
                        row[dt_col] = row[dt_col].isoformat()
            cur.execute("SELECT COUNT(*)::int AS active_revocations FROM revoked_tokens WHERE expires_at > NOW()")
            rev_row = cur.fetchone()
            if rev_row is None:
                active_revocations = 0
            elif isinstance(rev_row, dict):
                active_revocations = int(rev_row.get("active_revocations", 0) or 0)
            else:
                active_revocations = int(rev_row[0] or 0)
        locked_accounts = [u for u in users_sec if u.get("locked_until")]
        failed_accounts = [u for u in users_sec if int(u.get("failed_attempts") or 0) > 0]
        return {
            "accounts": users_sec,
            "locked_accounts": locked_accounts,
            "failed_attempts_accounts": failed_accounts,
            "active_revocations": active_revocations,
        }

    return app


def get_auth_app() -> FastAPI:
    return create_auth_app()
