"""API REST FastAPI de FraudLens (`src/api/app.py`).

Aucune logique métier n'est implémentée ici : toutes les règles métier sont
déléguées à `src/alerts/service.py`.

Choix de sécurité documenté :
- Lorsqu'un analyste tente d'accéder à l'alerte d'un autre analyste (`GET /alerts/{id}`,
  `GET /alerts/{id}/history`, `POST /alerts/{id}/take|confirm|reject|escalate`),
  l'API retourne `404 Not Found` (et journalise `refusé` dans `access_log`) afin
  de ne pas révéler l'existence d'alertes attribuées à d'autres analystes.
"""

from contextlib import contextmanager
import logging
import os
import shutil
from typing import Any, Callable, Dict, List, Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import jwt
import numpy as np
import pandas as pd
from pydantic import BaseModel, Field

from src.alerts import service
from src.alerts.explain import compute_xgboost_explanations
from src.api.security import (
    decode_access_token,
    get_jwt_secret,
    get_reauth_ttl_minutes,
    install_security_middleware,
    is_dev_environment,
)
from src.common.db import get_connection
from src.features.transaction_features import compute_transaction_features
from src.streaming.scoring_job import (
    classify_decision,
    load_registered_model_bundle,
    resolve_active_thresholds,
    score_features_matrix,
)

load_dotenv()

bearer_scheme = HTTPBearer(auto_error=False)


# --- Schémas Pydantic --------------------------------------------------------
class CommentRequest(BaseModel):
    comment: Optional[str] = Field(default=None, max_length=500)


class RejectRequest(BaseModel):
    comment: str = Field(..., min_length=1, max_length=500)


class EscalateRequest(BaseModel):
    comment: str = Field(..., min_length=1, max_length=500)


class ReassignRequest(BaseModel):
    analyst: str = Field(..., min_length=1, max_length=32)
    comment: Optional[str] = Field(default=None, max_length=500)


class HandleEscalationRequest(BaseModel):
    admin_decision: str = Field(..., pattern="^(blocage_confirmé|classée_sans_suite|à_investiguer)$")
    admin_comment: str = Field(..., min_length=1, max_length=500)


class SimulateThresholdsRequest(BaseModel):
    low_threshold: float = Field(..., gt=0.0, lt=1.0)
    high_threshold: float = Field(..., gt=0.0, lt=1.0)
    analyst_count: int = Field(default=2, ge=1)
    alerts_per_analyst_day: int = Field(default=30, ge=1)


class ApplyThresholdsRequest(BaseModel):
    low_threshold: float = Field(..., gt=0.0, lt=1.0)
    high_threshold: float = Field(..., gt=0.0, lt=1.0)
    reason: str = Field(..., min_length=1, max_length=300)


class ModelTryRequest(BaseModel):
    step: int = Field(..., ge=0)
    type: str = Field(..., pattern="^(CASH_IN|CASH_OUT|DEBIT|PAYMENT|TRANSFER)$")
    amount: float = Field(..., ge=0.0)
    oldbalanceOrg: float = Field(..., ge=0.0)
    newbalanceOrig: float = Field(..., ge=0.0)
    oldbalanceDest: float = Field(..., ge=0.0)
    newbalanceDest: float = Field(..., ge=0.0)


class RetentionRunRequest(BaseModel):
    apply: bool = False


class ErasureRequest(BaseModel):
    customer_id: str = Field(..., min_length=1, max_length=64)


def _default_model_info(conn) -> Dict[str, Any]:
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
    model_name = os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector")
    bundle = load_registered_model_bundle(tracking_uri, model_name, "production")
    low, high, sv, src = resolve_active_thresholds(
        bundle, settings_loader=lambda: service.get_active_settings(conn)
    )
    latest_dec = service.get_latest_model_decision(conn)
    if latest_dec and latest_dec.get("decided_at") is not None and hasattr(latest_dec["decided_at"], "isoformat"):
        latest_dec["decided_at"] = latest_dec["decided_at"].isoformat()
    metrics = bundle.get("metrics") or {}
    return {
        "model_name": model_name,
        "model_alias": "production",
        "model_version": bundle["version"],
        "algo": bundle["algo"],
        "feature_config": bundle.get("feature_config"),
        "features_count": len(bundle["active_features"]),
        "active_features": bundle["active_features"],
        "run_id": bundle.get("run_id"),
        "low_threshold": low,
        "high_threshold": high,
        "settings_version": sv,
        "thresholds_source": src,
        "selection_mode": "automatique — alias unique 'production' sélectionné par PR-AUC validation (aucun choix manuel)",
        "latest_decision": latest_dec,
        "metrics": {
            "val_pr_auc": metrics.get("val_pr_auc"),
            "val_recall": metrics.get("val_recall"),
            "val_precision": metrics.get("val_precision"),
            "test_pr_auc": metrics.get("test_pr_auc"),
            "test_pr_auc_ci_low": metrics.get("test_pr_auc_ci_low"),
            "test_pr_auc_ci_high": metrics.get("test_pr_auc_ci_high"),
            "test_recall": metrics.get("test_recall"),
            "test_recall_ci_low": metrics.get("test_recall_ci_low"),
            "test_recall_ci_high": metrics.get("test_recall_ci_high"),
            "test_precision": metrics.get("test_precision"),
            "test_business_cost": metrics.get("test_business_cost"),
        },
    }


def _default_model_try(conn, payload: ModelTryRequest) -> Dict[str, Any]:
    """Score, décide et explique une transaction saisie sans écrire dans alerts ni gold/scores."""
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
    model_name = os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector")
    bundle = load_registered_model_bundle(tracking_uri, model_name, "production")
    low, high, sv, src = resolve_active_thresholds(
        bundle, settings_loader=lambda: service.get_active_settings(conn)
    )
    raw_df = pd.DataFrame([{
        "transaction_id": 0,
        "step": payload.step,
        "type": payload.type,
        "amount": payload.amount,
        "oldbalanceOrg": payload.oldbalanceOrg,
        "newbalanceOrig": payload.newbalanceOrig,
        "oldbalanceDest": payload.oldbalanceDest,
        "newbalanceDest": payload.newbalanceDest,
        "isFraud": 0,
    }])
    feat_df = compute_transaction_features(raw_df)
    active_features = list(bundle["active_features"])
    X = feat_df[active_features].astype(float).to_numpy()
    score = float(score_features_matrix(bundle["model"], bundle["algo"], X)[0])
    decision = classify_decision(score, low, high)

    expl_list, _ = compute_xgboost_explanations(
        model=bundle["model"],
        X=X,
        active_features=active_features,
        scores=np.array([score]),
        row_contexts=[{"type": payload.type, "amount": payload.amount, "step": payload.step}],
    )
    return {
        "score": score,
        "decision": decision,
        "model_version": bundle["version"],
        "model_alias": bundle["alias"],
        "settings_version": sv,
        "thresholds_source": src,
        "low_threshold": low,
        "high_threshold": high,
        "explanation": expl_list[0]["explanation"],
        "explanation_text": expl_list[0]["explanation_text"],
    }


def create_app(
    *,
    dbname: Optional[str] = None,
    conn_factory: Optional[Callable[[], Any]] = None,
    model_info_fn: Optional[Callable[[Any], Dict[str, Any]]] = None,
    model_try_fn: Optional[Callable[[Any, ModelTryRequest], Dict[str, Any]]] = None,
    catalog_refresh_fn: Optional[Callable[[str], Dict[str, Any]]] = None,
    retention_fn: Optional[Callable[[bool, str], Dict[str, Any]]] = None,
    erase_fn: Optional[Callable[[str, str], Dict[str, Any]]] = None,
    system_probe_fn: Optional[Callable[[], List[Dict[str, Any]]]] = None,
) -> FastAPI:
    """Construit l'application FastAPI métier FraudLens après validation stricte de JWT_SECRET."""
    jwt_secret = get_jwt_secret()
    reauth_ttl_minutes = get_reauth_ttl_minutes()
    max_list_limit = max(1, int(os.getenv("API_LIST_MAX_LIMIT", "200")))

    if model_info_fn is None and model_try_fn is None:
        load_registered_model_bundle(
            os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
            os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
            "production",
        )

    is_dev = is_dev_environment()
    app = FastAPI(
        title="FraudLens API",
        version="1.0.0",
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
        allow_credentials=False,
        allow_methods=["GET", "POST", "PATCH"],
        allow_headers=["Authorization", "Content-Type"],
    )

    @contextmanager
    def _open_conn():
        if conn_factory is not None:
            yield conn_factory()
        else:
            with get_connection(dbname=dbname, autocommit=True, role="api") as c:
                yield c

    def get_db():
        with _open_conn() as c:
            yield c

    def _safe_log(conn, *, analyst_id: Optional[int], action: str, resource: str, result: str) -> None:
        try:
            service.log_access(conn, analyst_id=analyst_id, action=action, resource=resource, result=result)
        except Exception as exc:
            logging.getLogger(__name__).warning("Readiness check failed: %s", exc)

    def get_current_user(
        credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
        conn=Depends(get_db),
    ) -> Dict[str, Any]:
        if credentials is None or not credentials.credentials:
            _safe_log(conn, analyst_id=None, action="auth", resource="api", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Authentification requise.")
        try:
            payload = decode_access_token(credentials.credentials, secret=jwt_secret)
            analyst_id = int(payload["sub"])
            jti = str(payload.get("jti") or "").strip()
            if not jti:
                raise ValueError("jti manquant")
        except (jwt.PyJWTError, KeyError, ValueError):
            _safe_log(conn, analyst_id=None, action="auth_token", resource="api", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Jeton invalide ou expiré.")

        if service.is_token_revoked(conn, jti):
            _safe_log(conn, analyst_id=analyst_id, action="auth_revoked_token", resource="api", result="refusé")
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Jeton révoqué (session déconnectée).")

        user = service.get_user_by_id(conn, analyst_id)
        if user is None or not user["active"] or user.get("status") != "active":
            _safe_log(
                conn,
                analyst_id=user["analyst_id"] if user else None,
                action="auth_user",
                resource="api",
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
                resource="admin",
                result="refusé",
            )
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Accès réservé à l'administrateur.")
        return user

    def require_analyst(
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ) -> Dict[str, Any]:
        if user["role"] != "analyst":
            _safe_log(
                conn,
                analyst_id=user["analyst_id"],
                action="analyst_access",
                resource="analyst",
                result="refusé",
            )
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Accès réservé à l'analyste.")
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

    # --- Routes Analyste & Partagées ----------------------------------------
    @app.get("/alerts")
    def list_alerts_route(
        status_filter: Optional[str] = Query(default=None, alias="status"),
        decision: Optional[str] = Query(default=None),
        limit: int = Query(default=50, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            rows = service.list_alerts_for_actor(
                conn,
                actor_login=user["login"],
                actor_role=user["role"],
                status=status_filter,
                decision=decision,
                limit=limit,
                offset=offset,
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(conn, analyst_id=user["analyst_id"], action="list_alerts", resource="alerts", result="autorisé")
        return {"alerts": rows, "count": len(rows), "limit": limit, "offset": offset}

    @app.get("/alerts/{alert_id}")
    def get_alert_route(
        alert_id: int,
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            alert = service.get_alert_for_actor(
                conn, alert_id, actor_login=user["login"], actor_role=user["role"]
            )
        except service.AlertNotFoundError:
            _safe_log(conn, analyst_id=user["analyst_id"], action="read_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alerte introuvable.")
        _safe_log(conn, analyst_id=user["analyst_id"], action="read_alert", resource=f"alert:{alert_id}", result="autorisé")
        return alert

    @app.get("/alerts/{alert_id}/history")
    def get_alert_history_route(
        alert_id: int,
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            events = service.get_history_for_actor(
                conn, alert_id, actor_login=user["login"], actor_role=user["role"]
            )
        except service.AlertNotFoundError:
            _safe_log(conn, analyst_id=user["analyst_id"], action="read_alert_history", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alerte introuvable.")
        _safe_log(conn, analyst_id=user["analyst_id"], action="read_alert_history", resource=f"alert:{alert_id}", result="autorisé")
        return {"events": events}

    @app.post("/alerts/{alert_id}/take")
    def take_alert_route(
        alert_id: int,
        body: Optional[CommentRequest] = None,
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            alert = service.take_alert_for_analyst(
                conn,
                alert_id,
                actor_login=user["login"],
                source="api",
                comment=body.comment if body else None,
            )
        except service.AlertNotFoundError:
            _safe_log(conn, analyst_id=user["analyst_id"], action="take_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alerte introuvable.")
        except service.AlertError as exc:
            _safe_log(conn, analyst_id=user["analyst_id"], action="take_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        _safe_log(conn, analyst_id=user["analyst_id"], action="take_alert", resource=f"alert:{alert_id}", result="autorisé")
        return alert

    @app.post("/alerts/{alert_id}/confirm")
    def confirm_alert_route(
        alert_id: int,
        body: Optional[CommentRequest] = None,
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            alert = service.confirm_alert_with_escalation(
                conn,
                alert_id,
                analyst_id=user["analyst_id"],
                analyst_login=user["login"],
                source="api",
                comment=body.comment if body else None,
            )
        except service.AlertNotFoundError:
            _safe_log(conn, analyst_id=user["analyst_id"], action="confirm_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alerte introuvable.")
        except service.AlertError as exc:
            _safe_log(conn, analyst_id=user["analyst_id"], action="confirm_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        _safe_log(conn, analyst_id=user["analyst_id"], action="confirm_alert", resource=f"alert:{alert_id}", result="autorisé")
        return alert

    @app.post("/alerts/{alert_id}/reject")
    def reject_alert_route(
        alert_id: int,
        body: RejectRequest,
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            alert = service.reject_alert_for_analyst(
                conn,
                alert_id,
                analyst_login=user["login"],
                comment=body.comment,
                source="api",
            )
        except service.AlertNotFoundError:
            _safe_log(conn, analyst_id=user["analyst_id"], action="reject_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alerte introuvable.")
        except service.AlertError as exc:
            _safe_log(conn, analyst_id=user["analyst_id"], action="reject_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        _safe_log(conn, analyst_id=user["analyst_id"], action="reject_alert", resource=f"alert:{alert_id}", result="autorisé")
        return alert

    @app.post("/alerts/{alert_id}/escalate")
    def escalate_alert_route(
        alert_id: int,
        body: EscalateRequest,
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        try:
            esc = service.escalate_alert_manual(
                conn,
                alert_id,
                analyst_id=user["analyst_id"],
                analyst_login=user["login"],
                comment=body.comment,
            )
        except service.AlertNotFoundError:
            _safe_log(conn, analyst_id=user["analyst_id"], action="escalate_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Alerte introuvable.")
        except service.AlertError as exc:
            _safe_log(conn, analyst_id=user["analyst_id"], action="escalate_alert", resource=f"alert:{alert_id}", result="refusé")
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        _safe_log(conn, analyst_id=user["analyst_id"], action="escalate_alert", resource=f"alert:{alert_id}", result="autorisé")
        return esc

    @app.get("/escalations/mine")
    def my_escalations_route(
        limit: int = Query(default=50, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        rows = service.list_escalations_for_analyst(conn, user["analyst_id"], limit=limit, offset=offset)
        _safe_log(conn, analyst_id=user["analyst_id"], action="list_my_escalations", resource="escalations:mine", result="autorisé")
        return {"escalations": rows, "count": len(rows), "limit": limit, "offset": offset}

    @app.get("/stats/me")
    def my_stats_route(
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        stats = service.get_stats_for_analyst(conn, user["login"])
        _safe_log(conn, analyst_id=user["analyst_id"], action="read_my_stats", resource="stats:me", result="autorisé")
        return stats

    @app.get("/history/me")
    def my_history_route(
        limit: int = Query(default=100, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        user: Dict[str, Any] = Depends(require_ready_user),
        conn=Depends(get_db),
    ):
        events = service.list_events_for_analyst(conn, user["login"], limit=limit, offset=offset)
        _safe_log(conn, analyst_id=user["analyst_id"], action="read_my_history", resource="history:me", result="autorisé")
        return {"events": events, "count": len(events), "limit": limit, "offset": offset}

    @app.get("/analyst/analytics")
    def analyst_analytics_route(
        analyst: Dict[str, Any] = Depends(require_analyst),
        conn=Depends(get_db),
    ):
        from src.mart.export_mart_to_postgres import get_bi_dashboard_overview

        schema_name = os.getenv("POSTGRES_BI_SCHEMA", "mart")
        bi_data = get_bi_dashboard_overview(conn, schema_name=schema_name)
        info_fn = model_info_fn or _default_model_info
        model_info = info_fn(conn)
        _safe_log(conn, analyst_id=analyst["analyst_id"], action="read_analyst_analytics", resource="analyst:analytics", result="autorisé")
        return {"bi": bi_data, "model": model_info}

    @app.get("/analyst/models/info")
    def analyst_model_info_route(
        analyst: Dict[str, Any] = Depends(require_analyst),
        conn=Depends(get_db),
    ):
        fn = model_info_fn or _default_model_info
        _safe_log(conn, analyst_id=analyst["analyst_id"], action="read_analyst_model_info", resource="analyst:models:info", result="autorisé")
        return fn(conn)

    @app.get("/analyst/models/benchmark")
    def analyst_model_benchmark_route(
        analyst: Dict[str, Any] = Depends(require_analyst),
        conn=Depends(get_db),
    ):
        import json
        from pathlib import Path

        bench_path = Path(os.getenv("BENCHMARK_RESULTS_PATH", "lakehouse/gold/model_benchmark/benchmark_results.json"))
        _safe_log(conn, analyst_id=analyst["analyst_id"], action="read_analyst_benchmark", resource="analyst:models:benchmark", result="autorisé")
        if not bench_path.exists():
            return {"available": False, "models": [], "figures": []}
        try:
            payload = json.loads(bench_path.read_text(encoding="utf-8"))
            payload["available"] = True
            return payload
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"Lecture benchmark impossible : {exc}")

    @app.post("/analyst/models/try")
    def analyst_model_try_route(
        body: ModelTryRequest,
        analyst: Dict[str, Any] = Depends(require_analyst),
        conn=Depends(get_db),
    ):
        fn = model_try_fn or _default_model_try
        _safe_log(conn, analyst_id=analyst["analyst_id"], action="analyst_try_model", resource="analyst:models:try", result="autorisé")
        return fn(conn, body)

    # --- Routes Administrateur (403 pour analyst) ----------------------------
    @app.post("/alerts/{alert_id}/reassign")
    def reassign_alert_route(
        alert_id: int,
        body: ReassignRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            alert = service.reassign_alert_admin(
                conn, alert_id, new_analyst=body.analyst, admin_login=admin["login"], comment=body.comment
            )
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except service.AlertError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="reassign_alert", resource=f"alert:{alert_id}", result="autorisé")
        return alert

    @app.get("/stats")
    def admin_stats_route(admin: Dict[str, Any] = Depends(require_admin), conn=Depends(get_db)):
        stats = service.get_stats(conn)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_stats", resource="stats:all", result="autorisé")
        return stats

    @app.get("/audit/alert-events")
    def admin_alert_events_route(
        limit: int = Query(default=100, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        events = service.list_events(conn, limit=limit, offset=offset)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_audit_events", resource="audit:alert_events", result="autorisé")
        return {"events": events, "count": len(events), "limit": limit, "offset": offset}

    @app.get("/audit/access-log")
    def admin_access_log_route(
        limit: int = Query(default=100, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        logs = service.list_access_logs(conn, limit=limit, offset=offset)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_access_log", resource="audit:access_log", result="autorisé")
        return {"logs": logs, "count": len(logs), "limit": limit, "offset": offset}

    @app.get("/admin/escalations")
    def admin_list_escalations_route(
        status_filter: Optional[str] = Query(default=None, alias="status"),
        limit: int = Query(default=100, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        rows = service.list_escalations_admin(conn, status=status_filter, limit=limit, offset=offset)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="list_escalations", resource="admin:escalations", result="autorisé")
        return {"escalations": rows, "count": len(rows), "limit": limit, "offset": offset}

    @app.post("/admin/escalations/{escalation_id}/take")
    def admin_take_escalation_route(
        escalation_id: int,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            esc = service.take_escalation_admin(conn, escalation_id, admin_id=admin["analyst_id"])
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except service.AlertError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="take_escalation", resource=f"escalation:{escalation_id}", result="autorisé")
        return esc

    @app.post("/admin/escalations/{escalation_id}/handle")
    def admin_handle_escalation_route(
        escalation_id: int,
        body: HandleEscalationRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            esc = service.handle_escalation_admin(
                conn,
                escalation_id,
                admin_id=admin["analyst_id"],
                admin_decision=body.admin_decision,
                admin_comment=body.admin_comment,
            )
        except service.AlertNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except (service.AlertError, ValueError) as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="handle_escalation", resource=f"escalation:{escalation_id}", result="autorisé")
        return esc

    @app.get("/admin/notifications")
    def admin_notifications_route(
        unread_only: bool = Query(default=False),
        limit: int = Query(default=100, ge=1, le=max_list_limit),
        offset: int = Query(default=0, ge=0),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        notifs = service.list_notifications_admin(
            conn, admin["analyst_id"], unread_only=unread_only, limit=limit, offset=offset
        )
        unread_count = service.count_unread_notifications(conn, admin["analyst_id"])
        _safe_log(conn, analyst_id=admin["analyst_id"], action="list_notifications", resource="admin:notifications", result="autorisé")
        return {"notifications": notifs, "unread_count": unread_count, "count": len(notifs), "limit": limit, "offset": offset}

    @app.get("/admin/settings")
    def admin_get_settings_route(admin: Dict[str, Any] = Depends(require_admin), conn=Depends(get_db)):
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_settings", resource="admin:settings", result="autorisé")
        return {"active_settings": service.get_active_settings(conn)}

    @app.post("/admin/settings/simulate")
    def admin_simulate_settings_route(
        body: SimulateThresholdsRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        try:
            sim = service.simulate_thresholds_capacity(
                conn,
                low_threshold=body.low_threshold,
                high_threshold=body.high_threshold,
                analyst_count=body.analyst_count,
                alerts_per_analyst_day=body.alerts_per_analyst_day,
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="simulate_settings", resource="admin:settings", result="autorisé")
        return sim

    @app.post("/admin/settings")
    def admin_apply_settings_route(
        body: ApplyThresholdsRequest,
        admin: Dict[str, Any] = Depends(require_reauth),
        conn=Depends(get_db),
    ):
        try:
            applied = service.apply_threshold_settings(
                conn,
                low_threshold=body.low_threshold,
                high_threshold=body.high_threshold,
                author=admin["login"],
                reason=body.reason,
            )
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="apply_settings", resource="admin:settings", result="autorisé")
        return applied

    @app.get("/model/info")
    def admin_model_info_route(admin: Dict[str, Any] = Depends(require_admin), conn=Depends(get_db)):
        fn = model_info_fn or _default_model_info
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_model_info", resource="model:info", result="autorisé")
        return fn(conn)

    @app.get("/admin/drift")
    def admin_drift_reports_route(
        limit: int = Query(default=50, ge=1, le=200),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        reports = service.list_drift_reports(conn, limit=limit)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_drift_reports", resource="admin:drift", result="autorisé")
        return {"reports": reports}

    @app.get("/admin/performance")
    def admin_model_performance_route(admin: Dict[str, Any] = Depends(require_admin), conn=Depends(get_db)):
        rows: List[Dict[str, Any]] = []
        schema_name = os.getenv("POSTGRES_BI_SCHEMA", "mart")
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT * FROM {schema_name}.model_performance ORDER BY day_index;")
                rows = [dict(r) for r in cur.fetchall()]
        except Exception:
            rows = []

        if not rows:
            perf_path = os.getenv("MODEL_PERFORMANCE_DELTA_PATH", "lakehouse/gold/model_performance")
            if os.path.exists(perf_path):
                try:
                    from delta.tables import DeltaTable
                    from src.streaming.spark_session import get_spark
                    spark = get_spark(app_name="FraudLens-API-Perf")
                    if DeltaTable.isDeltaTable(spark, perf_path):
                        pdf = spark.read.format("delta").load(perf_path).orderBy("day_index").toPandas()
                        rows = pdf.to_dict(orient="records")
                except Exception:
                    rows = []
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_model_performance", resource="admin:performance", result="autorisé")
        return {
            "performance": rows,
            "labels_note": "étiquettes simulées (isFraud PaySim + verdicts analystes)",
        }

    @app.get("/admin/bi/overview")
    def admin_bi_overview_route(admin: Dict[str, Any] = Depends(require_admin), conn=Depends(get_db)):
        from src.mart.export_mart_to_postgres import get_bi_dashboard_overview

        schema_name = os.getenv("POSTGRES_BI_SCHEMA", "mart")
        data = get_bi_dashboard_overview(conn, schema_name=schema_name)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_bi_overview", resource="admin:bi", result="autorisé")
        return data

    @app.post("/model/try")
    def admin_model_try_route(
        body: ModelTryRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        fn = model_try_fn or _default_model_try
        _safe_log(conn, analyst_id=admin["analyst_id"], action="try_model", resource="model:try", result="autorisé")
        return fn(conn, body)

    @app.get("/admin/security/overview")
    def admin_security_overview_route(
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        access_events = service.list_access_logs(conn, limit=150)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_security_overview", resource="admin:security", result="autorisé")
        return {
            "access_logs": access_events,
        }

    @app.get("/admin/dashboard")
    def admin_dashboard_route(
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*)::int AS total_alerts,
                    COUNT(*) FILTER (WHERE status = 'nouvelle')::int AS alerts_to_take,
                    COUNT(*) FILTER (WHERE status = 'confirmée')::int AS confirmed_alerts,
                    COUNT(*) FILTER (WHERE status = 'rejetée')::int AS rejected_alerts,
                    ROUND(AVG(EXTRACT(EPOCH FROM (verdict_at - created_at)) / 60.0)
                        FILTER (WHERE verdict_at IS NOT NULL)::numeric, 2) AS avg_handling_minutes
                FROM alerts;
                """
            )
            al_row = dict(cur.fetchone() or {})
            cur.execute(
                """
                SELECT
                    DATE(created_at)::text AS day,
                    decision,
                    COUNT(*)::int AS count
                FROM alerts
                GROUP BY 1, 2
                ORDER BY 1 ASC, 2 ASC;
                """
            )
            by_day = [dict(r) for r in cur.fetchall()]
            cur.execute(
                """
                SELECT
                    analyst,
                    COUNT(*)::int AS total_assigned,
                    COUNT(*) FILTER (WHERE status = 'confirmée')::int AS confirmed,
                    COUNT(*) FILTER (WHERE status = 'rejetée')::int AS rejected,
                    ROUND(AVG(EXTRACT(EPOCH FROM (verdict_at - created_at)) / 60.0)
                        FILTER (WHERE verdict_at IS NOT NULL)::numeric, 2) AS avg_handling_minutes
                FROM alerts
                WHERE analyst IS NOT NULL
                GROUP BY analyst
                ORDER BY total_assigned DESC;
                """
            )
            workload = [dict(r) for r in cur.fetchall()]
            cur.execute(
                """
                SELECT status, COUNT(*)::int AS count
                FROM escalations
                GROUP BY status;
                """
            )
            esc_funnel = [dict(r) for r in cur.fetchall()]
            cur.execute("SELECT COUNT(*)::int AS cnt FROM escalations WHERE status IN ('reçue', 'en_traitement');")
            esc_pending = int((cur.fetchone() or {}).get("cnt", 0) or 0)
            cur.execute(
                """
                SELECT report_id, window_label, drifted_share, dataset_drift, score_drift, created_at
                FROM drift_reports
                ORDER BY created_at DESC
                LIMIT 1;
                """
            )
            drift_row = cur.fetchone()
            latest_drift = dict(drift_row) if drift_row else None

            total_tx = 0
            fraud_tx = 0
            try:
                cur.execute(
                    """
                    SELECT COALESCE(SUM(nb_transactions), 0)::bigint AS total_tx,
                           COALESCE(SUM(nb_frauds), 0)::bigint AS fraud_tx
                    FROM mart.cube_kpis
                    WHERE grp_type = 0 AND grp_tranche = 0 AND grp_decision = 0;
                    """
                )
                c_row = cur.fetchone() or {}
                total_tx = int(c_row.get("total_tx", 0) or 0)
                fraud_tx = int(c_row.get("fraud_tx", 0) or 0)
            except Exception:
                total_tx = 0
                fraud_tx = 0

        decided = int(al_row.get("confirmed_alerts") or 0) + int(al_row.get("rejected_alerts") or 0)
        conf_rate = round((100.0 * int(al_row.get("confirmed_alerts") or 0) / decided), 2) if decided > 0 else 0.0
        fraud_rate = round((100.0 * fraud_tx / total_tx), 4) if total_tx > 0 else 0.0
        info_fn = model_info_fn or _default_model_info
        try:
            m_info = info_fn(conn)
        except Exception:
            m_info = {}

        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_admin_dashboard", resource="admin:dashboard", result="autorisé")
        return {
            "kpis": {
                "total_transactions": total_tx,
                "fraud_transactions": fraud_tx,
                "fraud_rate_pct": fraud_rate,
                "alerts_to_take": int(al_row.get("alerts_to_take") or 0),
                "escalations_pending": esc_pending,
                "confirmation_rate_pct": conf_rate,
                "avg_handling_minutes": float(al_row.get("avg_handling_minutes") or 0.0),
            },
            "alerts_by_day_decision": by_day,
            "analyst_workload": workload,
            "escalation_funnel": esc_funnel,
            "model": m_info,
            "latest_drift": latest_drift,
        }

    @app.get("/admin/models/benchmark")
    def admin_model_benchmark_route(
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        import json
        from pathlib import Path

        bench_path = Path(os.getenv("BENCHMARK_RESULTS_PATH", "lakehouse/gold/model_benchmark/benchmark_results.json"))
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_model_benchmark", resource="admin:models:benchmark", result="autorisé")
        if not bench_path.exists():
            return {"available": False, "models": [], "figures": []}
        try:
            payload = json.loads(bench_path.read_text(encoding="utf-8"))
            payload["available"] = True
            return payload
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"Lecture benchmark impossible : {exc}")

    @app.get("/admin/catalog")
    def admin_catalog_route(
        layer: Optional[str] = Query(default=None),
        pii: Optional[str] = Query(default=None),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        data = service.list_catalog(conn, layer=layer, pii_classification=pii)
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_catalog", resource="admin:catalog", result="autorisé")
        return data

    @app.post("/admin/catalog/refresh")
    def admin_catalog_refresh_route(
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        from src.governance.catalog import scan_and_publish_catalog

        if catalog_refresh_fn is not None:
            res = catalog_refresh_fn(admin["login"])
        else:
            res = scan_and_publish_catalog(dbname=dbname, actor=admin["login"])
        _safe_log(conn, analyst_id=admin["analyst_id"], action="refresh_catalog", resource="admin:catalog", result="autorisé")
        return res

    @app.get("/admin/governance")
    def admin_governance_route(
        limit: int = Query(default=100, ge=1, le=500),
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        from src.governance.retention import load_retention_policy

        events = service.list_governance_events(conn, limit=limit)
        access_events = service.list_access_logs(conn, limit=limit)
        policy = load_retention_policy()
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_governance", resource="admin:governance", result="autorisé")
        return {
            "policy": policy,
            "events": events,
            "access_log": access_events,
            "legal_basis": (
                "Prévention de la fraude (conservation limitée des données techniques et alertes). "
                "Les journaux immuables alert_events et escalation_events conservent la trace d'audit."
            ),
        }

    @app.post("/admin/governance/retention")
    def admin_governance_retention_route(
        body: RetentionRunRequest,
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        from src.governance.retention import run_retention

        if body.apply:
            try:
                service.assert_recent_reauth(admin, ttl_minutes=reauth_ttl_minutes)
            except service.ReauthRequiredError as exc:
                _safe_log(
                    conn,
                    analyst_id=admin["analyst_id"],
                    action="run_retention_reauth",
                    resource="admin:governance:retention:apply",
                    result="refusé",
                )
                raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))

        if retention_fn is not None:
            res = retention_fn(body.apply, admin["login"])
        else:
            res = run_retention(apply=body.apply, dbname=dbname, actor=admin["login"])
        mode = "apply" if body.apply else "dry_run"
        _safe_log(
            conn,
            analyst_id=admin["analyst_id"],
            action="run_retention",
            resource=f"admin:governance:retention:{mode}",
            result="autorisé",
        )
        return res

    @app.post("/admin/governance/erase")
    def admin_governance_erase_route(
        body: ErasureRequest,
        admin: Dict[str, Any] = Depends(require_reauth),
        conn=Depends(get_db),
    ):
        from src.governance.erase import erase_customer

        if erase_fn is not None:
            res = erase_fn(body.customer_id, admin["login"])
        else:
            res = erase_customer(body.customer_id, dbname=dbname, actor=admin["login"])
        _safe_log(
            conn,
            analyst_id=admin["analyst_id"],
            action="rgpd_erasure",
            resource=f"admin:governance:erase:{res['target_hash'][:12]}",
            result="autorisé",
        )
        return res

    def _default_probe_services() -> List[Dict[str, Any]]:
        import requests

        probes: List[Dict[str, Any]] = []
        # 1. Kafka
        bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        try:
            from confluent_kafka.admin import AdminClient

            md = AdminClient({"bootstrap.servers": bs}).list_topics(timeout=3.0)
            probes.append({"service": "Kafka", "status": "ok", "detail": f"{len(md.topics)} topic(s) ({bs})"})
        except Exception as exc:
            probes.append({"service": "Kafka", "status": "indisponible", "detail": f"{type(exc).__name__}"})

        # 2. HTTP microservices (Auth, Airflow, Connect, Grafana)
        http_targets = [
            (
                "Auth",
                os.getenv("AUTH_HEALTH_URL")
                or f"{os.getenv('FRAUDLENS_AUTH_URL', 'http://127.0.0.1:8001').rstrip('/')}/health",
            ),
            (
                "Airflow",
                os.getenv("AIRFLOW_HEALTH_URL")
                or f"{os.getenv('AIRFLOW_WEBSERVER_URL', 'http://127.0.0.1:8080').rstrip('/')}/health",
            ),
            (
                "Debezium Connect",
                os.getenv("CDC_CONNECT_HEALTH_URL")
                or f"{os.getenv('CDC_CONNECT_URL', 'http://127.0.0.1:8083').rstrip('/')}/connectors",
            ),
            (
                "Grafana",
                os.getenv("GRAFANA_HEALTH_URL")
                or f"{os.getenv('GRAFANA_URL', 'http://127.0.0.1:3000').rstrip('/')}/api/health",
            ),
        ]
        for label, url in http_targets:
            try:
                r = requests.get(url, timeout=3.0)
                if r.status_code < 400:
                    probes.append({"service": label, "status": "ok", "detail": f"HTTP {r.status_code}"})
                else:
                    probes.append({"service": label, "status": "dégradé", "detail": f"HTTP {r.status_code}"})
            except Exception as exc:
                probes.append({"service": label, "status": "indisponible", "detail": type(exc).__name__})
        return probes

    @app.get("/health")
    def healthcheck_route(conn=Depends(get_db)):
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS ok;")
            ok = cur.fetchone() is not None
        return {"status": "ok", "postgres": ok, "api": "ok"}

    @app.get("/health/ready")
    def readiness_route():
        pg_ok = False
        model_ok = False
        model_version = None
        try:
            with _open_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1 AS ok;")
                    pg_ok = cur.fetchone() is not None
                if pg_ok:
                    if model_info_fn is not None:
                        info = model_info_fn(conn)
                        model_version = info.get("model_version")
                        model_ok = bool(model_version)
                    else:
                        from mlflow.tracking import MlflowClient

                        tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
                        client_ml = MlflowClient(
                            tracking_uri=tracking_uri,
                            registry_uri=tracking_uri,
                        )
                        mv = client_ml.get_model_version_by_alias(
                            os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
                            os.getenv("DEFAULT_MODEL_ALIAS", "production"),
                        )
                        model_version = str(mv.version)
                        model_ok = True
        except Exception as exc:
            logging.getLogger(__name__).warning("Readiness check failed: %s", exc)
        if not pg_ok or not model_ok:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Dépendance critique indisponible (PostgreSQL ou modèle production).",
            )
        return {
            "status": "ready",
            "postgres": True,
            "production_model": True,
            "model_version": model_version,
            "api": "ok",
        }

    @app.get("/admin/system-status")
    def admin_system_status_route(
        admin: Dict[str, Any] = Depends(require_admin),
        conn=Depends(get_db),
    ):
        snap = service.get_system_status_snapshot(conn)
        info_fn = model_info_fn or _default_model_info
        try:
            m_info = info_fn(conn)
        except Exception as exc:
            m_info = {"error": str(exc)}

        ext_probes = system_probe_fn() if system_probe_fn is not None else _default_probe_services()
        services = [
            {"service": "PostgreSQL", "status": "ok", "detail": "Connexion active"},
            {"service": "API FastAPI", "status": "ok", "detail": "En ligne"},
            *ext_probes,
        ]
        _safe_log(conn, analyst_id=admin["analyst_id"], action="read_system_status", resource="admin:system", result="autorisé")
        du = shutil.disk_usage(".")
        return {
            "services": services,
            "model": {
                "model_name": m_info.get("model_name"),
                "model_alias": m_info.get("model_alias"),
                "model_version": m_info.get("model_version"),
                "algo": m_info.get("algo"),
                "low_threshold": m_info.get("low_threshold"),
                "high_threshold": m_info.get("high_threshold"),
                "settings_version": m_info.get("settings_version"),
            },
            "pending_alerts": snap["pending_alerts"],
            "latest_batch_runs": snap["latest_batch_runs"],
            "latest_drift": snap["latest_drift"],
            "fast_path_metric": snap["fast_path_metric"],
            "disk": {
                "free_gb": round(du.free / 1e9, 2),
                "total_gb": round(du.total / 1e9, 2),
            },
            "links": {
                "grafana_url": os.getenv("GRAFANA_URL", "").strip() or None,
                "airflow_url": os.getenv("AIRFLOW_WEBSERVER_URL", "").strip() or None,
                "superset_url": os.getenv("SUPERSET_URL", "").strip() or None,
            },
        }

    return app


def get_app() -> FastAPI:
    """Point d'entrée ASGI pour uvicorn (`uvicorn src.api.app:get_app --factory`)."""
    return create_app()
