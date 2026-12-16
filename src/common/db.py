"""Connexion centralisée à PostgreSQL pour FraudLens.

Lit la configuration depuis l'environnement (.env chargé via dotenv) sans
jamais exposer ni journaliser le mot de passe. Le nom de base peut être
surchargé (`dbname=`) pour les tests, qui utilisent une base séparée.
"""

import atexit
from contextlib import contextmanager
import os
import re
import threading
from typing import Dict, Iterator, Optional, Tuple

from dotenv import load_dotenv
import psycopg
from psycopg.rows import dict_row

try:
    from psycopg_pool import ConnectionPool
except ImportError:
    ConnectionPool = None  # type: ignore[misc, assignment]

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(name: str) -> str:
    """Valide strictement un identifiant SQL (base, schéma) avant interpolation."""
    if not name or not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Identifiant SQL invalide : {name!r}")
    return name


def get_dev_dbname() -> str:
    """Retourne le nom de la base de développement (POSTGRES_DB)."""
    load_dotenv()
    dbname = os.getenv("POSTGRES_DB")
    if not dbname:
        raise RuntimeError("Variable d'environnement PostgreSQL manquante : POSTGRES_DB")
    return dbname


_ROLE_ENV_MAP = {
    "auth": ("AUTH_PG_USER", "AUTH_PG_PASSWORD"),
    "scoring": ("SCORING_PG_USER", "SCORING_PG_PASSWORD"),
    "api": ("API_PG_USER", "API_PG_PASSWORD"),
    "batch": ("BATCH_PG_USER", "BATCH_PG_PASSWORD"),
    "grafana": ("GRAFANA_PG_USER", "GRAFANA_PG_PASSWORD"),
    "cdc": ("CDC_PG_USER", "CDC_PG_PASSWORD"),
    "powerbi": ("POWERBI_PG_USER", "POWERBI_PG_PASSWORD"),
}


def get_postgres_conninfo(
    dbname: Optional[str] = None,
    *,
    role: Optional[str] = None,
) -> str:
    """Construit la chaîne de connexion PostgreSQL depuis les variables d'environnement."""
    load_dotenv()

    user = None
    password = None
    if role and role != "owner":
        if role not in _ROLE_ENV_MAP:
            raise ValueError(f"Rôle PostgreSQL inconnu : {role!r}")
        u_var, p_var = _ROLE_ENV_MAP[role]
        cand_u = (os.getenv(u_var) or "").strip()
        cand_p = (os.getenv(p_var) or "").strip()
        if cand_u and cand_p and not cand_p.startswith("CHANGE_ME_"):
            user, password = cand_u, cand_p

    if not user or not password:
        user = os.getenv("POSTGRES_USER")
        password = os.getenv("POSTGRES_PASSWORD")

    target_db = dbname or os.getenv("POSTGRES_DB")
    host = os.getenv("POSTGRES_HOST")
    port = os.getenv("POSTGRES_PORT")

    missing = [
        name
        for name, val in (
            ("POSTGRES_USER", user),
            ("POSTGRES_PASSWORD", password),
            ("POSTGRES_DB", target_db),
            ("POSTGRES_HOST", host),
            ("POSTGRES_PORT", port),
        )
        if not val
    ]
    if missing:
        raise RuntimeError(
            f"Variables d'environnement PostgreSQL manquantes : {', '.join(missing)}"
        )

    return psycopg.conninfo.make_conninfo(
        host=host,
        port=int(port),
        dbname=target_db,
        user=user,
        password=password,
        connect_timeout=int(os.getenv("POSTGRES_CONNECT_TIMEOUT", "5")),
    )


_POOL_LOCK = threading.Lock()
_POOLS: Dict[Tuple[str, str, bool], "ConnectionPool"] = {}


def _is_pool_enabled(explicit: Optional[bool] = None) -> bool:
    if explicit is not None:
        return bool(explicit) and ConnectionPool is not None
    return ConnectionPool is not None and os.getenv("PG_USE_POOL", "1").strip().lower() in ("1", "true", "yes", "on")


def close_all_pools() -> None:
    """Ferme proprement tous les pools PostgreSQL ouverts."""
    with _POOL_LOCK:
        for pool in list(_POOLS.values()):
            try:
                pool.close()
            except Exception:
                pass
        _POOLS.clear()


atexit.register(close_all_pools)


def get_connection_pool(
    *,
    dbname: Optional[str] = None,
    autocommit: bool = False,
    role: Optional[str] = None,
) -> "ConnectionPool":
    """Retourne un pool psycopg_pool partagé et thread-safe pour (base, rôle, autocommit)."""
    if ConnectionPool is None:
        raise RuntimeError("psycopg_pool n'est pas installé dans cet environnement.")
    load_dotenv()
    target_db = dbname or os.getenv("POSTGRES_DB") or ""
    key = (target_db, role or "owner", bool(autocommit))
    with _POOL_LOCK:
        pool = _POOLS.get(key)
        if pool is None or pool.closed:
            conninfo = get_postgres_conninfo(dbname=dbname, role=role)
            min_size = max(1, int(os.getenv("PG_POOL_MIN_SIZE", "2")))
            max_size = max(min_size, int(os.getenv("PG_POOL_MAX_SIZE", "12")))
            timeout = float(os.getenv("PG_POOL_TIMEOUT", "10.0"))
            pool = ConnectionPool(
                conninfo=conninfo,
                min_size=min_size,
                max_size=max_size,
                timeout=timeout,
                kwargs={"autocommit": autocommit, "row_factory": dict_row},
                open=True,
            )
            pool.wait(timeout=timeout)
            _POOLS[key] = pool
        return pool


@contextmanager
def get_connection(
    *,
    dbname: Optional[str] = None,
    autocommit: bool = False,
    row_factory=dict_row,
    search_path: Optional[str] = None,
    role: Optional[str] = None,
    use_pool: Optional[bool] = None,
) -> Iterator[psycopg.Connection]:
    """Emprunte une connexion du pool psycopg_pool (ou ouvre une connexion dédiée si search_path/PG_USE_POOL=0)."""
    if _is_pool_enabled(use_pool) and search_path is None and row_factory is dict_row:
        pool = get_connection_pool(dbname=dbname, autocommit=autocommit, role=role)
        with pool.connection() as conn:
            yield conn
        return

    conninfo = get_postgres_conninfo(dbname=dbname, role=role)
    conn = psycopg.connect(conninfo, autocommit=autocommit, row_factory=row_factory)
    try:
        if search_path:
            validate_identifier(search_path)
            with conn.cursor() as cur:
                cur.execute(f'SET search_path TO "{search_path}"')
            if not autocommit:
                conn.commit()
        yield conn
    finally:
        conn.close()
