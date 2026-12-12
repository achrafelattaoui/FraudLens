"""Connexion centralisée à PostgreSQL pour FraudLens.

Lit la configuration depuis l'environnement (.env chargé via dotenv) sans
jamais exposer ni journaliser le mot de passe. Le nom de base peut être
surchargé (`dbname=`) pour les tests, qui utilisent une base séparée.
"""

from contextlib import contextmanager
import os
import re
from typing import Iterator, Optional

from dotenv import load_dotenv
import psycopg
from psycopg.rows import dict_row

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


def get_postgres_conninfo(dbname: Optional[str] = None) -> str:
    """Construit la chaîne de connexion PostgreSQL depuis les variables d'environnement."""
    load_dotenv()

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


@contextmanager
def get_connection(
    *,
    dbname: Optional[str] = None,
    autocommit: bool = False,
    row_factory=dict_row,
    search_path: Optional[str] = None,
) -> Iterator[psycopg.Connection]:
    """Ouvre une connexion psycopg v3 vers PostgreSQL et la ferme proprement."""
    conninfo = get_postgres_conninfo(dbname=dbname)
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
