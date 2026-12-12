"""Application idempotente des migrations PostgreSQL pour FraudLens.

Applique dans l'ordre les fichiers SQL numérotés de `docker/postgres/migrations/`
sans effacer les données existantes, en consignant chaque migration dans
`schema_migrations`. Initialise ensuite `model_settings` (version 1) depuis
les tags MLflow du modèle `staging-a1` si la table est vide.
"""

import argparse
import hashlib
import os
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv

# Autorise l'exécution directe (`python scripts/migrate_db.py`) autant que `-m scripts.migrate_db`
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.common.db import get_connection

load_dotenv()

DEFAULT_MIGRATIONS_DIR = _PROJECT_ROOT / "docker" / "postgres" / "migrations"


def ensure_schema_migrations_table(conn) -> None:
    """Crée la table technique `schema_migrations` si elle n'existe pas."""
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version VARCHAR(255) PRIMARY KEY,
                checksum VARCHAR(64) NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )
    conn.commit()


def fetch_mlflow_thresholds(
    tracking_uri: str,
    model_name: str,
    model_alias: str,
) -> Tuple[float, float, str, str]:
    """Lit les seuils bas/haut depuis les tags du run MLflow pointé par l'alias."""
    import mlflow
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient()

    mv = client.get_model_version_by_alias(model_name, model_alias)
    run = client.get_run(mv.run_id)
    tags = run.data.tags

    if "threshold_low_verify" not in tags or "threshold_high_block" not in tags:
        raise KeyError(
            f"Tags MLflow 'threshold_low_verify' / 'threshold_high_block' absents sur "
            f"{model_name}@{model_alias} (v{mv.version}, run {mv.run_id})."
        )

    low_thr = float(tags["threshold_low_verify"])
    high_thr = float(tags["threshold_high_block"])
    return low_thr, high_thr, str(mv.version), mv.run_id


def seed_initial_model_settings(
    conn,
    *,
    tracking_uri: str,
    model_name: str,
    model_alias: str,
    author: str = "migrate_db",
) -> Optional[Dict[str, Any]]:
    """Insère la version 1 de `model_settings` depuis MLflow uniquement si la table est vide."""
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS cnt FROM model_settings;")
        row = cur.fetchone()
        existing_count = row["cnt"] if isinstance(row, dict) else row[0]
    if not conn.autocommit:
        conn.commit()

    if existing_count > 0:
        return None

    low_thr, high_thr, mv_version, run_id = fetch_mlflow_thresholds(
        tracking_uri=tracking_uri,
        model_name=model_name,
        model_alias=model_alias,
    )
    reason = f"Initialisation depuis MLflow {model_name}@{model_alias} (v{mv_version}, run {run_id[:8]})"

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO model_settings (version, low_threshold, high_threshold, author, reason)
                VALUES (1, %s, %s, %s, %s)
                ON CONFLICT (version) DO NOTHING
                RETURNING setting_id, version, low_threshold, high_threshold, author, reason, created_at;
                """,
                (low_thr, high_thr, author, reason),
            )
            inserted = cur.fetchone()

    return dict(inserted) if inserted is not None else None


def apply_migrations(
    conn,
    *,
    migrations_dir: Path = DEFAULT_MIGRATIONS_DIR,
    tracking_uri: str,
    model_name: str,
    model_alias: str,
    seed_settings: bool = True,
) -> Dict[str, Any]:
    """Applique les migrations SQL manquantes de manière idempotente et retourne un résumé."""
    if not migrations_dir.exists():
        raise FileNotFoundError(f"Dossier de migrations introuvable : {migrations_dir}")

    sql_files = sorted(migrations_dir.glob("*.sql"))
    if not sql_files:
        raise FileNotFoundError(f"Aucun fichier SQL trouvé dans : {migrations_dir}")

    ensure_schema_migrations_table(conn)

    with conn.cursor() as cur:
        cur.execute("SELECT version, checksum FROM schema_migrations;")
        rows = cur.fetchall()
    if not conn.autocommit:
        conn.commit()
    applied_map: Dict[str, str] = {
        (r["version"] if isinstance(r, dict) else r[0]): (
            r["checksum"] if isinstance(r, dict) else r[1]
        )
        for r in rows
    }

    applied_now: List[str] = []
    skipped: List[str] = []

    for sql_file in sql_files:
        version = sql_file.name
        sql_text = sql_file.read_text(encoding="utf-8")
        checksum = hashlib.sha256(sql_text.encode("utf-8")).hexdigest()

        if version in applied_map:
            if applied_map[version] != checksum:
                raise RuntimeError(
                    f"La migration '{version}' déjà appliquée a été modifiée sur disque "
                    f"(checksum attendu {applied_map[version]}, trouvé {checksum})."
                )
            skipped.append(version)
            continue

        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(sql_text)
                cur.execute(
                    "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s);",
                    (version, checksum),
                )
        applied_now.append(version)

    seeded_row: Optional[Dict[str, Any]] = None
    if seed_settings:
        seeded_row = seed_initial_model_settings(
            conn,
            tracking_uri=tracking_uri,
            model_name=model_name,
            model_alias=model_alias,
        )

    return {
        "applied": applied_now,
        "skipped": skipped,
        "seeded_model_settings": seeded_row,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Exécute les migrations PostgreSQL FraudLens")
    parser.add_argument(
        "--migrations-dir",
        type=Path,
        default=Path(os.getenv("POSTGRES_MIGRATIONS_DIR", str(DEFAULT_MIGRATIONS_DIR))),
        help="Dossier contenant les fichiers SQL numérotés.",
    )
    parser.add_argument(
        "--tracking-uri",
        type=str,
        default=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"),
        help="URI MLflow pour récupérer les seuils initiaux.",
    )
    parser.add_argument(
        "--model-name",
        type=str,
        default=os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"),
        help="Nom du modèle enregistré dans MLflow.",
    )
    parser.add_argument(
        "--model-alias",
        type=str,
        default="production",
        help="Alias MLflow utilisé pour initialiser model_settings.",
    )
    parser.add_argument(
        "--search-path",
        type=str,
        default=None,
        help="Schéma PostgreSQL cible (optionnel, défaut : schéma par défaut).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    with get_connection(search_path=args.search_path) as conn:
        result = apply_migrations(
            conn,
            migrations_dir=args.migrations_dir,
            tracking_uri=args.tracking_uri,
            model_name=args.model_name,
            model_alias=args.model_alias,
            seed_settings=True,
        )

    print("================================================================================")
    print("MIGRATIONS POSTGRESQL FRAUDLENS")
    print("================================================================================")
    print(f"Appliquées maintenant : {result['applied'] or 'aucune (déjà à jour)'}")
    print(f"Ignorées (existantes) : {result['skipped'] or 'aucune'}")
    seeded = result["seeded_model_settings"]
    if seeded is not None:
        print(
            f"model_settings initialisé : v{seeded['version']} | "
            f"seuil_bas={seeded['low_threshold']:.8f} | "
            f"seuil_haut={seeded['high_threshold']:.8f} | "
            f"motif={seeded['reason']}"
        )
    else:
        print("model_settings : inchangé (ligne initiale déjà présente).")
    print("================================================================================")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
