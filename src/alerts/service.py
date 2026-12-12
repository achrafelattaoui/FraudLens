"""Service métier des alertes FraudLens (sans interface).

Toute la logique métier est ici : priorité, transitions de statut, insertion
idempotente, journalisation dans alert_events, lecture des seuils actifs et
statistiques. La console de développement et la future API n'appellent que
ce module. Toutes les fonctions reçoivent une connexion psycopg (injectable
en test sur une base séparée).

Seuls des identifiants pseudonymisés sont stockés ou renvoyés ; la vérité
terrain (label_vrai) n'est jamais lue ni écrite par ce module.
"""

import hashlib
import hmac
import json
import os
from typing import Any, Dict, Iterable, List, Mapping, Optional

import pandas as pd

# --- Statuts ---------------------------------------------------------------
STATUS_NEW = "nouvelle"
STATUS_IN_PROGRESS = "en_cours"
STATUS_CONFIRMED = "confirmée"
STATUS_REJECTED = "rejetée"
ALL_STATUSES = (STATUS_NEW, STATUS_IN_PROGRESS, STATUS_CONFIRMED, STATUS_REJECTED)

# --- Décisions générant une alerte ------------------------------------------
DECISION_BLOCK = "bloquer simulé"
DECISION_VERIFY = "vérifier"
DECISION_PASS = "laisser passer"

# Rang de priorité stocké (1 = traité en premier) : "bloquer" avant "vérifier"
DECISION_PRIORITY: Dict[str, int] = {DECISION_BLOCK: 1, DECISION_VERIFY: 2}
ALERT_DECISIONS = tuple(DECISION_PRIORITY.keys())

# Transitions autorisées : nouvelle -> en_cours ; en_cours -> confirmée | rejetée
ALLOWED_TRANSITIONS: Dict[str, frozenset] = {
    STATUS_NEW: frozenset({STATUS_IN_PROGRESS}),
    STATUS_IN_PROGRESS: frozenset({STATUS_CONFIRMED, STATUS_REJECTED}),
    STATUS_CONFIRMED: frozenset(),
    STATUS_REJECTED: frozenset(),
}

VERDICT_BY_STATUS = {STATUS_CONFIRMED: "fraude confirmée", STATUS_REJECTED: "fausse alerte"}

# Ordre de la file : priorité, score décroissant, montant décroissant, ancienneté
QUEUE_ORDER_SQL = "priority ASC, score DESC, amount DESC, created_at ASC, alert_id ASC"

ALERT_COLUMNS = (
    "alert_id, transaction_id, customer_pseudo_id, type, amount, score, decision, status, "
    "priority, analyst, verdict, verdict_at, comment, model_version, settings_version, "
    "explanation, explanation_text, escalated, produced_at, scored_at, created_at"
)

ALL_ROLES = ("analyst", "admin")
ESCALATION_REASONS = ("fraude_confirmée", "signalement_manuel")
ESCALATION_STATUSES = ("reçue", "en_traitement", "traitée")
ADMIN_DECISIONS = ("blocage_confirmé", "classée_sans_suite", "à_investiguer")
MAX_FAILED_ATTEMPTS = 5
LOCKOUT_MINUTES = 15
MIN_PASSWORD_LENGTH = 12


class AlertError(Exception):
    """Erreur métier générique sur une alerte."""


class AlertNotFoundError(AlertError):
    """L'alerte demandée n'existe pas."""


class InvalidTransitionError(AlertError):
    """La transition de statut demandée n'est pas autorisée."""


class AuthenticationError(AlertError):
    """Échec d'authentification (identifiant/mot de passe invalide, verrouillé ou désactivé)."""


class AccountLockedError(AuthenticationError):
    """Compte temporairement verrouillé après trop d'échecs."""


class AccountDisabledError(AuthenticationError):
    """Compte désactivé."""


class EscalationError(AlertError):
    """Erreur métier sur un signalement (escalation)."""


# --- Règles pures (testables sans base) -------------------------------------
def is_alert_decision(decision: str) -> bool:
    """Indique si une décision de scoring doit créer une alerte."""
    return decision in DECISION_PRIORITY


def compute_priority(decision: str) -> int:
    """Rang de priorité d'une décision ("bloquer simulé" avant "vérifier")."""
    if decision not in DECISION_PRIORITY:
        raise ValueError(f"Décision sans alerte : {decision!r}")
    return DECISION_PRIORITY[decision]


def queue_sort_key(alert: Mapping[str, Any]):
    """Clé de tri de la file : priorité, puis score décroissant, puis montant décroissant."""
    return (compute_priority(alert["decision"]), -float(alert["score"]), -float(alert["amount"]))


def sort_queue(alerts: Iterable[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    """Trie une liste d'alertes selon la règle de priorité de la file."""
    return sorted(alerts, key=queue_sort_key)


def check_transition(current_status: str, new_status: str) -> None:
    """Lève InvalidTransitionError si la transition n'est pas autorisée."""
    if new_status not in ALLOWED_TRANSITIONS.get(current_status, frozenset()):
        allowed = sorted(ALLOWED_TRANSITIONS.get(current_status, frozenset()))
        raise InvalidTransitionError(
            f"Transition refusée : '{current_status}' -> '{new_status}' "
            f"(autorisées depuis '{current_status}' : {allowed or 'aucune'})."
        )


def build_alert_rows(scored_rows: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Construit les lignes d'alerte à partir de transactions scorées (sans label_vrai)."""
    rows: List[Dict[str, Any]] = []
    for r in scored_rows:
        decision = str(r["decision"])
        if not is_alert_decision(decision):
            continue
        sv = r.get("settings_version")
        expl = r.get("explanation")
        prod_at = r.get("produced_at")
        sc_at = r.get("scored_at")
        rows.append({
            "transaction_id": int(r["transaction_id"]),
            "customer_pseudo_id": str(r["customer_pseudo_id"]),
            "type": str(r["type"]),
            "amount": float(r["amount"]),
            "score": float(r["score"]),
            "decision": decision,
            "priority": compute_priority(decision),
            "model_version": str(r["model_version"]),
            "settings_version": None if sv is None or pd.isna(sv) else int(sv),
            "explanation": json.dumps(expl, ensure_ascii=False) if isinstance(expl, (dict, list)) else expl,
            "explanation_text": r.get("explanation_text"),
            "produced_at": None if prod_at is None or pd.isna(prod_at) else prod_at,
            "scored_at": None if sc_at is None or pd.isna(sc_at) else sc_at,
        })
    return rows


# --- Accès base ---------------------------------------------------------------
def _log_event(cur, alert_id: int, old_status: Optional[str], new_status: str,
               analyst: Optional[str], source: str, comment: Optional[str]) -> None:
    cur.execute(
        """
        INSERT INTO alert_events (alert_id, old_status, new_status, analyst, source, comment)
        VALUES (%s, %s, %s, %s, %s, %s);
        """,
        (alert_id, old_status, new_status, analyst, source, comment),
    )


def insert_alerts(conn, scored_rows: Iterable[Mapping[str, Any]], source: str) -> int:
    """Insère de manière idempotente (ON CONFLICT DO NOTHING) et journalise chaque création.

    Retourne le nombre d'alertes réellement créées.
    """
    rows = build_alert_rows(scored_rows)
    if not rows:
        return 0
    created = 0
    with conn.transaction():
        with conn.cursor() as cur:
            for row in rows:
                cur.execute(
                    """
                    INSERT INTO alerts (
                        transaction_id, customer_pseudo_id, type, amount, score, decision,
                        status, priority, model_version, settings_version,
                        explanation, explanation_text, produced_at, scored_at
                    ) VALUES (%(transaction_id)s, %(customer_pseudo_id)s, %(type)s, %(amount)s,
                              %(score)s, %(decision)s, %(status)s, %(priority)s,
                              %(model_version)s, %(settings_version)s,
                              CAST(%(explanation)s AS JSONB), %(explanation_text)s,
                              %(produced_at)s, %(scored_at)s)
                    ON CONFLICT (transaction_id) DO NOTHING
                    RETURNING alert_id;
                    """,
                    {**row, "status": STATUS_NEW},
                )
                inserted = cur.fetchone()
                if inserted is None:
                    continue
                _log_event(cur, inserted["alert_id"], None, STATUS_NEW, None, source,
                           f"Alerte créée (décision '{row['decision']}')")
                created += 1
    return created


def update_alert_explanations(conn, updates: Iterable[Mapping[str, Any]]) -> int:
    """Met à jour explanation et explanation_text des alertes existantes par transaction_id."""
    items = list(updates)
    if not items:
        return 0
    updated = 0
    with conn.transaction():
        with conn.cursor() as cur:
            for item in items:
                expl = item.get("explanation")
                expl_json = json.dumps(expl, ensure_ascii=False) if isinstance(expl, (dict, list)) else expl
                cur.execute(
                    """
                    UPDATE alerts
                    SET explanation = CAST(%s AS JSONB), explanation_text = %s
                    WHERE transaction_id = %s;
                    """,
                    (expl_json, item.get("explanation_text"), int(item["transaction_id"])),
                )
                updated += cur.rowcount
    return updated


def get_alert(conn, alert_id: int) -> Dict[str, Any]:
    """Retourne le détail d'une alerte."""
    with conn.cursor() as cur:
        cur.execute(f"SELECT {ALERT_COLUMNS} FROM alerts WHERE alert_id = %s;", (alert_id,))
        row = cur.fetchone()
    if row is None:
        raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
    return dict(row)


def list_alerts(conn, status: Optional[str] = None, decision: Optional[str] = None,
                analyst: Optional[str] = None, limit: Optional[int] = None) -> List[Dict[str, Any]]:
    """Liste les alertes de la file, triées par priorité, avec filtres optionnels."""
    if status is not None and status not in ALL_STATUSES:
        raise ValueError(f"Statut inconnu : {status!r} (valeurs : {list(ALL_STATUSES)})")
    if decision is not None and decision not in ALERT_DECISIONS:
        raise ValueError(f"Décision inconnue : {decision!r} (valeurs : {list(ALERT_DECISIONS)})")
    clauses, params = [], []
    for col, val in (("status", status), ("decision", decision), ("analyst", analyst)):
        if val is not None:
            clauses.append(f"{col} = %s")
            params.append(val)
    sql = f"SELECT {ALERT_COLUMNS} FROM alerts"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += f" ORDER BY {QUEUE_ORDER_SQL}"
    if limit is not None:
        sql += " LIMIT %s"
        params.append(int(limit))
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def count_alerts(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS cnt FROM alerts;")
        return int(cur.fetchone()["cnt"])


def transition(conn, alert_id: int, new_status: str, *, source: str,
               analyst: Optional[str] = None, comment: Optional[str] = None) -> Dict[str, Any]:
    """Applique une transition autorisée (verrou de ligne) et l'enregistre dans alert_events."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT status, analyst FROM alerts WHERE alert_id = %s FOR UPDATE;", (alert_id,))
            row = cur.fetchone()
            if row is None:
                raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
            old_status = row["status"]
            check_transition(old_status, new_status)

            acting_analyst = analyst or row["analyst"]
            if new_status == STATUS_IN_PROGRESS:
                if not acting_analyst:
                    raise AlertError("Un analyste est requis pour prendre une alerte.")
                cur.execute(
                    "UPDATE alerts SET status = %s, analyst = %s WHERE alert_id = %s;",
                    (new_status, acting_analyst, alert_id),
                )
            else:
                cur.execute(
                    """
                    UPDATE alerts
                    SET status = %s, verdict = %s, verdict_at = NOW(),
                        comment = COALESCE(%s, comment)
                    WHERE alert_id = %s;
                    """,
                    (new_status, VERDICT_BY_STATUS[new_status], comment, alert_id),
                )
            _log_event(cur, alert_id, old_status, new_status, acting_analyst, source, comment)
    return get_alert(conn, alert_id)


def take_alert(conn, alert_id: int, analyst: str, *, source: str, comment: Optional[str] = None):
    """nouvelle -> en_cours, assignée à l'analyste."""
    return transition(conn, alert_id, STATUS_IN_PROGRESS, source=source, analyst=analyst, comment=comment)


def confirm_alert(conn, alert_id: int, *, source: str, analyst: Optional[str] = None,
                  comment: Optional[str] = None):
    """en_cours -> confirmée (fraude confirmée)."""
    return transition(conn, alert_id, STATUS_CONFIRMED, source=source, analyst=analyst, comment=comment)


def reject_alert(conn, alert_id: int, *, comment: str, source: str, analyst: Optional[str] = None):
    """en_cours -> rejetée (fausse alerte) ; un commentaire est obligatoire."""
    if not comment or not comment.strip():
        raise AlertError("Un commentaire est obligatoire pour rejeter une alerte.")
    return transition(conn, alert_id, STATUS_REJECTED, source=source, analyst=analyst, comment=comment)


def get_history(conn, alert_id: int) -> List[Dict[str, Any]]:
    """Journal immuable des événements d'une alerte, dans l'ordre chronologique."""
    get_alert(conn, alert_id)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT event_id, alert_id, old_status, new_status, analyst, source, created_at, comment
            FROM alert_events WHERE alert_id = %s ORDER BY created_at ASC, event_id ASC;
            """,
            (alert_id,),
        )
        return [dict(r) for r in cur.fetchall()]


def list_events(conn, limit: Optional[int] = None) -> List[Dict[str, Any]]:
    """Contenu du journal alert_events (tous événements, ordre chronologique)."""
    sql = ("SELECT event_id, alert_id, old_status, new_status, analyst, source, created_at, comment "
           "FROM alert_events ORDER BY created_at ASC, event_id ASC")
    params: List[Any] = []
    if limit is not None:
        sql += " LIMIT %s"
        params.append(int(limit))
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def get_stats(conn) -> Dict[str, Any]:
    """Statistiques : alertes par statut et décision, délai moyen de traitement, charge par analyste."""
    with conn.cursor() as cur:
        cur.execute("SELECT status, COUNT(*) AS cnt FROM alerts GROUP BY status;")
        by_status = {s: 0 for s in ALL_STATUSES}
        by_status.update({r["status"]: int(r["cnt"]) for r in cur.fetchall()})

        cur.execute("SELECT decision, COUNT(*) AS cnt FROM alerts GROUP BY decision;")
        by_decision = {d: 0 for d in ALERT_DECISIONS}
        by_decision.update({r["decision"]: int(r["cnt"]) for r in cur.fetchall()})

        # Délai de traitement : prise en charge (événement en_cours) -> verdict
        cur.execute(
            """
            SELECT AVG(EXTRACT(EPOCH FROM (a.verdict_at - e.taken_at))) AS avg_s, COUNT(*) AS n
            FROM alerts a
            JOIN (SELECT alert_id, MIN(created_at) AS taken_at FROM alert_events
                  WHERE new_status = %s GROUP BY alert_id) e ON e.alert_id = a.alert_id
            WHERE a.verdict_at IS NOT NULL;
            """,
            (STATUS_IN_PROGRESS,),
        )
        r = cur.fetchone()
        avg_handling_s = None if r["avg_s"] is None else float(r["avg_s"])
        n_closed = int(r["n"])

        cur.execute(
            """
            SELECT analyst,
                   COUNT(*) FILTER (WHERE status = %s) AS en_cours,
                   COUNT(*) FILTER (WHERE status = %s) AS confirmees,
                   COUNT(*) FILTER (WHERE status = %s) AS rejetees
            FROM alerts WHERE analyst IS NOT NULL
            GROUP BY analyst ORDER BY analyst;
            """,
            (STATUS_IN_PROGRESS, STATUS_CONFIRMED, STATUS_REJECTED),
        )
        workload = [dict(x) for x in cur.fetchall()]

    return {
        "total": sum(by_status.values()),
        "by_status": by_status,
        "by_decision": by_decision,
        "avg_handling_seconds": avg_handling_s,
        "closed_with_handling_time": n_closed,
        "workload": workload,
    }


def get_latest_model_decision(conn) -> Optional[Dict[str, Any]]:
    """Retourne la dernière décision de sélection du modèle de production."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT decision_id, decided_at, action, winner_run_id, winner_model_name,
                       winner_version, previous_version, val_pr_auc, val_recall, val_fp,
                       inference_ms, exact_explainability, reason, settings_version
                FROM model_decisions
                ORDER BY decision_id DESC
                LIMIT 1;
                """
            )
            row = cur.fetchone()
        return dict(row) if row is not None else None
    except Exception:
        if not conn.autocommit:
            conn.rollback()
        return None


def get_active_settings(conn) -> Optional[Dict[str, Any]]:
    """Dernière version des seuils dans model_settings (None si la table est vide)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, low_threshold, high_threshold, author, reason, created_at
            FROM model_settings ORDER BY version DESC LIMIT 1;
            """
        )
        row = cur.fetchone()
    return dict(row) if row is not None else None


# --- Authentification, mots de passe scrypt et utilisateurs -----------------
def validate_password_policy(password: str) -> None:
    """Exige au moins 12 caractères pour tout nouveau mot de passe."""
    if not isinstance(password, str) or len(password) < MIN_PASSWORD_LENGTH:
        raise ValueError(f"Le mot de passe doit contenir au moins {MIN_PASSWORD_LENGTH} caractères.")


def hash_password(password: str) -> str:
    """Hache un mot de passe avec hashlib.scrypt (sel aléatoire 16 octets)."""
    salt = os.urandom(16)
    dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32)
    return f"scrypt${salt.hex()}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Vérifie un mot de passe en temps constant contre un condensat scrypt."""
    try:
        algo, salt_hex, dk_hex = stored_hash.split("$", 2)
        if algo != "scrypt":
            return False
        salt = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(dk_hex)
        dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=len(expected))
        return hmac.compare_digest(dk, expected)
    except Exception:
        return False


def create_user(
    conn,
    *,
    login: str,
    password: str,
    role: str,
    must_change_password: bool = False,
) -> Dict[str, Any]:
    """Crée un compte utilisateur ('analyst' ou 'admin')."""
    clean_login = (login or "").strip()
    if not clean_login:
        raise ValueError("Le login est obligatoire.")
    if role not in ALL_ROLES:
        raise ValueError(f"Rôle invalide : {role!r} (autorisés : {list(ALL_ROLES)}).")
    validate_password_policy(password)
    pw_hash = hash_password(password)
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO analysts (login, role, password_hash, active, must_change_password)
                VALUES (%s, %s, %s, TRUE, %s)
                RETURNING analyst_id, login, role, active, must_change_password, created_at;
                """,
                (clean_login, role, pw_hash, bool(must_change_password)),
            )
            return dict(cur.fetchone())


def get_user_by_id(conn, analyst_id: int) -> Optional[Dict[str, Any]]:
    """Retourne un utilisateur sans son condensat de mot de passe."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT analyst_id, login, role, active, must_change_password,
                   failed_attempts, locked_until, created_at
            FROM analysts WHERE analyst_id = %s;
            """,
            (int(analyst_id),),
        )
        row = cur.fetchone()
    return dict(row) if row is not None else None


def authenticate_user(conn, *, login: str, password: str) -> Dict[str, Any]:
    """Authentifie un utilisateur (scrypt, verrouillage 15 min après 5 échecs, compte actif requis)."""
    clean_login = (login or "").strip()
    invalid_msg = "Identifiant ou mot de passe invalide."
    auth_error: Optional[Exception] = None
    user_payload: Optional[Dict[str, Any]] = None

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT analyst_id, login, role, password_hash, active,
                       must_change_password, failed_attempts, locked_until,
                       (locked_until IS NOT NULL AND locked_until > NOW()) AS is_locked
                FROM analysts WHERE login = %s FOR UPDATE;
                """,
                (clean_login,),
            )
            row = cur.fetchone()
            if row is None:
                # Temps constant factice
                hashlib.scrypt(b"dummy", salt=b"0" * 16, n=16384, r=8, p=1, dklen=32)
                auth_error = AuthenticationError(invalid_msg)
            elif not row["active"]:
                auth_error = AccountDisabledError("Compte désactivé.")
            elif row["is_locked"]:
                auth_error = AccountLockedError(
                    f"Compte temporairement verrouillé pendant {LOCKOUT_MINUTES} minutes après {MAX_FAILED_ATTEMPTS} échecs."
                )
            elif not verify_password(password or "", row["password_hash"]):
                new_fails = int(row["failed_attempts"]) + 1
                if new_fails >= MAX_FAILED_ATTEMPTS:
                    cur.execute(
                        """
                        UPDATE analysts
                        SET failed_attempts = %s,
                            locked_until = NOW() + (%s * INTERVAL '1 minute')
                        WHERE analyst_id = %s;
                        """,
                        (new_fails, LOCKOUT_MINUTES, row["analyst_id"]),
                    )
                else:
                    cur.execute(
                        "UPDATE analysts SET failed_attempts = %s WHERE analyst_id = %s;",
                        (new_fails, row["analyst_id"]),
                    )
                auth_error = AuthenticationError(invalid_msg)
            else:
                cur.execute(
                    "UPDATE analysts SET failed_attempts = 0, locked_until = NULL WHERE analyst_id = %s;",
                    (row["analyst_id"],),
                )
                user_payload = {
                    "analyst_id": int(row["analyst_id"]),
                    "login": row["login"],
                    "role": row["role"],
                    "active": bool(row["active"]),
                    "must_change_password": bool(row["must_change_password"]),
                }

    if auth_error is not None:
        raise auth_error
    return user_payload


def change_user_password(
    conn,
    *,
    analyst_id: int,
    current_password: Optional[str],
    new_password: str,
    require_current: bool = True,
) -> Dict[str, Any]:
    """Change le mot de passe (>= 12 caractères) et lève must_change_password."""
    validate_password_policy(new_password)
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                "SELECT analyst_id, password_hash, active FROM analysts WHERE analyst_id = %s FOR UPDATE;",
                (int(analyst_id),),
            )
            row = cur.fetchone()
            if row is None:
                raise AlertNotFoundError("Utilisateur introuvable.")
            if not row["active"]:
                raise AccountDisabledError("Compte désactivé.")
            if require_current and not verify_password(current_password or "", row["password_hash"]):
                raise AuthenticationError("Mot de passe actuel incorrect.")
            new_hash = hash_password(new_password)
            cur.execute(
                """
                UPDATE analysts
                SET password_hash = %s, must_change_password = FALSE, failed_attempts = 0, locked_until = NULL
                WHERE analyst_id = %s
                RETURNING analyst_id, login, role, active, must_change_password;
                """,
                (new_hash, int(analyst_id)),
            )
            return dict(cur.fetchone())


def list_users(conn) -> List[Dict[str, Any]]:
    """Liste tous les comptes (sans jamais exposer password_hash)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT analyst_id, login, role, active, must_change_password,
                   failed_attempts, locked_until, created_at
            FROM analysts ORDER BY analyst_id ASC;
            """
        )
        return [dict(r) for r in cur.fetchall()]


def update_user_admin(
    conn,
    *,
    target_analyst_id: int,
    active: Optional[bool] = None,
    role: Optional[str] = None,
    reset_password: Optional[str] = None,
) -> Dict[str, Any]:
    """Met à jour un compte (activation, rôle, réinitialisation avec changement obligatoire)."""
    if role is not None and role not in ALL_ROLES:
        raise ValueError(f"Rôle invalide : {role!r} (autorisés : {list(ALL_ROLES)}).")
    if reset_password is not None:
        validate_password_policy(reset_password)
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT analyst_id FROM analysts WHERE analyst_id = %s FOR UPDATE;", (int(target_analyst_id),))
            if cur.fetchone() is None:
                raise AlertNotFoundError("Utilisateur introuvable.")
            if active is not None:
                cur.execute(
                    "UPDATE analysts SET active = %s WHERE analyst_id = %s;",
                    (bool(active), int(target_analyst_id)),
                )
            if role is not None:
                cur.execute(
                    "UPDATE analysts SET role = %s WHERE analyst_id = %s;",
                    (role, int(target_analyst_id)),
                )
            if reset_password is not None:
                cur.execute(
                    """
                    UPDATE analysts
                    SET password_hash = %s, must_change_password = TRUE,
                        failed_attempts = 0, locked_until = NULL
                    WHERE analyst_id = %s;
                    """,
                    (hash_password(reset_password), int(target_analyst_id)),
                )
    return get_user_by_id(conn, int(target_analyst_id))


# --- Journal d'accès RGPD (access_log) --------------------------------------
def log_access(
    conn,
    *,
    analyst_id: Optional[int],
    action: str,
    resource: str,
    result: str,
) -> None:
    """Enregistre un accès dans access_log ('autorisé' ou 'refusé'), sans secret ni IP complète."""
    if result not in ("autorisé", "refusé"):
        raise ValueError(f"Résultat access_log invalide : {result!r}")
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO access_log (analyst_id, action, resource, result)
                VALUES (%s, %s, %s, %s);
                """,
                (analyst_id, action, resource, result),
            )


def list_access_logs(conn, limit: int = 200) -> List[Dict[str, Any]]:
    """Retourne les entrées récentes de access_log."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT l.log_id, l.analyst_id, a.login, l.action, l.resource, l.result, l.created_at
            FROM access_log l
            LEFT JOIN analysts a ON a.analyst_id = l.analyst_id
            ORDER BY l.created_at DESC, l.log_id DESC
            LIMIT %s;
            """,
            (int(limit),),
        )
        return [dict(r) for r in cur.fetchall()]


# --- Autorisation par objet sur les alertes, stats et historique ------------
def list_alerts_for_actor(
    conn,
    *,
    actor_login: str,
    actor_role: str,
    status: Optional[str] = None,
    decision: Optional[str] = None,
    analyst_filter: Optional[str] = None,
    limit: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Liste les alertes visibles selon le rôle (analyste : non attribuées + les siennes)."""
    if status is not None and status not in ALL_STATUSES:
        raise ValueError(f"Statut inconnu : {status!r}")
    if decision is not None and decision not in ALERT_DECISIONS:
        raise ValueError(f"Décision inconnue : {decision!r}")

    clauses, params = [], []
    if actor_role != "admin":
        clauses.append("(analyst IS NULL OR analyst = %s)")
        params.append(actor_login)
    elif analyst_filter is not None:
        clauses.append("analyst = %s")
        params.append(analyst_filter)

    if status is not None:
        clauses.append("status = %s")
        params.append(status)
    if decision is not None:
        clauses.append("decision = %s")
        params.append(decision)

    sql = f"SELECT {ALERT_COLUMNS} FROM alerts"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += f" ORDER BY {QUEUE_ORDER_SQL}"
    if limit is not None:
        sql += " LIMIT %s"
        params.append(int(limit))
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def get_alert_for_actor(conn, alert_id: int, *, actor_login: str, actor_role: str) -> Dict[str, Any]:
    """Retourne l'alerte si autorisée ; lève AlertNotFoundError (404) pour l'alerte d'un autre analyste."""
    alert = get_alert(conn, alert_id)
    if actor_role != "admin" and alert["analyst"] not in (None, actor_login):
        raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
    return alert


def get_history_for_actor(conn, alert_id: int, *, actor_login: str, actor_role: str) -> List[Dict[str, Any]]:
    """Historique d'une alerte après contrôle d'accès objet."""
    get_alert_for_actor(conn, alert_id, actor_login=actor_login, actor_role=actor_role)
    return get_history(conn, alert_id)


def take_alert_for_analyst(
    conn,
    alert_id: int,
    *,
    actor_login: str,
    source: str = "api",
    comment: Optional[str] = None,
) -> Dict[str, Any]:
    """Un analyste prend une alerte non attribuée (nouvelle -> en_cours)."""
    with conn.cursor() as cur:
        cur.execute("SELECT analyst FROM alerts WHERE alert_id = %s;", (alert_id,))
        row = cur.fetchone()
    if row is None:
        raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
    if row["analyst"] is not None and row["analyst"] != actor_login:
        raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
    return take_alert(conn, alert_id, actor_login, source=source, comment=comment)


def _create_escalation_and_notifications(
    cur,
    *,
    alert_id: int,
    reported_by: int,
    reason: str,
    comment: Optional[str],
) -> int:
    """Crée l'escalation, son événement initial et notifie tous les administrateurs actifs."""
    cur.execute(
        """
        INSERT INTO escalations (alert_id, reported_by, reason, comment, status)
        VALUES (%s, %s, %s, %s, 'reçue')
        ON CONFLICT (alert_id) DO UPDATE
            SET reason = EXCLUDED.reason,
                comment = COALESCE(EXCLUDED.comment, escalations.comment)
        RETURNING escalation_id;
        """,
        (int(alert_id), int(reported_by), reason, comment),
    )
    esc_id = int(cur.fetchone()["escalation_id"])
    cur.execute(
        """
        INSERT INTO escalation_events (escalation_id, actor_analyst_id, action, old_status, new_status, details)
        VALUES (%s, %s, %s, NULL, 'reçue', CAST(%s AS JSONB));
        """,
        (esc_id, int(reported_by), f"créée ({reason})", json.dumps({"comment": comment})),
    )
    cur.execute("SELECT analyst_id FROM analysts WHERE role = 'admin' AND active = TRUE;")
    admins = cur.fetchall()
    for adm in admins:
        cur.execute(
            """
            INSERT INTO notifications (recipient_analyst_id, escalation_id, type)
            VALUES (%s, %s, %s);
            """,
            (int(adm["analyst_id"]), esc_id, reason),
        )
    return esc_id


def confirm_alert_with_escalation(
    conn,
    alert_id: int,
    *,
    analyst_id: int,
    analyst_login: str,
    source: str = "api",
    comment: Optional[str] = None,
) -> Dict[str, Any]:
    """Confirme une fraude et crée automatiquement escalation + notifications admin dans la même transaction."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT status, analyst FROM alerts WHERE alert_id = %s FOR UPDATE;", (alert_id,))
            row = cur.fetchone()
            if row is None or row["analyst"] != analyst_login:
                raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
            old_status = row["status"]
            check_transition(old_status, STATUS_CONFIRMED)
            cur.execute(
                """
                UPDATE alerts
                SET status = %s, verdict = %s, verdict_at = NOW(),
                    comment = COALESCE(%s, comment), escalated = TRUE
                WHERE alert_id = %s;
                """,
                (STATUS_CONFIRMED, VERDICT_BY_STATUS[STATUS_CONFIRMED], comment, alert_id),
            )
            _log_event(cur, alert_id, old_status, STATUS_CONFIRMED, analyst_login, source, comment)
            esc_id = _create_escalation_and_notifications(
                cur,
                alert_id=alert_id,
                reported_by=analyst_id,
                reason="fraude_confirmée",
                comment=comment,
            )
    alert = get_alert(conn, alert_id)
    alert["escalation_id"] = esc_id
    return alert


def reject_alert_for_analyst(
    conn,
    alert_id: int,
    *,
    analyst_login: str,
    comment: str,
    source: str = "api",
) -> Dict[str, Any]:
    """Rejette une alerte en_cours appartenant à l'analyste."""
    with conn.cursor() as cur:
        cur.execute("SELECT analyst FROM alerts WHERE alert_id = %s;", (alert_id,))
        row = cur.fetchone()
    if row is None or row["analyst"] != analyst_login:
        raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
    return reject_alert(conn, alert_id, comment=comment, source=source, analyst=analyst_login)


def escalate_alert_manual(
    conn,
    alert_id: int,
    *,
    analyst_id: int,
    analyst_login: str,
    comment: str,
) -> Dict[str, Any]:
    """Signalement manuel sur une alerte en_cours : alerts.escalated=TRUE sans changer status."""
    if not comment or not comment.strip():
        raise EscalationError("Un commentaire est obligatoire pour signaler une alerte.")
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT status, analyst FROM alerts WHERE alert_id = %s FOR UPDATE;", (alert_id,))
            row = cur.fetchone()
            if row is None or row["analyst"] != analyst_login:
                raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
            if row["status"] != STATUS_IN_PROGRESS:
                raise InvalidTransitionError("Le signalement manuel n'est autorisé que sur une alerte en_cours.")
            cur.execute("UPDATE alerts SET escalated = TRUE WHERE alert_id = %s;", (alert_id,))
            esc_id = _create_escalation_and_notifications(
                cur,
                alert_id=alert_id,
                reported_by=analyst_id,
                reason="signalement_manuel",
                comment=comment.strip(),
            )
    return {"escalation_id": esc_id, "alert_id": int(alert_id), "reason": "signalement_manuel", "status": "reçue"}


def reassign_alert_admin(
    conn,
    alert_id: int,
    *,
    new_analyst: str,
    admin_login: str,
    comment: Optional[str] = None,
) -> Dict[str, Any]:
    """Réaffecte une alerte à un autre analyste actif et journalise dans alert_events."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT login, active FROM analysts WHERE login = %s;", (new_analyst,))
            target = cur.fetchone()
            if target is None or not target["active"]:
                raise AlertError(f"Analyste cible invalide ou désactivé : {new_analyst!r}")
            cur.execute("SELECT status, analyst FROM alerts WHERE alert_id = %s FOR UPDATE;", (alert_id,))
            row = cur.fetchone()
            if row is None:
                raise AlertNotFoundError(f"Alerte {alert_id} introuvable.")
            old_status = row["status"]
            new_status = STATUS_IN_PROGRESS if old_status == STATUS_NEW else old_status
            cur.execute(
                "UPDATE alerts SET analyst = %s, status = %s WHERE alert_id = %s;",
                (new_analyst, new_status, alert_id),
            )
            note = f"Réaffectation ({row['analyst']} -> {new_analyst}) par {admin_login}" + (
                f" : {comment}" if comment else ""
            )
            _log_event(cur, alert_id, old_status, new_status, admin_login, "api_admin", note)
    return get_alert(conn, alert_id)


def get_stats_for_analyst(conn, analyst_login: str) -> Dict[str, Any]:
    """Statistiques personnelles d'un analyste uniquement."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE status = %s) AS en_cours,
                COUNT(*) FILTER (WHERE status = %s) AS confirmees,
                COUNT(*) FILTER (WHERE status = %s) AS rejetees,
                COUNT(*) FILTER (WHERE escalated = TRUE) AS escaladees
            FROM alerts WHERE analyst = %s;
            """,
            (STATUS_IN_PROGRESS, STATUS_CONFIRMED, STATUS_REJECTED, analyst_login),
        )
        counts = dict(cur.fetchone())
        cur.execute(
            """
            SELECT AVG(EXTRACT(EPOCH FROM (a.verdict_at - e.taken_at))) AS avg_s
            FROM alerts a
            JOIN (SELECT alert_id, MIN(created_at) AS taken_at FROM alert_events
                  WHERE new_status = %s GROUP BY alert_id) e ON e.alert_id = a.alert_id
            WHERE a.analyst = %s AND a.verdict_at IS NOT NULL;
            """,
            (STATUS_IN_PROGRESS, analyst_login),
        )
        r = cur.fetchone()
        counts["avg_handling_seconds"] = None if r["avg_s"] is None else float(r["avg_s"])
    return counts


def list_events_for_analyst(conn, analyst_login: str, limit: int = 200) -> List[Dict[str, Any]]:
    """Historique des actions de l'analyste connecté uniquement."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT e.event_id, e.alert_id, e.old_status, e.new_status, e.analyst, e.source, e.created_at, e.comment
            FROM alert_events e
            JOIN alerts a ON a.alert_id = e.alert_id
            WHERE e.analyst = %s OR a.analyst = %s
            ORDER BY e.created_at DESC, e.event_id DESC
            LIMIT %s;
            """,
            (analyst_login, analyst_login, int(limit)),
        )
        return [dict(r) for r in cur.fetchall()]


# --- Signalements (escalations) & notifications ------------------------------
def list_escalations_for_analyst(conn, analyst_id: int) -> List[Dict[str, Any]]:
    """L'analyste ne voit que le statut et la décision de SES signalements."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT e.escalation_id, e.alert_id, e.reason, e.status, e.admin_decision,
                   e.created_at, e.handled_at, a.transaction_id, a.amount
            FROM escalations e
            JOIN alerts a ON a.alert_id = e.alert_id
            WHERE e.reported_by = %s
            ORDER BY e.created_at DESC, e.escalation_id DESC;
            """,
            (int(analyst_id),),
        )
        return [dict(r) for r in cur.fetchall()]


def list_escalations_admin(conn, status: Optional[str] = None) -> List[Dict[str, Any]]:
    """Liste complète des signalements pour l'administrateur."""
    if status is not None and status not in ESCALATION_STATUSES:
        raise ValueError(f"Statut escalation invalide : {status!r}")
    sql = """
        SELECT e.escalation_id, e.alert_id, e.reported_by, rep.login AS reported_by_login,
               e.reason, e.comment, e.status, e.handled_by, h.login AS handled_by_login,
               e.admin_decision, e.admin_comment, e.created_at, e.handled_at,
               a.transaction_id, a.customer_pseudo_id, a.type, a.amount, a.score
        FROM escalations e
        JOIN analysts rep ON rep.analyst_id = e.reported_by
        LEFT JOIN analysts h ON h.analyst_id = e.handled_by
        JOIN alerts a ON a.alert_id = e.alert_id
    """
    params: List[Any] = []
    if status is not None:
        sql += " WHERE e.status = %s"
        params.append(status)
    sql += " ORDER BY e.created_at DESC, e.escalation_id DESC;"
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def take_escalation_admin(conn, escalation_id: int, *, admin_id: int) -> Dict[str, Any]:
    """Prise en charge d'un signalement par un admin (reçue -> en_traitement)."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM escalations WHERE escalation_id = %s FOR UPDATE;", (int(escalation_id),))
            row = cur.fetchone()
            if row is None:
                raise AlertNotFoundError(f"Signalement {escalation_id} introuvable.")
            if row["status"] != "reçue":
                raise InvalidTransitionError(f"Impossible de prendre en charge un signalement au statut {row['status']!r}.")
            cur.execute(
                "UPDATE escalations SET status = 'en_traitement', handled_by = %s WHERE escalation_id = %s;",
                (int(admin_id), int(escalation_id)),
            )
            cur.execute(
                """
                INSERT INTO escalation_events (escalation_id, actor_analyst_id, action, old_status, new_status)
                VALUES (%s, %s, 'prise_en_charge', 'reçue', 'en_traitement');
                """,
                (int(escalation_id), int(admin_id)),
            )
            cur.execute(
                "UPDATE notifications SET read_at = COALESCE(read_at, NOW()) WHERE escalation_id = %s AND recipient_analyst_id = %s;",
                (int(escalation_id), int(admin_id)),
            )
    return [e for e in list_escalations_admin(conn) if e["escalation_id"] == int(escalation_id)][0]


def handle_escalation_admin(
    conn,
    escalation_id: int,
    *,
    admin_id: int,
    admin_decision: str,
    admin_comment: str,
) -> Dict[str, Any]:
    """Traite un signalement avec décision et commentaire obligatoires (statut -> traitée)."""
    if admin_decision not in ADMIN_DECISIONS:
        raise ValueError(f"Décision admin invalide : {admin_decision!r} (autorisées : {list(ADMIN_DECISIONS)}).")
    if not admin_comment or not admin_comment.strip():
        raise EscalationError("Un commentaire administrateur est obligatoire.")
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM escalations WHERE escalation_id = %s FOR UPDATE;", (int(escalation_id),))
            row = cur.fetchone()
            if row is None:
                raise AlertNotFoundError(f"Signalement {escalation_id} introuvable.")
            old_status = row["status"]
            if old_status == "traitée":
                raise InvalidTransitionError("Ce signalement est déjà traité.")
            cur.execute(
                """
                UPDATE escalations
                SET status = 'traitée', handled_by = %s, admin_decision = %s,
                    admin_comment = %s, handled_at = NOW()
                WHERE escalation_id = %s;
                """,
                (int(admin_id), admin_decision, admin_comment.strip(), int(escalation_id)),
            )
            cur.execute(
                """
                INSERT INTO escalation_events (escalation_id, actor_analyst_id, action, old_status, new_status, details)
                VALUES (%s, %s, 'traitement', %s, 'traitée', CAST(%s AS JSONB));
                """,
                (int(escalation_id), int(admin_id), old_status, json.dumps({"admin_decision": admin_decision})),
            )
            cur.execute(
                "UPDATE notifications SET read_at = COALESCE(read_at, NOW()) WHERE escalation_id = %s;",
                (int(escalation_id),),
            )
    return [e for e in list_escalations_admin(conn) if e["escalation_id"] == int(escalation_id)][0]


def count_unread_notifications(conn, admin_id: int) -> int:
    """Compte les notifications non lues d'un administrateur."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) AS cnt FROM notifications WHERE recipient_analyst_id = %s AND read_at IS NULL;",
            (int(admin_id),),
        )
        return int(cur.fetchone()["cnt"])


def list_notifications_admin(conn, admin_id: int, unread_only: bool = False) -> List[Dict[str, Any]]:
    """Liste les notifications d'un administrateur (escalades et dérives)."""
    sql = """
        SELECT n.notification_id, n.escalation_id, n.drift_report_id, n.type, n.created_at, n.read_at,
               e.alert_id, e.status AS escalation_status, e.reason
        FROM notifications n
        LEFT JOIN escalations e ON e.escalation_id = n.escalation_id
        WHERE n.recipient_analyst_id = %s
    """
    if unread_only:
        sql += " AND n.read_at IS NULL"
    sql += " ORDER BY n.created_at DESC, n.notification_id DESC;"
    with conn.cursor() as cur:
        cur.execute(sql, (int(admin_id),))
        return [dict(r) for r in cur.fetchall()]


# --- Seuils et simulation de capacité ---------------------------------------
def simulate_thresholds_capacity(
    conn,
    *,
    low_threshold: float,
    high_threshold: float,
    analyst_count: int = 2,
    alerts_per_analyst_day: int = 30,
) -> Dict[str, Any]:
    """Simule le volume d'alertes sur les scores stockés par rapport à la capacité de l'équipe."""
    if not (0.0 < low_threshold <= high_threshold < 1.0):
        raise ValueError("Les seuils doivent vérifier 0 < low_threshold <= high_threshold < 1.")
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) AS total_alerts_stored,
                COUNT(*) FILTER (WHERE score >= %s AND score < %s) AS sim_verify,
                COUNT(*) FILTER (WHERE score >= %s) AS sim_block
            FROM alerts;
            """,
            (float(low_threshold), float(high_threshold), float(high_threshold)),
        )
        row = dict(cur.fetchone())
    daily_capacity = int(analyst_count) * int(alerts_per_analyst_day)
    sim_total = int(row["sim_verify"]) + int(row["sim_block"])
    return {
        "low_threshold": float(low_threshold),
        "high_threshold": float(high_threshold),
        "analyst_count": int(analyst_count),
        "alerts_per_analyst_day": int(alerts_per_analyst_day),
        "daily_team_capacity": daily_capacity,
        "total_alerts_stored": int(row["total_alerts_stored"]),
        "simulated_verify_count": int(row["sim_verify"]),
        "simulated_block_count": int(row["sim_block"]),
        "simulated_total_alerts": sim_total,
        "load_ratio": round(sim_total / daily_capacity, 3) if daily_capacity > 0 else None,
    }


def apply_threshold_settings(
    conn,
    *,
    low_threshold: float,
    high_threshold: float,
    author: str,
    reason: str,
) -> Dict[str, Any]:
    """Enregistre une nouvelle version de seuils dans model_settings avec motif obligatoire."""
    if not (0.0 < low_threshold <= high_threshold < 1.0):
        raise ValueError("Les seuils doivent vérifier 0 < low_threshold <= high_threshold < 1.")
    if not reason or not reason.strip():
        raise ValueError("Un motif est obligatoire pour modifier les seuils.")
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("LOCK TABLE model_settings IN SHARE ROW EXCLUSIVE MODE;")
            cur.execute("SELECT COALESCE(MAX(version), 0) + 1 AS next_version FROM model_settings;")
            next_version = int(cur.fetchone()["next_version"])
            cur.execute(
                """
                INSERT INTO model_settings (version, low_threshold, high_threshold, author, reason)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING version, low_threshold, high_threshold, author, reason, created_at;
                """,
                (next_version, float(low_threshold), float(high_threshold), author, reason.strip()),
            )
            return dict(cur.fetchone())


# --- Surveillance de la dérive (Evidently) ----------------------------------
def record_drift_report_with_notifications(
    conn,
    *,
    window_label: str,
    reference_window: str,
    drifted_share: float,
    dataset_drift: bool,
    score_drift: bool,
    score_drift_p_value: Optional[float],
    drifted_features_count: int,
    total_features_count: int,
    report_path: str,
    mlflow_run_id: Optional[str],
    details: Optional[Dict[str, Any]] = None,
    notify_admins: bool = False,
) -> Dict[str, Any]:
    """Enregistre un rapport de dérive et notifie chaque admin actif dans la même transaction."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO drift_reports (
                    window_label, reference_window, drifted_share, dataset_drift,
                    score_drift, score_drift_p_value, drifted_features_count,
                    total_features_count, report_path, mlflow_run_id, details
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CAST(%s AS JSONB))
                RETURNING report_id, created_at;
                """,
                (
                    window_label,
                    reference_window,
                    float(drifted_share),
                    bool(dataset_drift),
                    bool(score_drift),
                    score_drift_p_value,
                    int(drifted_features_count),
                    int(total_features_count),
                    report_path,
                    mlflow_run_id,
                    json.dumps(details or {}, ensure_ascii=False),
                ),
            )
            rep_row = cur.fetchone()
            report_id = int(rep_row["report_id"])
            notif_count = 0
            if notify_admins:
                cur.execute("SELECT analyst_id FROM analysts WHERE role = 'admin' AND active = TRUE;")
                admins = cur.fetchall()
                for adm in admins:
                    cur.execute(
                        """
                        INSERT INTO notifications (recipient_analyst_id, escalation_id, drift_report_id, type)
                        VALUES (%s, NULL, %s, 'dérive');
                        """,
                        (int(adm["analyst_id"]), report_id),
                    )
                    notif_count += 1
    return {"report_id": report_id, "created_at": rep_row["created_at"], "notifications_created": notif_count}


def list_drift_reports(conn, limit: int = 50) -> List[Dict[str, Any]]:
    """Liste les rapports de dérive les plus récents."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT report_id, window_label, reference_window, drifted_share,
                   dataset_drift, score_drift, score_drift_p_value,
                   drifted_features_count, total_features_count,
                   report_path, mlflow_run_id, created_at
            FROM drift_reports
            ORDER BY created_at DESC, report_id DESC
            LIMIT %s;
            """,
            (int(limit),),
        )
        return [dict(r) for r in cur.fetchall()]


def list_catalog(
    conn,
    *,
    layer: Optional[str] = None,
    pii_classification: Optional[str] = None,
) -> Dict[str, Any]:
    """Retourne les tables et colonnes du catalogue léger (avec filtres optionnels)."""
    with conn.cursor() as cur:
        t_clauses: List[str] = []
        t_params: List[Any] = []
        if layer:
            t_clauses.append("layer = %s")
            t_params.append(layer)
        t_where = f"WHERE {' AND '.join(t_clauses)}" if t_clauses else ""
        cur.execute(
            f"""
            SELECT storage_kind, layer, table_name, location, row_count,
                   last_updated_at, description, lineage_upstream, lineage_downstream, scanned_at
            FROM catalog_tables
            {t_where}
            ORDER BY layer, table_name;
            """,
            tuple(t_params),
        )
        tables = [dict(r) for r in cur.fetchall()]
        allowed_tables = {t["table_name"] for t in tables}

        c_clauses: List[str] = []
        c_params: List[Any] = []
        if pii_classification:
            c_clauses.append("c.pii_classification = %s")
            c_params.append(pii_classification)
        if layer:
            c_clauses.append("t.layer = %s")
            c_params.append(layer)
        c_where = f"WHERE {' AND '.join(c_clauses)}" if c_clauses else ""
        cur.execute(
            f"""
            SELECT c.table_name, t.layer, t.storage_kind, c.column_name,
                   c.data_type, c.pii_classification, c.description
            FROM catalog_columns c
            JOIN catalog_tables t ON t.table_name = c.table_name
            {c_where}
            ORDER BY c.table_name, c.column_id;
            """,
            tuple(c_params),
        )
        columns = [dict(r) for r in cur.fetchall() if (not layer or r["table_name"] in allowed_tables)]

    return {
        "openmetadata_deployed": False,
        "note": "OpenMetadata n'est pas déployé ; catalogue léger généré automatiquement.",
        "tables": tables,
        "columns": columns,
    }


def list_governance_events(conn, limit: int = 100) -> List[Dict[str, Any]]:
    """Liste les événements de gouvernance RGPD les plus récents (sans PII)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT event_id, event_type, actor, mode, target_hash,
                   affected_counts, details, created_at
            FROM governance_events
            ORDER BY created_at DESC, event_id DESC
            LIMIT %s;
            """,
            (int(limit),),
        )
        return [dict(r) for r in cur.fetchall()]


def get_system_status_snapshot(conn) -> Dict[str, Any]:
    """Agrège l'état opérationnel PostgreSQL pour la page admin 'État du système'."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE status = 'nouvelle') AS nouvelles,
                COUNT(*) FILTER (WHERE status = 'en_cours') AS en_cours,
                COUNT(*) FILTER (WHERE status IN ('nouvelle', 'en_cours')) AS total_en_attente
            FROM alerts;
            """
        )
        pending = dict(cur.fetchone() or {"nouvelles": 0, "en_cours": 0, "total_en_attente": 0})

        cur.execute(
            """
            SELECT run_id, step_name, status, started_at, finished_at, rows_processed, error_message
            FROM batch_runs
            ORDER BY started_at DESC, run_id DESC
            LIMIT 12;
            """
        )
        dag_runs = [dict(r) for r in cur.fetchall()]

        cur.execute(
            """
            SELECT metric_id, batch_id, topic, model_version, model_alias,
                   settings_version, rows_scored, alerts_created,
                   throughput_tps, alert_latency_median_ms, alert_latency_p95_ms,
                   kafka_lag, recorded_at
            FROM pipeline_metrics
            ORDER BY recorded_at DESC, metric_id DESC
            LIMIT 1;
            """
        )
        pm_row = cur.fetchone()
        latest_metric = dict(pm_row) if pm_row else None

    active_settings = get_active_settings(conn)
    latest_decision = get_latest_model_decision(conn)
    drift_list = list_drift_reports(conn, limit=1)
    latest_drift = drift_list[0] if drift_list else None

    return {
        "pending_alerts": {
            "nouvelle": int(pending.get("nouvelles") or 0),
            "en_cours": int(pending.get("en_cours") or 0),
            "total_en_attente": int(pending.get("total_en_attente") or 0),
        },
        "active_settings": active_settings,
        "latest_decision": latest_decision,
        "latest_batch_runs": dag_runs,
        "latest_drift": latest_drift,
        "fast_path_metric": latest_metric,
    }
