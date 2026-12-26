"""Tests du service d'alertes FraudLens (src/alerts/service.py).

Base utilisée : base de TEST séparée (fixture `migrated_conn` de conftest.py,
POSTGRES_TEST_DB ou "<POSTGRES_DB>_test"), jamais la base de développement.
"""

import pytest

from src.alerts import service
from src.common.db import get_dev_dbname


def _sample_rows():
    return [
        # Doit être ignorée ("laisser passer")
        {
            "transaction_id": 1001,
            "customer_pseudo_id": "0" * 64,
            "type": "PAYMENT",
            "amount": 50.0,
            "score": 0.01,
            "decision": service.DECISION_PASS,
            "model_version": "2",
            "settings_version": 1,
        },
        # Vérifier, score 0.990, montant 2000
        {
            "transaction_id": 1002,
            "customer_pseudo_id": "1" * 64,
            "type": "CASH_OUT",
            "amount": 2000.0,
            "score": 0.990,
            "decision": service.DECISION_VERIFY,
            "model_version": "2",
            "settings_version": 1,
        },
        # Bloquer, score 0.995, montant 1000
        {
            "transaction_id": 1003,
            "customer_pseudo_id": "2" * 64,
            "type": "TRANSFER",
            "amount": 1000.0,
            "score": 0.995,
            "decision": service.DECISION_BLOCK,
            "model_version": "2",
            "settings_version": 1,
        },
        # Bloquer, score 0.995, montant 5000 (doit passer avant 1003 car montant supérieur)
        {
            "transaction_id": 1004,
            "customer_pseudo_id": "3" * 64,
            "type": "TRANSFER",
            "amount": 5000.0,
            "score": 0.995,
            "decision": service.DECISION_BLOCK,
            "model_version": "2",
            "settings_version": 1,
        },
        # Bloquer, score 0.999, montant 100 (score max -> 1er de la file)
        {
            "transaction_id": 1005,
            "customer_pseudo_id": "4" * 64,
            "type": "CASH_OUT",
            "amount": 100.0,
            "score": 0.999,
            "decision": service.DECISION_BLOCK,
            "model_version": "2",
            "settings_version": 1,
        },
    ]


def test_alert_tests_use_separate_database(migrated_conn):
    """Vérifie que les tests d'alertes ne s'exécutent jamais sur la base de développement."""
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT current_database() AS db;")
        db = cur.fetchone()["db"]
    assert db != get_dev_dbname()


def test_queue_priority_pure_and_in_db(migrated_conn):
    """Priorité : bloquer avant vérifier, puis score décroissant, puis montant décroissant."""
    candidates = [r for r in _sample_rows() if service.is_alert_decision(r["decision"])]
    sorted_pure = service.sort_queue(candidates)
    assert [r["transaction_id"] for r in sorted_pure] == [1005, 1004, 1003, 1002]

    created = service.insert_alerts(migrated_conn, _sample_rows(), source="test")
    assert created == 4

    rows_db = service.list_alerts(migrated_conn)
    assert [r["transaction_id"] for r in rows_db] == [1005, 1004, 1003, 1002]
    assert [r["priority"] for r in rows_db] == [1, 1, 1, 2]
    assert all(r["settings_version"] == 1 for r in rows_db)


def test_insert_alerts_idempotent_and_logs_creation(migrated_conn):
    """Deux insertions pour les mêmes transaction_id ne créent aucun doublon ni événement en double."""
    first = service.insert_alerts(migrated_conn, _sample_rows(), source="scoring_job")
    second = service.insert_alerts(migrated_conn, _sample_rows(), source="backfill")

    assert first == 4
    assert second == 0
    assert service.count_alerts(migrated_conn) == 4

    events = service.list_events(migrated_conn)
    assert len(events) == 4
    assert all(e["old_status"] is None and e["new_status"] == service.STATUS_NEW for e in events)
    assert all(e["source"] == "scoring_job" for e in events)


def test_valid_transitions_and_audit_journal(migrated_conn):
    """Vérifie nouvelle -> en_cours -> confirmée / rejetée et le journal alert_events."""
    service.insert_alerts(migrated_conn, _sample_rows(), source="scoring_job")
    queue = service.list_alerts(migrated_conn)
    a1_id = queue[0]["alert_id"]
    a2_id = queue[1]["alert_id"]

    # Alerte 1 : prise puis confirmation
    taken1 = service.take_alert(migrated_conn, a1_id, "analyste_a", source="console")
    assert taken1["status"] == service.STATUS_IN_PROGRESS
    assert taken1["analyst"] == "analyste_a"

    conf1 = service.confirm_alert(migrated_conn, a1_id, source="console", comment="Fraude avérée")
    assert conf1["status"] == service.STATUS_CONFIRMED
    assert conf1["verdict"] == "fraude confirmée"
    assert conf1["verdict_at"] is not None

    # Alerte 2 : prise puis rejet avec commentaire obligatoire
    service.take_alert(migrated_conn, a2_id, "analyste_b", source="console")
    rej2 = service.reject_alert(migrated_conn, a2_id, comment="Faux positif client", source="console")
    assert rej2["status"] == service.STATUS_REJECTED
    assert rej2["verdict"] == "fausse alerte"

    hist1 = service.get_history(migrated_conn, a1_id)
    assert [(e["old_status"], e["new_status"], e["source"]) for e in hist1] == [
        (None, "nouvelle", "scoring_job"),
        ("nouvelle", "en_cours", "console"),
        ("en_cours", "confirmée", "console"),
    ]
    assert hist1[1]["analyst"] == "analyste_a"

    hist2 = service.get_history(migrated_conn, a2_id)
    assert [(e["old_status"], e["new_status"], e["source"]) for e in hist2] == [
        (None, "nouvelle", "scoring_job"),
        ("nouvelle", "en_cours", "console"),
        ("en_cours", "rejetée", "console"),
    ]
    assert all("comment" not in e for e in hist2)
    assert rej2["comment"] == "Faux positif client"

    stats = service.get_stats(migrated_conn)
    assert stats["total"] == 4
    assert stats["by_status"] == {"nouvelle": 2, "en_cours": 0, "confirmée": 1, "rejetée": 1}


def test_invalid_transitions_refused_without_logging(migrated_conn):
    """Refuse toute transition illégale sans écrire dans alert_events."""
    service.insert_alerts(migrated_conn, _sample_rows(), source="scoring_job")
    queue = service.list_alerts(migrated_conn)
    a_id = queue[0]["alert_id"]

    # nouvelle -> confirmée / rejetée interdites
    with pytest.raises(service.InvalidTransitionError):
        service.confirm_alert(migrated_conn, a_id, source="console")
    with pytest.raises(service.InvalidTransitionError):
        service.reject_alert(migrated_conn, a_id, comment="refus direct", source="console")

    # nouvelle -> en_cours valide, puis en_cours -> en_cours interdite
    service.take_alert(migrated_conn, a_id, "analyste_a", source="console")
    with pytest.raises(service.InvalidTransitionError):
        service.take_alert(migrated_conn, a_id, "analyste_b", source="console")

    # Rejet sans commentaire refusé
    with pytest.raises(service.AlertError):
        service.reject_alert(migrated_conn, a_id, comment="   ", source="console")

    # confirmée -> rejetée interdite
    service.confirm_alert(migrated_conn, a_id, source="console")
    with pytest.raises(service.InvalidTransitionError):
        service.reject_alert(migrated_conn, a_id, comment="trop tard", source="console")

    # Seuls les 3 événements valides existent pour cette alerte
    hist = service.get_history(migrated_conn, a_id)
    assert len(hist) == 3


def test_analyst_activity_and_history_isolation(migrated_conn):
    """Vérifie stats/me, history/me, délai réel et isolation stricte entre deux analystes."""
    alerts = [
        {
            "transaction_id": 9001 + i,
            "customer_pseudo_id": "a" * 64,
            "type": "TRANSFER",
            "amount": 15000.0 + i * 1000.0,
            "score": 0.91,
            "decision": service.DECISION_BLOCK,
            "model_version": "3",
            "settings_version": 2,
        }
        for i in range(4)
    ]
    service.insert_alerts(migrated_conn, alerts, source="streaming")
    rows = service.list_alerts(migrated_conn, status="nouvelle", limit=20)
    ids = [r["alert_id"] for r in rows if int(r["transaction_id"]) in {9001, 9002, 9003, 9004}]
    assert len(ids) == 4

    # Analyste A : 2 confirmées (avec délai réel) + 1 en_cours (exclue du taux de confirmation)
    for aid in ids[:2]:
        service.take_alert(migrated_conn, aid, "analyste_a", source="console")
        service.confirm_alert(migrated_conn, aid, comment="fraude avérée", source="console")
    service.take_alert(migrated_conn, ids[2], "analyste_a", source="console")

    # Analyste B : 1 rejetée
    service.take_alert(migrated_conn, ids[3], "analyste_b", source="console")
    service.reject_alert(migrated_conn, ids[3], comment="faux positif", source="console")

    stats_a = service.get_stats_for_analyst(migrated_conn, "analyste_a")
    assert stats_a["confirmees"] == 2
    assert stats_a["rejetees"] == 0
    assert stats_a["en_cours"] == 1
    assert stats_a["avg_handling_seconds"] is not None

    events_a = service.list_events_for_analyst(migrated_conn, "analyste_a")
    assert len(events_a) > 0
    assert all(ev["analyst"] == "analyste_a" for ev in events_a)
    dec_a = [ev for ev in events_a if ev["new_status"] in ("confirmée", "rejetée")]
    assert len(dec_a) == 2
    assert all(ev["amount"] is not None and ev["risk_decision"] == "bloquer simulé" for ev in dec_a)

    events_b = service.list_events_for_analyst(migrated_conn, "analyste_b")
    assert all(ev["analyst"] == "analyste_b" for ev in events_b)
    assert len([ev for ev in events_b if ev["new_status"] == "rejetée"]) == 1
