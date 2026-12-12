"""Tests des explications XGBoost pred_contribs et de scripts/reset_demo.py.

Les tests PostgreSQL utilisent uniquement la base de test séparée (fixture `migrated_conn`).
"""

import numpy as np
import pytest
import xgboost as xgb

from scripts.reset_demo import reset_app_mart_and_cdc, reset_demo_tables, validate_reset_preconditions
from src.alerts import service
from src.alerts.explain import (
    EXPLANATION_DISCLAIMER,
    compute_xgboost_explanations,
    format_explanation_text,
)
from src.common.db import get_dev_dbname


def test_pred_contribs_coherence_with_model_score():
    """Vérifie que sigmoïde(somme des contributions + base) restitue le score du modèle."""
    rng = np.random.default_rng(42)
    features = ["amount", "dest_balance_zero", "type_TRANSFER", "hour_of_day"]
    X = rng.normal(size=(40, len(features)))
    y = ((X[:, 0] + 1.5 * X[:, 1]) > 0.3).astype(int)

    clf = xgb.XGBClassifier(n_estimators=12, max_depth=3, random_state=42, eval_metric="logloss")
    clf.fit(X, y)

    scores = clf.predict_proba(X[:8])[:, 1]
    explanations, max_diff = compute_xgboost_explanations(
        model=clf,
        X=X[:8],
        active_features=features,
        scores=scores,
        row_contexts=[{"type": "TRANSFER", "amount": 5000.0, "step": 3}] * 8,
    )
    assert len(explanations) == 8
    assert max_diff < 1e-5
    for expl, s in zip(explanations, scores):
        assert len(expl["explanation"]["top_features"]) == 3
        assert abs(expl["explanation"]["reconstructed_score"] - float(s)) < 1e-5
        assert expl["explanation_text"].endswith(EXPLANATION_DISCLAIMER)


def test_explanation_text_three_handwritten_cases():
    """Vérifie le texte généré sur 3 cas écrits à la main (risk vs rassurant, unités monétaires)."""
    # Cas 1 : transfert de montant élevé avec solde destinataire nul ;
    # type_CASH_OUT < 0 est filtré des facteurs rassurants (variable de type d'opération).
    t1 = format_explanation_text(
        [
            {"feature": "amount", "value": 250000.0, "contribution": 2.1},
            {"feature": "dest_balance_zero", "value": 1.0, "contribution": 1.8},
            {"feature": "type_CASH_OUT", "value": 0.0, "contribution": -0.9},
        ],
        row_context={"type": "TRANSFER", "amount": 250000.0, "step": 14},
    )
    assert "Facteurs de risque :" in t1
    assert "Facteurs rassurants :" not in t1
    assert "montant élevé (250 000.00 unités monétaires) pour un transfert" in t1
    assert "solde destinataire nul" in t1
    assert "pas un " not in t1
    assert "€" not in t1
    assert t1.endswith(EXPLANATION_DISCLAIMER)

    # Cas 2 : plus de 3 facteurs de risque -> seuls les 3 principaux sont affichés
    t2 = format_explanation_text(
        [
            {"feature": "hour_of_day", "value": 3.0, "contribution": 1.2},
            {"feature": "orig_emptied", "value": 1.0, "contribution": 1.1},
            {"feature": "type_CASH_OUT", "value": 1.0, "contribution": 0.7},
            {"feature": "amount", "value": 42000.0, "contribution": 0.3},
        ],
        row_context={"type": "CASH_OUT", "amount": 42000.0, "step": 3},
    )
    assert "Facteurs de risque :" in t2
    assert "Facteurs rassurants :" not in t2
    assert "transaction à 3 h du matin" in t2
    assert "compte émetteur entièrement vidé" in t2
    assert "opération de type retrait d'espèces" in t2
    assert "42 000.00" not in t2
    assert t2.endswith(EXPLANATION_DISCLAIMER)

    # Cas 3 : écart de solde et ratio montant/solde + facteur rassurant
    t3 = format_explanation_text(
        [
            {"feature": "orig_balance_error", "value": 1500.5, "contribution": 0.8},
            {"feature": "amount_to_balance_ratio", "value": 1.0, "contribution": 0.6},
            {"feature": "dest_balance_zero", "value": 0.0, "contribution": -0.4},
        ],
        row_context={"type": "PAYMENT", "amount": 1500.5, "step": 10},
    )
    assert "Facteurs de risque :" in t3
    assert "écart de solde sur le compte émetteur (1 500.50 unités monétaires)" in t3
    assert "ratio montant/solde de 1.00" in t3
    assert "Facteurs rassurants : solde destinataire non nul" in t3
    assert "pas un " not in t3
    assert t3.endswith(EXPLANATION_DISCLAIMER)


def test_explain_rejects_label_leakage():
    """Refuse toute tentative d'inclure isFraud ou label_vrai dans les variables d'explication."""
    X = np.zeros((2, 2))
    clf = xgb.XGBClassifier(n_estimators=2, max_depth=1)
    clf.fit(np.array([[0.0, 0.0], [1.0, 1.0]]), np.array([0, 1]))

    for forbidden_col in ("isFraud", "label_vrai"):
        with pytest.raises(ValueError, match="anti-fuite"):
            compute_xgboost_explanations(
                model=clf,
                X=X,
                active_features=["amount", forbidden_col],
                scores=[0.5, 0.5],
            )


def test_reset_demo_refused_without_confirm_or_outside_dev():
    """reset_demo doit refuser sans --confirm ou lorsque ENVIRONMENT != 'dev'."""
    with pytest.raises(PermissionError, match="--confirm"):
        validate_reset_preconditions(confirm=False, environment="dev")

    for bad_env in (None, "", "prod", "staging", "test"):
        with pytest.raises(PermissionError, match="ENVIRONMENT=dev"):
            validate_reset_preconditions(confirm=True, environment=bad_env)


def test_reset_demo_clears_alerts_only_on_test_db(migrated_conn):
    """Vérifie que reset_demo vide alerts et alert_events mais garde analysts et model_settings."""
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT current_database() AS db;")
        assert cur.fetchone()["db"] != get_dev_dbname()

    with migrated_conn.transaction():
        with migrated_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO analysts (login, role, password_hash) VALUES ('admin1', 'admin', 'hash');"
            )
            cur.execute(
                "INSERT INTO model_settings (version, low_threshold, high_threshold, author, reason) "
                "VALUES (1, 0.9, 0.99, 'test', 'init');"
            )

    service.insert_alerts(
        migrated_conn,
        [{
            "transaction_id": 777001,
            "customer_pseudo_id": "a" * 64,
            "type": "TRANSFER",
            "amount": 1000.0,
            "score": 0.995,
            "decision": service.DECISION_BLOCK,
            "model_version": "2",
            "settings_version": 1,
        }],
        source="test",
    )
    assert service.count_alerts(migrated_conn) == 1
    assert len(service.list_events(migrated_conn)) == 1

    reset_demo_tables(migrated_conn, confirm=True, environment="dev")

    assert service.count_alerts(migrated_conn) == 0
    assert service.list_events(migrated_conn) == []
    with migrated_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS cnt FROM analysts;")
        assert cur.fetchone()["cnt"] == 1
        cur.execute("SELECT COUNT(*) AS cnt FROM model_settings;")
        assert cur.fetchone()["cnt"] == 1


def test_reset_app_mart_and_cdc_preserves_transaction_tables(pg_schema_conn, tmp_path):
    """reset_app_mart_and_cdc vide uniquement les tables du mart applicatif, jamais fact_transactions."""
    from scripts.migrate_db import DEFAULT_MIGRATIONS_DIR, apply_migrations

    conn, schema_name, dbname = pg_schema_conn
    apply_migrations(
        conn,
        migrations_dir=DEFAULT_MIGRATIONS_DIR,
        tracking_uri="sqlite:///mlflow.db",
        model_name="fraudlens-detector",
        model_alias="production",
        seed_settings=False,
    )
    conn.commit()

    lk = tmp_path / "lakehouse"
    mart = lk / "gold" / "mart"
    (mart / "fact_alerts").mkdir(parents=True)
    (mart / "fact_alerts" / "dummy.parquet").write_text("x", encoding="utf-8")
    (mart / "fact_transactions").mkdir(parents=True)
    tx_marker = mart / "fact_transactions" / "keep.parquet"
    tx_marker.write_text("keep", encoding="utf-8")
    wm = mart / "_app_watermarks.json"
    wm.write_text('{"fact_alerts": 99}', encoding="utf-8")

    class _DummySpark:
        pass

    res = reset_app_mart_and_cdc(
        confirm=True,
        environment="dev",
        lakehouse_dir=str(lk),
        dbname=dbname,
        search_path=schema_name,
        resync=False,
        spark=_DummySpark(),
    )
    assert "fact_alerts" in res["cleared_mart_tables"]
    assert res["watermark_removed"] is True
    assert not (mart / "fact_alerts").exists()
    assert not wm.exists()
    assert tx_marker.exists()
