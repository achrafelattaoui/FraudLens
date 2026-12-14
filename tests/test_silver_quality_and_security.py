"""Tests unitaires pour la sécurité (HMAC RGPD) et les règles de qualité Silver (Great Expectations)."""

import json
import os
import pytest
import pandas as pd

from src.streaming.pseudonymization import get_hmac_secret_key, pseudonymize_identifier
from src.streaming.quality_validator import QualityValidator


def test_hmac_deterministic():
    """Vérifie que la pseudonymisation HMAC-SHA256 est 100% déterministe et reproductible."""
    key = b"fixed_super_secret_test_key_12345"
    identifier = "C1231006815"

    hash_1 = pseudonymize_identifier(identifier, secret_key=key)
    hash_2 = pseudonymize_identifier(identifier, secret_key=key)

    assert hash_1 is not None
    assert len(hash_1) == 64
    assert hash_1 == hash_2


def test_hmac_different_keys_produce_different_hashes():
    """Vérifie que deux clés distinctes produisent obligatoirement des pseudonymes différents."""
    key_a = b"secret_key_environment_A_12345678"
    key_b = b"secret_key_environment_B_87654321"
    identifier = "C1231006815"

    hash_a = pseudonymize_identifier(identifier, secret_key=key_a)
    hash_b = pseudonymize_identifier(identifier, secret_key=key_b)

    assert hash_a != hash_b


def test_missing_hmac_key_raises_security_error(monkeypatch):
    """Vérifie que l'absence de clé dans l'environnement lève une exception sans fuite de secret."""
    monkeypatch.delenv("HMAC_SECRET_KEY", raising=False)

    with pytest.raises(ValueError) as exc_info:
        get_hmac_secret_key()

    err_msg = str(exc_info.value)
    assert "HMAC_SECRET_KEY" in err_msg
    assert "introuvable ou vide" in err_msg


def test_empty_hmac_key_raises_security_error(monkeypatch):
    """Vérifie qu'une clé vide (espaces blancs) est également rejetée."""
    monkeypatch.setenv("HMAC_SECRET_KEY", "   ")

    with pytest.raises(ValueError):
        get_hmac_secret_key()


def test_blocking_vs_non_blocking_rules():
    """Vérifie que les règles bloquantes envoient en quarantaine, alors que l'incohérence de solde est conservée."""
    key = b"test_secret_key_32bytes_mock_valid!"
    validator = QualityValidator()

    # Création d'un jeu d'essai complet
    test_data = [
        # Ligne 1 : Conforme, solde cohérent (1000 - 200 = 800) -> VALIDE
        {
            "_bronze_partition": 0,
            "_bronze_offset": 10,
            "transaction_id": 1,
            "step": 1,
            "type": "PAYMENT",
            "amount": 200.0,
            "nameOrig": "C10001",
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 800.0,
            "nameDest": "M20001",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
        },
        # Ligne 2 : Solde incohérent (1000 - 200 != 1000) -> RÈGLE NON BLOQUANTE (signal fraude) -> DOIT ÊTRE VALIDE
        {
            "_bronze_partition": 0,
            "_bronze_offset": 11,
            "transaction_id": 2,
            "step": 1,
            "type": "TRANSFER",
            "amount": 200.0,
            "nameOrig": "C10002",
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 1000.0,  # Solde inchangé : signal typique PaySim
            "nameDest": "C20002",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 200.0,
            "isFraud": 1,
        },
        # Ligne 3 : Montant négatif -> RÈGLE BLOQUANTE -> QUARANTAINE
        {
            "_bronze_partition": 0,
            "_bronze_offset": 12,
            "transaction_id": 3,
            "step": 1,
            "type": "TRANSFER",
            "amount": -50.0,
            "nameOrig": "C10003",
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 550.0,
            "nameDest": "C20003",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
        },
        # Ligne 4 : Type inconnu -> RÈGLE BLOQUANTE -> QUARANTAINE
        {
            "_bronze_partition": 0,
            "_bronze_offset": 13,
            "transaction_id": 4,
            "step": 1,
            "type": "BITCOIN_PAYMENT",
            "amount": 100.0,
            "nameOrig": "C10004",
            "oldbalanceOrg": 200.0,
            "newbalanceOrig": 100.0,
            "nameDest": "M20004",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
        },
        # Ligne 5 : Compte émetteur null -> RÈGLE BLOQUANTE -> QUARANTAINE
        {
            "_bronze_partition": 0,
            "_bronze_offset": 14,
            "transaction_id": 5,
            "step": 1,
            "type": "CASH_OUT",
            "amount": 100.0,
            "nameOrig": None,
            "oldbalanceOrg": 200.0,
            "newbalanceOrig": 100.0,
            "nameDest": "C20005",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
        },
    ]

    df = pd.DataFrame(test_data)
    valid_df, quarantine_records, quality_report = validator.validate_batch(
        df=df, batch_id=42, secret_key=key
    )

    # 1. Vérification des lignes valides (Ligne 1 et Ligne 2)
    assert len(valid_df) == 2
    assert set(valid_df["transaction_id"].tolist()) == {1, 2}

    # 2. Vérification des lignes en quarantaine (Lignes 3, 4 et 5)
    assert len(quarantine_records) == 3
    rejection_reasons = [q["rejection_reason"] for q in quarantine_records]
    assert any("negative_amount" in r for r in rejection_reasons)
    assert any("unknown_transaction_type" in r for r in rejection_reasons)
    assert any("nameOrig_null" in r for r in rejection_reasons)

    # 3. Vérification que la quarantaine n'expose AUCUN identifiant en clair
    for q in quarantine_records:
        masked = json.loads(q["masked_payload"])
        if "nameOrig" in masked and masked["nameOrig"] is not None:
            # L'identifiant doit être le hash de 64 caractères, pas en clair !
            assert len(masked["nameOrig"]) == 64
            assert not masked["nameOrig"].startswith("C100")

    # 4. Vérification du rapport qualité (le signal non bloquant est compté)
    assert quality_report["total_records"] == 5
    assert quality_report["valid_records"] == 2
    assert quality_report["quarantined_records"] == 3
    assert quality_report["rates_per_rule"]["inconsistent_balance_signal"]["unexpected_count"] == 1
    assert quality_report["rates_per_rule"]["inconsistent_balance_signal"]["blocking"] is False


def test_cash_in_balance_consistency_rule():
    """Vérifie qu'un CASH_IN cohérent (old + amount == new) n'est PAS signalé, et qu'une incohérence est ventilée par type."""
    validator = QualityValidator()
    key = b"test_secret_key_32bytes_mock_valid!"

    data = [
        # CASH_IN cohérent : 5000 + 2500 = 7500 -> NON signalé
        {
            "_bronze_partition": 0,
            "_bronze_offset": 20,
            "transaction_id": 10,
            "step": 1,
            "type": "CASH_IN",
            "amount": 2500.0,
            "nameOrig": "C10010",
            "oldbalanceOrg": 5000.0,
            "newbalanceOrig": 7500.0,
            "nameDest": "C20010",
            "oldbalanceDest": 10000.0,
            "newbalanceDest": 7500.0,
            "isFraud": 0,
        },
        # CASH_IN incohérent : 5000 + 2500 != 5000 -> Signalé dans le taux CASH_IN mais conservé dans Silver
        {
            "_bronze_partition": 0,
            "_bronze_offset": 21,
            "transaction_id": 11,
            "step": 1,
            "type": "CASH_IN",
            "amount": 2500.0,
            "nameOrig": "C10011",
            "oldbalanceOrg": 5000.0,
            "newbalanceOrig": 5000.0,
            "nameDest": "C20011",
            "oldbalanceDest": 10000.0,
            "newbalanceDest": 7500.0,
            "isFraud": 1,
        },
        # PAYMENT cohérent : 1000 - 300 = 700 -> NON signalé
        {
            "_bronze_partition": 0,
            "_bronze_offset": 22,
            "transaction_id": 12,
            "step": 1,
            "type": "PAYMENT",
            "amount": 300.0,
            "nameOrig": "C10012",
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 700.0,
            "nameDest": "M20012",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
        },
    ]

    df = pd.DataFrame(data)
    valid_df, quarantine_records, report = validator.validate_batch(df, batch_id=1, secret_key=key)

    # Toutes les lignes doivent être conservées dans Silver (incohérence non bloquante)
    assert len(valid_df) == 3
    assert len(quarantine_records) == 0

    # Taux par type dans le rapport
    by_type = report["inconsistent_balance_by_type"]
    assert "CASH_IN" in by_type
    assert by_type["CASH_IN"]["total"] == 2
    assert by_type["CASH_IN"]["inconsistent"] == 1
    assert by_type["CASH_IN"]["rate"] == 0.5

    assert "PAYMENT" in by_type
    assert by_type["PAYMENT"]["total"] == 1
    assert by_type["PAYMENT"]["inconsistent"] == 0
    assert by_type["PAYMENT"]["rate"] == 0.0


def test_intra_batch_duplicate_not_in_quarantine_and_counted_in_duplicates():
    """Vérifie qu'un doublon de transaction_id dans le lot ne va PAS en quarantaine et incrémente intra_batch_duplicates."""
    validator = QualityValidator()
    key = b"test_secret_key_32bytes_mock_valid!"

    data = [
        # 1ère occurrence (offset 50)
        {
            "_bronze_partition": 0,
            "_bronze_offset": 50,
            "transaction_id": 999,
            "step": 1,
            "type": "PAYMENT",
            "amount": 100.0,
            "nameOrig": "C10099",
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 400.0,
            "nameDest": "M20099",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
        },
        # 2ème occurrence identique (doublon, offset 51)
        {
            "_bronze_partition": 0,
            "_bronze_offset": 51,
            "transaction_id": 999,
            "step": 1,
            "type": "PAYMENT",
            "amount": 100.0,
            "nameOrig": "C10099",
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 400.0,
            "nameDest": "M20099",
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
        },
    ]

    df = pd.DataFrame(data)
    valid_df, quarantine_records, report = validator.validate_batch(df, batch_id=2, secret_key=key)

    # 1. La 1ère occurrence est validée et retenue
    assert len(valid_df) == 1
    assert valid_df.iloc[0]["_bronze_offset"] == 50

    # 2. Le doublon ne va PAS en quarantaine
    assert len(quarantine_records) == 0

    # 3. Le compteur de doublons ignorés est exactement à 1
    assert report["intra_batch_duplicates"] == 1
    assert report["total_records"] == 2
    assert report["records_evaluated"] == 1


@pytest.mark.slow
def test_silver_hybrid_spark_sql_and_gx_sample(tmp_path):
    """Vérifie le mode hybride : 100 % Spark SQL déterministe + GX pandas sur échantillon."""
    import json
    import pandas as pd
    from src.streaming.pseudonymization import pseudonymize_identifier
    from src.streaming.quality_validator import QualityValidator
    from src.streaming.silver_job import process_micro_batch
    from src.streaming.spark_session import get_spark

    key = b"hybrid_silver_test_key_0123456789abcdef"
    spark = get_spark("Test-Silver-Hybrid", shuffle_partitions=2)
    try:
        rows = [
            {"partition": 0, "offset": 1, "value": json.dumps({"transaction_id": 1, "step": 1, "type": "PAYMENT", "amount": 100.0, "nameOrig": "C1", "oldbalanceOrg": 500.0, "newbalanceOrig": 400.0, "nameDest": "M1", "oldbalanceDest": 0.0, "newbalanceDest": 0.0, "isFraud": 0, "isFlaggedFraud": 0, "produced_at": "2026-12-11T10:00:00Z"})},
            {"partition": 0, "offset": 2, "value": json.dumps({"transaction_id": 2, "step": 1, "type": "TRANSFER", "amount": 200.0, "nameOrig": "C2", "oldbalanceOrg": 200.0, "newbalanceOrig": 0.0, "nameDest": "M2", "oldbalanceDest": 0.0, "newbalanceDest": 200.0, "isFraud": 1, "isFlaggedFraud": 0, "produced_at": "2026-12-11T10:00:01Z"})},
            {"partition": 0, "offset": 3, "value": json.dumps({"transaction_id": 3, "step": 1, "type": "CASH_OUT", "amount": 50.0, "nameOrig": "C3", "oldbalanceOrg": 100.0, "newbalanceOrig": 50.0, "nameDest": "M3", "oldbalanceDest": 0.0, "newbalanceDest": 50.0, "isFraud": 0, "isFlaggedFraud": 0, "produced_at": "2026-12-11T10:00:02Z"})},
            {"partition": 0, "offset": 4, "value": json.dumps({"transaction_id": 4, "step": 1, "type": "PAYMENT", "amount": -10.0, "nameOrig": "C4", "oldbalanceOrg": 100.0, "newbalanceOrig": 110.0, "nameDest": "M4", "oldbalanceDest": 0.0, "newbalanceDest": 0.0, "isFraud": 0, "isFlaggedFraud": 0, "produced_at": "2026-12-11T10:00:03Z"})},
            {"partition": 0, "offset": 5, "value": json.dumps({"transaction_id": 5, "step": 1, "type": "UNKNOWN", "amount": 10.0, "nameOrig": "C5", "oldbalanceOrg": 100.0, "newbalanceOrig": 90.0, "nameDest": "M5", "oldbalanceDest": 0.0, "newbalanceDest": 0.0, "isFraud": 0, "isFlaggedFraud": 0, "produced_at": "2026-12-11T10:00:04Z"})},
        ]
        batch_df = spark.createDataFrame(pd.DataFrame(rows))
        s_path = str(tmp_path / "silver")
        q_path = str(tmp_path / "quarantine")
        r_dir = str(tmp_path / "reports")

        process_micro_batch(
            batch_df=batch_df,
            batch_id=7,
            silver_path=s_path,
            quarantine_path=q_path,
            reports_dir=r_dir,
            validator=QualityValidator(),
            secret_key=key,
            gx_sample_size=2,
        )

        s_out = spark.read.format("delta").load(s_path)
        assert s_out.count() == 3
        assert "nameOrig" not in s_out.columns
        assert "nameDest" not in s_out.columns
        assert s_out.filter("customer_pseudo_id IS NOT NULL").count() == 3
        by_id = {int(r["transaction_id"]): r["customer_pseudo_id"] for r in s_out.collect()}
        assert by_id[1] == pseudonymize_identifier("C1", key)
        assert by_id[2] == pseudonymize_identifier("C2", key)

        q_out = spark.read.format("delta").load(q_path)
        assert q_out.count() == 2

        rep_files = list((tmp_path / "reports").glob("quality_report_batch_7_*.json"))
        assert len(rep_files) == 1
        rep = json.loads(rep_files[0].read_text(encoding="utf-8"))
        assert rep["gx_sample_size"] == 2
        assert rep["gx_sample_evaluated"] <= 2
        assert rep["valid_records"] == 3
        assert rep["quarantined_records"] == 2
    finally:
        spark.catalog.clearCache()
