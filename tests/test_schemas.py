"""Tests unitaires du schéma de validation des messages de transaction (Pydantic)."""

import pytest
from pydantic import ValidationError

from src.ingestion.schemas import TransactionSchema, TransactionType


def test_valid_transaction():
    """Vérifie qu'une ligne de transaction conforme PaySim est validée sans erreur."""
    data = {
        "transaction_id": 42,
        "step": 1,
        "type": "PAYMENT",
        "amount": 9839.64,
        "nameOrig": "C1231006815",
        "oldbalanceOrg": 170136.0,
        "newbalanceOrig": 160296.36,
        "nameDest": "M1979787155",
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
        "isFraud": 0,
        "isFlaggedFraud": 0,
    }

    tx = TransactionSchema(**data)

    assert tx.transaction_id == 42
    assert tx.type == TransactionType.PAYMENT
    assert tx.amount == 9839.64
    assert tx.isFraud == 0
    assert tx.produced_at is not None


def test_negative_amount_raises_validation_error():
    """Vérifie qu'un montant négatif déclenche une ValidationError."""
    data = {
        "transaction_id": 101,
        "step": 1,
        "type": "TRANSFER",
        "amount": -50.0,  # Invalide : montant négatif
        "nameOrig": "C1234567890",
        "oldbalanceOrg": 1000.0,
        "newbalanceOrig": 1050.0,
        "nameDest": "C9876543210",
        "oldbalanceDest": 500.0,
        "newbalanceDest": 450.0,
        "isFraud": 0,
    }

    with pytest.raises(ValidationError) as exc_info:
        TransactionSchema(**data)

    errors = exc_info.value.errors()
    assert any(err["loc"] == ("amount",) for err in errors)


def test_unknown_transaction_type_raises_validation_error():
    """Vérifie qu'un type de transaction non reconnu par PaySim déclenche une ValidationError."""
    data = {
        "transaction_id": 102,
        "step": 1,
        "type": "CRYPTO_PAYMENT",  # Invalide : type non répertorié
        "amount": 1500.0,
        "nameOrig": "C1234567890",
        "oldbalanceOrg": 2000.0,
        "newbalanceOrig": 500.0,
        "nameDest": "M9876543210",
        "oldbalanceDest": 0.0,
        "newbalanceDest": 0.0,
        "isFraud": 0,
    }

    with pytest.raises(ValidationError) as exc_info:
        TransactionSchema(**data)

    errors = exc_info.value.errors()
    assert any(err["loc"] == ("type",) for err in errors)


def test_is_fraud_field_transported_and_validated():
    """Vérifie que le champ isFraud est présent, validé entre 0 et 1, mais documenté comme non-feature."""
    data_fraud = {
        "transaction_id": 201,
        "step": 2,
        "type": "TRANSFER",
        "amount": 250000.0,
        "nameOrig": "C1111111111",
        "oldbalanceOrg": 250000.0,
        "newbalanceOrig": 0.0,
        "nameDest": "C2222222222",
        "oldbalanceDest": 0.0,
        "newbalanceDest": 250000.0,
        "isFraud": 1,
    }

    tx = TransactionSchema(**data_fraud)
    assert tx.isFraud == 1

    # Valeur non binaire pour isFraud (doit échouer)
    data_invalid_fraud = data_fraud.copy()
    data_invalid_fraud["isFraud"] = 5
    with pytest.raises(ValidationError):
        TransactionSchema(**data_invalid_fraud)

