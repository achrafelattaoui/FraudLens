"""Tests unitaires du module de feature engineering partagé (transaction_features.py).

Vérifie l'ensemble des règles de calcul :
- Erreur de solde émetteur et destinataire (CASH_IN vs autres types).
- Protection absolue contre la division par zéro (amount_to_balance_ratio).
- Indicateurs orig_emptied et dest_balance_zero.
- Variable cyclique hour_of_day.
- Déterminisme mathématique (même entrée = même sortie).
- Garde de sécurité contre l'injection de colonnes interdites (Data Leakage).
- Découpage temporel split_by_step.
"""

import pandas as pd
import pytest

from src.features.transaction_features import (
    FEATURE_COLUMNS,
    FORBIDDEN_COLUMNS,
    compute_transaction_features,
    validate_feature_columns,
)
from src.streaming.features_job import split_by_step


def test_forbidden_columns_guard():
    """Vérifie que la garde anti-fuite bloque toute colonne interdite."""
    # Colonnes valides
    validate_feature_columns(FEATURE_COLUMNS)

    # Colonnes interdites individuelles
    for col_name in FORBIDDEN_COLUMNS:
        with pytest.raises(ValueError) as exc_info:
            validate_feature_columns(["amount", col_name])
        assert "interdites" in str(exc_info.value)
        assert col_name in str(exc_info.value)


def test_orig_balance_error_cash_in_vs_others():
    """Vérifie le calcul d'erreur de solde émetteur pour CASH_IN vs les autres types."""
    data = [
        # CASH_IN équilibré : 1000 + 500 = 1500 -> Erreur = 0.0
        {
            "step": 1,
            "type": "CASH_IN",
            "amount": 500.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 1500.0,
            "oldbalanceDest": 5000.0,
            "newbalanceDest": 4500.0,
        },
        # CASH_IN avec solde non incrémenté : 1000 + 500 - 1000 -> Erreur = 500.0
        {
            "step": 1,
            "type": "CASH_IN",
            "amount": 500.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 1000.0,
            "oldbalanceDest": 5000.0,
            "newbalanceDest": 4500.0,
        },
        # TRANSFER équilibré : 1000 - 400 = 600 -> Erreur = 0.0
        {
            "step": 1,
            "type": "TRANSFER",
            "amount": 400.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 600.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 400.0,
        },
        # TRANSFER avec solde émetteur non débité : 1000 - 400 - 1000 -> Erreur = -400.0
        {
            "step": 1,
            "type": "TRANSFER",
            "amount": 400.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 1000.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 400.0,
        },
    ]

    df = pd.DataFrame(data)
    res = compute_transaction_features(df)

    assert res.loc[0, "orig_balance_error"] == 0.0
    assert res.loc[1, "orig_balance_error"] == 500.0
    assert res.loc[2, "orig_balance_error"] == 0.0
    assert res.loc[3, "orig_balance_error"] == -400.0


def test_dest_balance_error():
    """Vérifie le calcul d'erreur de solde destinataire selon la convention PaySim."""
    data = [
        # CASH_IN : destinataire décaisse -> attendu = 5000 - 500 = 4500 -> Erreur = 0.0
        {
            "step": 1,
            "type": "CASH_IN",
            "amount": 500.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 1500.0,
            "oldbalanceDest": 5000.0,
            "newbalanceDest": 4500.0,
        },
        # TRANSFER : destinataire encaisse -> attendu = 0 + 300 = 300 -> Erreur = 0.0
        {
            "step": 1,
            "type": "TRANSFER",
            "amount": 300.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 700.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 300.0,
        },
        # TRANSFER : destinataire n'a rien reçu -> 0 + 300 - 0 -> Erreur = 300.0
        {
            "step": 1,
            "type": "TRANSFER",
            "amount": 300.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 700.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
        },
    ]

    df = pd.DataFrame(data)
    res = compute_transaction_features(df)

    assert res.loc[0, "dest_balance_error"] == 0.0
    assert res.loc[1, "dest_balance_error"] == 0.0
    assert res.loc[2, "dest_balance_error"] == 300.0


def test_amount_to_balance_ratio_avoids_zero_division():
    """Vérifie que le ratio montant / solde ne provoque jamais de division par zéro."""
    data = [
        # Solde émetteur nul -> Ratio forcé à 0.0
        {
            "step": 1,
            "type": "PAYMENT",
            "amount": 100.0,
            "oldbalanceOrg": 0.0,
            "newbalanceOrig": 0.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
        },
        # Solde normal -> 100 / 400 = 0.25
        {
            "step": 1,
            "type": "PAYMENT",
            "amount": 100.0,
            "oldbalanceOrg": 400.0,
            "newbalanceOrig": 300.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
        },
    ]

    df = pd.DataFrame(data)
    res = compute_transaction_features(df)

    assert res.loc[0, "amount_to_balance_ratio"] == 0.0
    assert res.loc[1, "amount_to_balance_ratio"] == 0.25


def test_orig_emptied_and_dest_balance_zero():
    """Vérifie la détection du vidage de compte et du solde destinataire initial/final nul."""
    data = [
        # Cas 0 : Compte émetteur totalement vidé (old > 0, new == 0), destinataire soldes nuls (0, 0)
        {
            "step": 1,
            "type": "TRANSFER",
            "amount": 500.0,
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 0.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
        },
        # Cas 1 : Compte non vidé, destinataire alimenté
        {
            "step": 1,
            "type": "TRANSFER",
            "amount": 200.0,
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 300.0,
            "oldbalanceDest": 1000.0,
            "newbalanceDest": 1200.0,
        },
        # Cas 2 : Solde initial déjà nul (ne doit pas être considéré comme 'vidé')
        {
            "step": 1,
            "type": "TRANSFER",
            "amount": 50.0,
            "oldbalanceOrg": 0.0,
            "newbalanceOrig": 0.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 50.0,
        },
    ]

    df = pd.DataFrame(data)
    res = compute_transaction_features(df)

    # orig_emptied
    assert res.loc[0, "orig_emptied"] == 1.0
    assert res.loc[1, "orig_emptied"] == 0.0
    assert res.loc[2, "orig_emptied"] == 0.0

    # dest_balance_zero
    assert res.loc[0, "dest_balance_zero"] == 1.0
    assert res.loc[1, "dest_balance_zero"] == 0.0
    assert res.loc[2, "dest_balance_zero"] == 0.0


def test_hour_of_day_cyclical():
    """Vérifie le calcul de l'heure du jour (step % 24)."""
    data = [
        {"step": 1, "type": "PAYMENT", "amount": 10.0, "oldbalanceOrg": 100.0, "newbalanceOrig": 90.0, "oldbalanceDest": 0.0, "newbalanceDest": 0.0},
        {"step": 24, "type": "PAYMENT", "amount": 10.0, "oldbalanceOrg": 100.0, "newbalanceOrig": 90.0, "oldbalanceDest": 0.0, "newbalanceDest": 0.0},
        {"step": 49, "type": "PAYMENT", "amount": 10.0, "oldbalanceOrg": 100.0, "newbalanceOrig": 90.0, "oldbalanceDest": 0.0, "newbalanceDest": 0.0},
    ]

    df = pd.DataFrame(data)
    res = compute_transaction_features(df)

    assert res.loc[0, "hour_of_day"] == 1
    assert res.loc[1, "hour_of_day"] == 0
    assert res.loc[2, "hour_of_day"] == 1


def test_features_deterministic():
    """Vérifie que la fonction compute_transaction_features est strictement déterministe."""
    data = [
        {
            "step": 15,
            "type": "TRANSFER",
            "amount": 999.50,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 0.50,
            "oldbalanceDest": 50.0,
            "newbalanceDest": 1049.50,
        }
    ]
    df = pd.DataFrame(data)

    res_1 = compute_transaction_features(df)
    res_2 = compute_transaction_features(df)

    pd.testing.assert_frame_equal(res_1, res_2)


def test_split_by_step_helper():
    """Vérifie le découpage temporel chronologique train / validation / test."""
    data = [
        {"step": 50, "transaction_id": 1},
        {"step": 400, "transaction_id": 2},
        {"step": 450, "transaction_id": 3},
        {"step": 550, "transaction_id": 4},
        {"step": 600, "transaction_id": 5},
    ]
    df = pd.DataFrame(data)

    train_df, val_df, test_df = split_by_step(df, train_end=400, val_end=550)

    assert set(train_df["transaction_id"].tolist()) == {1, 2}
    assert set(val_df["transaction_id"].tolist()) == {3, 4}
    assert set(test_df["transaction_id"].tolist()) == {5}


def test_adapt_cardhistory_row_mapping():
    """Vérifie l'adaptation d'une ligne CardHistory-Fraud vers TransactionSchema sans altérer is_fraud."""
    from datetime import datetime, timezone
    from src.ingestion.producer import adapt_cardhistory_row
    from src.ingestion.schemas import TransactionSchema

    adapted = adapt_cardhistory_row({
        "row_id": 42,
        "user": 7,
        "card": 2,
        "timestamp": datetime(2019, 6, 15, 10, 30, tzinfo=timezone.utc),
        "amount": -125.5,
        "use_chip": "Online Transaction",
        "merchant_id": 999111,
        "is_fraud": 1,
    })
    assert adapted["transaction_id"] == 100_000_042
    assert adapted["type"] == "TRANSFER"
    assert adapted["amount"] == 125.5
    assert adapted["isFraud"] == 1
    assert adapted["oldbalanceOrg"] == 0.0
    tx = TransactionSchema(**adapted)
    assert tx.nameOrig == "CH_U7_C2"
    assert tx.nameDest == "CH_M999111"


