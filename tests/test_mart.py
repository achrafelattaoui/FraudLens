"""Tests unitaires des agrégats du Data Mart analytique Gold v1 (src/streaming/mart_job.py)."""

import pandas as pd
import pytest

from src.streaming.mart_job import (
    build_customer_risk_summary,
    build_hourly_kpis,
    build_operation_type_kpis,
)


def _sample_transactions() -> pd.DataFrame:
    """Construit un jeu synthétique couvrant Train/Val/Test et les cas limites de solde."""
    return pd.DataFrame([
        {
            "transaction_id": 1,
            "step": 10,
            "type": "PAYMENT",
            "amount": 100.0,
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 400.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 0,
            "isFlaggedFraud": 0,
            "customer_pseudo_id": "a" * 64,
            "counterparty_pseudo_id": "m" * 64,
            "nameOrig": "C_RAW_SHOULD_BE_DROPPED",
        },
        {
            "transaction_id": 2,
            "step": 10,
            "type": "TRANSFER",
            "amount": 1000.0,
            "oldbalanceOrg": 1000.0,
            "newbalanceOrig": 0.0,
            "oldbalanceDest": 0.0,
            "newbalanceDest": 0.0,
            "isFraud": 1,
            "isFlaggedFraud": 0,
            "customer_pseudo_id": "a" * 64,
            "counterparty_pseudo_id": "d1" * 32,
            "nameOrig": "C_RAW_SHOULD_BE_DROPPED",
        },
        {
            "transaction_id": 3,
            "step": 450,
            "type": "CASH_OUT",
            "amount": 250.0,
            "oldbalanceOrg": 250.0,
            "newbalanceOrig": 0.0,
            "oldbalanceDest": 100.0,
            "newbalanceDest": 350.0,
            "isFraud": 1,
            "isFlaggedFraud": 1,
            "customer_pseudo_id": "b" * 64,
            "counterparty_pseudo_id": "d2" * 32,
        },
        {
            "transaction_id": 4,
            "step": 600,
            "type": "TRANSFER",
            "amount": 50.0,
            "oldbalanceOrg": 500.0,
            "newbalanceOrig": 450.0,
            "oldbalanceDest": 200.0,
            "newbalanceDest": 250.0,
            "isFraud": 0,
            "isFlaggedFraud": 0,
            "customer_pseudo_id": "a" * 64,
            "counterparty_pseudo_id": "d1" * 32,  # Même contrepartie que transaction 2
        },
    ])


def test_hourly_kpis_exact_aggregates():
    """Vérifie les agrégats horaires exacts (sommes, moyennes, maximums, taux de fraude)."""
    df = _sample_transactions()
    hourly = build_hourly_kpis(df)

    # step=10 a 1 PAYMENT normal et 1 TRANSFER fraude ; step=450 CASH_OUT ; step=600 TRANSFER
    assert len(hourly) == 4
    row_t10 = hourly[(hourly["step"] == 10) & (hourly["type"] == "TRANSFER")].iloc[0]
    assert row_t10["hour_of_day"] == 10.0
    assert row_t10["nb_transactions"] == 1
    assert row_t10["nb_frauds"] == 1
    assert row_t10["fraud_rate"] == pytest.approx(1.0)
    assert row_t10["total_amount"] == pytest.approx(1000.0)
    assert row_t10["fraud_amount"] == pytest.approx(1000.0)
    assert row_t10["nb_orig_emptied"] == 1
    assert row_t10["nb_dest_balance_zero"] == 1

    # Réconciliation globale
    assert int(hourly["nb_transactions"].sum()) == len(df)
    assert int(hourly["nb_frauds"].sum()) == int(df["isFraud"].sum())
    assert hourly["total_amount"].sum() == pytest.approx(df["amount"].sum())
    assert hourly["fraud_amount"].sum() == pytest.approx(df.loc[df["isFraud"] == 1, "amount"].sum())


def test_operation_type_kpis_splits_and_zero_division_guard():
    """Vérifie les tranches temporelles (<=400, <=550, >550) et l'absence de NaN quand nb_frauds == 0."""
    df = _sample_transactions()
    op = build_operation_type_kpis(df, train_end=400, val_end=550)

    train_pay = op[(op["tranche_temporelle"] == "Train") & (op["type"] == "PAYMENT")].iloc[0]
    assert train_pay["nb_frauds"] == 0
    assert train_pay["fraud_rate"] == 0.0
    assert train_pay["avg_fraud_amount"] == 0.0

    val_cash = op[(op["tranche_temporelle"] == "Validation") & (op["type"] == "CASH_OUT")].iloc[0]
    assert val_cash["nb_frauds"] == 1
    assert val_cash["nb_orig_emptied_frauds"] == 1
    assert val_cash["avg_fraud_amount"] == pytest.approx(250.0)

    test_tr = op[(op["tranche_temporelle"] == "Test") & (op["type"] == "TRANSFER")].iloc[0]
    assert test_tr["nb_transactions"] == 1
    assert test_tr["nb_frauds"] == 0

    assert int(op["nb_transactions"].sum()) == len(df)
    assert op["fraud_amount"].sum() == pytest.approx(1250.0)


def test_customer_risk_summary_rgpd_and_counterparties():
    """Vérifie le comptage distinct de contreparties, les bornes temporelles et l'absence d'IDs en clair."""
    df = _sample_transactions()
    cust = build_customer_risk_summary(df)

    assert "nameOrig" not in cust.columns
    assert "nameDest" not in cust.columns
    assert len(cust) == 2

    cust_a = cust[cust["customer_pseudo_id"] == "a" * 64].iloc[0]
    assert cust_a["nb_transactions"] == 3
    assert cust_a["nb_frauds"] == 1
    assert cust_a["fraud_rate"] == pytest.approx(1.0 / 3.0)
    assert cust_a["total_amount"] == pytest.approx(1150.0)
    assert cust_a["fraud_amount"] == pytest.approx(1000.0)
    assert cust_a["max_amount"] == pytest.approx(1000.0)
    assert cust_a["nb_orig_emptied"] == 1
    # Transaction 1 (m*64), Transaction 2 (d1*32), Transaction 4 (d1*32) -> 2 contreparties distinctes
    assert cust_a["distinct_counterparties"] == 2
    assert cust_a["first_step"] == 10
    assert cust_a["last_step"] == 600


def test_mart_aggregations_idempotent():
    """Vérifie l'idempotence parfaite d'exécutions répétées sur les mêmes données."""
    df = _sample_transactions()
    pd.testing.assert_frame_equal(build_hourly_kpis(df), build_hourly_kpis(df))
    pd.testing.assert_frame_equal(build_operation_type_kpis(df), build_operation_type_kpis(df))
    pd.testing.assert_frame_equal(build_customer_risk_summary(df), build_customer_risk_summary(df))
