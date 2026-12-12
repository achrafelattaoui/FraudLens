"""Module de feature engineering partagé de FraudLens.

Fournit une fonction pure (DataFrame -> DataFrame) utilisant des expressions Spark,
sans état et sans dépendance inter-lignes, garantissant une cohérence absolue
(zéro train/serve skew) entre l'entraînement batch et l'inférence en streaming.
"""

from typing import List
import numpy as np

# -----------------------------------------------------------------------------
# DÉFINITION FORMELLE DU CATALOGUE DE FEATURES
# -----------------------------------------------------------------------------
FEATURE_COLUMNS: List[str] = [
    "amount",
    "log_amount",
    "type_CASH_IN",
    "type_CASH_OUT",
    "type_DEBIT",
    "type_PAYMENT",
    "type_TRANSFER",
    "orig_balance_error",
    "dest_balance_error",
    "amount_to_balance_ratio",
    "orig_emptied",
    "dest_balance_zero",
    "hour_of_day",
]

LABEL_COLUMN: str = "isFraud"

# Colonnes strictement interdites comme features d'inférence (Data Leakage ou identifiants)
FORBIDDEN_COLUMNS = {
    "isFraud",
    "transaction_id",
    "customer_pseudo_id",
    "counterparty_pseudo_id",
    "step",  # Le step sert uniquement au découpage temporel et au calcul de hour_of_day
}


def validate_feature_columns(feature_cols: List[str]) -> None:
    """Garde de sécurité : lève une exception si une colonne interdite figure parmi les features."""
    forbidden_found = set(feature_cols).intersection(FORBIDDEN_COLUMNS)
    if forbidden_found:
        raise ValueError(
            f"ERREUR CRITIQUE DE SÉCURITÉ MLOps / DATA LEAKAGE : "
            f"Les colonnes suivantes sont strictement interdites dans FEATURE_COLUMNS : {forbidden_found}"
        )


# Exécution immédiate de la garde à l'importation du module
validate_feature_columns(FEATURE_COLUMNS)


def compute_transaction_features(df):
    """Calcule les features v1 calculables à l'arrivée d'une transaction unique.

    Fonction pure sans état (stateless) applicable à la fois en PySpark DataFrame
    (batch & streaming) et en Pandas DataFrame (prototypage & tests unitaires).

    Choix de modélisation pour dest_balance_error :
    - Pour CASH_IN : le destinataire est l'entité guichet/marchand qui décaisse les fonds,
      son solde attendu diminue du montant : (oldbalanceDest - amount == newbalanceDest).
      Erreur = oldbalanceDest - amount - newbalanceDest.
    - Pour les autres types (PAYMENT, TRANSFER, CASH_OUT, DEBIT) : le destinataire reçoit
      les fonds, son solde attendu augmente du montant : (oldbalanceDest + amount == newbalanceDest).
      Erreur = oldbalanceDest + amount - newbalanceDest.
    """
    # Détection du type de DataFrame
    is_spark = False
    try:
        from pyspark.sql import DataFrame as SparkDataFrame
        if isinstance(df, SparkDataFrame):
            is_spark = True
    except ImportError:
        is_spark = False

    if is_spark:
        from pyspark.sql.functions import col, log1p, when

        res = df

        # 1. Montant et log_amount (log1p pour modérer les valeurs extrêmes sans log(0))
        res = res.withColumn("amount", col("amount").cast("double"))
        res = res.withColumn("log_amount", log1p(col("amount")))

        # 2. One-hot encoding des 5 types PaySim
        types = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
        for t in types:
            col_name = f"type_{t}"
            res = res.withColumn(col_name, when(col("type") == t, 1.0).otherwise(0.0))

        # 3. Erreur de cohérence émetteur
        res = res.withColumn(
            "orig_balance_error",
            when(
                col("type") == "CASH_IN",
                col("oldbalanceOrg") + col("amount") - col("newbalanceOrig"),
            ).otherwise(
                col("oldbalanceOrg") - col("amount") - col("newbalanceOrig")
            ),
        )

        # 4. Erreur de cohérence destinataire
        res = res.withColumn(
            "dest_balance_error",
            when(
                col("type") == "CASH_IN",
                col("oldbalanceDest") - col("amount") - col("newbalanceDest"),
            ).otherwise(
                col("oldbalanceDest") + col("amount") - col("newbalanceDest")
            ),
        )

        # 5. Ratio montant sur solde initial (évite strictement la division par zéro)
        res = res.withColumn(
            "amount_to_balance_ratio",
            when(
                col("oldbalanceOrg") > 0.0,
                col("amount") / col("oldbalanceOrg"),
            ).otherwise(0.0),
        )

        # 6. Compte émetteur totalement vidé
        res = res.withColumn(
            "orig_emptied",
            when(
                (col("oldbalanceOrg") > 0.0) & (col("newbalanceOrig") == 0.0),
                1.0,
            ).otherwise(0.0),
        )

        # 7. Soldes destinataire nuls avant et après
        res = res.withColumn(
            "dest_balance_zero",
            when(
                (col("oldbalanceDest") == 0.0) & (col("newbalanceDest") == 0.0),
                1.0,
            ).otherwise(0.0),
        )

        # 8. Heure de la journée (cyclique modulo 24)
        res = res.withColumn("hour_of_day", (col("step") % 24).cast("integer"))

        return res

    else:
        # Implémentation miroir pour Pandas (utilisée pour tests et validation locale)
        import pandas as pd

        res = df.copy()

        # 1. Montant et log_amount
        res["amount"] = res["amount"].astype(float)
        res["log_amount"] = np.log1p(res["amount"])

        # 2. One-hot encoding
        types = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
        for t in types:
            res[f"type_{t}"] = (res["type"] == t).astype(float)

        # 3. Erreur de solde émetteur
        is_cash_in = res["type"] == "CASH_IN"
        orig_err = np.where(
            is_cash_in,
            res["oldbalanceOrg"] + res["amount"] - res["newbalanceOrig"],
            res["oldbalanceOrg"] - res["amount"] - res["newbalanceOrig"],
        )
        res["orig_balance_error"] = orig_err.astype(float)

        # 4. Erreur de solde destinataire
        dest_err = np.where(
            is_cash_in,
            res["oldbalanceDest"] - res["amount"] - res["newbalanceDest"],
            res["oldbalanceDest"] + res["amount"] - res["newbalanceDest"],
        )
        res["dest_balance_error"] = dest_err.astype(float)

        # 5. Ratio montant sur solde (division par zéro protégée)
        safe_ratio = np.where(
            res["oldbalanceOrg"] > 0.0,
            res["amount"] / res["oldbalanceOrg"],
            0.0,
        )
        res["amount_to_balance_ratio"] = safe_ratio.astype(float)

        # 6. Compte émetteur vidé
        orig_emptied_cond = (res["oldbalanceOrg"] > 0.0) & (res["newbalanceOrig"] == 0.0)
        res["orig_emptied"] = orig_emptied_cond.astype(float)

        # 7. Soldes destinataire nuls
        dest_zero_cond = (res["oldbalanceDest"] == 0.0) & (res["newbalanceDest"] == 0.0)
        res["dest_balance_zero"] = dest_zero_cond.astype(float)

        # 8. Heure de la journée
        res["hour_of_day"] = (res["step"] % 24).astype(int)

        return res

