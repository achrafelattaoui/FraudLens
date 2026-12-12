"""Validateur de qualité pour la couche Silver basé sur Great Expectations.

Applique la suite d'expectations configurée dans silver_expectations.json :
- Déduplique le lot au préalable sur transaction_id en conservant la 1ère occurrence (par offset).
- Distingue les règles bloquantes (rejet vers quarantaine) des règles non bloquantes.
- Évalue l'incohérence des soldes selon le type d'opération (CASH_IN: old + amount == new,
  autres: old - amount == new) avec tolérance de 0.01 et calcul du taux par type.
- Ne stocke JAMAIS la valeur brute pour les messages en quarantaine.
"""

from datetime import datetime, timezone
import json
import os
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd

from src.streaming.pseudonymization import pseudonymize_identifier


def load_expectation_suite(suite_path: Optional[str] = None) -> Dict[str, Any]:
    """Charge la suite de règles Great Expectations depuis le fichier JSON."""
    if suite_path is None:
        base_dir = os.path.dirname(os.path.abspath(__file__))
        suite_path = os.path.join(base_dir, "gx_suites", "silver_expectations.json")

    if not os.path.exists(suite_path):
        raise FileNotFoundError(f"Fichier de suite Great Expectations introuvable : {suite_path}")

    with open(suite_path, "r", encoding="utf-8") as f:
        return json.load(f)


class QualityValidator:
    """Moteur de validation de qualité par lot conforme Great Expectations."""

    def __init__(self, suite_path: Optional[str] = None):
        self.suite = load_expectation_suite(suite_path)
        self.expectations = self.suite.get("expectations", [])

    def validate_batch(
        self,
        df: pd.DataFrame,
        batch_id: int,
        secret_key: Optional[bytes] = None,
    ) -> Tuple[pd.DataFrame, List[Dict[str, Any]], Dict[str, Any]]:
        """Valide un DataFrame Pandas représentant les lignes parsées d'un micro-batch.

        Returns:
            - valid_df: DataFrame des lignes conformes
            - quarantine_records: Liste des enregistrements rejetés (avec motifs, sans valeur brute)
            - quality_report: Rapport de validation du lot avec taux par règle et par type
        """
        now_iso = datetime.now(timezone.utc).isoformat()
        initial_count = len(df)

        if initial_count == 0:
            empty_report = {
                "batch_id": batch_id,
                "timestamp": now_iso,
                "total_records": 0,
                "intra_batch_duplicates": 0,
                "valid_records": 0,
                "quarantined_records": 0,
                "rates_per_rule": {},
                "inconsistent_balance_by_type": {},
            }
            return df, [], empty_report

        # ---------------------------------------------------------------------
        # 1. Déduplication intra-lot sur transaction_id (par offset croissant)
        # Conserve la 1ère occurrence et compte les autres comme doublons ignorés
        # (ne vont PAS en quarantaine ; le MERGE gère les doublons inter-lots).
        # ---------------------------------------------------------------------
        intra_batch_duplicates = 0
        if "transaction_id" in df.columns:
            # Tri par offset si disponible pour garantir la conservation du premier message
            if "_bronze_offset" in df.columns:
                df = df.sort_values(by="_bronze_offset", ascending=True)

            duplicated_mask = df.duplicated(subset=["transaction_id"], keep="first")
            intra_batch_duplicates = int(duplicated_mask.sum())
            df = df[~duplicated_mask].reset_index(drop=True)

        total_rows = len(df)
        row_failures: Dict[int, List[str]] = {i: [] for i in range(total_rows)}
        rates_per_rule: Dict[str, Dict[str, Any]] = {}
        inconsistent_balance_by_type: Dict[str, Dict[str, Any]] = {}

        # ---------------------------------------------------------------------
        # 2. Évaluation des règles de la suite Great Expectations
        # ---------------------------------------------------------------------
        for exp in self.expectations:
            exp_type = exp.get("expectation_type")
            kwargs = exp.get("kwargs", {})
            meta = exp.get("meta", {})
            is_blocking = meta.get("blocking", True)
            rule_id = meta.get("reason", exp_type)

            failed_indices: Set[int] = set()

            if exp_type == "expect_column_values_to_not_be_null":
                col_name = kwargs.get("column")
                if col_name in df.columns:
                    null_mask = df[col_name].isnull()
                    failed_indices = set(df.index[null_mask].tolist())

            elif exp_type == "expect_column_values_to_be_in_set":
                col_name = kwargs.get("column")
                valid_set = set(kwargs.get("value_set", []))
                if col_name in df.columns:
                    invalid_mask = ~df[col_name].isin(valid_set) | df[col_name].isnull()
                    failed_indices = set(df.index[invalid_mask].tolist())

            elif exp_type == "expect_column_values_to_be_between":
                col_name = kwargs.get("column")
                min_val = kwargs.get("min_value")
                max_val = kwargs.get("max_value")
                if col_name in df.columns:
                    series = pd.to_numeric(df[col_name], errors="coerce")
                    cond = pd.Series(True, index=df.index)
                    if min_val is not None:
                        cond = cond & (series >= min_val)
                    if max_val is not None:
                        cond = cond & (series <= max_val)
                    failed_indices = set(df.index[~cond | series.isnull()].tolist())

            elif exp_type == "expect_column_pair_values_balance_consistency":
                # RÈGLE NON BLOQUANTE des soldes selon le type :
                # Pour CASH_IN : oldbalanceOrg + amount == newbalanceOrig
                # Pour les autres types : oldbalanceOrg - amount == newbalanceOrig
                # Tolérance : 0.01. Ne rejette pas la ligne (signal de fraude).
                col_type = kwargs.get("col_type", "type")
                col_old = kwargs.get("col_old", "oldbalanceOrg")
                col_amount = kwargs.get("col_amount", "amount")
                col_new = kwargs.get("col_new", "newbalanceOrig")
                tolerance = float(kwargs.get("tolerance", 0.01))

                required_cols = {col_type, col_old, col_amount, col_new}
                if required_cols.issubset(df.columns):
                    old_s = pd.to_numeric(df[col_old], errors="coerce")
                    amt_s = pd.to_numeric(df[col_amount], errors="coerce")
                    new_s = pd.to_numeric(df[col_new], errors="coerce")
                    type_s = df[col_type].astype(str)

                    # Calcul du solde attendu conditionnel
                    is_cash_in = type_s == "CASH_IN"
                    expected_new = pd.Series(index=df.index, dtype=float)
                    expected_new[is_cash_in] = old_s[is_cash_in] + amt_s[is_cash_in]
                    expected_new[~is_cash_in] = old_s[~is_cash_in] - amt_s[~is_cash_in]

                    diff = (expected_new - new_s).abs()
                    inconsistent_mask = diff > tolerance
                    failed_indices = set(df.index[inconsistent_mask].tolist())

                    # Calcul des statistiques par type de transaction
                    for t_name in df[col_type].dropna().unique():
                        t_mask = df[col_type] == t_name
                        total_t = int(t_mask.sum())
                        inconsistent_t = int((t_mask & inconsistent_mask).sum())
                        rate_t = round(inconsistent_t / total_t, 4) if total_t > 0 else 0.0
                        inconsistent_balance_by_type[str(t_name)] = {
                            "total": total_t,
                            "inconsistent": inconsistent_t,
                            "rate": rate_t,
                        }

            # Enregistrement des métriques par règle
            failed_count = len(failed_indices)
            failure_rate = round(failed_count / total_rows, 4) if total_rows > 0 else 0.0

            rates_per_rule[rule_id] = {
                "blocking": is_blocking,
                "unexpected_count": failed_count,
                "unexpected_rate": failure_rate,
            }

            # Seules les règles bloquantes alimentent la mise en quarantaine
            if is_blocking:
                for idx in failed_indices:
                    row_failures[idx].append(rule_id)

        # ---------------------------------------------------------------------
        # 3. Séparation valides vs quarantaine (sans aucune valeur brute)
        # ---------------------------------------------------------------------
        valid_indices: List[int] = []
        quarantine_records: List[Dict[str, Any]] = []

        for idx in range(total_rows):
            reasons = row_failures[idx]
            row_dict = df.iloc[idx].to_dict()

            if not reasons:
                valid_indices.append(idx)
            else:
                partition = row_dict.get("_bronze_partition", 0)
                offset = row_dict.get("_bronze_offset", 0)

                # Pseudonymisation des identifiants si présents, JAMAIS de données brutes
                sanitized_payload = {}
                for k, v in row_dict.items():
                    if k in ("nameOrig", "nameDest"):
                        sanitized_payload[k] = (
                            pseudonymize_identifier(str(v), secret_key) if v is not None else None
                        )
                    elif not k.startswith("_bronze_"):
                        sanitized_payload[k] = v

                quarantine_records.append({
                    "partition": int(partition) if pd.notnull(partition) else 0,
                    "offset": int(offset) if pd.notnull(offset) else 0,
                    "rejection_reason": "; ".join(reasons),
                    "batch_id": int(batch_id),
                    "quarantined_at": now_iso,
                    "masked_payload": json.dumps(sanitized_payload, default=str, ensure_ascii=False),
                })

        valid_df = df.iloc[valid_indices].copy()

        quality_report = {
            "batch_id": int(batch_id),
            "timestamp": now_iso,
            "total_records": initial_count,
            "intra_batch_duplicates": intra_batch_duplicates,
            "records_evaluated": total_rows,
            "valid_records": len(valid_df),
            "quarantined_records": len(quarantine_records),
            "rates_per_rule": rates_per_rule,
            "inconsistent_balance_by_type": inconsistent_balance_by_type,
        }

        return valid_df, quarantine_records, quality_report
