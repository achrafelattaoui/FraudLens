"""Explications locales exactes (TreeSHAP via XGBoost pred_contribs=True) sans paquet shap.

Calcule les contributions marginales en log-odds pour les transactions alertées uniquement,
vérifie que sigmoïde(somme des contributions + terme de base) restitue le score du modèle,
et génère une phrase explicative en français mentionnant obligatoirement :
« contributions du modèle, pas une preuve de fraude ».
"""

import math
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np
import xgboost as xgb

from src.features.transaction_features import LABEL_COLUMN

EXPLANATION_DISCLAIMER = "contributions du modèle, pas une preuve de fraude"
FORBIDDEN_EXPLAIN_COLUMNS = frozenset({LABEL_COLUMN, "label_vrai", "isFlaggedFraud"})
OPERATION_TYPE_FEATURES = frozenset({
    "type_TRANSFER", "type_CASH_OUT", "type_PAYMENT", "type_CASH_IN", "type_DEBIT",
    "is_transfer", "is_cash_out",
})


def sigmoid(x: np.ndarray) -> np.ndarray:
    """Fonction logistique numériquement stable."""
    clipped = np.clip(x, -500.0, 500.0)
    return 1.0 / (1.0 + np.exp(-clipped))


def _format_number_fr(value: float) -> str:
    return f"{float(value):,.2f}".replace(",", " ")


def _extract_hour(row_context: Mapping[str, Any], value_map: Mapping[str, float]) -> Optional[int]:
    if "hour_of_day" in value_map:
        return int(round(value_map["hour_of_day"])) % 24
    if row_context.get("step") is not None:
        return int(row_context["step"]) % 24
    return None


_TYPE_LABELS_FR: Dict[str, str] = {
    "TRANSFER": "transfert",
    "CASH_OUT": "retrait d'espèces",
    "PAYMENT": "paiement marchand",
    "CASH_IN": "dépôt d'espèces",
    "DEBIT": "débit bancaire",
}


def _phrase_for_feature(
    feature: str,
    value: float,
    contribution: float,
    row_context: Mapping[str, Any],
    value_map: Mapping[str, float],
) -> str:
    tx_type = str(row_context.get("type", "")).upper()
    tx_label = _TYPE_LABELS_FR.get(tx_type)
    positive = contribution >= 0.0
    op_suffix = (
        " pour un transfert" if tx_type == "TRANSFER"
        else " pour un retrait d'espèces" if tx_type == "CASH_OUT"
        else f" pour un {tx_label}" if tx_label
        else ""
    )

    if feature == "amount":
        adj = "élevé" if positive else "modéré"
        return f"montant {adj} ({_format_number_fr(value)} unités monétaires){op_suffix}"

    if feature == "log_amount":
        adj = "élevé" if positive else "modéré"
        real_amount = row_context.get("amount", value_map.get("amount"))
        if real_amount is not None:
            return f"montant {adj} ({_format_number_fr(float(real_amount))} unités monétaires){op_suffix}"
        return f"montant {adj} en échelle logarithmique ({value:.2f}){op_suffix}"

    if feature == "dest_balance_zero":
        return "solde destinataire nul" if value >= 0.5 else "solde destinataire non nul"

    if feature == "orig_emptied":
        return "compte émetteur entièrement vidé" if value >= 0.5 else "compte émetteur non vidé"

    if feature == "orig_balance_error":
        return f"écart de solde sur le compte émetteur ({_format_number_fr(value)} unités monétaires)"

    if feature == "dest_balance_error":
        return f"écart de solde sur le compte destinataire ({_format_number_fr(value)} unités monétaires)"

    if feature == "amount_to_balance_ratio":
        return f"ratio montant/solde de {value:.2f}"

    if feature in ("type_TRANSFER", "is_transfer"):
        return "opération de type transfert" if value >= 0.5 else (f"opération de type {tx_label}" if tx_label else "autre type d'opération")

    if feature in ("type_CASH_OUT", "is_cash_out"):
        return "opération de type retrait d'espèces" if value >= 0.5 else (f"opération de type {tx_label}" if tx_label else "autre type d'opération")

    if feature == "type_PAYMENT":
        return "opération de type paiement marchand" if value >= 0.5 else (f"opération de type {tx_label}" if tx_label else "autre type d'opération")

    if feature == "type_CASH_IN":
        return "opération de type dépôt d'espèces" if value >= 0.5 else (f"opération de type {tx_label}" if tx_label else "autre type d'opération")

    if feature == "type_DEBIT":
        return "opération de type débit bancaire" if value >= 0.5 else (f"opération de type {tx_label}" if tx_label else "autre type d'opération")

    if feature == "hour_of_day":
        hour = int(round(value)) % 24
        return f"transaction à {hour} h du matin" if hour < 6 else f"transaction à {hour} h"

    return f"variable {feature} = {value:.3f}"


def format_explanation_text(
    top_features: Sequence[Mapping[str, Any]],
    row_context: Optional[Mapping[str, Any]] = None,
    all_feature_values: Optional[Mapping[str, float]] = None,
) -> str:
    """Génère une phrase française : 3 principaux facteurs de risque, facteurs rassurants hors type d'opération."""
    ctx = row_context or {}
    val_map: Dict[str, float] = dict(all_feature_values or {})
    for item in top_features:
        val_map.setdefault(str(item["feature"]), float(item["value"]))

    risk_parts: List[str] = []
    safe_parts: List[str] = []
    seen = set()

    for item in top_features:
        feat = str(item["feature"])
        contrib = float(item["contribution"])
        if contrib < 0.0 and feat in OPERATION_TYPE_FEATURES:
            continue
        phrase = _phrase_for_feature(
            feature=feat,
            value=float(item["value"]),
            contribution=contrib,
            row_context=ctx,
            value_map=val_map,
        )
        if phrase in seen:
            continue
        seen.add(phrase)
        if contrib >= 0.0 and len(risk_parts) < 3:
            risk_parts.append(phrase)
        elif contrib < 0.0:
            safe_parts.append(phrase)

    sections: List[str] = []
    if risk_parts:
        sections.append("Facteurs de risque : " + ", ".join(risk_parts))
    if safe_parts:
        sections.append("Facteurs rassurants : " + ", ".join(safe_parts))
    body = ". ".join(sections) if sections else "Aucun facteur de risque saillant"
    return f"{body} — {EXPLANATION_DISCLAIMER}"


def _get_booster(model: Any) -> xgb.Booster:
    if isinstance(model, xgb.Booster):
        return model
    if hasattr(model, "get_booster"):
        return model.get_booster()
    raise TypeError(f"Le modèle de type {type(model).__name__} ne expose pas de Booster XGBoost.")


def compute_xgboost_explanations(
    model: Any,
    X: np.ndarray,
    active_features: Sequence[str],
    scores: Sequence[float],
    row_contexts: Optional[Sequence[Mapping[str, Any]]] = None,
    top_k: int = 3,
) -> Tuple[List[Dict[str, Any]], float]:
    """Calcule pred_contribs=True et retourne (explications_par_ligne, ecart_maximal).

    Vérifie l'absence de fuite de label_vrai / isFraud et la cohérence exacte entre
    sigmoïde(somme des contributions + terme de base) et le score du modèle.
    """
    features_list = list(active_features)
    forbidden = FORBIDDEN_EXPLAIN_COLUMNS.intersection(features_list)
    if forbidden:
        raise ValueError(f"Sécurité anti-fuite : variables interdites dans l'explication : {sorted(forbidden)}")

    X_arr = np.asarray(X, dtype=float)
    if X_arr.ndim != 2 or X_arr.shape[1] != len(features_list):
        raise ValueError(
            f"Dimensions incompatibles : X={X_arr.shape}, active_features={len(features_list)}"
        )
    if len(X_arr) == 0:
        return [], 0.0

    booster = _get_booster(model)
    dmat = (
        xgb.DMatrix(X_arr, feature_names=features_list)
        if booster.feature_names is not None
        else xgb.DMatrix(X_arr)
    )
    contribs = np.asarray(booster.predict(dmat, pred_contribs=True), dtype=float)
    margin_sum = contribs.sum(axis=1)
    reconstructed = sigmoid(margin_sum)
    scores_arr = np.asarray(scores, dtype=float)
    max_diff = float(np.max(np.abs(reconstructed - scores_arr)))

    results: List[Dict[str, Any]] = []
    for idx in range(len(X_arr)):
        row_contribs = contribs[idx, :-1]
        base_value = float(contribs[idx, -1])
        order = np.argsort(-np.abs(row_contribs))[:top_k]

        top_features = [
            {
                "feature": features_list[j],
                "value": float(X_arr[idx, j]),
                "contribution": float(row_contribs[j]),
            }
            for j in order
        ]
        all_vals = {features_list[j]: float(X_arr[idx, j]) for j in range(len(features_list))}
        ctx = row_contexts[idx] if row_contexts is not None else {}
        text = format_explanation_text(top_features, row_context=ctx, all_feature_values=all_vals)

        results.append({
            "explanation": {
                "method": "xgboost_pred_contribs",
                "base_value": base_value,
                "margin_sum": float(margin_sum[idx]),
                "reconstructed_score": float(reconstructed[idx]),
                "top_features": top_features,
            },
            "explanation_text": text,
        })

    return results, max_diff
