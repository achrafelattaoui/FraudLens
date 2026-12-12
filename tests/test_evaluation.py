"""Tests unitaires du module d'évaluation et de métriques métier (src/models/evaluate.py)."""

import numpy as np
import pytest

from src.models.evaluate import (
    bootstrap_ci,
    business_cost,
    choose_threshold_for_precision,
    choose_threshold_for_precision_info,
    compute_pr_auc,
    compute_roc_auc,
    compute_three_level_thresholds,
    evaluate_three_levels,
    logit_midpoint_threshold,
    metrics_at_threshold,
)


def test_perfect_ranking_pr_auc_and_roc_auc():
    """Vérifie qu'un classement parfait produit un PR-AUC et un ROC-AUC exactement égaux à 1.0."""
    y_true = np.array([0, 0, 0, 0, 1, 1])
    # Scores parfaitement séparés : les positifs ont des scores strictement supérieurs aux négatifs
    scores = np.array([0.1, 0.2, 0.3, 0.4, 0.85, 0.95])

    pr_auc = compute_pr_auc(y_true, scores)
    roc_auc = compute_roc_auc(y_true, scores)

    assert pr_auc == 1.0
    assert roc_auc == 1.0


def test_choose_threshold_respects_min_precision():
    """Vérifie que choose_threshold_for_precision sélectionne un seuil garantissant precision >= min_precision."""
    y_true = np.array([0, 0, 0, 1, 0, 1, 1, 1])
    scores = np.array([0.10, 0.20, 0.35, 0.45, 0.50, 0.70, 0.85, 0.90])

    # Seuil pour précision >= 0.75
    chosen_threshold = choose_threshold_for_precision(y_true, scores, min_precision=0.75)
    metrics = metrics_at_threshold(y_true, scores, chosen_threshold)

    assert metrics["precision"] >= 0.75
    assert metrics["recall"] > 0.0


def test_business_cost_manual_calculation():
    """Vérifie le calcul exact du coût métier par calcul analytique manuel.

    Cas de test :
    - Transaction 0 : y_true=1, y_pred=1 (Vrai Positif) -> Montant intercepté
    - Transaction 1 : y_true=1, y_pred=0 (Faux Négatif) -> Fraude manquée = 2500.0 €
    - Transaction 2 : y_true=0, y_pred=1 (Faux Positif) -> Coût d'investigation = 10.0 €
    - Transaction 3 : y_true=0, y_pred=1 (Faux Positif) -> Coût d'investigation = 10.0 €
    - Transaction 4 : y_true=0, y_pred=0 (Vrai Négatif) -> Coût = 0 €

    Coût total attendu = 2500.0 + (10.0 * 2) = 2520.0 €
    """
    y_true = np.array([1, 1, 0, 0, 0])
    y_pred = np.array([1, 0, 1, 1, 0])
    amounts = np.array([15000.0, 2500.0, 300.0, 45.0, 80.0])
    fp_cost = 10.0

    cost = business_cost(y_true=y_true, y_pred=y_pred, amounts=amounts, fp_cost=fp_cost)

    assert cost == 2520.0


def test_business_cost_custom_fp_cost():
    """Vérifie la sensibilité du coût métier au paramètre fp_cost."""
    y_true = np.array([1, 0])
    y_pred = np.array([0, 1])
    amounts = np.array([1000.0, 50.0])

    cost_10 = business_cost(y_true, y_pred, amounts, fp_cost=10.0)
    cost_50 = business_cost(y_true, y_pred, amounts, fp_cost=50.0)

    assert cost_10 == 1000.0 + 10.0
    assert cost_50 == 1000.0 + 50.0


def test_error_raised_if_no_fraud_present():
    """Vérifie qu'une exception explicite est levée si aucune fraude n'est présente dans y_true."""
    y_true_no_fraud = np.array([0, 0, 0, 0, 0])
    scores = np.array([0.1, 0.2, 0.3, 0.4, 0.5])

    with pytest.raises(ValueError) as exc_pr:
        compute_pr_auc(y_true_no_fraud, scores)
    assert "Aucune transaction frauduleuse" in str(exc_pr.value)

    with pytest.raises(ValueError) as exc_roc:
        compute_roc_auc(y_true_no_fraud, scores)
    assert "Aucune transaction frauduleuse" in str(exc_roc.value)

    with pytest.raises(ValueError) as exc_thresh:
        choose_threshold_for_precision(y_true_no_fraud, scores)
    assert "Aucune transaction frauduleuse" in str(exc_thresh.value)


def test_bootstrap_ci_bounds():
    """Vérifie que les bornes bootstrap encadrent les métriques observées."""
    y_true = np.array([0, 0, 0, 0, 0, 0, 1, 1, 1, 1])
    scores = np.array([0.05, 0.1, 0.15, 0.2, 0.3, 0.4, 0.7, 0.8, 0.9, 0.95])
    ci = bootstrap_ci(y_true, scores, threshold=0.5, n_boot=200, seed=42)

    pr_low, pr_high = ci["pr_auc"]
    rec_low, rec_high = ci["recall"]
    assert 0.0 <= pr_low <= pr_high <= 1.0
    assert 0.0 <= rec_low <= rec_high <= 1.0
    assert pr_low == 1.0 and pr_high == 1.0


def test_logit_midpoint_threshold_symmetric():
    """Vérifie le calcul du seuil au milieu en échelle logit (ex. 0.1 et 0.9 -> 0.5)."""
    y_val = np.array([0, 0, 1, 1])
    scores_val = np.array([0.05, 0.10, 0.90, 0.95])
    res = logit_midpoint_threshold(y_val, scores_val)

    assert res["max_normal_score"] == 0.10
    assert res["min_fraud_score"] == 0.90
    assert res["gap_exists"] is True
    assert abs(res["threshold"] - 0.5) < 1e-9


def test_evaluate_three_levels_zones():
    """Vérifie la répartition exacte en 3 zones (laisser passer, vérifier, bloquer)."""
    y_true = np.array([0, 0, 1, 0, 1, 1])
    scores = np.array([0.05, 0.20, 0.30, 0.50, 0.85, 0.95])

    res = evaluate_three_levels(y_true, scores, low_threshold=0.15, high_threshold=0.80)
    z = res["zones"]

    assert z["laisser_passer"] == {"normales": 1, "fraudes": 0, "total": 1, "part_pct": pytest.approx(100.0 / 6.0)}
    assert z["verifier"] == {"normales": 2, "fraudes": 1, "total": 3, "part_pct": pytest.approx(50.0)}
    assert z["bloquer"] == {"normales": 0, "fraudes": 2, "total": 2, "part_pct": pytest.approx(100.0 / 3.0)}
    assert res["human_review_queue"] == 3

    with pytest.raises(ValueError):
        evaluate_three_levels(y_true, scores, low_threshold=0.9, high_threshold=0.2)


def test_choose_threshold_info_fallback_when_constraint_not_met():
    """Vérifie le statut et la règle de repli quand aucun seuil n'atteint min_precision."""
    y_true = np.array([0, 0, 0, 0, 0, 1])
    scores = np.array([0.8, 0.7, 0.6, 0.5, 0.4, 0.3])  # Précision max < 0.90

    info = choose_threshold_for_precision_info(y_true, scores, min_precision=0.90)
    assert info["precision_constraint_met"] is False
    assert "repli:" in info["rule"]

    y_ok = np.array([0, 0, 1, 1])
    s_ok = np.array([0.1, 0.2, 0.8, 0.9])
    info_ok = choose_threshold_for_precision_info(y_ok, s_ok, min_precision=0.90)
    assert info_ok["precision_constraint_met"] is True


def test_compute_three_level_thresholds_gap_and_overlap():
    """Vérifie le calcul des seuils bas/haut sur validation (avec et sans écart strict)."""
    # Cas 1 : séparation stricte (max_norm=0.10 avec FP=1 donnant précision=10/11 >= 0.90 -> t_low=0.10, t_high=0.50)
    y_sep = np.array([0] * 10 + [1] * 10)
    s_sep = np.array([0.01] * 9 + [0.10] + [0.90] + [0.95] * 9)
    res_sep = compute_three_level_thresholds(y_sep, s_sep, low_min_precision=0.90, high_min_precision=0.99)
    assert res_sep["threshold_low_verify"] < res_sep["threshold_high_block"]
    assert abs(res_sep["threshold_high_block"] - 0.5) < 1e-9

    # Cas 2 : chevauchement -> seuil haut >= seuil bas
    y_ov = np.array([0, 0, 0, 1, 0, 1, 1])
    s_ov = np.array([0.1, 0.2, 0.3, 0.4, 0.45, 0.7, 0.9])
    res_ov = compute_three_level_thresholds(y_ov, s_ov, low_min_precision=0.75, high_min_precision=0.99)
    assert res_ov["threshold_low_verify"] <= res_ov["threshold_high_block"]





