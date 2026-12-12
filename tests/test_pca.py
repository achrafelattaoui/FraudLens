"""Tests unitaires de l'analyse PCA et du détecteur par erreur de reconstruction."""

import numpy as np
import pytest

from src.models.pca_analysis import (
    A1_EXCLUDED_FEATURES,
    PCAReconstructionDetector,
    build_pc1_pc2_projection,
    fit_exploratory_pca,
    get_feature_configs,
)


def _make_subspace_dataset(n_normal: int = 200, n_features: int = 8, seed: int = 42):
    """Génère un jeu normal proche d'un sous-espace de rang 2."""
    rng = np.random.default_rng(seed)
    latent = rng.normal(0.0, 1.0, size=(n_normal, 2))
    proj = rng.normal(0.0, 1.0, size=(2, n_features))
    noise = rng.normal(0.0, 0.02, size=(n_normal, n_features))
    return latent @ proj + noise


def test_no_leakage_from_val_or_test():
    """Vérifie que StandardScaler et PCA ne sont ajustés que sur train (et normales train pour le détecteur)."""
    rng = np.random.default_rng(123)
    X_train_norm = rng.normal(0.0, 1.0, size=(80, 6))
    X_train_fraud = rng.normal(500.0, 10.0, size=(5, 6))
    X_train = np.vstack([X_train_norm, X_train_fraud])
    y_train = np.array([0] * 80 + [1] * 5)

    # Des jeux val/test très décalés ne doivent jamais influencer la standardisation du fit
    X_val = rng.normal(10000.0, 50.0, size=(20, 6))
    X_test = rng.normal(-10000.0, 50.0, size=(20, 6))
    assert X_val.mean() > 5000.0 and X_test.mean() < -5000.0

    feat_names = [f"f{i}" for i in range(6)]
    exp = fit_exploratory_pca(X_train, feat_names, random_state=42)
    np.testing.assert_allclose(exp["scaler"].mean_, X_train.mean(axis=0), atol=1e-12)
    np.testing.assert_allclose(exp["scaler"].scale_, X_train.std(axis=0), atol=1e-12)

    # Pour le détecteur non supervisé, seules les transactions normales de train doivent servir au fit
    detector = PCAReconstructionDetector(variance_target=0.95, random_state=42)
    detector.fit(X_train, y_train)
    np.testing.assert_allclose(detector.scaler_.mean_, X_train_norm.mean(axis=0), atol=1e-12)
    np.testing.assert_allclose(detector.scaler_.scale_, X_train_norm.std(axis=0), atol=1e-12)


def test_artificial_outlier_has_higher_reconstruction_error():
    """Vérifie qu'un point aberrant artificiel produit une erreur de reconstruction nettement supérieure."""
    X_train = _make_subspace_dataset(n_normal=250, n_features=8, seed=7)
    y_train = np.zeros(len(X_train), dtype=int)

    detector = PCAReconstructionDetector(variance_target=0.95, random_state=42)
    detector.fit(X_train, y_train)

    X_normal_test = _make_subspace_dataset(n_normal=30, n_features=8, seed=99)
    # Point aberrant orthogonal au sous-espace normal
    outlier = np.array([[25.0, -25.0, 25.0, -25.0, 25.0, -25.0, 25.0, -25.0]])

    err_normal = detector.reconstruction_error(X_normal_test)
    err_outlier = detector.reconstruction_error(outlier)[0]

    assert err_outlier > float(np.max(err_normal)) * 10.0


def test_pca_reproducibility_with_seed():
    """Vérifie la reproductibilité exacte à graine fixée (variance, composantes, projection, scores)."""
    X_data = _make_subspace_dataset(n_normal=150, n_features=6, seed=11)
    y_data = np.array([0] * 140 + [1] * 10)
    feat_names = [f"v{i}" for i in range(6)]

    exp1 = fit_exploratory_pca(X_data, feat_names, variance_target=0.95, random_state=42)
    exp2 = fit_exploratory_pca(X_data, feat_names, variance_target=0.95, random_state=42)
    assert exp1["n_components_95"] == exp2["n_components_95"]
    np.testing.assert_allclose(
        exp1["variance_df"]["variance_expliquee"].values,
        exp2["variance_df"]["variance_expliquee"].values,
        atol=1e-12,
    )

    proj1 = build_pc1_pc2_projection(
        exp1["scaler"], exp1["pca"], X_data, y_data, max_normal=50, seed=42
    )
    proj2 = build_pc1_pc2_projection(
        exp2["scaler"], exp2["pca"], X_data, y_data, max_normal=50, seed=42
    )
    assert len(proj1) == 60  # 10 fraudes + 50 normales tirées
    np.testing.assert_allclose(proj1[["PC1", "PC2"]].values, proj2[["PC1", "PC2"]].values, atol=1e-12)

    det1 = PCAReconstructionDetector(variance_target=0.95, random_state=42).fit(X_data, y_data)
    det2 = PCAReconstructionDetector(variance_target=0.95, random_state=42).fit(X_data, y_data)
    np.testing.assert_allclose(det1.reconstruction_error(X_data), det2.reconstruction_error(X_data), atol=1e-12)


def test_feature_configs_complet_and_a1():
    """Vérifie les deux configurations 'complet' (13 vars) et 'A1' (9 vars)."""
    configs = get_feature_configs()
    assert len(configs["complet"]) == 13
    assert len(configs["A1"]) == 9
    for excluded in A1_EXCLUDED_FEATURES:
        assert excluded in configs["complet"]
        assert excluded not in configs["A1"]
