"""Tests unitaires du modèle ANN (MLP PyTorch CPU) et de ses garanties MLOps."""

import numpy as np

from src.models.train_ann import (
    FraudMLP,
    predict_ann_probabilities,
    train_ann_classifier,
)


def _make_binary_data(n_train: int = 300, n_val: int = 120, n_features: int = 8, seed: int = 42):
    rng = np.random.default_rng(seed)
    X_train = rng.normal(0.0, 1.0, size=(n_train, n_features))
    y_train = (X_train[:, 0] + X_train[:, 1] > 1.5).astype(int)
    if np.sum(y_train == 1) < 5:
        y_train[:10] = 1

    X_val = rng.normal(0.0, 1.0, size=(n_val, n_features))
    y_val = (X_val[:, 0] + X_val[:, 1] > 1.5).astype(int)
    if np.sum(y_val == 1) < 5:
        y_val[:10] = 1

    return X_train, y_train, X_val, y_val


def test_ann_architecture_layers():
    """Vérifie l'architecture exacte entrée -> 32 -> 16 -> 1 avec Dropout(0.2)."""
    model = FraudMLP(input_dim=13, dropout=0.2)
    linear_dims = [
        (m.in_features, m.out_features)
        for m in model.net
        if hasattr(m, "in_features")
    ]
    assert linear_dims == [(13, 32), (32, 16), (16, 1)]


def test_ann_no_leakage_from_val_into_scaler():
    """Vérifie que StandardScaler n'est ajusté que sur X_train (aucune fuite de validation)."""
    rng = np.random.default_rng(7)
    X_train = rng.normal(0.0, 1.0, size=(120, 6))
    y_train = np.array([0] * 100 + [1] * 20)

    # Validation très décalée : ne doit pas affecter mean_ ni scale_ du scaler
    X_val = rng.normal(5000.0, 100.0, size=(40, 6))
    y_val = np.array([0] * 30 + [1] * 10)

    res = train_ann_classifier(
        X_train=X_train,
        y_train=y_train,
        X_val=X_val,
        y_val=y_val,
        max_epochs=3,
        batch_size=64,
        seed=42,
    )
    np.testing.assert_allclose(res["scaler"].mean_, X_train.astype(np.float32).mean(axis=0), atol=1e-5)
    np.testing.assert_allclose(res["scaler"].scale_, X_train.astype(np.float32).std(axis=0), atol=1e-5)


def test_ann_reproducibility_with_fixed_seed():
    """Vérifie la reproductibilité exacte des prédictions et de pos_weight à graine fixée."""
    X_train, y_train, X_val, y_val = _make_binary_data()

    res1 = train_ann_classifier(
        X_train, y_train, X_val, y_val, max_epochs=8, batch_size=64, seed=42
    )
    res2 = train_ann_classifier(
        X_train, y_train, X_val, y_val, max_epochs=8, batch_size=64, seed=42
    )

    p1 = predict_ann_probabilities(res1["model"], res1["scaler"], X_val)
    p2 = predict_ann_probabilities(res2["model"], res2["scaler"], X_val)

    assert res1["pos_weight"] == res2["pos_weight"]
    assert res1["epochs_run"] == res2["epochs_run"]
    assert np.all(np.isfinite(p1))
    assert np.all((p1 >= 0.0) & (p1 <= 1.0))
    np.testing.assert_allclose(p1, p2, atol=1e-6)
