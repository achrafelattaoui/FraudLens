"""Tests unitaires de la logique Spark MLlib (src/models/train_mllib.py) et de compare.py."""

import pytest

from src.models.compare import infer_library, normalize_model_name
from src.models.train_mllib import (
    build_mllib_pipeline,
    extract_probabilities_sorted,
    resolve_active_features,
)


def test_resolve_active_features_complet_and_a1():
    """Vérifie la résolution des configurations complet et A1."""
    feats_full, _, cfg_full = resolve_active_features(None)
    assert cfg_full == "complet"
    assert len(feats_full) == 13

    feats_a1, _, cfg_a1 = resolve_active_features(
        "orig_balance_error,dest_balance_error,orig_emptied,amount_to_balance_ratio"
    )
    assert cfg_a1 == "A1"
    assert len(feats_a1) == 9


@pytest.mark.slow
def test_build_mllib_pipeline_and_vector_to_array_no_udf():
    """Vérifie VectorAssembler, weightCol et extraction de probabilité sans UDF Python."""
    from pyspark.sql import functions as F
    from src.streaming.spark_session import get_spark

    spark = get_spark("Test-MLlib-Pipeline", shuffle_partitions=2)
    rows = [
        (i, float(i), float(i % 2), 1 if i >= 6 else 0, 2.0 if i >= 6 else 1.0)
        for i in range(1, 13)
    ]
    sdf = spark.createDataFrame(rows, ["transaction_id", "amount", "hour_of_day", "isFraud", "class_weight"])

    pipe, params = build_mllib_pipeline("gbt_mllib", ["amount", "hour_of_day"], seed=42, max_iter_gbt=5, max_depth_gbt=3)
    assert params["maxDepth"] == 3
    assert params["weightCol"] == "class_weight"

    model = pipe.fit(sdf)
    scored = model.transform(sdf)
    y_true, probs, _ = extract_probabilities_sorted(scored)
    assert len(y_true) == 12
    assert len(probs) == 12
    assert (probs >= 0.0).all() and (probs <= 1.0).all()


def test_compare_normalization_and_library():
    """Vérifie le renommage gbt -> hist_gbt_sklearn et la détection de bibliothèque."""
    assert normalize_model_name("gbt") == "hist_gbt_sklearn"
    assert normalize_model_name("xgboost") == "xgboost"
    assert infer_library("gbt_mllib", {"library": "mllib"}, {}) == "mllib"
    assert infer_library("hist_gbt_sklearn", {}, {}) == "sklearn"
    assert infer_library("xgboost", {}, {}) == "xgboost"
