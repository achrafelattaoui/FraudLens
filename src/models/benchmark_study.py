"""Étude comparative complète des 5 approches ML et optimisation XGBoost pour FraudLens.

Modèles comparés sur le même découpage temporel (train <= 400, val 401..550, test > 550)
et les 13 variables officielles (`FEATURE_COLUMNS`, sans `isFraud`) :
1. GBTClassifier (Spark MLlib, distribué, avec `weightCol`)
2. XGBoost (référence + version optimisée par recherche d'hyperparamètres)
3. Isolation Forest (non supervisé, calibré sur validation)
4. Artificial Neural Network (PyTorch MLP avec `pos_weight`)
5. PCA + classificateur adapté (`StandardScaler` + `PCA` 95 % variance + `LogisticRegression` équilibrée)
"""

import argparse
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Tuple

from dotenv import load_dotenv
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import mlflow
import numpy as np
import pandas as pd
from sklearn.decomposition import PCA
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)
from sklearn.model_selection import ParameterSampler
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
import xgboost as xgb

from src.features.transaction_features import FEATURE_COLUMNS, LABEL_COLUMN, validate_feature_columns
from src.models.evaluate import choose_threshold_for_precision_info
from src.models.train_ann import predict_ann_probabilities, train_ann_classifier
from src.models.train_mllib import build_mllib_pipeline, extract_probabilities_sorted
from src.streaming.features_job import split_by_step
from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensBenchmark")

# Palette claire cohérente avec src/ui/theme.py
PALETTE = {
    "bg": "#F7F8FA",
    "surface": "#FFFFFF",
    "border": "#E5E7EB",
    "text": "#1F2937",
    "muted": "#6B7280",
    "blue": "#2563EB",
    "blue_dark": "#1D4ED8",
    "green": "#15803D",
    "amber": "#B45309",
    "red": "#DC2626",
    "purple": "#7C3AED",
    "teal": "#0D9488",
}
MODEL_COLORS = [PALETTE["blue"], PALETTE["teal"], PALETTE["green"], PALETTE["amber"], PALETTE["red"], PALETTE["purple"]]


def _apply_light_plot_style() -> None:
    plt.rcParams.update({
        "figure.facecolor": PALETTE["surface"],
        "axes.facecolor": PALETTE["surface"],
        "axes.edgecolor": PALETTE["border"],
        "axes.labelcolor": PALETTE["text"],
        "xtick.color": PALETTE["text"],
        "ytick.color": PALETTE["text"],
        "text.color": PALETTE["text"],
        "grid.color": PALETTE["border"],
        "grid.linestyle": "--",
        "grid.linewidth": 0.7,
        "axes.grid": True,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "font.size": 10,
    })


def best_f1_threshold(y_true: np.ndarray, scores: np.ndarray) -> Tuple[float, float]:
    """Sélectionne sur la validation le seuil maximisant le F1-score."""
    prec, rec, thresh = precision_recall_curve(y_true, scores)
    if len(thresh) == 0:
        return 0.5, 0.0
    f1s = 2.0 * prec[:-1] * rec[:-1] / np.clip(prec[:-1] + rec[:-1], 1e-12, None)
    idx = int(np.nanargmax(f1s))
    return float(thresh[idx]), float(f1s[idx])


def compute_all_metrics(
    y_true: np.ndarray,
    scores: np.ndarray,
    threshold: float,
    *,
    train_time_s: float,
    inference_time_ms: float,
) -> Dict[str, Any]:
    """Calcule toutes les métriques demandées sur un découpage donné."""
    y_pred = (scores >= threshold).astype(int)
    tn, fp, fn, tp = [int(x) for x in confusion_matrix(y_true, y_pred, labels=[0, 1]).ravel()]
    fpr = float(fp / (fp + tn)) if (fp + tn) > 0 else 0.0
    fnr = float(fn / (fn + tp)) if (fn + tp) > 0 else 0.0
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "precision": float(precision_score(y_true, y_pred, zero_division=0)),
        "recall": float(recall_score(y_true, y_pred, zero_division=0)),
        "f1_score": float(f1_score(y_true, y_pred, zero_division=0)),
        "roc_auc": float(roc_auc_score(y_true, scores)),
        "pr_auc": float(average_precision_score(y_true, scores)),
        "tn": tn,
        "fp": fp,
        "fn": fn,
        "tp": tp,
        "fpr": fpr,
        "fnr": fnr,
        "threshold": float(threshold),
        "train_time_s": float(train_time_s),
        "inference_time_ms": float(inference_time_ms),
        "inference_ms_per_1k": float(inference_time_ms / max(len(y_true) / 1000.0, 1e-6)),
    }


def optimize_xgboost_hyperparams(
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
    *,
    n_iter: int = 18,
    seed: int = 42,
) -> Tuple[xgb.XGBClassifier, Dict[str, Any], pd.DataFrame]:
    """Optimise les 8 hyperparamètres XGBoost sur la validation selon PR-AUC."""
    n_neg = int(np.sum(y_train == 0))
    n_pos = max(1, int(np.sum(y_train == 1)))
    base_spw = float(n_neg / n_pos)

    param_grid = {
        "n_estimators": [150, 250, 350, 500],
        "max_depth": [3, 4, 6, 8],
        "learning_rate": [0.03, 0.05, 0.1, 0.15],
        "subsample": [0.75, 0.85, 1.0],
        "colsample_bytree": [0.75, 0.85, 1.0],
        "scale_pos_weight": [round(base_spw * 0.25, 2), round(base_spw * 0.5, 2), round(base_spw, 2), 1.0],
        "reg_alpha": [0.0, 0.1, 1.0, 5.0],
        "reg_lambda": [0.5, 1.0, 5.0, 10.0],
    }

    candidates = list(ParameterSampler(param_grid, n_iter=n_iter, random_state=seed))
    trials: List[Dict[str, Any]] = []
    best_score = -1.0
    best_model: Optional[xgb.XGBClassifier] = None
    best_params: Dict[str, Any] = {}

    for idx, params in enumerate(candidates, start=1):
        t0 = time.perf_counter()
        clf = xgb.XGBClassifier(
            **params,
            objective="binary:logistic",
            eval_metric="aucpr",
            tree_method="hist",
            n_jobs=-1,
            random_state=seed,
        )
        clf.fit(X_train, y_train)
        fit_s = time.perf_counter() - t0
        val_scores = clf.predict_proba(X_val)[:, 1]
        val_pr = float(average_precision_score(y_val, val_scores))
        val_roc = float(roc_auc_score(y_val, val_scores))
        th_f1, val_f1 = best_f1_threshold(y_val, val_scores)

        trials.append({
            "trial": idx,
            **params,
            "val_pr_auc": val_pr,
            "val_roc_auc": val_roc,
            "val_best_f1": val_f1,
            "val_best_f1_threshold": th_f1,
            "fit_time_s": fit_s,
        })
        if val_pr > best_score:
            best_score = val_pr
            best_model = clf
            best_params = dict(params)

    assert best_model is not None
    trials_df = pd.DataFrame(trials).sort_values(["val_pr_auc", "val_best_f1"], ascending=False).reset_index(drop=True)
    return best_model, best_params, trials_df


def generate_benchmark_figures(
    results_df: pd.DataFrame,
    curves_data: Dict[str, Dict[str, Any]],
    xgb_model: xgb.XGBClassifier,
    gbt_importances: np.ndarray,
    X_test: np.ndarray,
    figures_dir: Path,
) -> List[str]:
    """Génère les 10 graphiques comparatifs et SHAP en thème clair dans `figures_dir`."""
    _apply_light_plot_style()
    figures_dir.mkdir(parents=True, exist_ok=True)
    saved: List[str] = []

    models = results_df["model"].tolist()
    short_names = [m.replace(" (Spark MLlib)", "\n(MLlib)").replace(" + LogReg", "\n+ LogReg") for m in models]

    # 1. Bar chart Accuracy, Precision, Recall, F1-score
    fig, ax = plt.subplots(figsize=(11, 5.5))
    metrics_cols = [("accuracy", "Accuracy", PALETTE["blue"]), ("precision", "Precision", PALETTE["teal"]),
                    ("recall", "Recall", PALETTE["amber"]), ("f1_score", "F1-score", PALETTE["green"])]
    x = np.arange(len(models))
    w = 0.19
    for i, (col, lbl, col_hex) in enumerate(metrics_cols):
        vals = results_df[col].to_numpy(dtype=float)
        bars = ax.bar(x + (i - 1.5) * w, vals, width=w, label=lbl, color=col_hex, edgecolor="#FFFFFF")
        for b in bars:
            h = b.get_height()
            ax.text(b.get_x() + b.get_width() / 2.0, h + 0.015, f"{h:.2f}", ha="center", va="bottom", fontsize=7.5)
    ax.set_xticks(x)
    ax.set_xticklabels(short_names)
    ax.set_ylim(0, 1.12)
    ax.set_ylabel("Score")
    ax.set_title("1. Comparaison Accuracy, Precision, Recall et F1-score (Test)", fontweight="bold")
    ax.legend(ncol=4, frameon=False, loc="upper center", bbox_to_anchor=(0.5, 1.02))
    fig.tight_layout()
    p1 = figures_dir / "01_metrics_bar_chart.png"
    fig.savefig(p1, dpi=160)
    plt.close(fig)
    saved.append(str(p1))

    # 2. Comparaison ROC-AUC et PR-AUC
    fig, ax = plt.subplots(figsize=(10, 5.2))
    w2 = 0.34
    for i, (col, lbl, col_hex) in enumerate([("roc_auc", "ROC-AUC", PALETTE["blue"]), ("pr_auc", "PR-AUC", PALETTE["green"])]):
        vals = results_df[col].to_numpy(dtype=float)
        bars = ax.bar(x + (i - 0.5) * w2, vals, width=w2, label=lbl, color=col_hex, edgecolor="#FFFFFF")
        for b in bars:
            h = b.get_height()
            ax.text(b.get_x() + b.get_width() / 2.0, h + 0.015, f"{h:.4f}", ha="center", va="bottom", fontsize=8)
    ax.set_xticks(x)
    ax.set_xticklabels(short_names)
    ax.set_ylim(0, 1.12)
    ax.set_ylabel("Aire sous la courbe")
    ax.set_title("2. Comparaison ROC-AUC et PR-AUC sur le jeu de Test (step > 550)", fontweight="bold")
    ax.legend(frameon=False)
    fig.tight_layout()
    p2 = figures_dir / "02_roc_pr_auc_comparison.png"
    fig.savefig(p2, dpi=160)
    plt.close(fig)
    saved.append(str(p2))

    # 3. Courbes ROC
    fig, ax = plt.subplots(figsize=(8.2, 6.0))
    for i, m in enumerate(models):
        d = curves_data[m]
        fpr_c, tpr_c, _ = roc_curve(d["y_true"], d["scores"])
        auc_v = float(results_df.loc[results_df["model"] == m, "roc_auc"].iloc[0])
        ax.plot(fpr_c, tpr_c, label=f"{m} (AUC = {auc_v:.4f})", color=MODEL_COLORS[i % len(MODEL_COLORS)], linewidth=2.0)
    ax.plot([0, 1], [0, 1], linestyle="--", color=PALETTE["muted"], linewidth=1.1, label="Aléatoire")
    ax.set_xlabel("Taux de faux positifs (FPR)")
    ax.set_ylabel("Taux de vrais positifs (Recall)")
    ax.set_title("3. Courbes ROC comparatives (Test)", fontweight="bold")
    ax.legend(loc="lower right", frameon=True, facecolor="#FFFFFF", edgecolor=PALETTE["border"])
    fig.tight_layout()
    p3 = figures_dir / "03_roc_curves.png"
    fig.savefig(p3, dpi=160)
    plt.close(fig)
    saved.append(str(p3))

    # 4. Courbes Precision-Recall
    fig, ax = plt.subplots(figsize=(8.2, 6.0))
    for i, m in enumerate(models):
        d = curves_data[m]
        pr_c, rec_c, _ = precision_recall_curve(d["y_true"], d["scores"])
        pr_v = float(results_df.loc[results_df["model"] == m, "pr_auc"].iloc[0])
        ax.plot(rec_c, pr_c, label=f"{m} (PR-AUC = {pr_v:.4f})", color=MODEL_COLORS[i % len(MODEL_COLORS)], linewidth=2.0)
    ax.set_xlabel("Recall (Rappel)")
    ax.set_ylabel("Precision (Précision)")
    ax.set_title("4. Courbes Precision-Recall comparatives (Test)", fontweight="bold")
    ax.legend(loc="lower left", frameon=True, facecolor="#FFFFFF", edgecolor=PALETTE["border"])
    fig.tight_layout()
    p4 = figures_dir / "04_pr_curves.png"
    fig.savefig(p4, dpi=160)
    plt.close(fig)
    saved.append(str(p4))

    # 5. Matrices de confusion
    n_models = len(models)
    ncols = 3
    nrows = int(np.ceil(n_models / ncols))
    fig, axes = plt.subplots(nrows, ncols, figsize=(13, 4.2 * nrows))
    axes_flat = np.array(axes).ravel()
    for i, m in enumerate(models):
        row = results_df.loc[results_df["model"] == m].iloc[0]
        cm = np.array([[int(row["tn"]), int(row["fp"])], [int(row["fn"]), int(row["tp"])]])
        ax = axes_flat[i]
        ax.imshow(cm, cmap="Blues", aspect="auto")
        for r_idx in range(2):
            for c_idx in range(2):
                val = cm[r_idx, c_idx]
                txt_col = "#FFFFFF" if val > cm.max() * 0.5 else PALETTE["text"]
                ax.text(c_idx, r_idx, f"{val:,}", ha="center", va="center", color=txt_col, fontweight="bold", fontsize=11)
        ax.set_xticks([0, 1])
        ax.set_xticklabels(["Prédit 0", "Prédit 1"])
        ax.set_yticks([0, 1])
        ax.set_yticklabels(["Réel 0", "Réel 1"])
        ax.set_title(m, fontweight="bold", fontsize=10)
        ax.grid(False)
    for j in range(n_models, len(axes_flat)):
        axes_flat[j].axis("off")
    fig.suptitle("5. Matrices de confusion par modèle (Test, 9 830 transactions)", fontweight="bold", y=1.01)
    fig.tight_layout()
    p5 = figures_dir / "05_confusion_matrices.png"
    fig.savefig(p5, dpi=160, bbox_inches="tight")
    plt.close(fig)
    saved.append(str(p5))

    # 6. Temps d'entraînement et d'inférence
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.0))
    y_pos = np.arange(len(models))
    t_train = results_df["train_time_s"].to_numpy(dtype=float)
    t_inf = results_df["inference_time_ms"].to_numpy(dtype=float)
    b1 = ax1.barh(y_pos, t_train, color=PALETTE["blue"])
    ax1.set_yticks(y_pos)
    ax1.set_yticklabels(models)
    ax1.invert_yaxis()
    ax1.set_xlabel("Temps d'entraînement (secondes)")
    ax1.set_title("Temps d'entraînement (s)", fontweight="bold")
    for b in b1:
        ax1.text(b.get_width() + max(t_train) * 0.02, b.get_y() + b.get_height() / 2, f"{b.get_width():.2f} s", va="center", fontsize=8.5)

    b2 = ax2.barh(y_pos, t_inf, color=PALETTE["teal"])
    ax2.set_yticks(y_pos)
    ax2.set_yticklabels([""] * len(models))
    ax2.invert_yaxis()
    ax2.set_xlabel("Temps d'inférence sur Test (ms)")
    ax2.set_title("Temps d'inférence sur 9 830 tx (ms)", fontweight="bold")
    for b in b2:
        ax2.text(b.get_width() + max(t_inf) * 0.02, b.get_y() + b.get_height() / 2, f"{b.get_width():.1f} ms", va="center", fontsize=8.5)
    fig.suptitle("6. Comparaison des temps d'entraînement et d'inférence", fontweight="bold")
    fig.tight_layout()
    p6 = figures_dir / "06_training_inference_time.png"
    fig.savefig(p6, dpi=160)
    plt.close(fig)
    saved.append(str(p6))

    # 7. FPR et FNR
    fig, ax = plt.subplots(figsize=(10.5, 5.2))
    fpr_vals = results_df["fpr"].to_numpy(dtype=float) * 100.0
    fnr_vals = results_df["fnr"].to_numpy(dtype=float) * 100.0
    b_fpr = ax.bar(x - 0.18, fpr_vals, width=0.35, label="FPR (Fausses alertes %)", color=PALETTE["amber"])
    b_fnr = ax.bar(x + 0.18, fnr_vals, width=0.35, label="FNR (Fraudes manquées %)", color=PALETTE["red"])
    for b in list(b_fpr) + list(b_fnr):
        h = b.get_height()
        ax.text(b.get_x() + b.get_width() / 2, h + 0.8, f"{h:.2f}%", ha="center", va="bottom", fontsize=8)
    ax.set_xticks(x)
    ax.set_xticklabels(short_names)
    ax.set_ylabel("Taux (%)")
    ax.set_title("7. Taux de faux positifs (FPR) et faux négatifs (FNR)", fontweight="bold")
    ax.legend(frameon=False)
    fig.tight_layout()
    p7 = figures_dir / "07_fpr_fnr_comparison.png"
    fig.savefig(p7, dpi=160)
    plt.close(fig)
    saved.append(str(p7))

    # 8. Classement global pondéré (PR-AUC 40%, F1 25%, Recall 20%, Precision 15%)
    fig, ax = plt.subplots(figsize=(9.5, 4.8))
    ranked = results_df.sort_values("composite_score", ascending=True)
    bars = ax.barh(ranked["model"], ranked["composite_score"], color=PALETTE["blue"])
    for b in bars:
        ax.text(b.get_width() + 0.01, b.get_y() + b.get_height() / 2, f"{b.get_width():.4f}", va="center", fontsize=9)
    ax.set_xlim(0, 1.12)
    ax.set_xlabel("Score global composite (0,40 PR-AUC + 0,25 F1 + 0,20 Recall + 0,15 Precision)")
    ax.set_title("8. Classement global des modèles pour la détection de fraude", fontweight="bold")
    fig.tight_layout()
    p8 = figures_dir / "08_global_ranking.png"
    fig.savefig(p8, dpi=160)
    plt.close(fig)
    saved.append(str(p8))

    # 9. Importance des variables (XGBoost optimisé vs GBTClassifier MLlib)
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.5))
    xgb_imp = np.asarray(xgb_model.feature_importances_, dtype=float)
    order_xgb = np.argsort(xgb_imp)
    ax1.barh(np.array(FEATURE_COLUMNS)[order_xgb], xgb_imp[order_xgb], color=PALETTE["blue"])
    ax1.set_title("Importance XGBoost optimisé (Gain)", fontweight="bold")
    ax1.set_xlabel("Importance normalisée")

    gbt_imp = np.asarray(gbt_importances, dtype=float)
    order_gbt = np.argsort(gbt_imp)
    ax2.barh(np.array(FEATURE_COLUMNS)[order_gbt], gbt_imp[order_gbt], color=PALETTE["teal"])
    ax2.set_title("Importance GBTClassifier (Spark MLlib)", fontweight="bold")
    ax2.set_xlabel("Importance normalisée")
    fig.suptitle("9. Importance des variables d'entrée (13 variables)", fontweight="bold")
    fig.tight_layout()
    p9 = figures_dir / "09_feature_importance.png"
    fig.savefig(p9, dpi=160)
    plt.close(fig)
    saved.append(str(p9))

    # 10. SHAP Summary Plot & SHAP Feature Importance (TreeSHAP exact via pred_contribs=True)
    sample_n = min(1500, len(X_test))
    rng = np.random.default_rng(42)
    idx_sample = rng.choice(len(X_test), size=sample_n, replace=False) if len(X_test) > sample_n else np.arange(len(X_test))
    X_shap = X_test[idx_sample]
    booster = xgb_model.get_booster()
    dmat = xgb.DMatrix(X_shap, feature_names=FEATURE_COLUMNS)
    contribs = booster.predict(dmat, pred_contribs=True)[:, :-1]  # exclure le terme de base

    mean_abs_shap = np.mean(np.abs(contribs), axis=0)
    order_shap = np.argsort(mean_abs_shap)

    fig, (ax_imp, ax_sum) = plt.subplots(1, 2, figsize=(14, 6.2), gridspec_kw={"width_ratios": [1, 1.35]})
    ax_imp.barh(np.array(FEATURE_COLUMNS)[order_shap], mean_abs_shap[order_shap], color=PALETTE["blue"])
    ax_imp.set_xlabel("Importance SHAP moyenne |TreeSHAP|")
    ax_imp.set_title("SHAP Feature Importance (XGBoost)", fontweight="bold")

    # Summary beeswarm-like scatter coloré par valeur normalisée de chaque variable
    for rank_i, feat_idx in enumerate(order_shap):
        vals = X_shap[:, feat_idx]
        vmin, vmax = np.percentile(vals, 5), np.percentile(vals, 95)
        norm_vals = np.clip((vals - vmin) / max(vmax - vmin, 1e-9), 0.0, 1.0)
        jitter = rng.normal(0.0, 0.14, size=len(vals))
        sc = ax_sum.scatter(
            contribs[:, feat_idx],
            np.full(len(vals), rank_i, dtype=float) + jitter,
            c=norm_vals,
            cmap="coolwarm",
            s=10,
            alpha=0.65,
            edgecolors="none",
        )
    ax_sum.axvline(0.0, color=PALETTE["text"], linewidth=0.9, linestyle="--")
    ax_sum.set_yticks(np.arange(len(FEATURE_COLUMNS)))
    ax_sum.set_yticklabels(np.array(FEATURE_COLUMNS)[order_shap])
    ax_sum.set_xlabel("Impact TreeSHAP sur le logit de fraude")
    ax_sum.set_title("SHAP Summary Plot (échantillon Test)", fontweight="bold")
    cbar = fig.colorbar(sc, ax=ax_sum, pad=0.02)
    cbar.set_label("Valeur variable (bas -> élevé)")

    fig.suptitle("10. Explicabilité TreeSHAP du modèle XGBoost optimisé", fontweight="bold")
    fig.tight_layout()
    p10 = figures_dir / "10_xgboost_shap_summary_and_importance.png"
    fig.savefig(p10, dpi=160)
    plt.close(fig)
    saved.append(str(p10))

    return saved


def run_benchmark_study(
    *,
    gold_path: str = "lakehouse/gold/features",
    output_dir: str = "lakehouse/gold/model_benchmark",
    figures_dir: str = "docs/figures/benchmark",
    tracking_uri: str = "sqlite:///mlflow.db",
    n_iter_xgb: int = 18,
    seed: int = 42,
) -> Dict[str, Any]:
    """Exécute le benchmark complet des 5 approches et exporte résultats + 10 graphiques."""
    validate_feature_columns(FEATURE_COLUMNS)
    spark = get_spark(app_name="FraudLens-Benchmark-Study")
    try:
        df_spark = spark.read.format("delta").load(gold_path)
        train_sdf, val_sdf, test_sdf = split_by_step(df_spark, train_end=400, val_end=550)

        cols_needed = ["transaction_id", "step", LABEL_COLUMN, *FEATURE_COLUMNS]
        train_pdf = train_sdf.select(*cols_needed).orderBy("transaction_id").toPandas()
        val_pdf = val_sdf.select(*cols_needed).orderBy("transaction_id").toPandas()
        test_pdf = test_sdf.select(*cols_needed).orderBy("transaction_id").toPandas()

        X_train = train_pdf[FEATURE_COLUMNS].to_numpy(dtype=np.float32)
        y_train = train_pdf[LABEL_COLUMN].to_numpy(dtype=int)
        X_val = val_pdf[FEATURE_COLUMNS].to_numpy(dtype=np.float32)
        y_val = val_pdf[LABEL_COLUMN].to_numpy(dtype=int)
        X_test = test_pdf[FEATURE_COLUMNS].to_numpy(dtype=np.float32)
        y_test = test_pdf[LABEL_COLUMN].to_numpy(dtype=int)

        logger.info(
            "Dataset chargé : train=%d (%d fraudes), val=%d (%d fraudes), test=%d (%d fraudes)",
            len(y_train), int(y_train.sum()), len(y_val), int(y_val.sum()), len(y_test), int(y_test.sum()),
        )

        results: List[Dict[str, Any]] = []
        curves_data: Dict[str, Dict[str, Any]] = {}

        # --- 1. GBTClassifier (Spark MLlib) ---
        n_neg = int(np.sum(y_train == 0))
        n_pos = max(1, int(np.sum(y_train == 1)))
        pos_w = float(n_neg / n_pos)
        from pyspark.sql import functions as F

        train_w_sdf = train_sdf.withColumn("class_weight", F.when(F.col(LABEL_COLUMN) == 1, F.lit(pos_w)).otherwise(F.lit(1.0)))
        pipeline_gbt, _ = build_mllib_pipeline("gbt_mllib", FEATURE_COLUMNS, seed=seed, max_iter_gbt=50, max_depth_gbt=5)
        t0 = time.perf_counter()
        gbt_model = pipeline_gbt.fit(train_w_sdf)
        gbt_train_s = time.perf_counter() - t0

        val_scored_gbt = gbt_model.transform(val_sdf)
        yv_gbt, sv_gbt, _ = extract_probabilities_sorted(val_scored_gbt)
        th_gbt, _ = best_f1_threshold(yv_gbt, sv_gbt)

        t0_inf = time.perf_counter()
        test_scored_gbt = gbt_model.transform(test_sdf)
        yt_gbt, st_gbt, _ = extract_probabilities_sorted(test_scored_gbt)
        gbt_inf_ms = (time.perf_counter() - t0_inf) * 1000.0
        gbt_importances = np.asarray(gbt_model.stages[-1].featureImportances.toArray(), dtype=float)

        m_gbt = compute_all_metrics(yt_gbt, st_gbt, th_gbt, train_time_s=gbt_train_s, inference_time_ms=gbt_inf_ms)
        m_gbt.update({"model": "GBTClassifier (Spark MLlib)", "family": "Supervisé (distribué)", "val_pr_auc": float(average_precision_score(yv_gbt, sv_gbt))})
        results.append(m_gbt)
        curves_data["GBTClassifier (Spark MLlib)"] = {"y_true": yt_gbt, "scores": st_gbt}

        # --- 2a. XGBoost (Référence) ---
        t0 = time.perf_counter()
        xgb_base = xgb.XGBClassifier(
            n_estimators=200,
            max_depth=6,
            learning_rate=0.1,
            scale_pos_weight=pos_w,
            objective="binary:logistic",
            eval_metric="aucpr",
            tree_method="hist",
            n_jobs=-1,
            random_state=seed,
        )
        xgb_base.fit(X_train, y_train)
        xgb_base_train_s = time.perf_counter() - t0
        sv_xgb_b = xgb_base.predict_proba(X_val)[:, 1]
        th_xgb_b, _ = best_f1_threshold(y_val, sv_xgb_b)
        t0_inf = time.perf_counter()
        st_xgb_b = xgb_base.predict_proba(X_test)[:, 1]
        xgb_base_inf_ms = (time.perf_counter() - t0_inf) * 1000.0
        m_xgb_b = compute_all_metrics(y_test, st_xgb_b, th_xgb_b, train_time_s=xgb_base_train_s, inference_time_ms=xgb_base_inf_ms)
        m_xgb_b.update({"model": "XGBoost (Référence)", "family": "Supervisé (gradient boosting)", "val_pr_auc": float(average_precision_score(y_val, sv_xgb_b))})
        results.append(m_xgb_b)
        curves_data["XGBoost (Référence)"] = {"y_true": y_test, "scores": st_xgb_b}

        # --- 2b. XGBoost (Optimisé) ---
        xgb_opt, best_xgb_params, trials_df = optimize_xgboost_hyperparams(
            X_train, y_train, X_val, y_val, n_iter=n_iter_xgb, seed=seed,
        )
        t0 = time.perf_counter()
        xgb_opt_refit = xgb.XGBClassifier(
            **best_xgb_params,
            objective="binary:logistic",
            eval_metric="aucpr",
            tree_method="hist",
            n_jobs=-1,
            random_state=seed,
        )
        xgb_opt_refit.fit(X_train, y_train)
        xgb_opt_train_s = time.perf_counter() - t0

        sv_xgb_o = xgb_opt_refit.predict_proba(X_val)[:, 1]
        th_xgb_o, _ = best_f1_threshold(y_val, sv_xgb_o)
        th_prec90 = choose_threshold_for_precision_info(y_val, sv_xgb_o, min_precision=0.90)

        t0_inf = time.perf_counter()
        st_xgb_o = xgb_opt_refit.predict_proba(X_test)[:, 1]
        xgb_opt_inf_ms = (time.perf_counter() - t0_inf) * 1000.0

        m_xgb_o = compute_all_metrics(y_test, st_xgb_o, th_xgb_o, train_time_s=xgb_opt_train_s, inference_time_ms=xgb_opt_inf_ms)
        m_xgb_o.update({"model": "XGBoost (Optimisé)", "family": "Supervisé (gradient boosting)", "val_pr_auc": float(average_precision_score(y_val, sv_xgb_o))})
        results.append(m_xgb_o)
        curves_data["XGBoost (Optimisé)"] = {"y_true": y_test, "scores": st_xgb_o}

        # --- 3. Isolation Forest (Non supervisé) ---
        t0 = time.perf_counter()
        iforest_pipe = Pipeline([
            ("scaler", StandardScaler()),
            ("iforest", IsolationForest(n_estimators=200, contamination="auto", random_state=seed, n_jobs=-1)),
        ])
        iforest_pipe.fit(X_train)
        if_train_s = time.perf_counter() - t0
        sv_if = -iforest_pipe.decision_function(X_val)
        th_if, _ = best_f1_threshold(y_val, sv_if)
        t0_inf = time.perf_counter()
        st_if = -iforest_pipe.decision_function(X_test)
        if_inf_ms = (time.perf_counter() - t0_inf) * 1000.0
        m_if = compute_all_metrics(y_test, st_if, th_if, train_time_s=if_train_s, inference_time_ms=if_inf_ms)
        m_if.update({"model": "Isolation Forest", "family": "Non supervisé (anomalies)", "val_pr_auc": float(average_precision_score(y_val, sv_if))})
        results.append(m_if)
        curves_data["Isolation Forest"] = {"y_true": y_test, "scores": st_if}

        # --- 4. Artificial Neural Network (PyTorch MLP) ---
        t0 = time.perf_counter()
        ann_res = train_ann_classifier(X_train, y_train, X_val, y_val, max_epochs=25, batch_size=2048, seed=seed)
        ann_train_s = time.perf_counter() - t0
        sv_ann = predict_ann_probabilities(ann_res["model"], ann_res["scaler"], X_val)
        th_ann, _ = best_f1_threshold(y_val, sv_ann)
        t0_inf = time.perf_counter()
        st_ann = predict_ann_probabilities(ann_res["model"], ann_res["scaler"], X_test)
        ann_inf_ms = (time.perf_counter() - t0_inf) * 1000.0
        m_ann = compute_all_metrics(y_test, st_ann, th_ann, train_time_s=ann_train_s, inference_time_ms=ann_inf_ms)
        m_ann.update({"model": "ANN (PyTorch MLP)", "family": "Supervisé (réseau de neurones)", "val_pr_auc": float(average_precision_score(y_val, sv_ann))})
        results.append(m_ann)
        curves_data["ANN (PyTorch MLP)"] = {"y_true": y_test, "scores": st_ann}

        # --- 5. PCA (réduction de dimensionnalité) + LogisticRegression équilibrée ---
        t0 = time.perf_counter()
        pca_clf = Pipeline([
            ("scaler", StandardScaler()),
            ("pca", PCA(n_components=0.95, random_state=seed)),
            ("clf", LogisticRegression(class_weight="balanced", max_iter=1000, random_state=seed)),
        ])
        pca_clf.fit(X_train, y_train)
        pca_train_s = time.perf_counter() - t0
        sv_pca = pca_clf.predict_proba(X_val)[:, 1]
        th_pca, _ = best_f1_threshold(y_val, sv_pca)
        t0_inf = time.perf_counter()
        st_pca = pca_clf.predict_proba(X_test)[:, 1]
        pca_inf_ms = (time.perf_counter() - t0_inf) * 1000.0
        n_pca_comp = int(pca_clf.named_steps["pca"].n_components_)
        m_pca = compute_all_metrics(y_test, st_pca, th_pca, train_time_s=pca_train_s, inference_time_ms=pca_inf_ms)
        m_pca.update({
            "model": f"PCA ({n_pca_comp} comp.) + LogReg",
            "family": "Réduction dimensionnalité + Linéaire",
            "val_pr_auc": float(average_precision_score(y_val, sv_pca)),
        })
        results.append(m_pca)
        curves_data[m_pca["model"]] = {"y_true": y_test, "scores": st_pca}

        # Score global composite & tri
        res_df = pd.DataFrame(results)
        res_df["composite_score"] = (
            0.40 * res_df["pr_auc"]
            + 0.25 * res_df["f1_score"]
            + 0.20 * res_df["recall"]
            + 0.15 * res_df["precision"]
        )
        res_df = res_df.sort_values("composite_score", ascending=False).reset_index(drop=True)
        res_df["rank"] = np.arange(1, len(res_df) + 1)

        out_path = Path(output_dir)
        out_path.mkdir(parents=True, exist_ok=True)
        fig_paths = generate_benchmark_figures(
            results_df=res_df,
            curves_data=curves_data,
            xgb_model=xgb_opt_refit,
            gbt_importances=gbt_importances,
            X_test=X_test,
            figures_dir=Path(figures_dir),
        )

        # Sauvegarde du modèle XGBoost optimisé et des artefacts JSON/CSV
        xgb_model_path = out_path / "xgboost_optimized.json"
        xgb_opt_refit.save_model(str(xgb_model_path))
        res_csv = out_path / "benchmark_results.csv"
        res_df.to_csv(res_csv, index=False)
        trials_csv = out_path / "xgb_hyperopt_trials.csv"
        trials_df.to_csv(trials_csv, index=False)

        booster = xgb_opt_refit.get_booster()
        xgb_imp_rows = [
            {"feature": col, "importance": float(imp)}
            for col, imp in sorted(zip(FEATURE_COLUMNS, xgb_opt_refit.feature_importances_), key=lambda x: x[1], reverse=True)
        ]
        sample_contribs = booster.predict(xgb.DMatrix(X_test[: min(500, len(X_test))], feature_names=FEATURE_COLUMNS), pred_contribs=True)[:, :-1]
        shap_summary = [
            {"feature": col, "mean_abs_shap": float(val)}
            for col, val in sorted(zip(FEATURE_COLUMNS, np.mean(np.abs(sample_contribs), axis=0)), key=lambda x: x[1], reverse=True)
        ]

        summary_payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "dataset": {
                "source": gold_path,
                "features_count": len(FEATURE_COLUMNS),
                "features": FEATURE_COLUMNS,
                "train_rows": int(len(y_train)),
                "train_frauds": int(y_train.sum()),
                "val_rows": int(len(y_val)),
                "val_frauds": int(y_val.sum()),
                "test_rows": int(len(y_test)),
                "test_frauds": int(y_test.sum()),
                "imbalance_ratio": round(float(n_neg / n_pos), 2),
            },
            "xgboost_optimization": {
                "method": f"RandomizedSearch (ParameterSampler, {n_iter_xgb} essais, critère PR-AUC validation)",
                "best_params": best_xgb_params,
                "optimal_f1_threshold_val": float(th_xgb_o),
                "precision90_threshold_val": float(th_prec90["threshold"]),
                "saved_model_path": str(xgb_model_path),
            },
            "models": res_df.to_dict(orient="records"),
            "feature_importance_xgb": xgb_imp_rows,
            "shap_importance_xgb": shap_summary,
            "figures": fig_paths,
        }
        json_path = out_path / "benchmark_results.json"
        json_path.write_text(json.dumps(summary_payload, ensure_ascii=False, indent=2), encoding="utf-8")

        # Enregistrement MLflow dédié (sans modifier @production)
        mlflow.set_tracking_uri(tracking_uri)
        mlflow.set_experiment("fraudlens-benchmark-study")
        with mlflow.start_run(run_name="benchmark_5_models_xgb_opt"):
            mlflow.log_params({f"xgb_opt_{k}": v for k, v in best_xgb_params.items()})
            mlflow.log_metrics({
                "xgb_opt_test_pr_auc": float(m_xgb_o["pr_auc"]),
                "xgb_opt_test_roc_auc": float(m_xgb_o["roc_auc"]),
                "xgb_opt_test_f1": float(m_xgb_o["f1_score"]),
                "xgb_opt_test_recall": float(m_xgb_o["recall"]),
                "xgb_opt_test_precision": float(m_xgb_o["precision"]),
            })
            mlflow.log_artifact(str(json_path))
            for fp in fig_paths:
                mlflow.log_artifact(fp, artifact_path="figures")

        return summary_payload
    finally:
        spark.stop()


def parse_args():
    parser = argparse.ArgumentParser(description="Étude comparative 5 modèles + optimisation XGBoost (FraudLens)")
    parser.add_argument("--gold-path", default="lakehouse/gold/features")
    parser.add_argument("--output-dir", default="lakehouse/gold/model_benchmark")
    parser.add_argument("--figures-dir", default="docs/figures/benchmark")
    parser.add_argument("--tracking-uri", default=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    parser.add_argument("--n-iter-xgb", type=int, default=18)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    res = run_benchmark_study(
        gold_path=args.gold_path,
        output_dir=args.output_dir,
        figures_dir=args.figures_dir,
        tracking_uri=args.tracking_uri,
        n_iter_xgb=args.n_iter_xgb,
    )
    print(pd.DataFrame(res["models"])[["rank", "model", "accuracy", "precision", "recall", "f1_score", "roc_auc", "pr_auc", "fpr", "fnr", "train_time_s", "inference_time_ms"]].to_string(index=False))
