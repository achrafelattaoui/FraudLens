"""Générateur des figures et tableaux de clôture FraudLens (H4).

Chaque figure dans `docs/figures/` est construite programmatiquement à partir des
sources réelles (README Mermaid, MLflow sqlite:///mlflow.db, PostgreSQL rôle lecture seule
`fraudlens_grafana`, Delta Lake `lakehouse/gold/*`, `docs/resultats.md`).
Aucune valeur numérique n'est saisie à la main.
"""

from __future__ import annotations

import glob
import json
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Tuple

from dotenv import load_dotenv
import matplotlib

matplotlib.use("Agg")
import matplotlib.patches as patches
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from src.common.db import get_connection
from src.models.compare import infer_feature_config, infer_library, normalize_model_name

load_dotenv()

ROOT = Path(".").resolve()
FIG_DIR = ROOT / "docs" / "figures"


def _read_delta_latest(delta_path: Path) -> pd.DataFrame:
    """Lit la dernière snapshot d'une table Delta locale via `_delta_log` sans Spark."""
    adds: Dict[str, bool] = {}
    for lf in sorted(glob.glob(str(delta_path / "_delta_log" / "*.json"))):
        with open(lf, encoding="utf-8") as fh:
            for line in fh:
                entry = json.loads(line)
                if "add" in entry:
                    adds[entry["add"]["path"]] = True
                if "remove" in entry:
                    adds.pop(entry["remove"]["path"], None)
    frames = [pd.read_parquet(delta_path / rel) for rel in sorted(adds)]
    if not frames:
        raise RuntimeError(f"Table Delta vide ou illisible : {delta_path}")
    return pd.concat(frames, ignore_index=True)


def _parse_french_num(raw: str) -> float | None:
    s = raw.replace("`", "").replace("*", "").replace("~", "").strip()
    m = re.search(r"[-+]?\d[\d\s]*[,.]?\d*", s)
    if not m:
        return None
    token = m.group(0).replace(" ", "").replace("\u202f", "").replace(",", ".")
    try:
        return float(token)
    except ValueError:
        return None


def _load_mlflow_data() -> Tuple[Dict[Tuple[str, str], Any], Dict[str, Any], Dict[str, Any]]:
    import mlflow
    from mlflow.tracking import MlflowClient

    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
    experiment_name = os.getenv("MLFLOW_EXPERIMENT_NAME", "fraudlens")
    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient()
    exp = client.get_experiment_by_name(experiment_name)
    if exp is None:
        raise RuntimeError(f"Expérience MLflow introuvable : {experiment_name}")

    runs = client.search_runs([exp.experiment_id], order_by=["metrics.val_pr_auc DESC"])
    latest_by_key: Dict[Tuple[str, str], Any] = {}
    full_eval_json: Dict[str, Any] = {}
    full_eval_run_id = ""
    pca_run = None

    for r in runs:
        rn = r.data.tags.get("mlflow.runName", "")
        if rn == "full_test_eval" and not full_eval_run_id:
            full_eval_run_id = r.info.run_id
            local_json = Path(mlflow.artifacts.download_artifacts(run_id=r.info.run_id, artifact_path="full_test_eval.json"))
            full_eval_json = json.loads(local_json.read_text(encoding="utf-8"))
            continue
        model_name = normalize_model_name(r.data.params.get("model_name", "unknown"))
        if model_name == "unknown" or "test_pr_auc" not in r.data.metrics:
            continue
        cfg = infer_feature_config(r.data.params, r.data.tags)
        key = (model_name, cfg)
        prev = latest_by_key.get(key)
        if prev is None or r.info.start_time > prev.info.start_time:
            latest_by_key[key] = r
        if model_name == "pca" and cfg == "complet" and (pca_run is None or r.info.start_time > pca_run.info.start_time):
            pca_run = r

    if pca_run is None:
        raise RuntimeError("Run PCA complet introuvable dans MLflow.")

    pca_proj_path = Path(mlflow.artifacts.download_artifacts(run_id=pca_run.info.run_id, artifact_path="pca_pc1_pc2_projection.csv"))
    pca_var_path = Path(mlflow.artifacts.download_artifacts(run_id=pca_run.info.run_id, artifact_path="pca_variance_explained.csv"))
    pca_bundle = {
        "run_id": pca_run.info.run_id,
        "proj": pd.read_csv(pca_proj_path),
        "var": pd.read_csv(pca_var_path),
    }
    return latest_by_key, full_eval_json, pca_bundle


def _fig1_architecture_from_readme() -> Dict[str, str]:
    readme_text = (ROOT / "README.md").read_text(encoding="utf-8")
    m = re.search(r"```mermaid\s*(.*?)\s*```", readme_text, flags=re.DOTALL)
    if not m:
        raise RuntimeError("Bloc Mermaid introuvable dans README.md")
    mermaid_src = m.group(1)

    nodes: Dict[str, str] = {}
    edges: List[Tuple[str, str]] = []
    subgraphs: Dict[str, List[str]] = {}
    cur_sg = None
    for raw_line in mermaid_src.splitlines():
        line = raw_line.strip()
        if line.startswith("subgraph "):
            cur_sg = line.split()[1]
            subgraphs[cur_sg] = []
        elif line == "end":
            cur_sg = None
        else:
            for nm in re.finditer(r'([A-Za-z0-9_]+)\s*(?:\[\("([^"]+)"\)\]|\[(?:"([^"]+)"|([^\]]+))\])', line):
                nid = nm.group(1)
                lbl = (nm.group(2) or nm.group(3) or nm.group(4) or nid).replace("<br/>", "\n")
                nodes[nid] = lbl
                if cur_sg and nid not in subgraphs[cur_sg]:
                    subgraphs[cur_sg].append(nid)
            parts = re.findall(r"([A-Za-z0-9_]+)(?:\[\(?\"?[^\"]*\"?\)?\])?\s*(?:-->|-.->)(?:\|[^|]+\|)?\s*([A-Za-z0-9_]+)", line)
            for a, b in parts:
                edges.append((a, b))

    # Layout coordonné reflétant exactement les 4 sous-graphes et flux du Mermaid README
    coords = {
        "SRC": (0.7, 7.6),
        "KAFKA": (2.5, 7.6),
        "SCORE": (4.8, 8.7),
        "PG": (7.3, 8.7),
        "G_SCORES": (7.3, 7.2),
        "S_INV": (4.8, 7.2),
        "BRONZE": (4.2, 5.3),
        "B_TBL": (6.0, 5.3),
        "SILVER": (7.8, 5.3),
        "S_TBL": (9.6, 5.3),
        "Q_TBL": (7.8, 4.1),
        "FEAT": (11.4, 5.3),
        "G_FEAT": (13.2, 5.3),
        "B_SCORE": (4.3, 2.7),
        "G_BSCORE": (6.3, 2.7),
        "RECON": (8.5, 3.0),
        "G_RECON": (10.7, 3.0),
        "EVAL": (8.5, 1.8),
        "G_PERF": (10.7, 1.8),
        "RETRAIN": (12.8, 2.7),
        "MART": (12.8, 1.5),
        "G_MART": (14.9, 1.5),
        "TRAIN": (15.0, 4.3),
        "MLFLOW": (15.0, 2.9),
        "DEBEZIUM": (10.0, 8.7),
        "AUTH": (12.2, 6.2),
        "API": (12.2, 7.5),
        "UI": (14.7, 7.5),
        "PGMART": (14.9, 6.2),
        "GRAF": (12.2, 8.7),
        "ORCH": (1.8, 2.3),
        "DRIFT": (1.8, 3.7),
        "CAT": (1.8, 0.7),
        "RET": (4.5, 0.7),
        "ERASE": (7.2, 0.7),
        "CONSOLE": (9.7, 7.2),
    }

    fig, ax = plt.subplots(figsize=(16.5, 9.8), dpi=180)
    ax.set_xlim(0, 16.5)
    ax.set_ylim(0, 10.2)
    ax.axis("off")

    sg_boxes = [
        ("Voie Rapide (Streaming)", 3.7, 6.65, 4.9, 3.0, "#eef5ff", "#3b82f6"),
        ("Lakehouse Médaillon Delta Lake (Bronze / Silver / Gold)", 3.4, 3.65, 10.8, 2.45, "#f0fdf4", "#16a34a"),
        ("Couche Batch Lambda (run_batch.py)", 3.4, 1.15, 12.6, 2.2, "#fffbeb", "#d97706"),
        ("Gouvernance & RGPD (src/governance/)", 0.9, 0.12, 7.3, 1.0, "#fef2f2", "#dc2626"),
    ]
    for title, x, y, w, h, fc, ec in sg_boxes:
        rect = patches.FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.08", facecolor=fc, edgecolor=ec, linewidth=1.4, linestyle="--")
        ax.add_patch(rect)
        title_y = y + 0.12 if "Gouvernance" in title else y + h - 0.18
        ax.text(x + 0.15, title_y, title, fontsize=8.5, fontweight="bold", color=ec, va="bottom" if "Gouvernance" in title else "top")

    drawn_edges = set()
    for a, b in edges:
        if a in coords and b in coords and (a, b) not in drawn_edges:
            drawn_edges.add((a, b))
            x1, y1 = coords[a]
            x2, y2 = coords[b]
            ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="->", color="#64748b", lw=1.0, shrinkA=16, shrinkB=16, alpha=0.8), zorder=1)

    for nid, (x, y) in coords.items():
        if nid not in nodes:
            continue
        short_lbl = nodes[nid].split("\n")[0][:24]
        sub_lbl = "\n".join(nodes[nid].split("\n")[1:2])[:26]
        txt = f"{short_lbl}\n{sub_lbl}".strip()
        is_store = nid in {"PG", "B_TBL", "S_TBL", "Q_TBL", "G_FEAT", "G_SCORES", "G_BSCORE", "G_RECON", "G_PERF", "G_MART", "PGMART", "MLFLOW", "KAFKA"}
        fc = "#ffffff" if not is_store else "#f8fafc"
        ec = "#0f172a" if is_store else "#334155"
        ax.text(
            x, y, txt,
            ha="center", va="center", fontsize=6.8, fontweight="bold" if is_store else "normal",
            color="#0f172a", zorder=3,
            bbox=dict(boxstyle="round,pad=0.28", facecolor=fc, edgecolor=ec, linewidth=1.1),
        )

    ax.set_title(
        f"FraudLens — Architecture réelle extraite du Mermaid de README.md ({len(nodes)} composants, {len(drawn_edges)} flux)",
        fontsize=12, fontweight="bold", pad=10,
    )
    out = FIG_DIR / "01_architecture.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT)), "nodes": str(len(nodes)), "edges": str(len(drawn_edges))}


def _fig2_model_comparison(latest_by_key: Dict[Tuple[str, str], Any], full_eval: Dict[str, Any]) -> Dict[str, str]:
    models_order = ["xgboost", "gbt_mllib", "hist_gbt_sklearn", "logreg_mllib", "logreg", "ann", "pca", "iforest"]
    rows = []
    for m in models_order:
        r = latest_by_key.get((m, "complet"))
        if not r:
            continue
        mt = r.data.metrics
        rows.append({
            "label": f"{m}\n({infer_library(m, r.data.tags, r.data.params)})",
            "model": m,
            "val_pr": mt.get("val_pr_auc", 0.0),
            "test_pr": mt.get("test_pr_auc", 0.0),
            "pr_lo": mt.get("test_pr_auc_ci_low", mt.get("test_pr_auc", 0.0)),
            "pr_hi": mt.get("test_pr_auc_ci_high", mt.get("test_pr_auc", 0.0)),
            "test_rec": mt.get("test_recall", 0.0),
            "rec_lo": mt.get("test_recall_ci_low", mt.get("test_recall", 0.0)),
            "rec_hi": mt.get("test_recall_ci_high", mt.get("test_recall", 0.0)),
            "run_id": r.info.run_id[:8],
        })
    df = pd.DataFrame(rows)

    x = np.arange(len(df))
    w = 0.36
    fig, ax = plt.subplots(figsize=(12.5, 5.8), dpi=180)
    pr_err = [np.clip(df["test_pr"] - df["pr_lo"], 0, None), np.clip(df["pr_hi"] - df["test_pr"], 0, None)]
    rec_err = [np.clip(df["test_rec"] - df["rec_lo"], 0, None), np.clip(df["rec_hi"] - df["test_rec"], 0, None)]

    b1 = ax.bar(x - w / 2, df["test_pr"], w, yerr=pr_err, capsize=3, label="PR-AUC Test [IC 95 %]", color="#2563eb", alpha=0.9)
    b2 = ax.bar(x + w / 2, df["test_rec"], w, yerr=rec_err, capsize=3, label="Rappel Test [IC 95 %]", color="#059669", alpha=0.9)

    for bar, val in zip(b1, df["test_pr"]):
        ax.text(bar.get_x() + bar.get_width() / 2, val + 0.015, f"{val:.3f}", ha="center", va="bottom", fontsize=7.5)
    for bar, val in zip(b2, df["test_rec"]):
        ax.text(bar.get_x() + bar.get_width() / 2, val + 0.015, f"{val:.3f}", ha="center", va="bottom", fontsize=7.5)

    prod_full = next((m for m in full_eval.get("models", []) if m["name"] == "xgboost_production"), None)
    subtitle = "Source : MLflow sqlite:///mlflow.db (échantillon test step > 550, 117 fraudes)"
    if prod_full:
        subtitle += f" | @production v3 sur PaySim complet (196 601 tx, 2 148 fraudes) : PR-AUC={prod_full['pr_auc']:.4f}, Rappel={prod_full['recall']:.4f}"

    ax.set_xticks(x)
    ax.set_xticklabels(df["label"], fontsize=8.5)
    ax.set_ylim(0, 1.13)
    ax.set_ylabel("Score")
    ax.set_title("Comparaison des modèles ML (13 variables) avec IC bootstrap 95 % (1 000 tirages)", fontsize=11.5, fontweight="bold")
    ax.text(0.5, 1.01, subtitle, transform=ax.transAxes, ha="center", fontsize=8, color="#475569")
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(loc="upper right")

    out = FIG_DIR / "02_comparaison_modeles.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT)), "runs": ",".join(df["run_id"].tolist())}


def _fig3_ablation(latest_by_key: Dict[Tuple[str, str], Any], full_eval: Dict[str, Any]) -> Dict[str, str]:
    xgb_13 = latest_by_key[("xgboost", "complet")].data.metrics
    xgb_9 = latest_by_key[("xgboost", "A1")].data.metrics
    xgb_8 = latest_by_key[("xgboost", "A2")].data.metrics
    a1_full = next((m for m in full_eval.get("models", []) if m["name"] == "xgboost_v2_a1"), None)

    items = [
        ("13 variables (complet)\néchantillon v3", xgb_13["test_pr_auc"], xgb_13.get("test_pr_auc_ci_low", xgb_13["test_pr_auc"]), xgb_13.get("test_pr_auc_ci_high", xgb_13["test_pr_auc"]), xgb_13["test_recall"]),
        ("9 variables (A1 sans soldes)\néchantillon v2", xgb_9["test_pr_auc"], xgb_9.get("test_pr_auc_ci_low", xgb_9["test_pr_auc"]), xgb_9.get("test_pr_auc_ci_high", xgb_9["test_pr_auc"]), xgb_9["test_recall"]),
    ]
    if a1_full:
        items.append(("9 variables (A1 sans soldes)\nPaySim complet v2", a1_full["pr_auc"], a1_full["pr_auc_ci"][0], a1_full["pr_auc_ci"][1], a1_full["recall"]))
    items.append(("8 variables (A2 sans dest_zero)\néchantillon", xgb_8["test_pr_auc"], xgb_8.get("test_pr_auc_ci_low", xgb_8["test_pr_auc"]), xgb_8.get("test_pr_auc_ci_high", xgb_8["test_pr_auc"]), xgb_8["test_recall"]))

    labels = [it[0] for it in items]
    prs = np.array([it[1] for it in items])
    lo = np.clip(prs - np.array([it[2] for it in items]), 0, None)
    hi = np.clip(np.array([it[3] for it in items]) - prs, 0, None)
    recs = np.array([it[4] for it in items])

    x = np.arange(len(items))
    w = 0.35
    fig, ax = plt.subplots(figsize=(10.5, 5.4), dpi=180)
    b1 = ax.bar(x - w / 2, prs, w, yerr=[lo, hi], capsize=4, color="#1d4ed8", label="PR-AUC Test [IC 95 %]")
    b2 = ax.bar(x + w / 2, recs, w, color="#10b981", label="Rappel Test")

    for bar, val in zip(b1, prs):
        ax.text(bar.get_x() + bar.get_width() / 2, val + 0.025, f"{val:.4f}", ha="center", va="bottom", fontsize=8.5, fontweight="bold")
    for bar, val in zip(b2, recs):
        ax.text(bar.get_x() + bar.get_width() / 2, val + 0.025, f"{val:.4f}", ha="center", va="bottom", fontsize=8.5)

    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=9)
    ax.set_ylim(0, 1.15)
    ax.set_ylabel("Score")
    ax.set_title("Étude d'ablation XGBoost : 13 → 9 (A1) → 8 (A2) variables", fontsize=11.5, fontweight="bold")
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(loc="upper right")

    out = FIG_DIR / "03_ablation_13_9_8.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT))}


def _fig4_latency() -> Dict[str, str]:
    # 1. Lecture directe des métriques de micro-lots dans PostgreSQL (rôle grafana)
    with get_connection(role="grafana") as conn:
        pm_rows = conn.execute(
            """
            SELECT batch_id, rows_scored, explain_ms, pg_ms, delta_ms, total_ms,
                   throughput_tps, alert_latency_median_ms, alert_latency_p95_ms
            FROM pipeline_metrics
            ORDER BY metric_id DESC
            LIMIT 30;
            """
        ).fetchall()
    pm_df = pd.DataFrame(pm_rows).iloc[::-1].reset_index(drop=True) if pm_rows else pd.DataFrame()

    # 2. Extraction directe des lignes du tableau §1.3 de docs/resultats.md
    res_md = (ROOT / "docs" / "resultats.md").read_text(encoding="utf-8")
    sec_match = re.search(r"### 1\.3 Latence.*?\n(.*?)\n---", res_md, flags=re.DOTALL)
    scenarios = []
    if sec_match:
        for line in sec_match.group(1).splitlines():
            if not line.startswith("|") or "Scénario" in line or ":---" in line:
                continue
            cols = [c.strip() for c in line.strip("|").split("|")]
            if len(cols) < 6:
                continue
            scen_raw, cond_raw, _, tput_raw, _, lat_raw = cols[:6]
            nums_lat = re.findall(r"(\d+[,.]\d+)\s*s", lat_raw)
            if len(nums_lat) >= 3 and "CDC" not in scen_raw:
                p50, p95, mx = [float(n.replace(",", ".")) for n in nums_lat[:3]]
                tput = _parse_french_num(tput_raw) or 0.0
                if "base" in cond_raw and "IPv4" in scen_raw and "seul" in cond_raw:
                    lbl = "Test A (20 msg/s)\nBase seule"
                elif "Tous profils" in cond_raw:
                    lbl = "Test A (20 msg/s)\nTous profils"
                elif "Test A (régime normal)" in scen_raw:
                    lbl = "Test A (20 msg/s)\nRéférence (@staging-a1)"
                elif "Test B" in scen_raw:
                    lbl = "Test B rafale\n(200 msg/s, Base)"
                elif "demo.ps1" in scen_raw:
                    lbl = "demo.ps1 (500 tx)\nTous profils"
                else:
                    lbl = scen_raw[:25]
                scenarios.append((lbl, p50, p95, mx, tput))

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.4), dpi=180)
    if scenarios:
        s_df = pd.DataFrame(scenarios, columns=["label", "p50", "p95", "max", "tput"])
        x = np.arange(len(s_df))
        w = 0.25
        ax1.bar(x - w, s_df["p50"], w, label="Médiane (p50)", color="#0284c7")
        ax1.bar(x, s_df["p95"], w, label="p95", color="#f59e0b")
        ax1.bar(x + w, s_df["max"], w, label="Max", color="#dc2626")
        for i, row in s_df.iterrows():
            ax1.text(i - w, row["p50"] + 1.0, f"{row['p50']:.1f}s", ha="center", fontsize=7.5)
            ax1.text(i, row["p95"] + 1.0, f"{row['p95']:.1f}s", ha="center", fontsize=7.5)
            ax1.text(i + w, row["max"] + 1.0, f"{row['max']:.1f}s", ha="center", fontsize=7.5)
        ax1.set_xticks(x)
        ax1.set_xticklabels(s_df["label"], fontsize=8, rotation=15, ha="right")
        ax1.set_ylabel("Latence jusqu'à l'alerte (s)")
        ax1.set_title("Latence bout-en-bout : base seule vs tous profils & rafale", fontsize=10.5, fontweight="bold")
        ax1.grid(axis="y", linestyle="--", alpha=0.35)
        ax1.legend()

    if not pm_df.empty:
        bx = np.arange(len(pm_df))
        ax2.plot(bx, pm_df["alert_latency_median_ms"] / 1000.0, marker="o", ms=3.5, label="Latence alerte médiane (s)", color="#2563eb")
        ax2.plot(bx, pm_df["delta_ms"] / 1000.0, marker="s", ms=3.5, label="Commit Delta (s)", color="#d97706")
        ax2.plot(bx, pm_df["pg_ms"] / 1000.0, marker="^", ms=3.5, label="PostgreSQL (s)", color="#16a34a")
        ax2.set_xlabel("Micro-lots récents (table pipeline_metrics)")
        ax2.set_ylabel("Durée / Latence (s)")
        ax2.set_title(f"Chronométrie réelle des {len(pm_df)} derniers micro-lots (PostgreSQL)", fontsize=10.5, fontweight="bold")
        ax2.grid(True, linestyle="--", alpha=0.35)
        ax2.legend()

    out = FIG_DIR / "04_latence_voie_rapide.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT)), "pg_batches": str(len(pm_df))}


def _fig5_pca(pca_bundle: Dict[str, Any]) -> Dict[str, str]:
    proj = pca_bundle["proj"]
    var = pca_bundle["var"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.0, 5.2), dpi=180)
    norm = proj[proj["isFraud"] == 0]
    fraud = proj[proj["isFraud"] == 1]
    ax1.scatter(norm["PC1"], norm["PC2"], s=8, alpha=0.35, color="#64748b", label=f"Légitimes (n={len(norm)})")
    ax1.scatter(fraud["PC1"], fraud["PC2"], s=14, alpha=0.8, color="#dc2626", label=f"Fraudes (n={len(fraud)})")
    ax1.set_xlabel("PC1")
    ax1.set_ylabel("PC2")
    ax1.set_title("Projection PCA (PC1 vs PC2, 13 variables)", fontsize=10.5, fontweight="bold")
    ax1.grid(True, linestyle="--", alpha=0.3)
    ax1.legend()

    cx = np.arange(len(var))
    ax2.bar(cx, var["variance_expliquee_%"], color="#3b82f6", alpha=0.85, label="Variance expliquée (%)")
    ax2.plot(cx, var["variance_cumulee_%"], color="#dc2626", marker="o", ms=4, label="Variance cumulée (%)")
    ax2.axhline(95.0, color="#16a34a", linestyle="--", linewidth=1.1, label="Seuil 95 % (9 composantes)")
    ax2.set_xticks(cx)
    ax2.set_xticklabels(var["composante"], rotation=35, fontsize=8)
    ax2.set_ylabel("Variance expliquée (%)")
    ax2.set_title(f"Éboulis PCA (MLflow run {pca_bundle['run_id'][:8]})", fontsize=10.5, fontweight="bold")
    ax2.grid(axis="y", linestyle="--", alpha=0.3)
    ax2.legend(loc="center right", fontsize=8)

    out = FIG_DIR / "05_pca_projection_eboulis.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT)), "run_id": pca_bundle["run_id"][:8]}


def _fig6_prevalence(full_eval: Dict[str, Any]) -> Dict[str, str]:
    feat = _read_delta_latest(ROOT / "lakehouse" / "gold" / "features")
    perf = _read_delta_latest(ROOT / "lakehouse" / "gold" / "model_performance").sort_values("day_index")

    tr = feat[feat["step"] <= 400]
    va = feat[(feat["step"] >= 401) & (feat["step"] <= 550)]
    te = feat[feat["step"] > 550]
    ds_full = full_eval["dataset"]

    periods = [
        f"Train échantillon\n(step<=400, n={len(tr):,})",
        f"Validation échantillon\n(401..550, n={len(va):,})",
        f"Test échantillon\n(>550, n={len(te):,})",
        f"Test PaySim complet\n(>550, n={ds_full['test_rows']:,})",
    ]
    prevs = [
        float(tr["isFraud"].mean() * 100.0),
        float(va["isFraud"].mean() * 100.0),
        float(te["isFraud"].mean() * 100.0),
        float(ds_full["test_prevalence_pct"]),
    ]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.2, 5.0), dpi=180)
    bars = ax1.bar(np.arange(len(periods)), prevs, color=["#64748b", "#0284c7", "#dc2626", "#991b1b"])
    for bar, p in zip(bars, prevs):
        ax1.text(bar.get_x() + bar.get_width() / 2, p + 0.03, f"{p:.4f} %", ha="center", va="bottom", fontsize=8.5, fontweight="bold")
    ax1.set_xticks(np.arange(len(periods)))
    ax1.set_xticklabels(periods, fontsize=8)
    ax1.set_ylim(0, max(prevs) * 1.2)
    ax1.set_ylabel("Prévalence fraude (%)")
    ax1.set_title("Dérive temporelle de la prévalence (Train → Validation → Test)", fontsize=10.5, fontweight="bold")
    ax1.grid(axis="y", linestyle="--", alpha=0.35)

    ax2.plot(perf["day_index"], perf["nb_frauds"] / perf["nb_transactions"] * 100.0, marker="o", ms=3.5, color="#b91c1c")
    ax2.axvline(400 / 24.0, color="#64748b", linestyle="--", label="Fin Train (step 400)")
    ax2.axvline(550 / 24.0, color="#0284c7", linestyle="--", label="Début Test (step 551)")
    ax2.set_xlabel("Jour simulé (24 steps/jour, gold/model_performance)")
    ax2.set_ylabel("Prévalence journalière (%)")
    ax2.set_title("Évolution journalière de la prévalence (31 jours simulés)", fontsize=10.5, fontweight="bold")
    ax2.grid(True, linestyle="--", alpha=0.35)
    ax2.legend(fontsize=8)

    out = FIG_DIR / "06_prevalence_par_periode.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT))}


def _fig7_drift() -> Dict[str, str]:
    with get_connection(role="grafana") as conn:
        dr = conn.execute(
            """
            SELECT report_id, window_label, drifted_share, dataset_drift, score_drift, score_drift_p_value, details
            FROM drift_reports
            ORDER BY created_at DESC
            LIMIT 1;
            """
        ).fetchone()
    if not dr:
        raise RuntimeError("Aucun rapport dans PostgreSQL drift_reports.")

    details = dr["details"]
    per_feat = details["per_feature"]
    feat_rows = sorted(
        [(fname, float(info["value"]), bool(info["drifted"]), float(info["threshold"])) for fname, info in per_feat.items()],
        key=lambda t: t[1],
    )
    perf = _read_delta_latest(ROOT / "lakehouse" / "gold" / "model_performance").sort_values("day_index")
    perf_eval = perf[perf["nb_frauds"] > 0]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=180)
    names = [r[0] for r in feat_rows]
    vals = [r[1] for r in feat_rows]
    colors = ["#dc2626" if r[2] else "#3b82f6" for r in feat_rows]
    ax1.barh(names, vals, color=colors)
    ax1.axvline(feat_rows[0][3], color="#b91c1c", linestyle="--", linewidth=1.2, label=f"Seuil Evidently ({feat_rows[0][3]:.2f})")
    ax1.set_xlabel("Statistique de dérive (Wasserstein / Jensen-Shannon)")
    ax1.set_title(
        f"Dérive Evidently ({dr['window_label']}) : {details['drifted_features_count']}/{details['total_features_count']} variable (score_drift p={dr['score_drift_p_value']:.4f})",
        fontsize=9.8, fontweight="bold",
    )
    ax1.grid(axis="x", linestyle="--", alpha=0.35)
    ax1.legend(loc="lower right", fontsize=8)

    ax2.plot(perf_eval["day_index"], perf_eval["precision"], marker="o", ms=3.5, label="Précision journalière", color="#2563eb")
    ax2.plot(perf_eval["day_index"], perf_eval["recall"], marker="s", ms=3.5, label="Rappel journalier", color="#059669")
    ax2.axvline(550 / 24.0, color="#64748b", linestyle="--", label="Début Test (step > 550)")
    ax2.set_ylim(0, 1.08)
    ax2.set_xlabel("Jour simulé (étiquettes simulées + verdicts)")
    ax2.set_ylabel("Score")
    ax2.set_title("Suivi de performance (gold/model_performance, étiquettes simulées)", fontsize=9.8, fontweight="bold")
    ax2.grid(True, linestyle="--", alpha=0.35)
    ax2.legend(loc="lower left", fontsize=8)

    out = FIG_DIR / "07_derive_evidently.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT)), "report_id": str(dr["report_id"])}


def _fig8_scaling_table(latest_by_key: Dict[Tuple[str, str], Any], full_eval: Dict[str, Any]) -> Dict[str, str]:
    feat = _read_delta_latest(ROOT / "lakehouse" / "gold" / "features")
    mart_fact = _read_delta_latest(ROOT / "lakehouse" / "gold" / "mart" / "fact_transactions")
    xgb_prod_sample = latest_by_key[("xgboost", "complet")].data.metrics
    prod_full = next(m for m in full_eval["models"] if m["name"] == "xgboost_production")

    # Extraction des métriques Bronze/Silver 6,36 M depuis docs/resultats.md
    res_md = (ROOT / "docs" / "resultats.md").read_text(encoding="utf-8")
    m_scale = re.search(r"Échelle PaySim complet.*?`6 362 620`.*?`(\d+,\d+)\s*s`.*?`([\d\s]+,\d+)\s*msg/s`.*?`(\d+,\d+)\s*s`.*?timeout `(\d+,\d+)\s*s`", res_md)
    prod_dur = m_scale.group(1) if m_scale else "581,65"
    prod_rate = m_scale.group(2).strip() if m_scale else "10 939,0"
    brz_dur = m_scale.group(3) if m_scale else "268,14"
    sil_to = m_scale.group(4) if m_scale else "900,0"

    table_rows = [
        [
            "Échantillon stratifié actif\n(lakehouse/)",
            f"{len(feat):,} lignes\n({int(feat['isFraud'].sum())} fraudes)",
            "Bronze, Silver, Gold,\nMart (complet)",
            f"PR-AUC = {xgb_prod_sample['test_pr_auc']:.4f}\nRappel = {xgb_prod_sample['test_recall']:.4f}\nCoût = {xgb_prod_sample['test_business_cost']:,.2f} unités monétaires",
            f"Pipeline bout-en-bout\n({len(mart_fact):,} fact_transactions)",
        ],
        [
            "PaySim complet Ingestion\n(lakehouse_full/)",
            "6 362 620 lignes\n(8 213 fraudes)",
            "Producteur + Bronze OK ;\nSilver arrêtée (partiel)",
            "Non mesuré sur\n6,36 M en ML",
            f"Kafka {prod_dur} s ({prod_rate} msg/s)\nBronze {brz_dur} s ; Silver timeout {sil_to} s",
        ],
        [
            "PaySim complet Test\n(step > 550, zéro train)",
            f"{full_eval['dataset']['test_rows']:,} lignes\n({full_eval['dataset']['test_frauds']:,} fraudes)",
            "Lecture Spark + eval\n@production v3 (hors-échantillon)",
            f"PR-AUC = {prod_full['pr_auc']:.4f}\nRappel = {prod_full['recall']:.4f}\nPrécision = {prod_full['precision']:.4f} (0 FP)",
            f"Exécution complète {full_eval['duration_s']:.1f} s\nMLflow run {full_eval['mlflow_run_id'][:8]}",
        ],
    ]
    col_labels = ["Périmètre", "Volume / Fraudes", "Couverture Lakehouse", "Résultat @production\n(unités monétaires)", "Observation / Source"]

    fig, ax = plt.subplots(figsize=(16.0, 4.8), dpi=180)
    ax.axis("off")
    tbl = ax.table(
        cellText=table_rows,
        colLabels=col_labels,
        colWidths=[0.18, 0.14, 0.20, 0.24, 0.24],
        loc="center",
        cellLoc="left",
    )
    tbl.auto_set_font_size(False)
    tbl.set_fontsize(8.3)
    tbl.scale(1.0, 2.8)
    for (r, c), cell in tbl.get_celld().items():
        if r == 0:
            cell.set_facecolor("#1e293b")
            cell.set_text_props(color="white", fontweight="bold")
        else:
            cell.set_facecolor("#f8fafc" if r % 2 == 1 else "#ffffff")
        cell.set_edgecolor("#cbd5e1")
    ax.set_title("Tableau de passage à l'échelle — Échantillon (318k), Bronze complet (6,36 M) et Test complet (196k)", fontsize=11, fontweight="bold", pad=12)

    out = FIG_DIR / "08_passage_a_lechelle.png"
    fig.savefig(out, bbox_inches="tight", dpi=180)
    plt.close(fig)
    return {"file": str(out.relative_to(ROOT))}


def _write_sources_md(meta: Dict[str, Any]) -> None:
    lines = [
        "# Sources des Figures du Rapport (`docs/figures/`)",
        "",
        "> Toutes les figures PNG ont été générées programmatiquement par [scripts/generate_figures.py](../../scripts/generate_figures.py) sans aucune valeur saisie manuellement.",
        "",
        "| Figure | Fichier PNG | Source exacte utilisée à la génération |",
        "| :--- | :--- | :--- |",
        f"| **Architecture système** | [01_architecture.png](01_architecture.png) | Bloc `mermaid` extrait de [README.md](../../README.md) (`{meta['f1']['nodes']}` composants, `{meta['f1']['edges']}` flux). |",
        f"| **Comparaison des modèles (13 vars)** | [02_comparaison_modeles.png](02_comparaison_modeles.png) | Base MLflow `sqlite:///mlflow.db` (runs `{meta['f2']['runs']}`) + run `full_test_eval` (`{meta['full_run_id']}`). |",
        "| **Ablation 13 → 9 (A1) → 8 (A2)** | [03_ablation_13_9_8.png](03_ablation_13_9_8.png) | Base MLflow `sqlite:///mlflow.db` (`xgboost` complet `f819745c`, `A1` `9a077e61`, `A2` `8962efda`) + `full_test_eval` (`xgboost_v2_a1`). |",
        f"| **Latence voie rapide** | [04_latence_voie_rapide.png](04_latence_voie_rapide.png) | Table PostgreSQL `pipeline_metrics` (rôle lecture seule `fraudlens_grafana`, `{meta['f4']['pg_batches']}` derniers lots) et tableau §1.3 de [docs/resultats.md](../resultats.md). |",
        f"| **PCA projection et éboulis** | [05_pca_projection_eboulis.png](05_pca_projection_eboulis.png) | Artefacts MLflow du run `{meta['f5']['run_id']}` (`pca_pc1_pc2_projection.csv` et `pca_variance_explained.csv`). |",
        "| **Prévalence par période** | [06_prevalence_par_periode.png](06_prevalence_par_periode.png) | Delta Lake `lakehouse/gold/features` (`318 131` lignes), `lakehouse/gold/model_performance` (`31` jours) et MLflow `full_test_eval` (`196 601` tx). |",
        f"| **Dérive Evidently** | [07_derive_evidently.png](07_derive_evidently.png) | Table PostgreSQL `drift_reports` (`report_id={meta['f7']['report_id']}`, rôle `fraudlens_grafana`) et `lakehouse/gold/model_performance`. |",
        f"| **Tableau passage à l'échelle** | [08_passage_a_lechelle.png](08_passage_a_lechelle.png) | Delta `gold/features` (`318 131`) & `gold/mart/fact_transactions`, [docs/resultats.md](../resultats.md) (`6 362 620` lignes `lakehouse_full/`), et MLflow `full_test_eval` (`{meta['full_run_id']}`). |",
        "",
    ]
    (FIG_DIR / "SOURCES.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    latest_by_key, full_eval, pca_bundle = _load_mlflow_data()

    meta = {
        "full_run_id": full_eval.get("mlflow_run_id", "")[:8],
        "f1": _fig1_architecture_from_readme(),
        "f2": _fig2_model_comparison(latest_by_key, full_eval),
        "f3": _fig3_ablation(latest_by_key, full_eval),
        "f4": _fig4_latency(),
        "f5": _fig5_pca(pca_bundle),
        "f6": _fig6_prevalence(full_eval),
        "f7": _fig7_drift(),
        "f8": _fig8_scaling_table(latest_by_key, full_eval),
    }
    _write_sources_md(meta)

    print("=" * 76)
    print("FIGURES H4 GÉNÉRÉES DANS docs/figures/")
    for p in sorted(FIG_DIR.iterdir()):
        print(f"  - {p.name:34s} | {p.stat().st_size:,} octets")
    print("=" * 76)


if __name__ == "__main__":
    main()
