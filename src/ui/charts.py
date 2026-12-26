"""Composants graphiques interactifs (Altair / Vega-Lite) pour l'interface FraudLens.

Thème clair aligné sur `src/ui/theme.py`, libellés français, infobulles détaillées,
valeurs directement lisibles et zéro requête réseau externe.
"""

from __future__ import annotations

from typing import Any, Dict, List

import altair as alt
import pandas as pd
import streamlit as st

from src.ui.theme import COLORS


def _apply_light_style(chart: alt.Chart, *, height: int = 380) -> alt.Chart:
    """Applique la charte visuelle claire FraudLens à un graphique Altair."""
    return (
        chart.properties(
            height=height,
            padding={"top": 12, "bottom": 12, "left": 12, "right": 36},
        )
        .configure_view(strokeWidth=0, fill=COLORS["surface"])
        .configure_axis(
            labelColor=COLORS["text_secondary"],
            titleColor=COLORS["text"],
            labelFontSize=13,
            titleFontSize=13,
            titleFontWeight="bold",
            titlePadding=12,
            labelPadding=8,
            gridColor="#E5E7EB",
            gridDash=[3, 3],
            domainColor="#CBD5E1",
            tickColor="#CBD5E1",
        )
        .configure_legend(
            orient="top",
            titleColor=COLORS["text"],
            labelColor=COLORS["text"],
            labelFontSize=13,
            titleFontSize=13,
            symbolSize=120,
            symbolType="circle",
        )
    )


def render_fraud_rate_by_type_chart(df: pd.DataFrame) -> None:
    """Barres horizontales triées du taux de fraude (%) par type d'opération."""
    if df is None or df.empty or "type" not in df.columns or "fraud_rate" not in df.columns:
        st.info("Aucune donnée de fraude par type disponible.")
        return

    data = df.copy()
    data["fraud_rate_num"] = pd.to_numeric(data["fraud_rate"], errors="coerce").fillna(0.0)
    # Normalise en pourcentage si la valeur est une proportion [0..1]
    if data["fraud_rate_num"].max() <= 1.0:
        data["taux_pct"] = data["fraud_rate_num"] * 100.0
    else:
        data["taux_pct"] = data["fraud_rate_num"]
    data["label_pct"] = data["taux_pct"].map(lambda v: f"{v:.3f} %")
    data["niveau"] = data["taux_pct"].map(lambda v: "Risque élevé" if v > 0 else "Faible risque")

    tooltip_fields = [
        alt.Tooltip("type:N", title="Type d'opération"),
        alt.Tooltip("taux_pct:Q", title="Taux de fraude (%)", format=".4f"),
    ]
    if "tx_count" in data.columns:
        tooltip_fields.append(alt.Tooltip("tx_count:Q", title="Transactions", format=","))
    if "fraud_count" in data.columns:
        tooltip_fields.append(alt.Tooltip("fraud_count:Q", title="Fraudes", format=","))

    color_scale = alt.Scale(
        domain=["Risque élevé", "Faible risque"],
        range=[COLORS["risk_block"], COLORS["accent"]],
    )

    max_pct = float(data["taux_pct"].max()) if not data.empty else 0.0
    x_encoding = (
        alt.X("taux_pct:Q", title="Taux de fraude (%)", scale=alt.Scale(domain=[0, max_pct * 1.18]))
        if max_pct > 0
        else alt.X("taux_pct:Q", title="Taux de fraude (%)")
    )

    base = alt.Chart(data).encode(
        y=alt.Y("type:N", sort="-x", title="Type d'opération"),
        x=x_encoding,
    )
    bars = base.mark_bar(cornerRadiusEnd=6, size=36).encode(
        color=alt.Color("niveau:N", scale=color_scale, legend=None),
        tooltip=tooltip_fields,
    )
    labels = base.mark_text(
        align="left",
        baseline="middle",
        dx=8,
        fontSize=13,
        fontWeight="bold",
        color=COLORS["text"],
    ).encode(text="label_pct:N")

    chart = _apply_light_style(bars + labels, height=max(340, 62 * len(data)))
    st.altair_chart(chart, use_container_width=True)


def render_shap_importance_chart(shap_rows: List[Dict[str, Any]]) -> None:
    """Barres horizontales triées de l'importance SHAP moyenne globale (XGBoost)."""
    if not shap_rows:
        st.info("Aucune importance SHAP disponible.")
        return

    data = pd.DataFrame(shap_rows).copy()
    if "feature" not in data.columns or "mean_abs_shap" not in data.columns:
        st.info("Format SHAP incomplet.")
        return
    data["mean_abs_shap"] = pd.to_numeric(data["mean_abs_shap"], errors="coerce").fillna(0.0)
    data = data.sort_values("mean_abs_shap", ascending=False).head(13)
    data["val_label"] = data["mean_abs_shap"].map(lambda v: f"{v:.4f}")

    base = alt.Chart(data).encode(
        y=alt.Y("feature:N", sort="-x", title="Variable du modèle"),
        x=alt.X("mean_abs_shap:Q", title="Contribution moyenne absolue (|SHAP|)"),
    )
    bars = base.mark_bar(cornerRadiusEnd=6, size=24, color=COLORS["accent"]).encode(
        tooltip=[
            alt.Tooltip("feature:N", title="Variable"),
            alt.Tooltip("mean_abs_shap:Q", title="Importance |SHAP|", format=".5f"),
        ]
    )
    labels = base.mark_text(
        align="left",
        baseline="middle",
        dx=8,
        fontSize=12,
        fontWeight="bold",
        color=COLORS["text"],
    ).encode(text="val_label:N")

    chart = _apply_light_style(bars + labels, height=max(380, 34 * len(data)))
    st.altair_chart(chart, use_container_width=True)


def render_precision_recall_chart(perf_df: pd.DataFrame) -> None:
    """Courbes interactives Précision / Rappel par jour (étiquettes simulées)."""
    if perf_df is None or perf_df.empty or "day_index" not in perf_df.columns:
        st.info("Aucune métrique journalière disponible.")
        return

    cols = [c for c in ("precision", "recall") if c in perf_df.columns]
    if not cols:
        st.info("Colonnes de précision/rappel absentes.")
        return

    df_m = perf_df[["day_index", *cols]].copy()
    rename_map = {"precision": "Précision", "recall": "Rappel"}
    df_m = df_m.rename(columns=rename_map)
    melted = df_m.melt(id_vars=["day_index"], var_name="Métrique", value_name="Score")
    melted["Score"] = pd.to_numeric(melted["Score"], errors="coerce").fillna(0.0)

    color_scale = alt.Scale(
        domain=["Précision", "Rappel"],
        range=[COLORS["accent"], COLORS["risk_allow"]],
    )

    chart = (
        alt.Chart(melted)
        .mark_line(point=alt.OverlayMarkDef(filled=True, size=85), strokeWidth=3)
        .encode(
            x=alt.X("day_index:Q", title="Jour simulé"),
            y=alt.Y("Score:Q", title="Score", scale=alt.Scale(domain=[0, 1.05]), axis=alt.Axis(format="%")),
            color=alt.Color("Métrique:N", scale=color_scale, title="Indicateur"),
            tooltip=[
                alt.Tooltip("day_index:Q", title="Jour simulé"),
                alt.Tooltip("Métrique:N", title="Indicateur"),
                alt.Tooltip("Score:Q", title="Valeur", format=".2%"),
            ],
        )
    )
    st.altair_chart(_apply_light_style(chart, height=380), use_container_width=True)


def render_alerts_by_day_chart(by_day_rows: List[Dict[str, Any]]) -> None:
    """Histogramme empilé des alertes par jour et niveau de risque (couleurs sémantiques)."""
    if not by_day_rows:
        st.info("Aucune alerte enregistrée par jour.")
        return

    data = pd.DataFrame(by_day_rows).copy()
    if data.empty or "day" not in data.columns or "count" not in data.columns:
        st.info("Données journalières incomplètes.")
        return

    label_map = {
        "bloquer simulé": "Bloquer",
        "bloquer": "Bloquer",
        "vérifier": "Vérifier",
        "laisser passer": "Laisser passer",
        "autoriser": "Laisser passer",
    }
    data["niveau"] = data["decision"].astype(str).str.lower().map(lambda s: label_map.get(s, s.title()))

    color_scale = alt.Scale(
        domain=["Bloquer", "Vérifier", "Laisser passer"],
        range=[COLORS["risk_block"], COLORS["risk_verify"], COLORS["risk_allow"]],
    )

    chart = (
        alt.Chart(data)
        .mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5, size=42)
        .encode(
            x=alt.X("day:N", title="Date", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("count:Q", title="Nombre d'alertes"),
            color=alt.Color("niveau:N", scale=color_scale, title="Niveau de risque"),
            tooltip=[
                alt.Tooltip("day:N", title="Date"),
                alt.Tooltip("niveau:N", title="Niveau"),
                alt.Tooltip("count:Q", title="Alertes", format=","),
            ],
        )
    )
    st.altair_chart(_apply_light_style(chart, height=360), use_container_width=True)


def render_escalation_funnel_chart(funnel_rows: List[Dict[str, Any]]) -> None:
    """Barres horizontales colorées pour l'entonnoir de traitement des signalements."""
    if not funnel_rows:
        st.info("Aucun signalement enregistré.")
        return

    data = pd.DataFrame(funnel_rows).copy()
    if data.empty or "status" not in data.columns or "count" not in data.columns:
        st.info("Données de signalements incomplètes.")
        return

    status_labels = {"reçue": "Reçue", "en_traitement": "En traitement", "traitée": "Traitée"}
    data["etape"] = data["status"].astype(str).map(lambda s: status_labels.get(s, s))
    order = ["Reçue", "En traitement", "Traitée"]

    color_scale = alt.Scale(
        domain=order,
        range=[COLORS["accent"], COLORS["risk_verify"], COLORS["risk_allow"]],
    )

    base = alt.Chart(data).encode(
        y=alt.Y("etape:N", sort=order, title="Étape"),
        x=alt.X("count:Q", title="Nombre de signalements"),
    )
    bars = base.mark_bar(cornerRadiusEnd=6, size=36).encode(
        color=alt.Color("etape:N", scale=color_scale, legend=None),
        tooltip=[
            alt.Tooltip("etape:N", title="Étape"),
            alt.Tooltip("count:Q", title="Signalements", format=","),
        ],
    )
    labels = base.mark_text(
        align="left",
        baseline="middle",
        dx=8,
        fontSize=13,
        fontWeight="bold",
        color=COLORS["text"],
    ).encode(text="count:Q")

    st.altair_chart(_apply_light_style(bars + labels, height=max(300, 72 * len(data))), use_container_width=True)


def render_analyst_workload_chart(workload_rows: List[Dict[str, Any]]) -> None:
    """Barres horizontales empilées de la charge par analyste (confirmées vs rejetées vs autres)."""
    if not workload_rows:
        return

    raw = pd.DataFrame(workload_rows).copy()
    if raw.empty or "analyst" not in raw.columns:
        return

    rows_long: List[Dict[str, Any]] = []
    for _, r in raw.iterrows():
        total = int(r.get("total_assigned") or 0)
        conf = int(r.get("confirmed") or 0)
        rej = int(r.get("rejected") or 0)
        other = max(0, total - conf - rej)
        delay = float(r.get("avg_handling_minutes") or 0.0)
        for cat, val in (("Confirmées", conf), ("Rejetées", rej), ("En cours", other)):
            if val > 0:
                rows_long.append(
                    {
                        "analyst": str(r["analyst"]),
                        "statut": cat,
                        "nb": val,
                        "delai_min": delay,
                    }
                )
    if not rows_long:
        return

    df_l = pd.DataFrame(rows_long)
    color_scale = alt.Scale(
        domain=["Confirmées", "Rejetées", "En cours"],
        range=[COLORS["risk_block"], COLORS["risk_allow"], COLORS["accent"]],
    )

    chart = (
        alt.Chart(df_l)
        .mark_bar(cornerRadiusEnd=5, size=28)
        .encode(
            y=alt.Y("analyst:N", sort="-x", title="Analyste"),
            x=alt.X("nb:Q", title="Alertes traitées"),
            color=alt.Color("statut:N", scale=color_scale, title="Décision"),
            tooltip=[
                alt.Tooltip("analyst:N", title="Analyste"),
                alt.Tooltip("statut:N", title="Statut"),
                alt.Tooltip("nb:Q", title="Nombre", format=","),
                alt.Tooltip("delai_min:Q", title="Délai moyen (min)", format=".1f"),
            ],
        )
    )
    st.altair_chart(_apply_light_style(chart, height=max(320, 52 * len(raw))), use_container_width=True)
