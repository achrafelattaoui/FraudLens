"""Design system et composants visuels modernes (thème clair SaaS) pour FraudLens."""

from html import escape
from typing import Any, Dict, Iterable, List, Optional, Tuple

import streamlit as st

_STATUS_MAP: Dict[str, Tuple[str, str, str, str]] = {
    # clé -> (texte affiché, couleur texte, fond, bordure)
    "ok": ("Opérationnel", "#047857", "#ecfdf5", "#a7f3d0"),
    "dégradé": ("Dégradé", "#b45309", "#fffbeb", "#fde68a"),
    "indisponible": ("Indisponible", "#be123c", "#fff1f2", "#fecdd3"),
    "bloquer simulé": ("Bloquer simulé", "#be123c", "#fff1f2", "#fecdd3"),
    "bloquer": ("Bloquer", "#be123c", "#fff1f2", "#fecdd3"),
    "vérifier": ("À vérifier", "#b45309", "#fffbeb", "#fde68a"),
    "autoriser": ("Autoriser", "#047857", "#ecfdf5", "#a7f3d0"),
    "nouvelle": ("Nouvelle", "#1d4ed8", "#eff6ff", "#bfdbfe"),
    "en_cours": ("En cours", "#b45309", "#fffbeb", "#fde68a"),
    "confirmée": ("Fraude confirmée", "#be123c", "#fff1f2", "#fecdd3"),
    "rejetée": ("Rejetée", "#475569", "#f1f5f9", "#cbd5e1"),
    "reçue": ("Reçue", "#1d4ed8", "#eff6ff", "#bfdbfe"),
    "en_traitement": ("En traitement", "#b45309", "#fffbeb", "#fde68a"),
    "traitée": ("Traitée", "#047857", "#ecfdf5", "#a7f3d0"),
    "admin": ("Administrateur", "#1d4ed8", "#eff6ff", "#bfdbfe"),
    "analyst": ("Analyste", "#0f766e", "#f0fdfa", "#99f6e4"),
}


def inject_global_styles() -> None:
    """Injecte la feuille de style globale FraudLens (thème clair moderne et épuré)."""
    st.markdown(
        """
        <style>
        :root {
            --fl-bg: #f8fafc;
            --fl-surface: #ffffff;
            --fl-subtle: #f1f5f9;
            --fl-border: #e2e8f0;
            --fl-border-strong: #cbd5e1;
            --fl-text: #0f172a;
            --fl-text-muted: #64748b;
            --fl-text-soft: #475569;
            --fl-primary: #2563eb;
            --fl-primary-hover: #1d4ed8;
            --fl-primary-soft: #eff6ff;
            --fl-shadow-sm: 0 1px 2px rgba(15, 23, 42, 0.04);
            --fl-shadow-md: 0 4px 12px rgba(15, 23, 42, 0.06);
        }

        html, body, [data-testid="stAppViewContainer"] {
            background-color: var(--fl-bg) !important;
            color: var(--fl-text) !important;
            font-family: "Inter", "Segoe UI", -apple-system, BlinkMacSystemFont, Roboto, sans-serif;
        }

        [data-testid="stDecoration"],
        #MainMenu,
        footer,
        div[data-testid="stAppDeployButton"],
        .stDeployButton {
            display: none !important;
        }

        header[data-testid="stHeader"] {
            background: rgba(248, 250, 252, 0.85) !important;
            backdrop-filter: blur(8px);
            border-bottom: 1px solid rgba(226, 232, 240, 0.6);
        }

        .block-container {
            padding-top: 3.75rem !important;
            padding-bottom: 3rem !important;
            max-width: 1360px !important;
        }

        /* Titres nets sans saut excessif */
        h1 {
            font-size: 1.75rem !important;
            font-weight: 700 !important;
            letter-spacing: -0.025em !important;
            color: var(--fl-text) !important;
            margin-bottom: 0.35rem !important;
        }

        h2 {
            font-size: 1.45rem !important;
            font-weight: 700 !important;
            letter-spacing: -0.02em !important;
            color: var(--fl-text) !important;
            margin-top: 0.25rem !important;
            margin-bottom: 0.35rem !important;
        }

        h3 {
            font-size: 1.08rem !important;
            font-weight: 600 !important;
            letter-spacing: -0.01em !important;
            color: var(--fl-text) !important;
            margin-top: 1rem !important;
            margin-bottom: 0.5rem !important;
        }

        .fl-subtitle {
            color: var(--fl-text-muted);
            font-size: 0.92rem;
            line-height: 1.5;
            margin-top: -0.15rem;
            margin-bottom: 1.25rem;
        }

        /* Barre latérale */
        section[data-testid="stSidebar"] {
            background-color: var(--fl-surface) !important;
            border-right: 1px solid var(--fl-border) !important;
        }

        section[data-testid="stSidebar"] .block-container {
            padding-top: 1.25rem !important;
        }

        a[data-testid="stSidebarNavLink"] {
            border-radius: 8px !important;
            margin: 2px 0 !important;
            padding: 0.42rem 0.7rem !important;
            font-size: 0.9rem !important;
            color: var(--fl-text-soft) !important;
            transition: background-color 0.15s ease, color 0.15s ease !important;
        }

        a[data-testid="stSidebarNavLink"]:hover {
            background-color: var(--fl-subtle) !important;
            color: var(--fl-text) !important;
        }

        a[data-testid="stSidebarNavLink"][aria-current="page"] {
            background-color: var(--fl-primary-soft) !important;
            color: var(--fl-primary-hover) !important;
            font-weight: 600 !important;
        }

        [data-testid="stSidebarNavSeparator"] span {
            font-size: 0.72rem !important;
            font-weight: 700 !important;
            text-transform: uppercase !important;
            letter-spacing: 0.06em !important;
            color: var(--fl-text-muted) !important;
        }

        /* Cartes KPI st.metric */
        div[data-testid="stMetric"] {
            background-color: var(--fl-surface) !important;
            border: 1px solid var(--fl-border) !important;
            border-radius: 12px !important;
            padding: 0.9rem 1.05rem !important;
            box-shadow: var(--fl-shadow-sm) !important;
            transition: box-shadow 0.18s ease, border-color 0.18s ease !important;
        }

        div[data-testid="stMetric"]:hover {
            box-shadow: var(--fl-shadow-md) !important;
            border-color: var(--fl-border-strong) !important;
        }

        div[data-testid="stMetricLabel"] {
            font-size: 0.78rem !important;
            font-weight: 600 !important;
            color: var(--fl-text-muted) !important;
            text-transform: uppercase !important;
            letter-spacing: 0.03em !important;
        }

        div[data-testid="stMetricValue"] {
            font-size: 1.32rem !important;
            font-weight: 700 !important;
            line-height: 1.28 !important;
            color: var(--fl-text) !important;
            font-variant-numeric: tabular-nums !important;
            white-space: normal !important;
            overflow-wrap: anywhere !important;
        }

        div[data-testid="stMetricDelta"] {
            font-size: 0.78rem !important;
            color: var(--fl-text-muted) !important;
        }

        section[data-testid="stSidebar"] div[data-testid="stMetric"] {
            background-color: var(--fl-bg) !important;
            padding: 0.65rem 0.8rem !important;
            border-radius: 10px !important;
        }

        section[data-testid="stSidebar"] div[data-testid="stMetricValue"] {
            font-size: 1.15rem !important;
        }

        /* Conteneurs et formulaires en cartes blanches */
        div[data-testid="stVerticalBlockBorderWrapper"]:has(> div > div > div[data-testid="stVerticalBlock"]) {
            border-radius: 14px !important;
        }

        div[data-testid="stForm"] {
            background-color: var(--fl-surface) !important;
            border: 1px solid var(--fl-border) !important;
            border-radius: 14px !important;
            padding: 1.25rem !important;
            box-shadow: var(--fl-shadow-sm) !important;
        }

        div[data-testid="stExpander"] {
            background-color: var(--fl-surface) !important;
            border: 1px solid var(--fl-border) !important;
            border-radius: 12px !important;
            box-shadow: var(--fl-shadow-sm) !important;
        }

        div[data-testid="stDataFrame"] {
            background-color: var(--fl-surface) !important;
            border: 1px solid var(--fl-border) !important;
            border-radius: 12px !important;
            overflow: hidden !important;
            box-shadow: var(--fl-shadow-sm) !important;
        }

        /* Onglets */
        div[data-testid="stTabs"] button[role="tab"] {
            font-size: 0.9rem !important;
            font-weight: 500 !important;
            color: var(--fl-text-soft) !important;
            padding: 0.5rem 0.9rem !important;
            border-radius: 8px 8px 0 0 !important;
        }

        div[data-testid="stTabs"] button[role="tab"][aria-selected="true"] {
            color: var(--fl-primary) !important;
            font-weight: 600 !important;
        }

        /* Boutons */
        button[kind="primary"], button[data-testid="baseButton-primary"] {
            background-color: var(--fl-primary) !important;
            color: #ffffff !important;
            border: 1px solid var(--fl-primary) !important;
            border-radius: 8px !important;
            font-weight: 600 !important;
            padding: 0.45rem 1rem !important;
            box-shadow: 0 1px 2px rgba(37, 99, 235, 0.2) !important;
            transition: background-color 0.15s ease, transform 0.1s ease !important;
        }

        button[kind="primary"]:hover, button[data-testid="baseButton-primary"]:hover {
            background-color: var(--fl-primary-hover) !important;
            border-color: var(--fl-primary-hover) !important;
        }

        button[kind="secondary"], button[data-testid="baseButton-secondary"],
        a[data-testid="stLinkButton"] {
            background-color: var(--fl-surface) !important;
            color: var(--fl-text) !important;
            border: 1px solid var(--fl-border-strong) !important;
            border-radius: 8px !important;
            font-weight: 500 !important;
            transition: background-color 0.15s ease, border-color 0.15s ease !important;
        }

        button[kind="secondary"]:hover, button[data-testid="baseButton-secondary"]:hover,
        a[data-testid="stLinkButton"]:hover {
            background-color: var(--fl-subtle) !important;
            border-color: #94a3b8 !important;
        }

        /* Champs de saisie */
        div[data-baseweb="input"] > div,
        div[data-baseweb="textarea"] > div,
        div[data-baseweb="select"] > div {
            background-color: var(--fl-surface) !important;
            border-color: var(--fl-border-strong) !important;
            border-radius: 8px !important;
        }

        /* Alertes Streamlit (info/warning/success/error) */
        div[data-testid="stAlert"] {
            border-radius: 10px !important;
            border: 1px solid var(--fl-border) !important;
        }

        /* Composants HTML personnalisés */
        .fl-brand-wrap {
            display: flex;
            align-items: center;
            gap: 0.7rem;
            margin-bottom: 0.4rem;
        }

        .fl-brand-icon {
            width: 36px;
            height: 36px;
            border-radius: 10px;
            background: linear-gradient(135deg, #2563eb 0%, #1e40af 100%);
            display: flex;
            align-items: center;
            justify-content: center;
            color: #ffffff;
            font-weight: 800;
            font-size: 1rem;
            box-shadow: 0 2px 6px rgba(37, 99, 235, 0.28);
            flex-shrink: 0;
        }

        .fl-brand-title {
            font-size: 1.15rem;
            font-weight: 700;
            letter-spacing: -0.02em;
            color: var(--fl-text);
            line-height: 1.15;
        }

        .fl-brand-sub {
            font-size: 0.76rem;
            color: var(--fl-text-muted);
        }

        .fl-user-card {
            display: flex;
            align-items: center;
            gap: 0.65rem;
            background: var(--fl-bg);
            border: 1px solid var(--fl-border);
            border-radius: 10px;
            padding: 0.6rem 0.75rem;
            margin: 0.55rem 0 0.75rem 0;
        }

        .fl-avatar {
            width: 34px;
            height: 34px;
            border-radius: 999px;
            background: var(--fl-primary-soft);
            color: var(--fl-primary-hover);
            border: 1px solid #bfdbfe;
            display: flex;
            align-items: center;
            justify-content: center;
            font-weight: 700;
            font-size: 0.82rem;
            flex-shrink: 0;
        }

        .fl-user-meta {
            min-width: 0;
        }

        .fl-user-login {
            font-size: 0.88rem;
            font-weight: 600;
            color: var(--fl-text);
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        .fl-pill {
            display: inline-flex;
            align-items: center;
            gap: 0.35rem;
            padding: 0.16rem 0.58rem;
            border-radius: 999px;
            font-size: 0.74rem;
            font-weight: 600;
            line-height: 1.3;
            border: 1px solid transparent;
            white-space: nowrap;
        }

        .fl-dot {
            width: 7px;
            height: 7px;
            border-radius: 999px;
            display: inline-block;
        }

        .fl-card {
            background: var(--fl-surface);
            border: 1px solid var(--fl-border);
            border-radius: 12px;
            padding: 1rem 1.15rem;
            box-shadow: var(--fl-shadow-sm);
            margin-bottom: 0.85rem;
        }

        .fl-card-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
            gap: 0.75rem;
            margin-bottom: 1rem;
        }

        .fl-svc-card {
            background: var(--fl-surface);
            border: 1px solid var(--fl-border);
            border-radius: 12px;
            padding: 0.85rem 1rem;
            box-shadow: var(--fl-shadow-sm);
            display: flex;
            flex-direction: column;
            gap: 0.4rem;
        }

        .fl-svc-head {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 0.5rem;
        }

        .fl-svc-name {
            font-size: 0.9rem;
            font-weight: 600;
            color: var(--fl-text);
        }

        .fl-svc-detail {
            font-size: 0.78rem;
            color: var(--fl-text-muted);
            font-variant-numeric: tabular-nums;
        }

        .fl-shap-row {
            display: grid;
            grid-template-columns: 160px 1fr 90px;
            align-items: center;
            gap: 0.75rem;
            padding: 0.45rem 0;
            border-bottom: 1px solid #f1f5f9;
            font-size: 0.86rem;
        }

        .fl-shap-row:last-child {
            border-bottom: none;
        }

        .fl-shap-track {
            height: 8px;
            background: #f1f5f9;
            border-radius: 999px;
            overflow: hidden;
        }

        .fl-shap-fill {
            height: 100%;
            border-radius: 999px;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def hide_sidebar() -> None:
    """Masque complètement la barre latérale sur les écrans hors session (connexion / changement MDP)."""
    st.markdown(
        """
        <style>
        section[data-testid="stSidebar"],
        div[data-testid="stSidebarNav"],
        button[data-testid="stExpandSidebarButton"],
        div[data-testid="collapsedControl"] {
            display: none !important;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_brand_header(subtitle: Optional[str] = None) -> None:
    """Affiche le logotype FraudLens sans titre Streamlit supplémentaire."""
    sub_html = f'<div class="fl-brand-sub">{escape(subtitle)}</div>' if subtitle else ""
    st.markdown(
        f"""
        <div class="fl-brand-wrap">
            <div class="fl-brand-icon">FL</div>
            <div>
                <div class="fl-brand-title">FraudLens</div>
                {sub_html}
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def badge_html(value: str, custom_label: Optional[str] = None) -> str:
    """Retourne un badge HTML coloré et échappé selon le statut ou la décision."""
    raw = str(value or "—")
    label, fg, bg, bd = _STATUS_MAP.get(raw.lower(), (raw, "#475569", "#f1f5f9", "#cbd5e1"))
    text = custom_label if custom_label is not None else label
    return (
        f'<span class="fl-pill" style="color:{fg};background:{bg};border-color:{bd};">'
        f'<span class="fl-dot" style="background:{fg};"></span>{escape(str(text))}</span>'
    )


def render_subtitle(text: str) -> None:
    """Affiche un sous-titre discret sous le titre principal de page."""
    st.markdown(f'<div class="fl-subtitle">{escape(text)}</div>', unsafe_allow_html=True)


def render_sidebar_user_card(login: str, role: str) -> None:
    """Carte identité compacte dans la barre latérale."""
    clean_login = str(login or "utilisateur")
    initials = escape(clean_login[:2].upper())
    st.markdown(
        f"""
        <div class="fl-user-card">
            <div class="fl-avatar">{initials}</div>
            <div class="fl-user-meta">
                <div class="fl-user-login">{escape(clean_login)}</div>
                <div style="margin-top:2px;">{badge_html(role)}</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_alert_banner(detail: Dict[str, Any]) -> None:
    """Bannière de synthèse visuelle d'une alerte (décision, statut, signalement)."""
    pills = [
        badge_html(str(detail.get("decision") or "—")),
        badge_html(str(detail.get("status") or "—")),
    ]
    if detail.get("escalated"):
        pills.append(badge_html("confirmée", "Signalée admin"))
    analyst_txt = escape(str(detail.get("analyst") or "Non attribuée"))
    pseudo_txt = escape(str(detail.get("customer_pseudo_id") or "—")[:20])
    st.markdown(
        f"""
        <div class="fl-card" style="display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:0.75rem;">
            <div>
                <div style="font-size:0.78rem;color:#64748b;font-weight:600;text-transform:uppercase;letter-spacing:0.04em;">
                    Alerte #{escape(str(detail.get("alert_id")))} &middot; Transaction #{escape(str(detail.get("transaction_id")))}
                </div>
                <div style="font-size:0.9rem;color:#334155;margin-top:0.2rem;">
                    Opération <strong>{escape(str(detail.get("type") or "—"))}</strong> &middot;
                    Analyste : <strong>{analyst_txt}</strong> &middot;
                    Client (RGPD) : <code>{pseudo_txt}...</code>
                </div>
            </div>
            <div style="display:flex;flex-wrap:wrap;gap:0.45rem;">{"".join(pills)}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_shap_contributions(top_features: List[Dict[str, Any]]) -> None:
    """Visualisation claire en barres horizontales des contributions TreeSHAP."""
    if not top_features:
        return
    feats = top_features[:3]
    max_abs = max((abs(float(f.get("contribution", 0.0))) for f in feats), default=1.0) or 1.0
    rows_html: List[str] = []
    for item in feats:
        name = escape(str(item.get("feature", "—")))
        val = float(item.get("value", 0.0))
        contrib = float(item.get("contribution", 0.0))
        pct = min(100.0, max(6.0, (abs(contrib) / max_abs) * 100.0))
        bar_color = "#dc2626" if contrib >= 0 else "#059669"
        sign = "+" if contrib >= 0 else ""
        rows_html.append(
            f"""
            <div class="fl-shap-row">
                <div>
                    <div style="font-weight:600;color:#0f172a;">{name}</div>
                    <div style="font-size:0.76rem;color:#64748b;font-variant-numeric:tabular-nums;">Valeur : {val:,.4g}</div>
                </div>
                <div class="fl-shap-track">
                    <div class="fl-shap-fill" style="width:{pct:.1f}%;background:{bar_color};"></div>
                </div>
                <div style="text-align:right;font-weight:700;color:{bar_color};font-variant-numeric:tabular-nums;">
                    {sign}{contrib:.4f}
                </div>
            </div>
            """
        )
    st.markdown(f'<div class="fl-card">{"".join(rows_html)}</div>', unsafe_allow_html=True)


def render_service_cards(services: Iterable[Dict[str, Any]]) -> None:
    """Grille moderne d'état des microservices."""
    cards: List[str] = []
    for svc in services:
        name = escape(str(svc.get("service", "Service")))
        status_raw = str(svc.get("status", "indisponible")).lower()
        detail = escape(str(svc.get("detail") or "—"))
        cards.append(
            f"""
            <div class="fl-svc-card">
                <div class="fl-svc-head">
                    <span class="fl-svc-name">{name}</span>
                    {badge_html(status_raw)}
                </div>
                <div class="fl-svc-detail">{detail}</div>
            </div>
            """
        )
    st.markdown(f'<div class="fl-card-grid">{"".join(cards)}</div>', unsafe_allow_html=True)


def render_key_value_cards(items: List[Tuple[str, str, Optional[str]]]) -> None:
    """Grille de cartes de synthèse (label, valeur, détail)."""
    cards: List[str] = []
    for label, value, detail in items:
        det_html = f'<div class="fl-svc-detail">{escape(detail)}</div>' if detail else ""
        cards.append(
            f"""
            <div class="fl-svc-card">
                <div style="font-size:0.75rem;font-weight:600;text-transform:uppercase;letter-spacing:0.04em;color:#64748b;">
                    {escape(label)}
                </div>
                <div style="font-size:1.15rem;font-weight:700;color:#0f172a;font-variant-numeric:tabular-nums;">
                    {escape(value)}
                </div>
                {det_html}
            </div>
            """
        )
    st.markdown(f'<div class="fl-card-grid">{"".join(cards)}</div>', unsafe_allow_html=True)
