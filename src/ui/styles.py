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


def inject_login_styles() -> None:
    """Styles dédiés à la page de connexion split-screen (identité claire bleu/sarcelle)."""
    st.markdown(
        """
        <style>
        html, body, [data-testid="stAppViewContainer"] {
            background:
                radial-gradient(circle at 12% 18%, rgba(37, 99, 235, 0.08), transparent 44%),
                radial-gradient(circle at 88% 82%, rgba(20, 184, 166, 0.09), transparent 46%),
                #f8fafc !important;
        }

        header[data-testid="stHeader"] {
            background: transparent !important;
            border-bottom: none !important;
        }

        .block-container {
            max-width: 1120px !important;
            padding-top: 2.4rem !important;
            padding-bottom: 2.5rem !important;
        }

        @keyframes fl-float {
            0%, 100% { transform: translateY(0px); }
            50% { transform: translateY(-7px); }
        }

        @keyframes fl-panel-in {
            from { opacity: 0; transform: translateY(6px); }
            to { opacity: 1; transform: translateY(0); }
        }

        @keyframes fl-pulse-ring {
            0% { transform: scale(0.95); opacity: 0.7; }
            70% { transform: scale(1.35); opacity: 0; }
            100% { transform: scale(1.35); opacity: 0; }
        }

        .fl-login-brand {
            background: linear-gradient(145deg, #ffffff 0%, #eff6ff 56%, #f0fdfa 100%);
            border: 1px solid #dbeafe;
            border-radius: 22px;
            padding: 2.15rem 2rem;
            box-shadow: 0 18px 44px rgba(15, 23, 42, 0.06);
            display: flex;
            flex-direction: column;
            gap: 1.35rem;
        }

        .fl-login-logo-row {
            display: flex;
            align-items: center;
            gap: 0.85rem;
        }

        .fl-login-logo-mark {
            width: 46px;
            height: 46px;
            border-radius: 14px;
            background: linear-gradient(135deg, #2563eb 0%, #0d9488 100%);
            color: #ffffff;
            display: flex;
            align-items: center;
            justify-content: center;
            font-weight: 800;
            font-size: 1.15rem;
            letter-spacing: -0.02em;
            box-shadow: 0 8px 20px rgba(37, 99, 235, 0.25);
            flex-shrink: 0;
        }

        .fl-login-brand-name {
            font-size: 1.4rem;
            font-weight: 800;
            color: #0f172a;
            letter-spacing: -0.03em;
            line-height: 1.15;
        }

        .fl-login-brand-sub {
            font-size: 0.88rem;
            color: #475569;
            margin-top: 2px;
        }

        .fl-hero-visual {
            position: relative;
            background: rgba(255, 255, 255, 0.82);
            border: 1px solid rgba(191, 219, 254, 0.75);
            border-radius: 18px;
            padding: 1rem;
            box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.9), 0 8px 24px rgba(37, 99, 235, 0.06);
            overflow: hidden;
        }

        .fl-float-chip {
            display: inline-flex;
            align-items: center;
            gap: 0.45rem;
            background: #ffffff;
            border: 1px solid #e2e8f0;
            border-radius: 999px;
            padding: 0.36rem 0.78rem;
            font-size: 0.76rem;
            font-weight: 600;
            color: #0f172a;
            box-shadow: 0 6px 16px rgba(15, 23, 42, 0.07);
            animation: fl-float 5.5s ease-in-out infinite;
        }

        .fl-float-chip.teal {
            border-color: #99f6e4;
            color: #0f766e;
            animation-delay: -2.6s;
        }

        .fl-float-row {
            display: flex;
            flex-wrap: wrap;
            gap: 0.6rem;
            margin-top: 0.65rem;
        }

        .fl-login-tagline {
            font-size: 1.06rem;
            font-weight: 600;
            color: #0f172a;
            letter-spacing: -0.015em;
            line-height: 1.45;
            margin: 0;
        }

        .fl-login-trust-row {
            display: flex;
            flex-wrap: wrap;
            gap: 0.5rem;
        }

        .fl-trust-pill {
            font-size: 0.75rem;
            font-weight: 600;
            color: #1e40af;
            background: rgba(239, 246, 255, 0.9);
            border: 1px solid #bfdbfe;
            border-radius: 999px;
            padding: 0.24rem 0.68rem;
        }

        .fl-trust-pill.teal {
            color: #0f766e;
            background: rgba(240, 253, 250, 0.95);
            border-color: #99f6e4;
        }

        /* Carte d'authentification droite (border=True sur colonne droite) */
        .st-key-fl_login_auth_card {
            background: #ffffff !important;
            border: 1px solid #e2e8f0 !important;
            border-radius: 22px !important;
            padding: 1.35rem 1.35rem 1.15rem 1.35rem !important;
            box-shadow: 0 20px 50px rgba(15, 23, 42, 0.07) !important;
        }

        /* Formulaires intégrés dans la carte d'auth (sans double bordure) */
        .st-key-fl_login_auth_card div[data-testid="stForm"] {
            background: transparent !important;
            border: none !important;
            box-shadow: none !important;
            padding: 0 !important;
        }

        /* Titre d'accueil carte droite */
        .st-key-fl_login_auth_card h1 {
            font-size: 1.6rem !important;
            font-weight: 800 !important;
            letter-spacing: -0.025em !important;
            color: #0f172a !important;
            margin-bottom: 0.15rem !important;
        }

        /* Onglets transformés en cartes de sélection de rôle */
        div[data-testid="stTabs"] div[data-baseweb="tab-list"] {
            display: grid !important;
            grid-template-columns: 1fr 1fr !important;
            gap: 0.75rem !important;
            border-bottom: none !important;
            margin-top: 0.25rem !important;
            margin-bottom: 1.05rem !important;
        }

        div[data-testid="stTabs"] div[data-baseweb="tab-highlight"],
        div[data-testid="stTabs"] div[data-baseweb="tab-border"] {
            display: none !important;
        }

        div[data-testid="stTabs"] button[role="tab"] {
            background: #f8fafc !important;
            border: 1.5px solid #e2e8f0 !important;
            border-radius: 14px !important;
            padding: 0.85rem 0.95rem !important;
            min-height: 68px !important;
            display: flex !important;
            flex-direction: column !important;
            align-items: flex-start !important;
            justify-content: center !important;
            text-align: left !important;
            color: #334155 !important;
            font-size: 0.9rem !important;
            font-weight: 700 !important;
            box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03) !important;
            transition: transform 0.2s cubic-bezier(0.4, 0, 0.2, 1), border-color 0.2s ease, background 0.2s ease, box-shadow 0.2s ease !important;
        }

        div[data-testid="stTabs"] button[role="tab"]:hover {
            transform: translateY(-2px);
            border-color: #93c5fd !important;
            background: #ffffff !important;
            box-shadow: 0 8px 18px rgba(37, 99, 235, 0.08) !important;
        }

        div[data-testid="stTabs"] button[role="tab"][aria-selected="true"] {
            background: linear-gradient(135deg, #eff6ff 0%, #f0fdfa 100%) !important;
            border: 1.5px solid #2563eb !important;
            color: #0f172a !important;
            box-shadow: 0 8px 20px rgba(37, 99, 235, 0.12) !important;
        }

        div[data-testid="stTabs"] button[role="tab"]:nth-child(1)::after {
            content: "Analyse des alertes & fraude";
            display: block;
            font-size: 0.74rem;
            font-weight: 500;
            color: #64748b;
            margin-top: 2px;
        }

        div[data-testid="stTabs"] button[role="tab"]:nth-child(2)::after {
            content: "Supervision, modèle & accès";
            display: block;
            font-size: 0.74rem;
            font-weight: 500;
            color: #64748b;
            margin-top: 2px;
        }

        div[data-testid="stTabs"] div[data-baseweb="tab-panel"] {
            animation: fl-panel-in 0.26s ease-out;
            padding-top: 0.15rem !important;
        }

        /* Icônes dans les champs Identifiant / Mot de passe */
        div[data-testid="stTextInput"]:has(input[aria-label*="Identifiant"]) div[data-baseweb="base-input"]::before,
        div[data-testid="stTextInput"]:has(input[aria-label*="Mot de passe"]) div[data-baseweb="base-input"]::before {
            content: "";
            position: absolute;
            left: 12px;
            top: 50%;
            transform: translateY(-50%);
            width: 17px;
            height: 17px;
            background-repeat: no-repeat;
            background-size: contain;
            opacity: 0.58;
            pointer-events: none;
            z-index: 2;
        }

        div[data-testid="stTextInput"]:has(input[aria-label*="Identifiant"]) div[data-baseweb="base-input"],
        div[data-testid="stTextInput"]:has(input[aria-label*="Mot de passe"]) div[data-baseweb="base-input"] {
            position: relative !important;
        }

        div[data-testid="stTextInput"]:has(input[aria-label*="Identifiant"]) div[data-baseweb="base-input"]::before {
            background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' fill='none' viewBox='0 0 24 24' stroke='%23475569' stroke-width='2'%3E%3Cpath stroke-linecap='round' stroke-linejoin='round' d='M15.75 6a3.75 3.75 0 11-7.5 0 3.75 3.75 0 017.5 0zM4.501 20.118a7.5 7.5 0 0114.998 0A17.933 17.933 0 0112 21.75c-2.676 0-5.216-.584-7.499-1.632z'/%3E%3C/svg%3E");
        }

        div[data-testid="stTextInput"]:has(input[aria-label*="Mot de passe"]) div[data-baseweb="base-input"]::before {
            background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' fill='none' viewBox='0 0 24 24' stroke='%23475569' stroke-width='2'%3E%3Cpath stroke-linecap='round' stroke-linejoin='round' d='M16.5 10.5V6.75a4.5 4.5 0 10-9 0v3.75m-.75 11.25h10.5a2.25 2.25 0 002.25-2.25v-6.75a2.25 2.25 0 00-2.25-2.25H6.75a2.25 2.25 0 00-2.25 2.25v6.75a2.25 2.25 0 002.25 2.25z'/%3E%3C/svg%3E");
        }

        div[data-testid="stTextInput"]:has(input[aria-label*="Identifiant"]) input,
        div[data-testid="stTextInput"]:has(input[aria-label*="Mot de passe"]) input {
            padding-left: 2.4rem !important;
        }

        div[data-baseweb="input"]:focus-within {
            border-color: #2563eb !important;
            box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.14) !important;
        }

        /* Bouton principal connexion dégradé bleu-sarcelle */
        button[kind="primary"], button[data-testid="baseButton-primary"] {
            background: linear-gradient(135deg, #2563eb 0%, #0d9488 100%) !important;
            border: none !important;
            border-radius: 12px !important;
            padding: 0.62rem 1.2rem !important;
            font-size: 0.95rem !important;
            font-weight: 600 !important;
            box-shadow: 0 8px 20px rgba(37, 99, 235, 0.22) !important;
            transition: transform 0.16s ease, box-shadow 0.2s ease !important;
        }

        button[kind="primary"]:hover, button[data-testid="baseButton-primary"]:hover {
            transform: translateY(-1px);
            box-shadow: 0 12px 24px rgba(13, 148, 136, 0.26) !important;
        }

        /* Responsive tablette et mobile */
        @media (max-width: 960px) {
            .block-container {
                padding-top: 1.25rem !important;
            }
            div[data-testid="stHorizontalBlock"] {
                flex-direction: column !important;
                gap: 1.25rem !important;
            }
            .fl-login-brand {
                padding: 1.4rem 1.25rem;
            }
            div[data-testid="stTabs"] div[data-baseweb="tab-list"] {
                grid-template-columns: 1fr !important;
            }
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_login_brand_panel() -> None:
    """Panneau gauche de la page de connexion (identité visuelle, illustration SVG animée et slogan)."""
    st.markdown(
        """
        <div class="fl-login-brand">
            <div class="fl-login-logo-row">
                <div class="fl-login-logo-mark">FL</div>
                <div>
                    <div class="fl-login-brand-name">FraudLens</div>
                    <div class="fl-login-brand-sub">Détection et supervision des transactions financières</div>
                </div>
            </div>
            <div class="fl-hero-visual">
                <svg viewBox="0 0 420 215" width="100%" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Illustration sécurité financière FraudLens">
                    <defs>
                        <linearGradient id="flLineGrad" x1="0%" y1="0%" x2="100%" y2="0%">
                            <stop offset="0%" stop-color="#2563eb"/>
                            <stop offset="100%" stop-color="#0d9488"/>
                        </linearGradient>
                        <linearGradient id="flAreaGrad" x1="0%" y1="0%" x2="0%" y2="100%">
                            <stop offset="0%" stop-color="#2563eb" stop-opacity="0.18"/>
                            <stop offset="100%" stop-color="#0d9488" stop-opacity="0.0"/>
                        </linearGradient>
                        <linearGradient id="flShieldGrad" x1="0%" y1="0%" x2="100%" y2="100%">
                            <stop offset="0%" stop-color="#2563eb"/>
                            <stop offset="100%" stop-color="#0d9488"/>
                        </linearGradient>
                    </defs>
                    <!-- Grille discrète -->
                    <g stroke="#e2e8f0" stroke-width="1" stroke-dasharray="4 4">
                        <line x1="20" y1="55" x2="400" y2="55"/>
                        <line x1="20" y1="105" x2="400" y2="105"/>
                        <line x1="20" y1="155" x2="400" y2="155"/>
                    </g>
                    <!-- Courbe d'analyse temps réel -->
                    <path d="M 24 168 C 72 158, 96 120, 140 126 C 184 132, 206 72, 254 84 C 302 96, 336 46, 396 52 L 396 190 L 24 190 Z" fill="url(#flAreaGrad)"/>
                    <path d="M 24 168 C 72 158, 96 120, 140 126 C 184 132, 206 72, 254 84 C 302 96, 336 46, 396 52" fill="none" stroke="url(#flLineGrad)" stroke-width="3.2" stroke-linecap="round"/>
                    <!-- Noeuds de surveillance -->
                    <circle cx="140" cy="126" r="5" fill="#ffffff" stroke="#2563eb" stroke-width="2.5"/>
                    <circle cx="254" cy="84" r="5" fill="#ffffff" stroke="#0d9488" stroke-width="2.5"/>
                    <circle cx="352" cy="54" r="6" fill="#0d9488"/>
                    <!-- Bouclier central -->
                    <g transform="translate(174, 24)">
                        <rect x="0" y="0" width="76" height="82" rx="18" fill="#ffffff" stroke="#dbeafe" stroke-width="1.5"/>
                        <path d="M38 16 L56 24 V40 C56 52 48 61 38 66 C28 61 20 52 20 40 V24 L38 16 Z" fill="url(#flShieldGrad)"/>
                        <path d="M31 41 L36 46 L46 35" fill="none" stroke="#ffffff" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/>
                    </g>
                </svg>
                <div class="fl-float-row">
                    <span class="fl-float-chip">Scoring en flux Kafka</span>
                    <span class="fl-float-chip teal">Explicabilité TreeSHAP</span>
                </div>
            </div>
            <p class="fl-login-tagline">La confiance commence par une détection intelligente.</p>
            <div class="fl-login-trust-row">
                <span class="fl-trust-pill">Contrôle RBAC</span>
                <span class="fl-trust-pill teal">Session JWT isolée</span>
                <span class="fl-trust-pill">Traçabilité RGPD</span>
            </div>
        </div>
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
