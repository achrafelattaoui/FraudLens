"""Système de design clair centralisé et composants réutilisables FraudLens.

Un seul bloc CSS statique (GLOBAL_CSS) utilise `unsafe_allow_html=True` ; aucune donnée
utilisateur n'est jamais interpolée dans du HTML et aucune ressource externe n'est appelée.
"""

from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import streamlit as st

LOGO_PATH = Path(__file__).resolve().parent / "assets" / "logo.svg"

# Palette centralisée (unique source de vérité)
COLORS: Dict[str, str] = {
    "background": "#F7F8FA",
    "surface": "#FFFFFF",
    "border": "#E5E7EB",
    "text": "#1F2937",
    "text_secondary": "#6B7280",
    "accent": "#2563EB",
    "accent_hover": "#1D4ED8",
    # Risques : #DC2626 conservé pour icône/bordure/barres, #B91C1C pour le texte sur #FEE2E2 (WCAG >= 4.5:1)
    "risk_block": "#DC2626",
    "risk_block_text": "#B91C1C",
    "risk_block_bg": "#FEE2E2",
    "risk_verify": "#B45309",
    "risk_verify_bg": "#FEF3C7",
    "risk_allow": "#15803D",
    "risk_allow_bg": "#DCFCE7",
    # Dérivés sémantiques
    "success": "#15803D",
    "success_bg": "#DCFCE7",
    "warning": "#B45309",
    "warning_bg": "#FEF3C7",
    "info": "#1D4ED8",
    "info_bg": "#DBEAFE",
}

RADIUS_PX = 12
SPACING_UNIT_PX = 8

# Bloc CSS statique unique : aucune donnée dynamique, aucune URL externe.
GLOBAL_CSS = """
<style>
:root {
    --fl-bg: #F7F8FA;
    --fl-surface: #FFFFFF;
    --fl-border: #E5E7EB;
    --fl-text: #1F2937;
    --fl-text-secondary: #6B7280;
    --fl-accent: #2563EB;
    --fl-accent-hover: #1D4ED8;
    --fl-radius: 12px;
    --fl-shadow: 0 1px 2px rgba(31, 41, 55, 0.05);
}

html, body, [data-testid="stAppViewContainer"] {
    background-color: var(--fl-bg) !important;
    color: var(--fl-text) !important;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
}

#MainMenu,
footer,
[data-testid="stDecoration"],
[data-testid="stAppDeployButton"],
.stDeployButton {
    display: none !important;
}

header[data-testid="stHeader"] {
    background: rgba(247, 248, 250, 0.92) !important;
    border-bottom: 1px solid var(--fl-border);
}

.block-container {
    padding-top: 48px !important;
    padding-bottom: 48px !important;
    max-width: 1360px !important;
}

h1, h2, h3 {
    color: var(--fl-text) !important;
    letter-spacing: -0.015em;
}

/* Focus clavier visible pour accessibilité */
*:focus-visible {
    outline: 2px solid var(--fl-accent) !important;
    outline-offset: 2px !important;
}

/* Barre latérale */
section[data-testid="stSidebar"] {
    background-color: var(--fl-surface) !important;
    border-right: 1px solid var(--fl-border) !important;
}

a[data-testid="stSidebarNavLink"] {
    border-radius: 8px !important;
    padding: 8px 12px !important;
    color: var(--fl-text) !important;
}

a[data-testid="stSidebarNavLink"][aria-current="page"] {
    background-color: #EFF6FF !important;
    color: var(--fl-accent-hover) !important;
    font-weight: 600 !important;
}

/* Cartes, métriques et formulaires */
div[data-testid="stMetric"],
div[data-testid="stVerticalBlockBorderWrapper"]:has(> div > div > div[data-testid="stVerticalBlock"]),
div[data-testid="stForm"],
div[data-testid="stExpander"] {
    background-color: var(--fl-surface) !important;
    border: 1px solid var(--fl-border) !important;
    border-radius: var(--fl-radius) !important;
    box-shadow: var(--fl-shadow) !important;
}

div[data-testid="stMetric"] {
    padding: 16px !important;
}

div[data-testid="stMetricLabel"],
div[data-testid="stMetricLabel"] p,
div[data-testid="stMetricLabel"] * {
    color: var(--fl-text-secondary) !important;
    font-size: 0.85rem !important;
    font-weight: 600 !important;
    white-space: normal !important;
    overflow: visible !important;
    text-overflow: clip !important;
}

div[data-testid="stMetricValue"],
div[data-testid="stMetricValue"] > div,
div[data-testid="stMetricValue"] * {
    color: var(--fl-text) !important;
    font-size: 1.25rem !important;
    font-weight: 700 !important;
    line-height: 1.25 !important;
    white-space: normal !important;
    overflow: visible !important;
    text-overflow: clip !important;
    overflow-wrap: anywhere !important;
}

div[data-testid="stForm"] {
    padding: 24px !important;
}

div[data-testid="stDataFrame"] {
    background-color: var(--fl-surface) !important;
    border: 1px solid var(--fl-border) !important;
    border-radius: var(--fl-radius) !important;
    overflow: hidden !important;
}

/* Boutons */
button[kind="primary"],
button[data-testid="baseButton-primary"] {
    background-color: var(--fl-accent) !important;
    color: #FFFFFF !important;
    border: 1px solid var(--fl-accent) !important;
    border-radius: 8px !important;
    font-weight: 600 !important;
    padding: 8px 16px !important;
}

button[kind="primary"]:hover,
button[data-testid="baseButton-primary"]:hover {
    background-color: var(--fl-accent-hover) !important;
    border-color: var(--fl-accent-hover) !important;
}

button[kind="secondary"],
button[data-testid="baseButton-secondary"],
a[data-testid="stLinkButton"] {
    background-color: var(--fl-surface) !important;
    color: var(--fl-text) !important;
    border: 1px solid var(--fl-border) !important;
    border-radius: 8px !important;
    font-weight: 500 !important;
}

button[kind="secondary"]:hover,
button[data-testid="baseButton-secondary"]:hover,
a[data-testid="stLinkButton"]:hover {
    background-color: var(--fl-bg) !important;
}

/* Carte de connexion centrée et large (520px, adaptée 1366x768, zoom 125/150% et mobile) */
div[class*="st-key-fl_login_auth_card"] {
    max-width: 520px !important;
    width: min(520px, 94vw) !important;
    margin: 12px auto 16px auto !important;
    padding: 20px 28px !important;
    background-color: var(--fl-surface) !important;
    border: 1px solid var(--fl-border) !important;
    border-radius: var(--fl-radius) !important;
    box-shadow: 0 8px 24px rgba(15, 23, 42, 0.06) !important;
}

div[class*="st-key-fl_login_auth_card"] h1 {
    font-size: clamp(1.5rem, 2.2vw, 1.85rem) !important;
    line-height: 1.2 !important;
    margin: 0 !important;
    padding: 0 !important;
}

div[class*="st-key-fl_login_auth_card"] div[data-testid="stForm"] {
    border: none !important;
    box-shadow: none !important;
    padding: 6px 0 2px 0 !important;
}

div[class*="st-key-fl_login_auth_card"] div[data-baseweb="input"] {
    border: 1px solid #CBD5E1 !important;
    border-radius: 8px !important;
    background-color: #FFFFFF !important;
}

div[class*="st-key-fl_login_auth_card"] input {
    min-height: 48px !important;
    font-size: 0.98rem !important;
}

div[class*="st-key-fl_login_auth_card"] button[kind="primaryFormSubmit"],
div[class*="st-key-fl_login_auth_card"] button[kind="primary"] {
    min-height: 48px !important;
    font-size: 1rem !important;
}

div[class*="st-key-fl_login_auth_card"] button[data-baseweb="tab"] {
    font-size: 0.98rem !important;
    font-weight: 600 !important;
    padding: 8px 14px !important;
}

@media (max-height: 768px) {
    .block-container {
        padding-top: 56px !important;
        padding-bottom: 16px !important;
    }
    div[class*="st-key-fl_login_auth_card"] {
        margin: 4px auto 8px auto !important;
        padding: 16px 22px !important;
    }
}
</style>
"""

LOGIN_CHROME_CSS = """
<style>
section[data-testid="stSidebar"],
button[data-testid="stSidebarCollapseButton"],
div[data-testid="collapsedControl"] {
    display: none !important;
}
.block-container {
    padding-top: 28px !important;
    padding-bottom: 20px !important;
}
header[data-testid="stHeader"] {
    display: none !important;
}
</style>
"""


def inject_theme(*, authenticated: bool = True) -> None:
    """Applique la feuille de style statique et le logo FraudLens (seul usage de unsafe_allow_html)."""
    css = GLOBAL_CSS if authenticated else (GLOBAL_CSS + LOGIN_CHROME_CSS)
    st.markdown(css, unsafe_allow_html=True)
    if authenticated and LOGO_PATH.exists():
        st.logo(str(LOGO_PATH), icon_image=str(LOGO_PATH))


def kpi_card(
    label: str,
    value: Any,
    delta: Optional[str] = None,
    help_text: Optional[str] = None,
) -> None:
    """Affiche un indicateur clé dans une carte native Streamlit."""
    st.metric(label=label, value=value, delta=delta, delta_color="off", help=help_text)


def risk_badge(decision: str) -> None:
    """Affiche un badge sémantique de niveau de risque (libellé + icône + couleur)."""
    key = str(decision or "").strip().lower()
    if key in ("bloquer simulé", "bloquer"):
        st.badge("Bloquer", icon=":material/gpp_bad:", color="red")
    elif key == "vérifier":
        st.badge("Vérifier", icon=":material/warning:", color="orange")
    elif key in ("autoriser", "laisser passer"):
        st.badge("Laisser passer", icon=":material/verified_user:", color="green")
    else:
        st.badge(str(decision or "—"), icon=":material/help:", color="gray")


def status_chip(status: str) -> None:
    """Affiche une pastille de statut uniforme sans HTML."""
    key = str(status or "").strip().lower()
    mapping: Dict[str, Tuple[str, str, str]] = {
        "nouvelle": ("À prendre", ":material/fiber_new:", "blue"),
        "en_cours": ("En cours", ":material/pending:", "orange"),
        "confirmée": ("Fraude confirmée", ":material/report:", "red"),
        "rejetée": ("Fausse alerte", ":material/check_circle:", "green"),
        "reçue": ("Reçue", ":material/inbox:", "blue"),
        "en_traitement": ("En traitement", ":material/sync:", "orange"),
        "traitée": ("Traitée", ":material/task_alt:", "green"),
        "ok": ("Opérationnel", ":material/check_circle:", "green"),
        "dégradé": ("Dégradé", ":material/warning:", "orange"),
        "indisponible": ("Indisponible", ":material/error:", "red"),
        "pending": ("En attente", ":material/hourglass_empty:", "orange"),
        "active": ("Actif", ":material/verified:", "green"),
        "disabled": ("Désactivé", ":material/block:", "gray"),
        "rejected": ("Rejetée", ":material/cancel:", "red"),
        "admin": ("Administrateur", ":material/admin_panel_settings:", "blue"),
        "analyst": ("Analyste", ":material/person:", "green"),
    }
    label, icon, color = mapping.get(key, (str(status or "—"), ":material/label:", "gray"))
    st.badge(label, icon=icon, color=color)


def section_header(title: str, subtitle: Optional[str] = None) -> None:
    """En-tête de section homogène avec sous-titre optionnel."""
    st.header(title)
    if subtitle:
        st.caption(subtitle)


def empty_state(title: str, description: Optional[str] = None) -> None:
    """État vide soigné sans jargon technique."""
    with st.container(border=True):
        st.markdown(f"**{title}**")
        if description:
            st.caption(description)


def alert_card(alert: Dict[str, Any]) -> None:
    """Carte de synthèse d'une alerte (composants natifs uniquement)."""
    with st.container(border=True):
        top_left, top_right = st.columns([3, 2])
        with top_left:
            st.markdown(
                f"**Alerte #{alert.get('alert_id')}** · {alert.get('type', '—')} · "
                f"**{float(alert.get('amount', 0.0)):,.2f} unités monétaires**"
            )
            st.caption(
                f"Score {float(alert.get('score', 0.0)):.4f} · "
                f"Analyste : {alert.get('analyst') or 'non attribuée'}"
            )
        with top_right:
            b1, b2 = st.columns(2)
            with b1:
                risk_badge(str(alert.get("decision") or ""))
            with b2:
                status_chip(str(alert.get("status") or ""))


def factor_bars(top_features: Iterable[Dict[str, Any]]) -> None:
    """Affiche les 3 principaux facteurs de risque en barres horizontales natives."""
    feats = list(top_features)[:3]
    if not feats:
        return
    max_abs = max((abs(float(f.get("contribution", 0.0))) for f in feats), default=1.0) or 1.0
    with st.container(border=True):
        for item in feats:
            name = str(item.get("feature", "—"))
            val = float(item.get("value", 0.0))
            contrib = float(item.get("contribution", 0.0))
            ratio = min(1.0, max(0.05, abs(contrib) / max_abs))
            sign = "+" if contrib >= 0 else ""
            c_name, c_bar, c_val = st.columns([2, 3, 1])
            c_name.markdown(f"**{name}**\n\n`{val:,.4g}`")
            c_bar.progress(ratio)
            c_val.markdown(f"`{sign}{contrib:.4f}`")


def render_service_cards(services: Iterable[Dict[str, Any]]) -> None:
    """Grille native d'état des microservices sans HTML."""
    svcs = list(services)
    if not svcs:
        return
    cols = st.columns(min(3, len(svcs)))
    for idx, svc in enumerate(svcs):
        with cols[idx % len(cols)]:
            with st.container(border=True):
                st.markdown(f"**{svc.get('service', 'Service')}**")
                status_chip(str(svc.get("status", "indisponible")))
                st.caption(str(svc.get("detail") or "—"))


def render_key_value_cards(items: List[Tuple[str, str, Optional[str]]]) -> None:
    """Ligne de cartes clé-valeur natives via `kpi_card`."""
    if not items:
        return
    cols = st.columns(len(items))
    for col, (label, value, detail) in zip(cols, items):
        with col:
            kpi_card(label, value, delta=detail)


def render_service_error_card(
    message: str = "Le service est momentanément indisponible. Nouvelle tentative automatique…",
    request_id: Optional[str] = None,
    retry_key: str = "fl_service_retry",
) -> None:
    """Affiche une carte claire d'erreur de service sans aucune trace technique."""
    with st.container(border=True):
        st.badge("Service momentanément indisponible", icon=":material/cloud_off:", color="orange")
        st.markdown(f"**{message}**")
        if request_id:
            st.caption(f"Référence support : `{request_id}`")
        if st.button("Réessayer", key=retry_key, type="primary"):
            st.rerun()


def render_health_indicator(health_info: Dict[str, Any]) -> None:
    """Affiche un petit témoin d'état (vert, orange, rouge) et le détail par service."""
    overall = str((health_info or {}).get("overall") or "down")
    if overall == "ok":
        st.badge("Services opérationnels", icon=":material/check_circle:", color="green")
    elif overall == "degraded":
        st.badge("Mode dégradé", icon=":material/warning:", color="orange")
        st.caption("Un des services de plateforme répond en mode dégradé.")
    else:
        st.badge("Services indisponibles", icon=":material/error:", color="red")
        st.caption("Les services Auth/API sont momentanément injoignables.")


def _relative_luminance(hex_color: str) -> float:
    h = hex_color.lstrip("#")
    rgb = [int(h[i : i + 2], 16) / 255.0 for i in (0, 2, 4)]
    lin = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in rgb]
    return 0.2126 * lin[0] + 0.7152 * lin[1] + 0.0722 * lin[2]


def contrast_ratio(fg_hex: str, bg_hex: str) -> float:
    """Calcule le ratio de contraste WCAG 2.1 entre deux couleurs hexadécimales."""
    l1, l2 = sorted([_relative_luminance(fg_hex), _relative_luminance(bg_hex)], reverse=True)
    return (l1 + 0.05) / (l2 + 0.05)


def contrast_table() -> List[Dict[str, Any]]:
    """Retourne le tableau vérifié des couples texte/fond de la palette (cible >= 4,5:1)."""
    pairs = [
        ("Texte principal / Fond", COLORS["text"], COLORS["background"]),
        ("Texte principal / Surface", COLORS["text"], COLORS["surface"]),
        ("Texte secondaire / Fond", COLORS["text_secondary"], COLORS["background"]),
        ("Texte secondaire / Surface", COLORS["text_secondary"], COLORS["surface"]),
        ("Accent / Surface", COLORS["accent"], COLORS["surface"]),
        ("Blanc / Bouton accent", "#FFFFFF", COLORS["accent"]),
        ("Blanc / Bouton survol", "#FFFFFF", COLORS["accent_hover"]),
        ("Badge Bloquer (texte #B91C1C) / Fond #FEE2E2", COLORS["risk_block_text"], COLORS["risk_block_bg"]),
        ("Badge Vérifier / Fond #FEF3C7", COLORS["risk_verify"], COLORS["risk_verify_bg"]),
        ("Badge Laisser passer / Fond #DCFCE7", COLORS["risk_allow"], COLORS["risk_allow_bg"]),
        ("Info / Fond #DBEAFE", COLORS["info"], COLORS["info_bg"]),
    ]
    rows: List[Dict[str, Any]] = []
    for label, fg, bg in pairs:
        ratio = round(contrast_ratio(fg, bg), 2)
        rows.append({"couple": label, "texte": fg, "fond": bg, "ratio": ratio, "conforme_aa": ratio >= 4.5})
    return rows
