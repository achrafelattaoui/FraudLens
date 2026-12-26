# Rapport de Correction — Problème 404 après Reconnexion (FraudLens)

**Date** : `2026-12-21`

---

## 1. Fichier modifié (correction minimale et ciblée)

- **`src/ui/app.py`** (`_sync_session_cookie`, `main`) :
  1. **Suppression de `url_path="connexion"`** sur la page de connexion par défaut (`st.Page(_render_auth_gate, title="Connexion à FraudLens", default=True)`), afin que l'écran de connexion reste ancré sur `/` et ne crée plus d'URL orpheline `/connexion` absente après authentification.
  2. **Réinitialisation propre de l'URL et du cookie lors de la déconnexion** : `_sync_session_cookie(None)` supprime le cookie `fraudlens_jwt` (`max-age=0`) et réinitialise le chemin navigateur vers `/` ; `main()` redirige proprement vers `login_default` via `st.switch_page(login_default)` lors d'une déconnexion (`clear_cookie_now`).
  3. **Transition propre à la reconnexion** : après soumission du formulaire (Analyste ou Administrateur), `_reset_to_home = True` déclenche `st.switch_page(home_page)` vers `/mes-alertes` (Analyste) ou `/pilotage` (Admin), sans résidu d'URL du rôle précédent.

---

## 2. Garanties de sécurité préservées
- Aucun changement au modèle **XGBoost v3**, à ses `13` features ou à ses seuils.
- Aucune modification des mécanismes JWT, `revoked_tokens`, RBAC serveur, `scrypt` ou `Caddyfile.tunnel`.
- Aucune donnée PostgreSQL ou Delta modifiée.
