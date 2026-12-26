# Audit de Cause Racine — Erreur 404 après Reconnexion (FraudLens)

**Date** : `2026-12-21`  
**Mode** : Audit strictement **READ-ONLY** (aucun fichier source modifié durant cette phase).

---

## 1. Périmètre audité

1. **Authentification & Sessions** (`src/auth/app.py`, `src/alerts/service.py`) : `/auth/login`, `/auth/logout`, `/auth/me`, JWT + `revoked_tokens`.
2. **Interface Streamlit** (`src/ui/app.py`) : `_clear_session`, `_logout_and_clear`, `_sync_session_cookie`, `_restore_session_from_cookie`, `_render_login_page`, `main()`.
3. **API FastAPI** (`src/api/app.py`) : validation JWT, RBAC, `/health/ready`.
4. **Caddy & Cloudflare Tunnel** (`docker/caddy/Caddyfile.tunnel`, `docker-compose.tunnel.yml`) : routage `/`, `/api/*`, `/grafana*`.
5. **Docker & Logs** (`docker compose ps`, `docker compose logs ui auth`).

---

## 2. Observations factuelles

- **Auth (`fraudlens-auth:8001`) & API (`fraudlens-api:8000`)** : `Up (healthy)`, `GET /health/ready` → `200 OK`. Les endpoints `/auth/login`, `/auth/logout` et `/auth/me` fonctionnent sans 404.
- **Caddy (`:8888`) & Cloudflare Tunnel** : `fraudlens-caddy` et `fraudlens-cloudflared` sont `Up` (`https://females-payments-writes-while.trycloudflare.com/`). Le routage `/`, `/api/*` et `/grafana*` est exact.
- **Interface Streamlit (`src/ui/app.py`, lignes 2012–2090)** :
  1. Lorsqu'un utilisateur n'est pas authentifié (y compris juste après déconnexion via `_logout_and_clear()`), `main()` exécute :
     ```python
     login_pages = [st.Page(_render_auth_gate, title="Connexion à FraudLens", url_path="connexion", default=True)] + [
         st.Page(_render_auth_gate, title="Connexion à FraudLens", url_path=p) for p in _ALL_URL_PATHS
     ]
     st.navigation(login_pages, position="hidden").run()
     ```
  2. La page par défaut de `login_pages` possède **`url_path="connexion"`** — or **`"connexion"` n'existe dans aucun des menus post-authentification** (`sections` Admin ni `sections` Analyste).
  3. De plus, si un utilisateur se déconnecte depuis une page d'un rôle (ex. `/pilotage` ou `/admin-mon-compte` en Admin) puis se reconnecte sous l'autre rôle (Analyste), l'URL courante du navigateur reste `/pilotage` ou `/connexion` au moment où `st.navigation(sections)` s'exécute.
  4. Dans `main()` (ligne 2088), `st.switch_page(home_page)` est appelé **après** `nav = st.navigation(sections)` ; lorsque l'URL du navigateur (`/connexion` ou une route d'un autre rôle) ne correspond à aucune page de `sections`, Streamlit affiche **`Page not found` (404)**.
  5. En parallèle, `_sync_session_cookie(None)` utilise un `components.html` JS asynchrone : si `st.rerun()` survient immédiatement lors de la déconnexion, le cookie navigateur peut ne pas être purgé avant le rechargement suivant.

---

## 3. Cause racine identifiée

La cause racine du **404 / Page not found lors de la reconnexion** se situe dans **`src/ui/app.py` (`main()` et `_render_login_page` / `_logout_and_clear`)** :
1. **`url_path="connexion"` orphelin** : la page de connexion par défaut utilise `url_path="connexion"`, qui disparaît dès que `st.navigation(sections)` remplace la navigation après authentification.
2. **Désynchronisation d'URL inter-sessions / inter-rôles** : lors de la reconnexion, `st.navigation(sections)` est évalué alors que le navigateur pointe encore sur `/connexion` ou sur une URL du rôle précédent (absente des `sections` du rôle connecté).

*(Caddy, Cloudflare Tunnel, FastAPI Auth et FastAPI API ne sont pas en cause.)*
