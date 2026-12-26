# Rapport de Validation — Correction 404 après Reconnexion (FraudLens)

**Date** : `2026-12-21`

---

## 1. Tests automatisés (`pytest`)

| Suite / Test | Résultat | Détail |
| :--- | :---: | :--- |
| `tests/test_auth_service.py` + `tests/test_ui.py` (passage initial) | `29 passed` | `6` tests Auth (`scrypt`, JWT, révocation, verrouillage, RBAC) + `23` tests UI |
| `test_reconnection_no_404_multiple_cycles` (`tests/test_ui.py`) | **`1 passed` (`13,05 s`)** | Connexion Analyste → Déconnexion → Reconnexion Admin → Déconnexion → Reconnexion Analyste : zéro 404, zéro exception |

---

## 2. Vérifications en direct (`localhost` & `Cloudflare Tunnel`)

URL publique active vérifiée : `https://statewide-paxil-fighters-brand.trycloudflare.com`

| Scénario testé | Résultat observé | Statut |
| :--- | :--- | :---: |
| `GET http://127.0.0.1:8501/` & `/_stcore/health` | `200 OK` | **PASS** |
| `GET https://statewide-paxil-fighters-brand.trycloudflare.com/` & `/_stcore/health` | `200 OK` | **PASS** |
| Handshake WebSocket `wss://statewide-paxil-fighters-brand.trycloudflare.com/_stcore/stream` | **`HTTP/1.1 101 Switching Protocols`** | **PASS** |
| `GET https://statewide-paxil-fighters-brand.trycloudflare.com/api/health/ready` | `200 OK` (`production_model: true`, `v3`) | **PASS** |
| `GET https://statewide-paxil-fighters-brand.trycloudflare.com/grafana/api/health` | `200 OK` | **PASS** |
| Accès protégé sans authentification (`/api/alerts`, `/grafana/api/org`) | **`401 Unauthorized`** | **PASS** |
| Accès avec token invalide / expiré (`/api/alerts`) | **`401 Unauthorized`** | **PASS** |

---

## 3. Conclusion
- La cause racine (`url_path="connexion"` orphelin + désynchronisation d'URL inter-rôles lors de la reconnexion dans `src/ui/app.py`) est corrigée.
- Aucun changement au modèle **XGBoost v3**, aux `13` features, aux seuils, à `Caddyfile.tunnel` ni aux mécanismes RBAC/JWT.
