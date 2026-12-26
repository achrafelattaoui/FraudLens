# Validation du Déploiement — FraudLens (Cloudflare Quick Tunnel)

**Date** : `2026-12-20`  
**Statut** : **OPÉRATIONNEL (Quick Tunnel actif)**

---

## 1. URL HTTPS publiques actives

- **Dashboard Streamlit (URL principale pour le professeur)** : `https://females-payments-writes-while.trycloudflare.com/`
- **Grafana (authentification requise)** : `https://females-payments-writes-while.trycloudflare.com/grafana/`
- **API FastAPI (santé)** : `https://females-payments-writes-while.trycloudflare.com/api/health/ready`
- **Identifiants** : transmis hors GitHub par canal privé.

---

## 2. Résultats des vérifications réelles (`2026-12-20`)

| Contrôle | Résultat observé | Statut |
| :--- | :--- | :---: |
| `GET https://females-payments-writes-while.trycloudflare.com/` | `200 OK` (Streamlit HTML) | **PASS** |
| `GET https://females-payments-writes-while.trycloudflare.com/_stcore/health` | `200 OK` (`ok`) | **PASS** |
| Handshake WebSocket `wss://females-payments-writes-while.trycloudflare.com/_stcore/stream` | **`HTTP/1.1 101 Switching Protocols`** | **PASS** |
| `GET https://females-payments-writes-while.trycloudflare.com/api/health/ready` | `200 OK` (`postgres: true`, `production_model: true`, `model_version: "3"`) | **PASS** |
| `GET https://females-payments-writes-while.trycloudflare.com/api/alerts` (sans JWT) | **`401 Unauthorized`** | **PASS** |
| `GET https://females-payments-writes-while.trycloudflare.com/api/admin/system-status` (sans JWT) | **`401 Unauthorized`** | **PASS** |
| `GET https://females-payments-writes-while.trycloudflare.com/grafana/api/health` | `200 OK` (`database: ok`) | **PASS** |
| `GET https://females-payments-writes-while.trycloudflare.com/grafana/login` | `200 OK` | **PASS** |
| `GET https://females-payments-writes-while.trycloudflare.com/grafana/api/org` (sans auth) | **`401 Unauthorized`** | **PASS** |
| Ports internes (`5432`, `9092`, `8083`, `8001`, `8080`) | Liés à `127.0.0.1` uniquement, non routés par Caddy | **PASS** |

> *(Note : la vérification visuelle automatisée Chrome DevTools n'a pas pu s'attacher car le débogage distant Chrome n'était pas activé sur le poste ; le handshake WebSocket `101 Switching Protocols` et les réponses HTTPS `200`/`401` ont été vérifiés directement.)*

---

## 3. Procédure d'arrêt du tunnel après l'évaluation

```powershell
.\scripts\tunnel.ps1 -Action stop
```
*(Ferme uniquement `fraudlens-cloudflared` et `fraudlens-caddy` sans toucher aux données, aux volumes Docker ni au modèle XGBoost v3.)*
