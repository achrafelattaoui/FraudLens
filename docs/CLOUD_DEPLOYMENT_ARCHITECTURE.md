# Architecture de Déploiement Cloud & Estimation des Coûts — FraudLens (Phase 2)

---

## 1. Comparaison des options d'hébergement

| Option | Specs cibles pour FraudLens | Compatibilité stack complète | Coût estimé | Limites & verdict |
| :--- | :--- | :--- | :---: | :--- |
| **1. VPS Linux + Docker Compose + Caddy HTTPS** *(Hetzner CPX41 / OVH / DigitalOcean)* | `4–8 vCPU`, `16 Go RAM`, `80–160 Go NVMe` (`Ubuntu 24.04 LTS`) | **100 % native** (tous les `12` conteneurs, `ext4` rapide pour Spark/Delta) | **~24–35 €/mois** *(ou `~0,04 €/h` à l'heure)* | **Recommandée** : garde 100 % de l'architecture sans réécriture ni surcoût managé. |
| **2. AWS EC2 (`t3.xlarge` / `m6i.xlarge`) + EBS gp3** | `4 vCPU`, `16 Go RAM`, `80 Go EBS` | **100 % native** (Docker Compose) | **~110–130 $/mois** *(hors trafic)* | Très fiable mais `3–4×` plus cher qu'un VPS européen pour le même usage Docker Compose. |
| **3. Azure VM (`Standard_D4s_v5`)** | `4 vCPU`, `16 Go RAM`, `80 Go SSD` | **100 % native** (Docker Compose) | **~130–150 $/mois** | Crédits étudiants Azure for Students (`100 $`) utilisables sur ~3 semaines. |
| **4. Google Cloud (`e2-standard-4`)** | `4 vCPU`, `16 Go RAM`, `80 Go SSD` | **100 % native** (Docker Compose) | **~95–110 $/mois** | Crédits gratuits GCP (`300 $`) utilisables si compte actif. |
| **5. PaaS léger (Streamlit Cloud / Render / Railway Free)** | `512 Mo – 2 Go RAM` par service | **Incompatible** | `0–20 $/mois` | **Exclue** : impossible d'exécuter Kafka, Spark, Debezium, Airflow, Postgres et Grafana ensemble. |
| **6. Tunnel HTTPS temporaire (`Cloudflare Tunnel` sur PC local)** | Machine locale existante (`16 Go RAM`) | **100 % native** | **0 €/mois** | **Alternative $0 pour soutenance** : exige que le PC local reste allumé et connecté pendant l'évaluation du professeur. |

> **Recommandation** : **VPS Linux 16 Go RAM (ex. Hetzner CPX41 ou VM Cloud 4 vCPU / 16 Go avec crédits étudiants)** + **Reverse Proxy Caddy** (HTTPS Let's Encrypt automatique). Si aucun budget/carte cloud n'est disponible immédiatement, **Cloudflare Tunnel** permet une exposition HTTPS sécurisée immédiate à **0 €**.

---

## 2. Architecture cible (Reverse Proxy HTTPS + Réseau Docker privé)

```
Internet (Navigateur du Professeur)
        │  HTTPS (TCP 443, TLS 1.3 automatique Let's Encrypt)
        ▼
┌──────────────────────────────────────────────────────────┐
│  Reverse Proxy Caddy (seul conteneur sur ports 80 / 443) │
└───────┬───────────────────────┬──────────────────┬───────┘
        │ /                     │ /api/*           │ /grafana/*
        ▼                       ▼                  ▼
  fraudlens-ui (:8501)    fraudlens-api (:8000)  fraudlens-grafana (:3000)
        │                       │
        └───────────┬───────────┘
                    ▼ (Réseau interne fraudlens-net, AUCUN port public)
   ┌────────────────┴──────────────────────────────────────┐
   │  auth (:8001) · postgres (:5432) · kafka (:29092)     │
   │  debezium-connect (:8083) · scoring · cdc-job         │
   │  airflow-webserver / scheduler / airflow-postgres     │
   └───────────────────────────────────────────────────────┘
```

### Exposition réseau
- **Exposés via HTTPS uniquement (`443`)** :
  - `https://<domaine>/` → Streamlit (`ui:8501`, support WebSocket natif)
  - `https://<domaine>/api/` → FastAPI (`api:8000`, Swagger `/api/docs` si autorisé)
  - `https://<domaine>/grafana/` → Grafana (`grafana:3000`, authentification Grafana requise)
  - *(Optionnel, protégé par auth Airflow)* `https://<domaine>/airflow/` → Airflow (`airflow-webserver:8080`)
- **Strictement bloqués par pare-feu (`ufw`) et non publiés sur `0.0.0.0`** : `5432` (PostgreSQL), `9092` (Kafka), `8083` (Debezium), `8001` (Auth interne), `22` (SSH par clé uniquement).

---

## 3. Persistance des données et redémarrage sûr

- **PostgreSQL & Airflow PG** : volumes Docker nommés (`postgres_data`, `airflow_pg_data`) + `restart: unless-stopped`.
- **Delta Lake & MLflow** : dossiers `./lakehouse`, `./mlflow.db`, `./mlruns` sur disque NVMe `ext4` (performances Spark/Delta ~2× supérieures à Windows).
- **Zero-downtime / redémarrage sans perte** : interdiction de `docker compose down -v` ; redémarrages via `docker compose restart` ou `docker compose up -d`.
