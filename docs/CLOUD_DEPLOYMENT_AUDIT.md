# Audit Préalable au Déploiement Cloud — FraudLens (Phase 1 — Lecture seule)

**Date** : `2026-12-20`  
**Statut** : Phase 1 terminée sans aucune modification du code, de `docker-compose.yml`, des données ou du modèle XGBoost v3.

---

## 1. Inventaire des services et consommation mesurée

Mesures relevées en direct via `docker stats --no-stream` sur les `12` conteneurs persistants actifs :

| Service (`docker-compose.yml`) | Profil(s) | Port hôte actuel | RAM mesurée (idle) | Rôle & Exposition cible Cloud |
| :--- | :--- | :--- | :---: | :--- |
| `ui` (`fraudlens-ui`) | `app`, `all` | `127.0.0.1:8501` | `118.8 MiB` | **Public HTTPS** (`/`) — Dashboard Streamlit (`st.navigation`) |
| `api` (`fraudlens-api`) | `app`, `all` | `127.0.0.1:8000` | `201.7 MiB` | **Public HTTPS sécurisé** (`/api/*` — JWT + Swagger si activé) |
| `grafana` (`fraudlens-grafana`) | `bi`, `app`, `all` | `127.0.0.1:3000` | `54.2 MiB` | **Public HTTPS protégé** (`/grafana/*` — Basic Auth Grafana) |
| `airflow-webserver` | `airflow`, `all` | `127.0.0.1:8080` | `737.3 MiB` | **Admin uniquement / Optionnel** (`/airflow/*` — Auth Airflow) |
| `auth` (`fraudlens-auth`) | `app`, `all` | `127.0.0.1:8001` | `122.5 MiB` | **Privé (`fraudlens-net`)** — appelé côté serveur par `ui` et `api` |
| `postgres` (`fraudlens-postgres`) | `base`..`all` | `127.0.0.1:5432` | `284.7 MiB` | **Strictement privé** (`fraudlens-net` uniquement) |
| `kafka` (`fraudlens-kafka`) | `base`..`all` | `127.0.0.1:9092` | `1.09 GiB` | **Strictement privé** (`kafka:29092` sur `fraudlens-net`) |
| `debezium-connect` | `cdc`, `all` | `127.0.0.1:8083` | `575.1 MiB` | **Strictement privé** (`connect:8083` sur `fraudlens-net`) |
| `scoring` (`fraudlens-scoring`) | `streaming`, `all` | — | `857.4 MiB` | **Strictement privé** — Spark Structured Streaming + XGBoost v3 |
| `cdc-job` (`fraudlens-cdc-job`) | `streaming`, `all` | — | `571.5 MiB` | **Strictement privé** — Debezium CDC → Bronze CDC |
| `airflow-scheduler` | `airflow`, `all` | — | `782.2 MiB` | **Strictement privé** — exécution DAG `fraudlens_batch` |
| `airflow-postgres` | `airflow`, `all` | `5432` (interne) | `35.8 MiB` | **Strictement privé** — métadonnées Airflow |

- **RAM totale au repos** : **`~5.43 GiB`** (`~8–11 GiB` en pic lors des exécutions batch Spark / Airflow).
- **Stockage mesuré sur disque** :
  - `lakehouse/` : **`480.17 MiB`**
  - `mlruns/` : **`32.18 MiB`**
  - `mlflow.db` : **`0.88 MiB`**
  - Images Docker (`fraudlens-runtime`, `fraudlens-airflow`, `fraudlens-ui`, Kafka, Debezium, Postgres, Grafana) : `~12–15 GiB` + volumes.

---

## 2. Volumes persistants et dépendances locales identifiées

### Volumes nommés & montages hôte
- Volumes Docker nommés : `postgres_data`, `kafka_data`, `grafana_data`, `airflow_pg_data`, `airflow_logs`, `airflow_ivy_cache`, `runtime_ivy_cache`.
- Dossiers hôte montés : `./lakehouse` (`rw`), `./mlflow.db` (`rw`), `./mlruns` (`ro` sur runtime, `rw` sur airflow), `./data` (`ro` sur airflow), `./src`, `./dags`, `./docker`, `./docs`, `./.streamlit`.

### Dépendances à l'environnement local détectées
1. **`FRAUDLENS_UI_ORIGIN`** : vaut `http://127.0.0.1:8501` par défaut ; doit être aligné sur l'URL HTTPS publique pour CORS si des requêtes navigateur directes ciblent l'API.
2. **`GRAFANA_URL` & `AIRFLOW_WEBSERVER_URL`** (`api`) : valent `http://127.0.0.1:3000` et `http://127.0.0.1:8080` ; dans l'UI cloud, ces liens doivent pointer vers `https://<domaine>/grafana` et `https://<domaine>/airflow` (sinon le bouton « Ouvrir Grafana » pointerait vers le `localhost` du professeur).
3. **`ENVIRONMENT=dev` vs Swagger `/docs`** : `/docs` (Swagger FastAPI) est désactivé hors `ENVIRONMENT=dev` dans `src/api/security.py` ; si le professeur doit consulter Swagger en ligne, il faut soit activer explicitement `API_ENABLE_DOCS=1` derrière le reverse proxy HTTPS, soit garder `/docs` protégé.
4. **Données à migrer vers le cloud** : `lakehouse/`, `mlflow.db`, `mlruns/`, `data/raw/sample_paysim.csv` et un `pg_dump` de `fraudlens` (`522` alertes, `12` escalades, `17` utilisateurs, `model_settings v2`) sont hors Git et doivent être transférés de manière sécurisée (SCP/rsync chiffré) vers le serveur cloud.

---

## 3. Protection du modèle XGBoost v3

- Modèle `fraudlens-detector` alias `@production`, **version `3`**, `run_id = f819745cda354ed0901b9591fced9fd0`, `13` features, seuils `0.00040304` / `0.80052622`.
- Aucune modification du modèle, aucun réentraînement ni recalibrage nécessaire pour le déploiement cloud : `mlflow.db` et `mlruns/` sont montés tels quels dans les conteneurs.
