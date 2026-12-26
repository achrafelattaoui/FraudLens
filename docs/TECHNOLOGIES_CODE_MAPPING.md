# Cartographie des Technologies — Projet FraudLens

Ce document recense l'ensemble des technologies **réellement utilisées** dans le dépôt `FraudLens` (`https://github.com/achrafelattaoui/FraudLens`), leur rôle exact, leurs versions épinglées et les fichiers/dossiers correspondants.

---

## 1. Tableau synthétique des technologies

| Technologie | Rôle | Fichier / Dossier |
| :--- | :--- | :--- |
| **Apache Kafka** (`3.8.0`, `confluent-kafka==2.6.0`) | Bus d'événements temps réel (`transactions_live`, topics CDC Debezium, topic benchmark isolé `transactions_bench_cardhistory`) | `src/ingestion/producer.py`, `src/ingestion/check_consumer.py`, `docker-compose.yml` (`kafka`) |
| **Debezium Connect** (`quay.io/debezium/connect:3.2`) | Capture de changements (CDC) PostgreSQL via WAL logique (`fraudlens_cdc_pub`) vers Kafka | `docker/debezium/postgres-connector.json`, `src/streaming/cdc_setup.py`, `src/streaming/cdc_bronze_job.py`, `docker-compose.yml` (`debezium-connect`, `cdc-job`) |
| **Apache Spark** (`pyspark==3.5.1`) | Traitement distribué batch et Structured Streaming (ingestion, qualité, features, scoring, mart) | `src/streaming/spark_session.py`, `src/streaming/bronze_job.py`, `src/streaming/silver_job.py`, `src/streaming/features_job.py`, `src/streaming/scoring_job.py`, `src/batch/run_batch.py` |
| **Delta Lake** (`delta-spark==3.2.0`) | Stockage Lakehouse transactionnel ACID en architecture médaillon (`bronze`, `silver`, `gold`) avec écritures idempotentes (`txnAppId`) | `lakehouse/`, `src/streaming/scoring_job.py`, `src/batch/run_batch.py`, `src/governance/retention.py` |
| **Great Expectations** (`great-expectations==0.18.19`) | Validation de qualité des données à l'entrée de la couche Silver et mise en quarantaine des anomalies | `src/streaming/gx_suites/silver_expectations.json`, `src/streaming/quality_validator.py`, `src/streaming/silver_job.py` |
| **PostgreSQL** (`postgres:16-alpine`, `psycopg==3.3.9`, `psycopg_pool==3.3.4`) | Base opérationnelle (alertes, utilisateurs, audit RGPD, `model_settings`, schéma `mart` & `bi`) avec 7 rôles à privilèges minimaux et triggers immuables | `docker/postgres/migrations/001..021`, `src/common/db.py`, `src/alerts/service.py`, `src/governance/db_roles.py` |
| **XGBoost** (`xgboost==2.1.1`) | Modèle de détection de fraude en production (`@production v3`, 13 variables) pour scoring temps réel et batch | `src/models/train.py`, `src/streaming/scoring_job.py`, `src/batch/run_batch.py`, `src/features/transaction_features.py` |
| **TreeSHAP** (`Booster.predict(pred_contribs=True)`) | Explicabilité locale exacte des alertes et du Banc d'essai (top 3 facteurs de risque et facteurs rassurants) | `src/alerts/explain.py`, `src/alerts/explain_backfill.py`, `src/streaming/scoring_job.py` |
| **Spark MLlib** (`pyspark.ml`) | Entraînement et évaluation distribués (`GBTClassifier`, `LogisticRegression` avec `weightCol`) | `src/models/train_mllib.py`, `src/models/compare.py` |
| **scikit-learn & PyTorch** (`scikit-learn==1.5.2`, `torch==2.5.1+cpu`) | Modèles comparatifs et étude expérimentale (`LogisticRegression`, `HistGradientBoosting`, `IsolationForest`, `PCA`, `ANN`) | `src/models/train.py`, `src/models/train_ann.py`, `src/models/pca_analysis.py`, `src/models/benchmark_study.py` |
| **MLflow** (`mlflow==2.16.0`) | Suivi des expérimentations, métriques comparatives et registre de modèles (`fraudlens-detector@production`) | `mlflow.db`, `mlruns/`, `src/models/select_production.py`, `src/models/register_best.py`, `src/streaming/scoring_job.py` |
| **Evidently** (`evidently==0.7.23`) | Détection de dérive des données (`dataset_drift`, `score_drift`) et génération de rapports HTML | `src/monitoring/drift_report.py`, `requirements-monitoring.txt`, `lakehouse/gold/drift_reports/` |
| **Apache Airflow** | Orchestration quotidienne du pipeline batch Lambda (`12` tâches, callback d'échec vers PostgreSQL) | `dags/fraudlens_batch.py`, `docker/airflow/Dockerfile`, `docker-compose.yml` (`airflow-*`) |
| **FastAPI & Uvicorn** (`fastapi==0.165.2`, `uvicorn==0.55.0`) | Microservices REST sécurisés : API métier (`8000`) et service d'authentification séparé (`8001`) | `src/api/app.py`, `src/api/security.py`, `src/auth/app.py` |
| **PyJWT & scrypt** (`PyJWT==2.15.1`, `hashlib.scrypt`) | Authentification sans mot de passe par défaut, jetons JWT courte durée révocables (`revoked_tokens`), verrouillage progressif | `src/auth/app.py`, `src/alerts/service.py`, `src/api/app.py` |
| **Pydantic** (`pydantic==2.9.2`) | Validation stricte des schémas d'entrée Kafka et des requêtes/réponses HTTP | `src/ingestion/schemas.py`, `src/api/app.py`, `src/auth/app.py` |
| **Streamlit & Altair** (`streamlit==1.60.0`) | Interface métier multi-rôles (`8` pages Analyste, `12` pages Admin), graphiques interactifs et thème clair | `src/ui/app.py`, `src/ui/pages/`, `src/ui/charts.py`, `src/ui/metrics.py`, `src/ui/theme.py`, `.streamlit/config.toml` |
| **Grafana** (`grafana/grafana:11.3.0`) | Supervision temps réel du pipeline (`6` panneaux SQL sur `pipeline_metrics`, `batch_runs`, `drift_reports`, `mart.fact_alerts`) | `docker/grafana/dashboards/fraudlens_pipeline.json`, `docker/grafana/provisioning/` |
| **Power BI Desktop (Kit)** | Modèle en étoile, thème JSON et 22 mesures DAX prêts à connecter sur le schéma PostgreSQL `bi` | `docs/powerbi/`, `src/mart/export_bi.py`, `docker/postgres/migrations/021_bi_schema_and_powerbi_role.sql` |
| **Docker & Docker Compose** | Conteneurisation modulaire par profils (`base`, `app`, `streaming`, `cdc`, `bi`, `airflow`, `tunnel`) | `docker-compose.yml`, `docker-compose.tunnel.yml`, `docker/runtime/Dockerfile`, `docker/ui/Dockerfile`, `docker/airflow/Dockerfile` |
| **Caddy & Cloudflare Tunnel** | Reverse proxy HTTPS local (`:8888`) et exposition sécurisée temporaire sans ouvrir les ports internes | `docker/caddy/Caddyfile.tunnel`, `docker-compose.tunnel.yml`, `scripts/tunnel.ps1` |
| **Pytest & Ruff** (`pytest==8.3.3`) | Suite de `157` tests automatisés (unitaires, API, Auth, DB rôles, UI `AppTest`, Spark/Delta) et lint statique | `tests/`, `pytest.ini`, `scripts/check_repo.py`, `scripts/check_repo.ps1` |

---

## 2. Explication détaillée par domaine

### Ingestion & CDC
- **Kafka (`src/ingestion/producer.py`, `schemas.py`)** : lit les transactions PaySim (ou CardHistory sur un topic benchmark isolé `transactions_bench_cardhistory`), valide le schéma Pydantic et publie vers `transactions_live`.
- **Debezium (`docker/debezium/postgres-connector.json`, `src/streaming/cdc_setup.py`, `cdc_bronze_job.py`)** : lit le WAL logique PostgreSQL via le rôle dédié `fraudlens_cdc` sur `5` tables (`alerts`, `alert_events`, `escalations`, `escalation_events`, `notifications` — jamais `analysts`), publie dans Kafka puis alimente `lakehouse/bronze/cdc/events` et le mart applicatif (`src/mart/sync_app_mart.py`).

### Traitement Big Data & Lakehouse Médaillon
- **Bronze (`src/streaming/bronze_job.py`)** : conserve les données brutes avec horodatage `ingested_at` et `source`.
- **Silver (`src/streaming/silver_job.py`, `quality_validator.py`, `pseudonymization.py`)** : déduplique, type, applique les contrôles **Great Expectations** (`silver_expectations.json`), isole les rejets dans `silver/quarantine` et pseudonymise `nameOrig` / `nameDest` par `HMAC-SHA256`.
- **Gold (`src/streaming/features_job.py`, `scoring_job.py`, `src/batch/run_batch.py`)** : produit les `13` variables partagées (`src/features/transaction_features.py`), exécute le scoring temps réel (`scoring_job.py`), le rescoring batch, la réconciliation Lambda (`gold/scores_reconciled`) et le modèle en étoile + cube Spark SQL (`cube_kpis` dans `src/batch/run_batch.py`).

### Machine Learning, MLOps & Gouvernance
- **Modélisation (`src/models/`)** : comparaison de `XGBoost`, `Spark MLlib` (`GBTClassifier`, `LogisticRegression`), `scikit-learn` (`HistGradientBoosting`, `IsolationForest`, `PCA`) et `PyTorch` (`ANN`), tracée dans `mlflow.db`. Le modèle actif unique `@production v3` (`XGBoost`) est verrouillé dans MLflow et expliqué via **TreeSHAP** (`src/alerts/explain.py`).
- **Orchestration & Dérive (`dags/fraudlens_batch.py`, `src/monitoring/drift_report.py`)** : Airflow enchaîne les `12` étapes batch quotidiennes ; Evidently compare la fenêtre récente (`step >= 551`) à la référence (`step <= 400`).
- **Gouvernance & RGPD (`src/governance/`)** : catalogue automatique (`catalog.py` → `56` tables / `539` colonnes), rétention (`retention.py`), effacement pseudonymisé HMAC (`erase.py` avec `ERASURE_HMAC_KEY`), et `7` rôles PostgreSQL minimaux (`db_roles.py`).

### Application, API & Visualisation
- **Backend (`src/auth/app.py`, `src/api/app.py`)** : `fraudlens-auth` (`8001`) gère connexions `scrypt`, inscriptions, verrouillages et révocation JWT ; `fraudlens-api` (`8000`) sert les alertes, escalades, transactions, BI et santé `/health/ready`.
- **Frontend (`src/ui/`)** : application Streamlit en thème clair (`st.navigation`) séparant strictement l'espace **Analyste** (`8` pages) et l'espace **Administrateur** (`12` pages), avec graphiques Altair (`src/ui/charts.py`) et indicateurs centralisés (`src/ui/metrics.py`).
- **Monitoring (`docker/grafana/`)** : tableau de bord Grafana temps réel connecté à PostgreSQL sous le rôle lecture seule `fraudlens_grafana`.

---

## 3. Configuration Docker et services associés

| Fichier | Rôle |
| :--- | :--- |
| `docker-compose.yml` | Définit `13` services répartis en profils (`base`, `app`, `streaming`, `cdc`, `bi`, `airflow`, `benchmark`, `all`), réseau `fraudlens-net`, healthchecks et volumes persistants (`postgres_data`, `kafka_data`, `grafana_data`, `airflow_pg_data`). |
| `docker/runtime/Dockerfile` | Image Python 3.11 + Java 17 + PySpark/Delta/XGBoost/FastAPI pour `api`, `auth`, `scoring`, `cdc-job`. |
| `docker/ui/Dockerfile` | Image légère Streamlit pour `ui` (`8501`). |
| `docker/airflow/Dockerfile` | Image Apache Airflow + environnement Python FraudLens pour `airflow-init`, `airflow-webserver` et `airflow-scheduler`. |
| `docker-compose.tunnel.yml` & `docker/caddy/Caddyfile.tunnel` | Surcharge optionnelle (`profile: tunnel`) ajoutant `caddy` (`:8888`) et `cloudflared` pour exposer `/`, `/api/*` et `/grafana*` en HTTPS sans exposer les bases internes. |

---

## 4. Flux global des données

1. **Ingestion** : `producer.py` publie les transactions JSON dans Kafka (`transactions_live`).
2. **Traitement & Qualité** : Spark lit le flux, applique le schéma, valide via Great Expectations (Silver), pseudonymise les identifiants client (`HMAC-SHA256`) et calcule les `13` variables (`transaction_features.py`).
3. **Scoring & Explicabilité** : `scoring_job.py` charge `fraudlens-detector@production` (`XGBoost v3`), calcule le score de fraude, la décision à `3` niveaux et les `3` principaux facteurs TreeSHAP.
4. **Stockage & Réconciliation** :
   - Les alertes et métriques sont écrites dans **PostgreSQL** (`alerts`, `pipeline_metrics`) avant le commit **Delta Lake** (`lakehouse/gold/scores`).
   - En parallèle, **Airflow** orchestre la voie batch (Bronze → Silver → Gold → Réconciliation Lambda `scores_reconciled` → Cube Spark SQL `mart`).
   - **Debezium CDC** capture les actions humaines depuis PostgreSQL vers `bronze/cdc` et `app_mart`.
5. **Restitution / Dashboard** : **FastAPI** expose les données sécurisées par JWT à **Streamlit** (Analyste & Admin), tandis que **Grafana** lit directement `pipeline_metrics`, `batch_runs`, `drift_reports` et `mart.fact_alerts` en lecture seule.

---

## 5. Diagramme d'architecture (Mermaid)

```mermaid
flowchart LR
    CSV["Dataset PaySim / Flux"] --> PROD["Producer Kafka (Python)"]
    PROD --> KAFKA["Apache Kafka (transactions_live)"]

    KAFKA --> STREAM["Spark Streaming + XGBoost v3 + TreeSHAP"]
    STREAM --> PG["PostgreSQL (alerts, metrics, RBAC)"]
    STREAM --> DELTA["Delta Lake (Bronze / Silver GX / Gold)"]

    PG --> CDC["Debezium Connect (CDC)"]
    CDC --> KAFKA
    KAFKA --> CDCJOB["Spark CDC Job"]
    CDCJOB --> DELTA

    AIRFLOW["Airflow DAG (12 taches)"] --> BATCH["Spark Batch + MLlib + Evidently + MLflow"]
    BATCH --> DELTA
    BATCH --> PG

    PG --> AUTH["FastAPI Auth (:8001)"]
    PG --> API["FastAPI Metier (:8000)"]
    DELTA --> API
    AUTH --> UI["Streamlit UI (:8501)"]
    API --> UI
    PG --> GRAFANA["Grafana (:3000)"]
```
