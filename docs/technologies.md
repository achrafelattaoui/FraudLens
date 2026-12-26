# Inventaire Vérifié des Technologies — FraudLens (Partie 1)

**Date de vérification** : `2026-12-26`  
**Sources croisées** : `requirements.txt`, `requirements-monitoring.txt`, `docker-compose.yml`, `docker-compose.tunnel.yml`, `docker/*/Dockerfile`, analyse AST des imports dans `src/`, `scripts/`, `dags/`, `tests/`, `.venv/Scripts/python.exe -m pip list`, `docker image ls`, `java -version`, `git --version`.

---

## 1. Inventaire complet par couche

| Technologie | Version exacte | Couche | Rôle dans FraudLens | Où (fichier ou service) | Statut | Preuve |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **PaySim (dataset)** | `CC BY-SA 4.0` (`6,36 M` / `318 131` éch.) | Sources et ingestion | Jeu de transactions financières simulées servant au flux et à l'entraînement | `data/raw/sample_paysim.csv`, `data/raw/paysim.csv` | En service | `check_bronze` (`318 131` lignes) |
| **CardHistory-Fraud** | `Parquet` (`100 000` tx bench) | Sources et ingestion | Dataset carte utilisé uniquement pour les tests de charge techniques isolés | `src/ingestion/producer.py`, `src/experimental/cardhistory/` | Développement ou tests | `tests/test_scoring.py` |
| **Apache Kafka** | `3.8.0` (`apache/kafka:3.8.0`) | Sources et ingestion | Bus d'événements temps réel (`transactions_live`, topics CDC, topic benchmark) | `fraudlens-kafka` (`docker-compose.yml`) | En service | `docker compose ps`, `doctor.ps1` |
| **confluent-kafka** | `2.6.0` | Sources et ingestion | Client Python producteur et consommateur de messages Kafka | `src/ingestion/producer.py`, `src/ingestion/check_consumer.py` | En service | `requirements.txt`, `pip list` |
| **Debezium Connect** | `3.2` (`quay.io/debezium/connect:3.2`) | Sources et ingestion | Capture de changements (CDC) WAL PostgreSQL vers Kafka (`fraudlens-postgres-cdc`) | `fraudlens-connect`, `docker/debezium/postgres-connector.json` | En service | `GET :8083/connectors/.../status` (`RUNNING`) |
| **Delta Lake** | `delta-spark==3.2.0` (`io.delta:3.2.0`) | Stockage et lakehouse | Stockage ACID en couches Bronze, Silver et Gold avec idempotence `txnAppId` | `lakehouse/`, `src/streaming/`, `src/batch/` | En service | `26` tables `_delta_log`, `check_batch` |
| **PostgreSQL** | `16-alpine` (`postgres:16-alpine`) | Stockage et lakehouse | Base opérationnelle (`alerts`, `analysts`, `audit`, `mart`, `bi`) + base Airflow | `fraudlens-postgres`, `fraudlens-airflow-postgres` | En service | `48` tables (`17` public, `14` mart, `17` bi) |
| **Apache Parquet / PyArrow** | `pyarrow==17.0.0` | Stockage et lakehouse | Format colonnaire sous-jacent Delta Lake et lecture CardHistory Parquet | `lakehouse/`, `src/ingestion/producer.py` | En service | `pip list`, `src/ingestion/producer.py` |
| **Apache Spark / PySpark** | `pyspark==3.5.1` | Traitement | Moteur distribué batch et Structured Streaming (ingestion, features, mart) | `src/streaming/spark_session.py`, `src/batch/run_batch.py` | En service | `fraudlens-scoring`, `fraudlens-cdc-job` |
| **Spark SQL** | `3.5.1` (inclus PySpark) | Traitement | Contrôles Silver `100 %`, cube analytique `cube_kpis` et requêtes Mart | `src/batch/run_batch.py`, `docs/mart_queries.sql` | En service | `check_batch` (`cube_kpis = 68` lignes) |
| **Pandas & NumPy** | `pandas==2.2.2`, `numpy==1.26.4` | Traitement | Manipulation tabulaire, préparation features et calculs d'inférence locaux | `src/streaming/scoring_job.py`, `src/ui/` | En service | `requirements.txt`, `pip list` |
| **Great Expectations** | `0.18.19` | Qualité | Suite d'expectations JSON (`silver_expectations.json`) appliquée avant Silver | `src/streaming/gx_suites/silver_expectations.json`, `quality_validator.py` | En service | `tests/test_silver_quality_and_security.py` |
| **XGBoost** | `2.1.1` | ML et MLOps | Modèle champion unique en production (`@production v3`, `13` variables) | `src/models/train.py`, `src/streaming/scoring_job.py` | En service | `MLflow @production v3`, `GET /health/ready` |
| **TreeSHAP (XGBoost)** | `2.1.1` (`pred_contribs=True`) | ML et MLOps | Explication locale exacte des scores de fraude (top 3 facteurs) | `src/alerts/explain.py`, `src/streaming/scoring_job.py` | En service | `tests/test_explain_and_reset.py` |
| **Spark MLlib** | `3.5.1` (`pyspark.ml`) | ML et MLOps | Entraînement distribué `GBTClassifier` et `LogisticRegression` (`weightCol`) | `src/models/train_mllib.py`, `src/models/compare.py` | Développement ou tests | `mlflow.db` (`gbt_mllib`, `logreg_mllib`), `test_mllib.py` |
| **scikit-learn** | `1.5.2` | ML et MLOps | Modèles comparatifs (`LogReg`, `HistGBT`, `IsolationForest`, `PCA`) et métriques | `src/models/train.py`, `src/models/pca_analysis.py` | Développement ou tests | `mlflow.db`, `tests/test_evaluation.py` |
| **PyTorch** | `2.5.1+cpu` | ML et MLOps | Réseau de neurones `FraudMLP` pour l'étude comparative des 5 familles | `src/models/train_ann.py` | Développement ou tests | `mlflow.db` (`ann`), `tests/test_ann.py` |
| **MLflow** | `2.16.0` (`sqlite:///mlflow.db`) | ML et MLOps | Suivi des `49` runs expérimentaux et verrouillage de l'alias `@production` | `mlflow.db`, `mlruns/`, `src/models/select_production.py` | En service | `GET /health/ready`, `doctor.ps1` |
| **Evidently** | `0.7.23` | ML et MLOps | Détection de dérive des données (`dataset_drift`, `score_drift`) et rapports HTML | `src/monitoring/drift_report.py`, `requirements-monitoring.txt` | En service | `tests/test_drift.py`, `drift_reports` PG |
| **Apache Airflow** | Conteneur `fraudlens-airflow` | Orchestration | Orchestration quotidienne du pipeline batch Lambda (`12` tâches + callback) | `dags/fraudlens_batch.py`, `docker/airflow/Dockerfile` | En service | `airflow dags list-import-errors` (`0` erreur) |
| **FastAPI & Uvicorn** | `fastapi==0.165.2`, `uvicorn==0.55.0` | Services applicatifs | Microservices REST métier (`8000`) et authentification séparée (`8001`) | `src/api/app.py`, `src/auth/app.py` | En service | `GET :8000/health/ready`, `:8001/health/ready` |
| **Pydantic** | `2.9.2` | Services applicatifs | Validation stricte des schémas Kafka et requêtes/réponses FastAPI | `src/ingestion/schemas.py`, `src/api/app.py`, `src/auth/app.py` | En service | `tests/test_schemas.py`, `tests/test_api.py` |
| **psycopg & psycopg_pool** | `3.3.9` / `3.3.4` | Services applicatifs | Driver PostgreSQL et pool de connexions transactionnel | `src/common/db.py`, `src/alerts/service.py` | En service | `tests/test_security_and_perf.py` |
| **PyJWT & scrypt** | `PyJWT==2.15.1`, `hashlib.scrypt` | Services applicatifs | Jetons JWT courte durée révocables (`revoked_tokens`) et hachage lent | `src/auth/app.py`, `src/alerts/service.py` | En service | `tests/test_auth_service.py` |
| **Streamlit & Altair** | `streamlit==1.60.0`, `altair==4.2.2` | Interface et BI | Interface web claire (`8` pages Analyste, `12` pages Admin) et graphes interactifs | `src/ui/app.py`, `src/ui/pages/`, `src/ui/charts.py` | En service | `http://127.0.0.1:8501` (`200`), `tests/test_ui.py` |
| **Grafana** | `11.3.0` (`grafana/grafana:11.3.0`) | Interface et BI | Supervision temps réel du pipeline (`6` panneaux SQL, rôle lecture seule) | `fraudlens-grafana`, `docker/grafana/dashboards/fraudlens_pipeline.json` | En service | `http://127.0.0.1:3000/api/health` (`200`) |
| **Power BI Desktop (Kit)** | Kit DAX / Thème / Schéma `bi` | Interface et BI | Modèle en étoile, `22` mesures DAX et schéma PostgreSQL `bi` (`.pbix` absent) | `docs/powerbi/`, `src/mart/export_bi.py`, migration `021` | Préparé, non testé | `docs/powerbi/guide_construction.md` |
| **Matplotlib** | `3.9.2` | Interface et BI | Génération statique des figures PNG du rapport et de la soutenance | `src/models/benchmark_study.py`, `docs/figures/` | Développement ou tests | `docs/figures/SOURCES.md` |
| **HMAC-SHA256 & Rôles PG** | Stdlib `hmac` + PG `16` | Sécurité et gouvernance | Pseudonymisation Silver, effacement RGPD (`ERASURE_HMAC_KEY`), `7` rôles PG minimaux, triggers | `src/streaming/pseudonymization.py`, `src/governance/`, migrations `016..021` | En service | `tests/test_db_roles.py`, `tests/test_governance.py` |
| **Catalogue léger** | Python + PostgreSQL | Sécurité et gouvernance | Inventaire automatisé des tables Delta et PostgreSQL avec classification PII | `src/governance/catalog.py`, `docs/catalog.md` | En service | `catalog_tables` / `catalog_columns` |
| **Docker & Docker Compose** | `29.10.1` / `v5.8.1` | Déploiement et qualité | Conteneurisation modulaire par profils (`8` profils, `15` définitions de services) | `docker-compose.yml`, `docker-compose.tunnel.yml`, `docker/*/Dockerfile` | En service | `docker compose ps` (`12` conteneurs actifs) |
| **Caddy & Cloudflare Tunnel** | `caddy:2.8-alpine`, `cloudflared:latest` | Déploiement et qualité | Reverse proxy `:8888` et exposition HTTPS temporaire sans ouvrir les ports internes | `docker/caddy/Caddyfile.tunnel`, `scripts/tunnel.ps1` | En service | `https://*.trycloudflare.com` (`200` / `WS 101`) |
| **Git & GitHub** | `2.56.1.windows.2` | Déploiement et qualité | Gestion de versions et dépôt distant `achrafelattaoui/FraudLens` | `.git/`, `.gitignore` | En service | `git rev-parse --show-toplevel` |
| **pytest, ruff & pip-audit** | `pytest==8.3.3`, `ruff==0.17.7`, `pip-audit==2.10.1` | Déploiement et qualité | Suite de `157` tests automatisés, lint statique et audit CVE des dépendances | `tests/`, `scripts/check_repo.py` | Développement ou tests | `scripts/check_repo.ps1` (`[OK GLOBAL]`) |
| **PowerShell** | Windows PowerShell `5.1` | Déploiement et qualité | Scripts d'exploitation (`start.ps1`, `stop.ps1`, `doctor.ps1`, `demo.ps1`, `tunnel.ps1`) | `scripts/*.ps1` | En service | `scripts/doctor.ps1` (`[OK GLOBAL]`) |
| **Environnement hôte** | Windows + WSL2, Java `17.0.21.1`, Python `3.11.9`, `winutils` | Environnement | Exécution locale Spark/Hadoop et conteneurs Docker Desktop | `JAVA_HOME`, `HADOOP_HOME=C:\hadoop\bin\winutils.exe` | En service | `scripts/doctor.ps1` |
| **Apache Superset** | — | Interface et BI | Mentionné en exemple dans le cahier des charges ; remplacé par Streamlit + Grafana + kit Power BI | Non déployé | Prévu, absent du dépôt | `docs/conformite_cahier.md` |
| **OpenMetadata** | — | Sécurité et gouvernance | Remplacé par le catalogue léger PostgreSQL/Markdown | Non déployé | Prévu, absent du dépôt | `docs/conformite_cahier.md` |
| **2FA TOTP** | — | Sécurité et gouvernance | Authentification à deux facteurs documentée comme perspective | Non implémenté | Prévu, absent du dépôt | `docs/securite.md` |

---

## 2. Écarts d'imports et dépendances détectés (analyse AST)

1. **Déclarés dans `requirements.txt` mais non importés directement en `src/`** :
   - `great-expectations==0.18.19` : la suite `silver_expectations.json` respecte le format Great Expectations et est évaluée par `QualityValidator` (`src/streaming/quality_validator.py`) + contrôles Spark SQL, sans `import great_expectations` direct dans `src/`.
   - `sqlalchemy==2.0.35` : requis comme dépendance du store SQLite de `mlflow` (`sqlite:///mlflow.db`), non importé directement dans `src/` (l'application utilise `psycopg`).
2. **Importés dans le code mais non épinglés directement dans `requirements.txt`** :
   - `airflow` (`dags/fraudlens_batch.py`) : fourni par l'image `docker/airflow/Dockerfile`.
   - `altair==4.2.2` (`src/ui/charts.py`, `src/ui/pages/activite.py`) : dépendance transitive de `streamlit==1.60.0`.
   - `pyarrow==17.0.0` (`src/ingestion/producer.py`) : dépendance transitive de `pyspark`/`pandas`/`streamlit`.
   - `starlette==1.10.0` (`src/api/security.py`) : dépendance transitive de `fastapi==0.165.2`.
   - `deltalake` (`src/experimental/`) : utilisé uniquement dans la partie expérimentale.
   - `ruff==0.17.7` et `pip-audit==2.10.1` : outils de qualité installés dans `.venv` pour `scripts/check_repo.py` / audit sécurité.
3. **Doublons d'usage maîtrisés** :
   - Arbres boostés : `xgboost` (production `@production v3` + TreeSHAP) vs `pyspark.ml.classification.GBTClassifier` (exigence Spark MLlib) vs `HistGradientBoostingClassifier` (comparaison).
   - Visualisation : `altair` (UI interactive) vs `matplotlib` (figures PNG statiques) vs `Grafana` (monitoring SQL temps réel).

---

## 3. Chiffres vérifiés (commandes exécutées)

| Indicateur | Valeur vérifiée | Commande / Preuve |
| :--- | :---: | :--- |
| **Services Docker** | `15` définis (`13` base + `2` tunnel) · `8` profils · `12` conteneurs persistants actifs | `docker compose -f docker-compose.yml -f docker-compose.tunnel.yml --profile all --profile tunnel config --services` |
| **Tables Delta (`lakehouse/`)** | **`26`** (`2` Bronze, `1` Silver, `23` Gold) | Scan Python `_delta_log` hors `_checkpoints` |
| **Tables PostgreSQL (`fraudlens`)** | **`48`** (`17` `public`, `14` `mart`, `17` `bi`) | `SELECT table_schema, COUNT(*) FROM information_schema.tables WHERE table_schema IN ('public','mart','bi') GROUP BY table_schema;` |
| **Routes HTTP** | **`67`** (`45` sur `api:8000` + `22` sur `auth:8001`) | Inspection `create_app().routes` & `create_auth_app().routes` |
| **Tests automatisés (`pytest`)** | **`157`** (`147` rapides `-m "not slow"` + `10` lents Spark/Delta `-m "slow"`) | `.venv\Scripts\python.exe -m pytest -c pytest.ini --rootdir=.` |
| **Modèles comparés (MLflow)** | **`8`** algorithmes (`49` runs dans `fraudlens`) | `MlflowClient().search_runs` sur `sqlite:///mlflow.db` |
| **Volumes & fraudes traités** | Échantillon : **`318 131`** tx (`415` fraudes) · PaySim complet : **`6 362 620`** tx (`8 213` fraudes) · Test complet `step > 550` : **`196 601`** tx (`2 148` fraudes) · Alertes PG : **`522`** | `check_batch`, `eval_full_test.py`, `SELECT COUNT(*) FROM alerts;` |

---

## 4. À ne pas affirmer (honnêteté scientifique)

- **Superset** n'est **pas** déployé (remplacé par Streamlit + Grafana + kit Power BI).
- **OpenMetadata** n'est **pas** déployé (remplacé par le catalogue léger PostgreSQL/Markdown).
- **Power BI `.pbix`** n'est **pas** compilé dans le dépôt (seuls le kit DAX/thème/guide et le schéma PostgreSQL `bi` sont présents).
- **MLflow** n'est **pas** déployé comme conteneur serveur permanent (utilisé via `sqlite:///mlflow.db` + `mlruns/`).
- **TLS / HTTPS natif** n'est **pas** configuré sur FastAPI/Streamlit en local (assuré uniquement via Caddy + Cloudflare Tunnel en exposition distante).
- **Silver `6,36 M`** n'a pas été achevé sur disque local Windows (timeout `900 s` dans `lakehouse_full/`) ; le pipeline complet est démontré sur `318 131` lignes et le test hors-échantillon sur `196 601` lignes (`step > 550`).
