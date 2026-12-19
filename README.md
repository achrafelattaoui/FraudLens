# FraudLens : Plateforme Décisionnelle Big Data pour la Détection de Fraude Financière

FraudLens est une plateforme Big Data de bout en bout conçue pour ingérer, contrôler, scorer et auditer en continu des flux de transactions financières (données synthétiques **PaySim** : E. A. Lopez-Rojas, A. Elmir et S. Axelsson, 2016, *« PaySim: A financial mobile money simulator for fraud detection »*, licence **CC BY-SA 4.0**). Elle implémente une **architecture Lambda** adossée à un **Lakehouse Delta Lake** (Bronze, Silver, Gold).

---

## 🏗️ Architecture Réelle du Projet

> **État réel** : architecture implémentée (`@production` unique `xgboost v3` sélectionné automatiquement, profils Docker `base`, `airflow`, `cdc`, `bi`, `app`, `streaming` avec `restart: unless-stopped`, **`7` rôles PostgreSQL à privilèges minimaux** `fraudlens_auth`, `fraudlens_scoring`, `fraudlens_api`, `fraudlens_batch`, `fraudlens_grafana`, `fraudlens_cdc`, `fraudlens_powerbi`, Grafana thème clair `10s` avec annotations, kit **Power BI Desktop** schéma `bi` dans `docs/powerbi/`, gouvernance RGPD, `139/139` tests rapides `pytest -m "not slow"` ; `121/121` tests complets sur `v1.0`), avec **points partiels assumés** ([docs/conformite_cahier.md](docs/conformite_cahier.md)) : BI assurée par **Power BI Desktop (équivalent accepté de Superset), Grafana et tableau de bord intégré** (Superset et OpenMetadata non déployés ; `.pbix` à assembler sur hôte Windows) et exécution complète `6,36 M` arrêtée en Silver (test hors-échantillon `step > 550` évalué sur `196 601` tx sans réentraînement).

```mermaid
flowchart LR
    SRC["Producteur PaySim<br/>src/ingestion/producer.py"] --> KAFKA["Kafka<br/>topic: transactions"]

    subgraph SPEED["Voie Rapide (Streaming)"]
        KAFKA --> SCORE["scoring_job.py<br/>XGBoost @production + TreeSHAP<br/>HMAC driver + txnAppId"]
        SCORE -->|"1. Avant Delta"| PG[("PostgreSQL<br/>alerts, alert_events, escalations,<br/>analysts, model_settings,<br/>model_decisions, batch_runs")]
        SCORE -->|"2. Delta txn_idempotent"| G_SCORES[("Delta<br/>gold/scores")]
        SCORE --> S_INV[("Delta<br/>speed/invalid")]
    end

    subgraph LAKE["Lakehouse Batch (Médaillon Delta Lake)"]
        KAFKA --> BRONZE["bronze_job.py"] --> B_TBL[("Delta<br/>bronze/transactions")]
        B_TBL --> SILVER["silver_job.py<br/>Great Expectations (échantillon + Spark SQL) + HMAC"] --> S_TBL[("Delta<br/>silver/transactions")]
        SILVER --> Q_TBL[("Delta<br/>silver/quarantine")]
        S_TBL --> FEAT["features_job.py<br/>transaction_features.py"] --> G_FEAT[("Delta<br/>gold/features")]
    end

    subgraph BATCH["Couche Batch Lambda (run_batch.py)"]
        G_FEAT --> B_SCORE["score (blocs 200k @production)"] --> G_BSCORE[("Delta<br/>gold/batch_scores")]
        G_SCORES --> RECON["reconcile"]
        G_BSCORE --> RECON --> G_RECON[("Delta<br/>gold/scores_reconciled")]
        G_BSCORE --> EVAL["evaluate (24 steps/jour)"] --> G_PERF[("Delta<br/>gold/model_performance")]
        PG -.->|"verdicts analystes"| EVAL
        G_FEAT --> RETRAIN["retrain (champion vs challenger)"] --> MLFLOW["MLflow Registry<br/>alias unique: production"]
        G_FEAT --> MART["mart (étoile + GROUP BY CUBE)"] --> G_MART[("Delta gold/mart<br/>v1 + fact/dims + cube_kpis")]
        G_BSCORE --> MART
    end

    G_FEAT --> TRAIN["train.py (sklearn/XGBoost)<br/>train_mllib.py (Spark MLlib)<br/>train_ann.py / pca_analysis.py"] --> MLFLOW
    MLFLOW -->|"select_production.py"| PG
    PG --> CONSOLE["Console dev CLI<br/>src/cli/console.py"]

    PG -->|"Debezium CDC (5 tables hors analysts)"| DEBEZIUM["Debezium / Kafka Connect<br/>Bronze CDC (conteneur)"] -->|"cdc-job (conteneur)<br/>cdc_bronze_job.py (secours : sync_app_mart.py)"| G_MART
    PG -->|"fraudlens_auth (analysts/access_log)"| AUTH["Micro-service Auth FastAPI (conteneur)<br/>(scrypt, JWT, RBAC comptes, 127.0.0.1:8001)"] --> UI["Micro-service Interface Streamlit (conteneur)<br/>(analyste/admin + BI + RGPD + État système, 127.0.0.1:8501)"]
    PG -->|"fraudlens_api (métier)"| API["Micro-service API FastAPI (conteneur)<br/>(JWT, RBAC métier, 127.0.0.1:8000)"] --> UI
    ORCH["Airflow DAG (conteneur)<br/>fraudlens_batch @daily"] --> LAKE
    ORCH --> BATCH
    ORCH --> DRIFT["Evidently<br/>(drift_report.py)"]
    G_MART -->|"export_mart_to_postgres.py"| PGMART[("PostgreSQL schéma mart")]
    G_PERF -->|"export_mart_to_postgres.py"| PGMART
    PGMART -->|"Schéma bi (Power BI Desktop) + Tableau de bord intégré"| UI
    PG -->|"pipeline_metrics, batch_runs, drift_reports, alerts"| GRAF["Grafana (profil bi)<br/>127.0.0.1:3000"]

    subgraph GOV["Gouvernance & RGPD (src/governance/)"]
        CAT["catalog.py<br/>(catalogue léger PG + docs/catalog.md)"]
        RET["retention.py<br/>(DRY-RUN / --apply + VACUUM)"]
        ERASE["erase.py<br/>(effacement Bronze/CDC/Silver/Gold/PG)"]
    end
    LAKE -.-> CAT
    PG -.-> CAT
    RET --> B_TBL
    RET --> DEBEZIUM
    RET --> Q_TBL
    ERASE --> LAKE
    ERASE --> DEBEZIUM
    ERASE --> PG
```

---

## 🚀 Installation & Prérequis

### 1. Installation depuis zéro (Windows / Python 3.11 + Java 17 + Docker)
```bash
# 1. Environnement virtuel et dépendances épinglées
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe -m pip check

# 2. Copier .env.example -> .env et renseigner des secrets forts (jamais commité)
cp .env.example .env

# 3. Démarrer l'infrastructure de base et appliquer migrations + rôles minimaux
.\scripts\dev.ps1 up base
python -m scripts.migrate_db
python -m src.governance.db_roles --init-env
python -m scripts.preflight
```
Assurez-vous que `HMAC_SECRET_KEY`, `JWT_SECRET`, `ERASURE_HMAC_KEY` et les mots de passe des services dans `.env` sont distincts des valeurs d'exemple (`CHANGE_ME_*`).

### 2. Démarrage des micro-services Docker (`scripts/dev.ps1` et `scripts/demo.ps1`)
Chaque composant persistant tourne dans un conteneur isolé lié à `127.0.0.1` avec **`restart: unless-stopped`** (redémarrage automatique après redémarrage de l'hôte dès l'ouverture de Docker Desktop) :
- `base` (`kafka`, `postgres`), `cdc` (`debezium-connect`), `bi` (`grafana`), `airflow` (`airflow-postgres`, `airflow-webserver`, `airflow-scheduler`), `app` (`auth`, `api`, `ui`), `streaming` (`scoring`, `cdc-job`), ou `all` :
```powershell
.\scripts\dev.ps1 up base
.\scripts\dev.ps1 up cdc
.\scripts\dev.ps1 up bi
.\scripts\dev.ps1 up airflow    # orchestrateur Airflow (127.0.0.1:8080)
.\scripts\dev.ps1 up app        # micro-services auth (8001) + api (8000) + ui (8501)
.\scripts\dev.ps1 up streaming  # micro-services scoring + cdc-job
.\scripts\demo.ps1 -Rapide      # reset_demo + services + rejeu 200 tx (chrono H5 : 251,6 s et 323,7 s)
```

### 3. Tests, qualité et évaluation hors-échantillon complète
```powershell
# Audit complet du dépôt (fichiers, .env.example, liens, secrets git/docker, ruff, compileall)
powershell -ExecutionPolicy Bypass -File .\scripts\check_repo.ps1

# Suite rapide (111 tests) ou complète (121 tests incluant Spark/Delta)
python -m pytest -c pytest.ini --rootdir=. -m "not slow"
python -m pytest -c pytest.ini --rootdir=. --durations=10

# Évaluation hors-échantillon sur PaySim COMPLET (step > 550 : 196 601 tx, 2 148 fraudes) et figures
python -m src.models.eval_full_test
python -m src.models.select_production --dry-run
python -m scripts.generate_figures
```

---

## 🛠️ Guide d'Exécution par Modules (`python -m`)

Tous les composants de la plateforme s'exécutent en tant que modules Python :

### Étape 2 : Ingestion & Générateur Kafka

* **Lancer le producteur de transactions (flux PaySim)** :
  ```bash
  # Publication de 50 transactions à 5 msg/s sur le sample
  python -m src.ingestion.producer --file data/raw/sample_paysim.csv --limit 50 --rate 5

  # Débit maximal sur fichier complet
  python -m src.ingestion.producer --file data/raw/paysim.csv --rate 0
  ```

* **Vérifier les messages publiés dans le topic `transactions`** :
  ```bash
  python -m src.ingestion.check_consumer --limit 5
  ```

* **Injecter des messages d'anomalies pour tester la quarantaine** :
  ```bash
  python -m src.ingestion.inject_bad_messages
  ```

---

### Étape 3 : Couche Bronze (Données brutes immuables)

* **Exécuter l'ingestion Bronze (mode arrêt automatique une fois Kafka consommé)** :
  ```bash
  python -m src.streaming.bronze_job --once
  ```

* **Exécuter l'ingestion Bronze en continu (micro-batches de 5 secondes)** :
  ```bash
  python -m src.streaming.bronze_job --interval 5
  ```

* **Inspecter et auditer la table Delta Bronze (Time Travel et doublons)** :
  ```bash
  python -m src.streaming.check_bronze
  ```

---

### Étape 4 : Couche Silver (Qualité Great Expectations, Pseudonymisation HMAC, MERGE)

* **Exécuter le job Silver (mode availableNow)** :
  ```bash
  python -m src.streaming.silver_job --once
  ```

* **Exécuter le job Silver en streaming continu** :
  ```bash
  python -m src.streaming.silver_job --interval 5
  ```

* **Contrôler la couche Silver, la conformité RGPD et la réconciliation réelle** :
  ```bash
  python -m src.streaming.check_silver
  ```

---

### Étape 5 : Module de Features Partagé & Couche Gold (Delta Lake)

* **Générer un échantillon systématique de PaySim (1 ligne sur N, conserve l'étendue temporelle)** :
  ```bash
  # Extrait 1 ligne sur 10 depuis data/raw/paysim.csv vers data/raw/paysim_sample.csv
  python -m scripts.make_sample --every 10

  # Échantillonnage personnalisé
  python -m scripts.make_sample --source data/raw/paysim.csv --target data/raw/paysim_sample.csv --every 5
  ```

* **Exécuter le job de calcul des Features Gold (écriture idempotente via MERGE Delta)** :
  ```bash
  # Mode incrémental / merge
  python -m src.streaming.features_job

  # Mode reconstruction complète (--full / overwrite)
  python -m src.streaming.features_job --full
  ```

* **Contrôler et profiler la table Gold des features** :
  ```bash
  python -m src.streaming.check_features
  ```

---

### Étape 6 : Entraînement des Modèles, Évaluation & MLOps (MLflow)

* **Entraîner les modèles (Logistic Regression, GBT, XGBoost, Isolation Forest)** :
  ```bash
  # Entraîner et évaluer tous les modèles avec pondération des classes
  python -m src.models.train --model all

  # Entraîner uniquement le modèle d'arbres principal
  python -m src.models.train --model gbt

  # Entraîner XGBoost avec exclusion de features et coût de faux positif personnalisé
  python -m src.models.train --model xgboost --exclude-features dest_balance_zero --fp-cost 15.0
  ```

* **Comparer les runs dans MLflow (triés par PR-AUC validation)** :
  ```bash
  python -m src.models.compare
  ```

* **Enregistrer le meilleur modèle dans le Model Registry (alias 'staging')** :
  ```bash
  python -m src.models.register_best
  ```

* **Entraîner les modèles distribués Spark MLlib (`logreg_mllib`, `gbt_mllib`)** :
  ```bash
  python -m src.models.train_mllib
  python -m src.models.train_mllib --exclude-features orig_balance_error,dest_balance_error,orig_emptied,amount_to_balance_ratio
  ```

* **Exécuter et vérifier la couche batch Lambda (`score`, `reconcile`, `evaluate`, `retrain`, `mart`)** :
  ```bash
  python -m src.batch.run_batch
  python -m src.batch.check_batch
  ```

* **Lancer l'interface visuelle MLflow UI (Serveur local)** :
  ```bash
  mlflow ui --backend-store-uri sqlite:///mlflow.db
  # Accessible via navigateur à l'adresse : http://localhost:5000
  ```

* **Lancer Auth, l'API FastAPI et l'interface Streamlit (développement local uniquement)** :
  ```powershell
  .\scripts\dev.ps1 auth  # micro-service d'authentification sur 127.0.0.1:8001 (CORS limité à l'interface)
  .\scripts\dev.ps1 api   # micro-service métier sur 127.0.0.1:8000, CORS limité à l'origine de l'interface
  .\scripts\dev.ps1 ui    # http://127.0.0.1:8501
  ```
  > **Sécurité en production** : en développement, l'API écoute uniquement sur `127.0.0.1` avec CORS restreint à `FRAUDLENS_UI_ORIGIN` (`http://127.0.0.1:8501`). **HTTPS (terminaison TLS devant l'API et l'interface) est obligatoire en production** pour protéger les identifiants et les jetons JWT en transit.

* **Navigation et routes de l'interface Streamlit (`src/ui/pages/`, détails dans [docs/menu.md](docs/menu.md))** :
  - **Analyste (`4` sections, `9` pages)** : **FRAUDE** (`Mes alertes` `/mes-alertes`, `Mes signalements` `/mes-signalements`, `Mon historique` `/mon-historique`), **TRANSACTIONS** (`Explorer les transactions` `/explorer-transactions`, `Tendances de fraude` `/tendances-fraude`), **MODÈLE** (`Comprendre le modèle` `/comprendre-modele`, `Banc d'essai` `/banc-dessai`), **MON ESPACE** (`Mon activité` `/mon-activite`, `Mon compte` `/mon-compte`).
  - **Administrateur (`6` sections, `16` pages)** : **SUPERVISION** (`Pilotage` `/pilotage`, `État du système` `/etat-systeme`, `Modèle et dérive` `/modele-derive`), **FRAUDE** (`Fraudes signalées (N)` `/fraudes-signalees`, `Toutes les alertes` `/toutes-les-alertes`, `Seuils opérationnels` `/seuils-operationnels`), **TRANSACTIONS** (`Explorer les transactions` `/admin-explorer-transactions`, `Tendances de fraude` `/admin-tendances-fraude`, `Gestion des données` `/admin-gestion-donnees`), **ÉQUIPE** (`Utilisateurs` `/utilisateurs`, `Demandes d'inscription (N)` `/demandes-inscription`, `Activité de l'équipe` `/activite-equipe`), **GOUVERNANCE** (`Sécurité et journaux` `/securite-journaux`, `Catalogue des données` `/catalogue-donnees`, `Conformité RGPD` `/conformite-rgpd`), **MON ESPACE** (`Mon compte` `/admin-mon-compte`).
  - **En-tête commun et badges** : témoin d'état discret (`🟢`/`🟠`/`🔴`), bandeau de démonstration fermable une fois par session, menu utilisateur (`st.popover`) et badges mis en cache `10 s` sur `Fraudes signalées` et `Demandes d'inscription`. Chaque page s'appuie sur [src/ui/metrics.py](src/ui/metrics.py).

* **Scénario complet de démonstration (`scripts/demo.ps1`)** :
  ```powershell
  .\scripts\demo.ps1                        # démo standard (500 tx à 20 msg/s)
  .\scripts\demo.ps1 -Rapide -SetupAccounts # démo rapide + création masquée (2 admins + 2 analystes dont 1 inscrit)
  ```
  1. Vérifie les ressources au démarrage (affiche la RAM libre et **refuse de démarrer** si l'espace libre sur `C:` est inférieur à `8 Go`), sans jamais lancer `--build` ni `-v`.
  2. Remet à zéro la démonstration (`python -m scripts.reset_demo --confirm` avec `ENVIRONMENT=dev` : PostgreSQL, mart applicatif Delta et CDC brut, sans toucher aux tables de transactions ni aux comptes `analysts`).
  3. Démarre ou vérifie les micro-services nécessaires sans `-v` (`base`, `cdc`, `bi`, `app`, `streaming` ; `--no-recreate` en `-Rapide`).
  4. Enregistre le connecteur Debezium (`src.streaming.cdc_setup`) et rejoue `500` transactions de test à `20 msg/s` (`200` en `-Rapide`, `step >= 551`).
  5. Attend l'apparition des alertes dans PostgreSQL, affiche la durée totale mesurée, les adresses (`127.0.0.1:8501`, `127.0.0.1:8001/health`, `127.0.0.1:8000/docs`, Grafana, Airflow) et propose [setup_demo_accounts.py](src/api/setup_demo_accounts.py) (`2` admins principal/secours + `2` analystes dont `1` via demande d'inscription approuvée).

> **Console de développement (`src/cli/console.py`)** : réservée au développement local (`ENVIRONMENT=dev` obligatoire) ; refuse de démarrer dans tout autre environnement.
> **Sécurité & performance API** : voir [docs/securite.md](docs/securite.md) (modèle de menaces, `pip-audit`, en-têtes HTTP, pool `psycopg_pool`, index `020` et benchmark `20` utilisateurs).

> **Gestion des fichiers temporaires Spark** : [spark_session.py](src/streaming/spark_session.py) dirige `spark.local.dir` vers `.spark_tmp/` (ignoré par Git), supprime le répertoire de session à l'arrêt normal (`atexit`) et purge au démarrage les dossiers plus vieux d'un jour après un arrêt brutal.

---

## 🔍 Synthèse des Contrôles, Résultats et Limites

1. **Règle d'or de l'évaluation** : Le seuil de décision est sélectionné **uniquement sur le jeu de validation** (au meilleur rappel sous contrainte de précision $\ge 90\%$), puis appliqué une seule fois sur le jeu de test.
2. **Coût financier métier** :
   $$\text{Coût} = \sum_{\text{Fraudes manquées (FN)}} \text{Montant} + (fp\_cost \times \text{Nombre de faux positifs (FP)})$$
3. **Model Registry** : La sélection automatique (`python -m src.models.select_production`) promeut l'unique meilleur modèle supervisé (`13` variables, `xgboost v3`) sous l'alias **`production`** de `fraudlens-detector` avec journal immuable `model_decisions` (aucun choix manuel dans l'API ni l'interface).
4. **Immuabilité & RGPD (`alert_events`, `ERASURE_HMAC_KEY`)** : Un déclencheur PostgreSQL interdit `UPDATE` et `DELETE` sur `alert_events` (qui ne stocke aucun commentaire libre : ceux-ci restent dans `alerts` / `escalations`, effaçables via `src/governance/erase.py` avec empreinte HMAC-SHA256 dédiée `ERASURE_HMAC_KEY`). Cette protection empêche les altérations applicatives, **mais ne protège pas contre le propriétaire de la base** (qui dispose des droits DDL/TRUNCATE, comme pour `scripts/reset_demo.py` en environnement `dev`).
5. **Résultats et limites assumées** :
   - **Synthèse chiffrée complète & liste « À NE PAS affirmer »** : voir [docs/resultats.md](docs/resultats.md), [docs/resultats_full_test.md](docs/resultats_full_test.md) et les figures générées ([docs/figures/SOURCES.md](docs/figures/SOURCES.md)).
   - **Limites principales** : PaySim est un simulateur (`8 213` fraudes au total ; `117` en test sur l'échantillon `318 131` lignes, `2 148` en test complet `196 601` lignes où `XGBoost @production` obtient `PR-AUC = 0,9954` et `0,00` unité monétaire manquée vs `547,72 M` pour la règle simple exacte, mais `XGBoost A1` sans soldes chute à `0,3845` de rappel sur `CASH_OUT`) ; les étiquettes tardives en batch sont simulées ; Apache Superset et OpenMetadata ne sont pas déployés en conteneur sur cette machine (remplacés par le **kit Power BI Desktop schéma `bi`**, le tableau de bord intégré, **Grafana** et le catalogue léger) ; l'exécution complète `6 362 620` lignes s'est arrêtée en Silver hybride au timeout de `900,0 s` (`lakehouse_full/`).
   - **Documents de clôture** : [docs/securite.md](docs/securite.md), [docs/resultats.md](docs/resultats.md), [docs/resultats_full_test.md](docs/resultats_full_test.md), [docs/rapport_plan.md](docs/rapport_plan.md), [docs/soutenance_plan.md](docs/soutenance_plan.md), [docs/demo_checklist.md](docs/demo_checklist.md), [docs/captures_a_prendre.md](docs/captures_a_prendre.md), [docs/contribution.md](docs/contribution.md), [docs/questions_jury.md](docs/questions_jury.md), [docs/conformite_cahier.md](docs/conformite_cahier.md).
