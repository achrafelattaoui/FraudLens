# Checklist de Démonstration (5 minutes) & Plan B — FraudLens

> Prérequis vérifié : les `11` conteneurs persistants (`postgres`, `kafka`, `debezium-connect`, `grafana`, `api`, `ui`, `scoring`, `cdc-job`, `airflow-postgres`, `airflow-webserver`, `airflow-scheduler`) sont configurés avec **`restart: unless-stopped`** dans [docker-compose.yml](../docker-compose.yml) (le job ponctuel `airflow-init` reste à `restart: "no"`). Au redémarrage de la machine, dès que Docker Desktop démarre, les services redémarrent automatiquement.

---

## 1. Préparation avant d'entrer en salle (H-10 min)

1. Vérifier les ressources (`C:` >= `8 Go` requis par `demo.ps1`, recommandé >= `15 Go`) et lancer la remise à zéro + rejeu rapide :
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\demo.ps1 -Rapide
   ```
2. Créer les comptes **en saisie masquée** (aucun compte par défaut, aucun mot de passe affiché) :
   - Compte administrateur :
     ```powershell
     .\.venv\Scripts\python.exe -m src.api.create_admin
     ```
   - Ouvrir `http://127.0.0.1:8501`, se connecter avec le compte administrateur (`role = admin`), aller dans **Utilisateurs**, et créer au moins un compte `analyst` (12 caractères min., `must_change_password = true` actif par défaut).

---

## 2. Scénario en direct chronométré (5 minutes)

| Temps | Étape | Action exacte | Résultat attendu |
| :---: | :--- | :--- | :--- |
| **0:00 – 0:45** | **1. État du système & Modèle verrouillé** | En session `admin`, ouvrir **État du système** puis **Modèle en production** (`http://127.0.0.1:8501`). | Tous les services (`Kafka`, `PostgreSQL`, `API`, `Debezium`, `Airflow`) s'affichent sains. **Modèle en production** montre en lecture seule `xgboost v3` (`@production`), `13` variables actives et les seuils de `model_settings` — **aucun sélecteur manuel**. |
| **0:45 – 1:15** | **2. Connexion analyste & changement de mot de passe** | Se déconnecter, puis ouvrir `http://127.0.0.1:8501` avec le compte `analyst` créé précédemment. | L'écran obligatoire **Changement de mot de passe** (>= 12 caractères) s'affiche à la 1re connexion ; le jeton JWT reste uniquement en session Streamlit (absent de l'URL). |
| **1:15 – 2:00** | **3. Séparation des rôles (sécurité)** | Observer la barre latérale du compte analyste et tenter d'accéder directement à une page admin. | **Aucune page admin visible** dans `st.navigation` ; côté API FastAPI (`127.0.0.1:8000`), toutes les routes admin (`25/25`) renvoient `HTTP 403` et sont journalisées dans `access_log`. |
| **2:00 – 3:15** | **4. File d'alertes, explication TreeSHAP & confirmation** | Sur **Mes alertes**, ouvrir une alerte `bloquer simulé` ou `vérifier`, lire l'explication, cliquer **Prendre en charge**, saisir un commentaire (en respectant l'avertissement `ne saisissez aucun identifiant ou nom`), puis **Confirmer fraude**. | Le détail affiche `Facteurs de risque`, `Facteurs rassurants`, les 3 variables principales et la mention `contributions du modèle, pas une preuve de fraude`. Le statut passe à `confirmée` et une escalation + notification administrateur sont créées dans la même transaction PostgreSQL. |
| **3:15 – 4:15** | **5. Notification & traitement administrateur** | Se reconnecter en `admin`, ouvrir **Fraudes signalées**. | Le compteur de notifications non lues apparaît ; l'administrateur prend en charge le signalement (`en_traitement`) puis le clôture (`traitée`, décision `blocage_confirmé` + commentaire obligatoire). |
| **4:15 – 5:00** | **6. Supervision Grafana (et BI intégrée)** | Ouvrir `http://127.0.0.1:3000` (dashboard *FraudLens - Supervision Pipeline et Modele*, identifiant `GRAFANA_ADMIN_USER` saisi). | Les `6` panneaux répondent `HTTP 200` avec données (`Débit`, `Latence`, `Retard Kafka`, `Alertes` en unités monétaires via `mart.fact_alerts`, `batch_runs`, `drift_reports`) sous le rôle lecture seule `fraudlens_grafana`. |

---

## 3. Plan B par service (en cas de panne en soutenance)

| Service défaillant | Symptôme / Diagnostic rapide | Commande de relance ciblée | Plan B immédiat (secours validés) |
| :--- | :--- | :--- | :--- |
| **PostgreSQL / Kafka (`base`)** | API ou UI injoignables (`docker compose ps`) | `docker compose --profile base up -d` | Présenter les sorties archivées (`docs/resultats.md`, `docs/resultats_full_test.md`) et les figures PNG (`docs/figures/`). |
| **Voie rapide (`scoring`)** | Pas de nouvelle alerte après rejeu | `docker compose --profile streaming up -d` ou en hôte : `python -m src.streaming.scoring_job --model-alias production` | Utiliser la console dev CLI (`python -m src.cli.console list`) sur alertes déjà en base + capture Grafana panneau 1–4 + figure [04_latence_voie_rapide.png](figures/04_latence_voie_rapide.png). |
| **Debezium (`connect` / `cdc-job`)** | `check_app_mart` signale un décalage | `docker compose --profile cdc up -d` puis `python -m src.mart.sync_app_mart` | `sync_app_mart.py` est le mécanisme de secours officiel prévu ; le mart applicatif Delta reste 100 % cohérent. |
| **API FastAPI (`api`)** | Port `8000` muet ou erreur JWT | `.\scripts\dev.ps1 api` (depuis `.venv`) | Lancer l'API directement sur l'hôte (`127.0.0.1:8000`) ; la base et les rôles restent inchangés. |
| **Interface Streamlit (`ui`)** | Port `8501` indisponible | `.\scripts\dev.ps1 ui` (depuis `.venv`) | Utiliser Swagger (`http://127.0.0.1:8000/docs`), la console dev (`python -m src.cli.console`) et les captures préparées ([docs/captures_a_prendre.md](captures_a_prendre.md)). |
| **Grafana (`bi`)** | Port `3000` arrêté ou mémoire serrée | `docker compose --profile bi up -d` | Utiliser la page **Tableau de bord BI** / **État du système** intégrée dans Streamlit + figures [04_latence_voie_rapide.png](figures/04_latence_voie_rapide.png) et [07_derive_evidently.png](figures/07_derive_evidently.png). |
| **Airflow (`airflow`)** | `airflow-webserver` (`8080`) arrêté (RAM limitée) | `docker compose --profile airflow up -d` | Exécuter les étapes batch manuellement (`python -m src.batch.run_batch`) et montrer les `25` lignes d'historique `batch_runs` dans Grafana / **État du système** + `airflow dags test` archivé. |
| **MLflow UI (`5000`)** | Interface locale non démarrée | `mlflow ui --backend-store-uri sqlite:///mlflow.db` | Montrer `python -m src.models.compare`, `python -m src.models.select_production --dry-run` et les figures [02_comparaison_modeles.png](figures/02_comparaison_modeles.png) / [03_ablation_13_9_8.png](figures/03_ablation_13_9_8.png). |
