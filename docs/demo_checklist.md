# Checklist de Démonstration (5 minutes) & Plan B — FraudLens

> Prérequis vérifié : les `12` conteneurs persistants (`postgres`, `kafka`, `debezium-connect`, `grafana`, `auth`, `api`, `ui`, `scoring`, `cdc-job`, `airflow-postgres`, `airflow-webserver`, `airflow-scheduler`) sont configurés avec **`restart: unless-stopped`** dans [docker-compose.yml](../docker-compose.yml) (le job ponctuel `airflow-init` reste à `restart: "no"`). `reset_demo` remet à zéro les alertes et le mart applicatif **sans jamais supprimer `analysts`**.

---

## 1. Préparation avant d'entrer en salle (H-10 min)

1. Vérifier la plateforme et l'espace libre (`C:` >= `8 Go`) :
   ```powershell
   .\scripts\start.ps1 -Profils base,app,bi,cdc
   .\scripts\doctor.ps1
   ```
2. Initialiser de façon idempotente les **11 comptes fictifs de démonstration** (mots de passe aléatoires écrits uniquement dans `.demo_credentials.local`, jamais affichés) et simuler une activité réaliste via l'API :
   ```powershell
   .\.venv\Scripts\python.exe -m src.api.setup_demo_accounts
   .\.venv\Scripts\python.exe -m scripts.seed_activity --max-actions 20
   ```
3. Répartition des **comptes fictifs** :
   - **Administrateurs** : `hamza.elouazzani` (principal), `nadia.elidrissi` (secours).
   - **Analystes actifs** : `youssef.elamrani`, `salma.benjelloun`, `karim.bennani`, `omar.chraibi`, `hajar.alaoui`, et `imane.tazi` (**changement de mot de passe obligatoire** à la 1re connexion).
   - **Inscriptions en attente (`pending`)** : `mehdi.lahlou`, `khadija.berrada`.
   - **Compte désactivé (`disabled`)** : `anass.fassi`.

---

## 2. Scénario en direct chronométré (5 minutes)

| Temps | Étape | Action exacte | Résultat attendu |
| :---: | :--- | :--- | :--- |
| **0:00 – 0:45** | **1. État du système & Modèle verrouillé** | Se connecter sur l'onglet **Espace administrateur** (`admin_principal`), vérifier **Pilotage**, puis ouvrir **Plateforme** → **État du système** et **Modèle et dérive** (`http://127.0.0.1:8501`). | Tous les services (`Kafka`, `PostgreSQL`, `Auth`, `API`, `Debezium`, `Airflow`, `Grafana`) s'affichent sains. **Modèle et dérive** montre en lecture seule `xgboost v3` (`@production`), `13` variables actives et les seuils de `model_settings`. |
| **0:45 – 1:30** | **2. Inscription analyste & approbation admin** | Montrer une demande déposée depuis l'onglet **Espace analyste** → *Demander un compte* (l'onglet Admin n'a aucun lien d'inscription), valider la **réauthentification** sur **Équipe** → **Demandes d'inscription**, puis approuver au rôle `analyst`. | L'analyste approuvé passe à `active` (rôle `analyst` uniquement) ; toute tentative de connexion d'un analyste via l'onglet **Espace administrateur** échoue à l'identique d'un mauvais mot de passe. |
| **1:30 – 2:15** | **3. Séparation des rôles & déconnexion révoquée** | Se connecter comme analyste sur l'onglet **Espace analyste**, changer le mot de passe si demandé, vérifier les `3` pages (`Fraudes`, `Transactions`, `Mon activité`) puis la révocation JWT en se déconnectant depuis le menu utilisateur en haut à droite (`POST /auth/logout`). | **Aucune page admin visible** dans `st.navigation` ; côté serveur (`8000`/`8001`), toutes les routes admin renvoient `HTTP 403` et la déconnexion révoque immédiatement le `jti` en base. |
| **2:15 – 3:30** | **4. File d'alertes, explication TreeSHAP & confirmation** | Sur **Fraudes** (section **À prendre** puis **En cours**), ouvrir une alerte `bloquer simulé` ou `vérifier`, lire l'explication, cliquer **Prendre en charge**, saisir un commentaire (en respectant l'avertissement RGPD), puis **Confirmer la fraude**. | Le détail affiche `Facteurs de risque`, les 3 variables principales et la mention `contributions du modèle, pas une preuve de fraude`. Le statut passe à `confirmée` et une escalation + notification administrateur sont créées dans la même transaction PostgreSQL. |
| **3:30 – 4:15** | **5. Notification & traitement administrateur** | Se reconnecter en `admin` (ou tester `admin_secours`), ouvrir **Fraudes (N)** (section **Signalées**) et **Équipe** (montrer la règle du dernier administrateur). | Le badge dynamique `Fraudes (N)` apparaît sur l'entrée concernée ; l'administrateur prend en charge puis clôture le signalement (`traitée`). |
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
| **Grafana (`bi`)** | Port `3000` arrêté ou mémoire serrée | `docker compose --profile bi up -d` | Utiliser la page **Pilotage** / **Plateforme** → **État du système** intégrée dans Streamlit + figures [04_latence_voie_rapide.png](figures/04_latence_voie_rapide.png) et [07_derive_evidently.png](figures/07_derive_evidently.png). |
| **Airflow (`airflow`)** | `airflow-webserver` (`8080`) arrêté (RAM limitée) | `docker compose --profile airflow up -d` | Exécuter les étapes batch manuellement (`python -m src.batch.run_batch`) et montrer les `25` lignes d'historique `batch_runs` dans Grafana / **État du système** + `airflow dags test` archivé. |
| **MLflow UI (`5000`)** | Interface locale non démarrée | `mlflow ui --backend-store-uri sqlite:///mlflow.db` | Montrer `python -m src.models.compare`, `python -m src.models.select_production --dry-run` et les figures [02_comparaison_modeles.png](figures/02_comparaison_modeles.png) / [03_ablation_13_9_8.png](figures/03_ablation_13_9_8.png). |
