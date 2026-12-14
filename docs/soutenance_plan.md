# Plan de Soutenance — FraudLens (13 diapositives + Démonstration 5 min)

> Tous les chiffres ci-dessous proviennent de [docs/resultats.md](resultats.md).

---

## 1. Structure des 13 diapositives

| N° | Titre de la diapositive | Message clé (1 phrase) | Support visuel / Source |
| :---: | :--- | :--- | :--- |
| **1** | **FraudLens — Détection de fraude explicable en architecture Lambda** | Détecter la fraude en flux continu tout en garantissant l'auditabilité, la réconciliation batch et la conformité RGPD. | Titre, trinôme, logos techniques. |
| **2** | **Contexte & Défis métier** | Une fraude rare (`0,1304 %` sur `318 131` tx) exige un compromis entre réactivité, faible taux de faux positifs et justification métier. | Courbe/tableau de prévalence `Train → Val → Test` (`15,4x`). |
| **3** | **Architecture Lambda & Micro-services Docker** | `11` conteneurs isolés (`restart: unless-stopped`, ports sur `127.0.0.1`) orchestrent Kafka, Delta Lake, PostgreSQL, Debezium CDC, Airflow, Grafana et l'UI. | Figure [01_architecture.png](figures/01_architecture.png) ([README.md](../README.md)). |
| **4** | **Qualité des données & Pseudonymisation dès Silver** | Great Expectations (échantillon) + contrôles Spark SQL (`100 %`) bloquent les anomalies en quarantaine et pseudonymisent les clients via HMAC-SHA256. | Flux `Bronze → Silver → Quarantine → Gold Features`. |
| **5** | **Feature engineering partagé & Étude comparative ML** | Le même module produit `13` variables en batch et en streaming ; `8` modèles (`XGBoost`, `Spark MLlib`, `scikit-learn`, `PyTorch`) sont comparés sous MLflow. | Figures [02_comparaison_modeles.png](figures/02_comparaison_modeles.png) & [05_pca_projection_eboulis.png](figures/05_pca_projection_eboulis.png) (`xgboost v3` PR-AUC test `0,9832` échantillon / `0,9954` complet). |
| **6** | **Honnêteté scientifique : Règle simple, Ablation A1 & Test complet** | Sur `196 601` tx complètes (`step > 550`), la règle simple manque `56` transferts (`547,72 M` unités monétaires) vs `0,00` pour XGBoost ; en `A1` sans soldes, `PR-AUC = 0,7861` (`CASH_OUT` `0,3845`). | Figures [03_ablation_13_9_8.png](figures/03_ablation_13_9_8.png), [06_prevalence_par_periode.png](figures/06_prevalence_par_periode.png) & [docs/resultats_full_test.md](resultats_full_test.md). |
| **7** | **MLOps : Sélection automatique `@production` & Retrain** | Un sélectionneur automatique verrouille l'unique champion `@production` (`xgboost v3`, `val_fp=1`, TreeSHAP exact) avec journal immuable `model_decisions`. | Carte modèle lecture seule + règle `retrain` (`garder le champion`). |
| **8** | **Voie rapide : Performance, latence & explicabilité TreeSHAP** | Les alertes sont écrites dans PostgreSQL avant Delta (médiane `6,17 s` à `20 msg/s` en `base`), avec capacité mesurée de `75,56 tx/s` et explications TreeSHAP sans fuite. | Tableau latences + exemple d'explication (facteurs de risque / rassurants). |
| **9** | **Couche batch, réconciliation Gold & Cube analytique** | Le batch rescore l'historique par blocs de `200k`, réconcilie la voie rapide (`écart 0,000e+00`) et alimente un schéma en étoile + cube Spark SQL (`68` agrégats). | Schéma étoile + orchestration Airflow `12` tâches (`14m56s`). |
| **10** | **CDC Debezium, Supervision Grafana & Dérive Evidently** | Debezium capture les actions analystes vers le mart (`p50=69,18 s`), Grafana (`6/6` panneaux `HTTP 200` sous `fraudlens_grafana`) suit les lots et Evidently détecte `1/13` variable. | Aperçu Grafana (`pipeline_metrics`) + figure [07_derive_evidently.png](figures/07_derive_evidently.png). |
| **11** | **Application Métiers, RBAC & Rôles PostgreSQL minimaux** | L'API (`scrypt`, JWT `30 min`, `25/25` routes admin `403`), Streamlit et `5` rôles PostgreSQL minimaux séparent strictement analystes, admin et services. | Workflow `nouvelle → en_cours → confirmée → escalation → notification`. |
| **12** | **Gouvernance RGPD & Passage à l'échelle** | Catalogue léger (`56` tables), rétention `--apply` et effacement via `ERASURE_HMAC_KEY` ; `6,36 M` validés en Kafka/Bronze (`23 729 l/s`) et `196 601` tx scorées en test complet. | Figure [08_passage_a_lechelle.png](figures/08_passage_a_lechelle.png) (`lakehouse_full/` + `eval_full_test.py`). |
| **13** | **Bilan critique & Perspectives** | Projet vérifié par **`121/121` tests `pytest`** (`fraudlens_test`) et `check_repo.ps1` (`9/9`), transparent sur ses limites (`PaySim`, `Superset`/`OpenMetadata` substitués). | Récapitulatif `Fait / Partiel / Limites` ([docs/resultats.md §2](resultats.md)). |

---

## 2. Scénario de démonstration en direct (5 minutes)

> **Préparation avant l'oral (`T - 5 min`)** : vérifier `>= 8 Go` libres sur `C:` (voir [docs/demo_checklist.md](demo_checklist.md) pour la checklist détaillée et [docs/captures_a_prendre.md](captures_a_prendre.md) pour les captures de secours), puis exécuter :
> ```powershell
> .\scripts\demo.ps1 -Rapide
> ```
> *(Répétitions chronométrées H5 : `251,6 s` puis `323,7 s` incluant `reset_demo --confirm`, le contrôle Debezium, le rejeu de `200` transactions de test à `20 msg/s` et la création des alertes).*
> Créer au préalable (hors écran) les comptes `admin` (`python -m src.api.create_admin`) et `analyst1` (via l'interface Admin, puis changement de mot de passe effectué pour `analyst1` si le scénario montre le traitement direct, ou garder `must_change_password=True` pour montrer l'écran obligatoire).

| Minute | Séquence à montrer à l'écran | Actions précises | Points clés à commenter |
| :---: | :--- | :--- | :--- |
| **`0:00 – 0:50`** | **Lancement / Preuve live (`demo.ps1`)** | Montrer la sortie terminal de `.\scripts\demo.ps1 -Rapide` (espace disque/RAM affiché, `reset_demo` exécuté, `200` messages publiés, alertes créées dans PostgreSQL). | Pipeline streaming actif, zéro mot de passe par défaut, données pseudonymisées. |
| **`0:50 – 2:10`** | **Parcours Analyste (`127.0.0.1:8501`)** | Se connecter en `analyst1` → ouvrir **Mes alertes** → cliquer sur **Prendre** → consulter les **3 facteurs de risque TreeSHAP** → cliquer **Confirmer la fraude** avec commentaire neutre (sans nom/ID client). | Aucune page Admin visible (`st.navigation`), mention `"contributions du modèle, pas une preuve de fraude"`, notification automatique envoyée à l'admin. |
| **`2:10 – 3:20`** | **Parcours Administrateur** | Se déconnecter, se connecter en `admin` → montrer le **compteur de notifications non lues** → traiter dans **Fraudes signalées** (`blocage_confirmé`) → parcourir **Modèle en production** (lecture seule `xgboost v3 @production`) et **Surveillance du modèle** (Evidently). | Séparation des rôles côté serveur (`API`), verrouillage automatique du modèle sans choix manuel biaisé. |
| **`3:20 – 4:20`** | **Supervision & Gouvernance** | Ouvrir **Tableau de bord BI** (ou **Grafana `127.0.0.1:3000`**), puis **Catalogue des données** (`56` tables) et **Gouvernance** (`access_log`, `governance_events`) + **État du système** (`Kafka`, `PostgreSQL`, `API`, `Airflow`, `Connect`, disque libre). | Réconciliation Lambda observable, auditabilité RGPD complète. |
| **`4:20 – 5:00`** | **Vérification console & clôture** | Exécuter `python -m src.mart.check_app_mart` (et/ou montrer `check_batch` déjà validé) pour prouver que la prise/confirmation vient d'être propagée par Debezium CDC. | Boucle fermée opérationnelle : transaction → alerte → décision humaine → CDC → Gold Mart. |

---

## 3. Plan B (en cas de panne d'un service pendant la soutenance)

| Incident possible | Diagnostic rapide | Plan B immédiat (sans perte de temps) |
| :--- | :--- | :--- |
| **`scoring` ou Kafka lent / bloqué au rejeu** | `docker compose ps` ou `C: < 8 Go` (`demo.ps1` refuse). | Basculer vers les alertes déjà présentes en base ou injecter en local : `python -m src.alerts.backfill --limit 20` puis `python -m src.alerts.explain_backfill` ; poursuivre le parcours API/UI immédiatement. |
| **`debezium-connect` / `cdc-job` indisponible** | `fact_alerts != alerts` lors de `check_app_mart`. | Exécuter la voie de secours prévue : `python -m src.mart.sync_app_mart` puis `python -m src.mart.check_app_mart`. |
| **`ui` / `api` Docker inaccessible** | Port `8000` ou `8501` ne répond pas. | Lancer localement depuis `.venv` (`.\scripts\dev.ps1 api` et `.\scripts\dev.ps1 ui`), ou démontrer le flux complet par tests automatisés (`pytest -c pytest.ini --rootdir=. tests/test_ui.py tests/test_api.py -v`) + captures déjà validées. |
| **Grafana ou Airflow Docker lourd en RAM** | Conteneur arrêté par manque de mémoire. | Utiliser la page **Tableau de bord BI** intégrée à Streamlit et montrer les rapports HTML Evidently (`lakehouse/gold/drift_reports/`) et le code DAG ([dags/fraudlens_batch.py](../dags/fraudlens_batch.py)). |
