# Audit Final Indépendant de Conformité — Projet FraudLens

**Référence** : *Cahier des charges – Projet Processus Décisionnel BigData* (EMSI, 2 pages).  
**Date de vérification** : `2026-12-20` (vérifications en direct non destructives).  
**Périmètre** : inspection directe du code source, des conteneurs Docker, de PostgreSQL, de Delta Lake, de MLflow, d'Airflow, de Grafana, de Debezium et des livrables dans `docs/`. Aucun fichier source modifié, aucune donnée altérée, modèle XGBoost `@production` `v3` intact.

---

## 1. Synthèse exécutive

- **Conformité technique (Big Data, ML/MLOps, Streaming, Sécurité, RGPD)** : **très solide**. La quasi-totalité de la chaîne technique demandée par l'enseignante est réellement implémentée, conteneurisée et vérifiable en direct (Kafka + Debezium CDC, Delta Lake Bronze/Silver/Gold + Great Expectations, Cube Spark SQL, Spark MLlib + XGBoost v3 + TreeSHAP, Airflow, MLflow, Streamlit métier, Grafana, rôles PostgreSQL minimaux, RGPD).
- **Conformité académique (Livrables finaux & organisation trinôme)** : **incomplète à ce stade**, ce qui empêche de déclarer le projet conforme à **100 %** avant la remise finale.

### Bilan chiffré des exigences (`24` exigences évaluées)
- **CONFORME** : **`18`** (`75,0 %`) *(dont l'équivalent Superset via Streamlit + Grafana, et l'équivalent catalogue via le catalogue automatisé PostgreSQL/Markdown)*
- **PARTIELLEMENT CONFORME** : **`4`** (`16,7 %`) *(synchronisation courante `app_mart` après opérations admin, passage à l'échelle Silver `6,36 M` sur disque Windows, validation documentaire de la fiche de proposition 1 page, fiche de contribution nominative à compléter)*
- **NON CONFORME** : **`2`** (`8,3 %`) *(rapport technique rédigé 15–20 pages et support de soutenance 10–15 diapositives non encore générés en documents finaux)*
- **NON VÉRIFIÉ** : **`0`**
- **NON APPLICABLE** : **`0`**

---

## 2. Liste complète des exigences (Cahier des charges officiel)

1. **Section 1 — Volet technique (13 exigences)** : Ingestion flux (Kafka Connect / Debezium / NiFi), Lakehouse (Delta Lake / Iceberg), Qualité (Great Expectations), Analytics (Cube Spark SQL), ML (au moins un modèle Spark MLlib), Feature engineering, Orchestration (DAG Airflow), Suivi MLflow, Restitution métier (Superset ou équivalent), Monitoring temps réel (Grafana), Catalogue de métadonnées, Sécurité, Conformité RGPD.
2. **Section 2 — Sujet, sources et trinôme (4 axes)** : Fiche de proposition (1 page) validée, répartition explicite des rôles du trinôme, faisabilité Docker Compose local, données volumineuses + dimension batch et temps réel.
3. **Section 3 — Architecture Lambda/Kappa & Médaillon (3 axes)** : Choix Lambda/Kappa justifié avec limites et schéma d'architecture, 3 couches (Bronze, Silver, Gold), démonstration effective de la réconciliation Lambda (ou du rejeu Kappa).
4. **Section 4 — Livrables finaux (5 livrables)** : Dépôt Git (`README`, `docker-compose`, données/générateur), Rapport technique (15–20 pages), Support de soutenance (10–15 diapositives), Démonstration en direct bout-en-bout, Fiche de contribution individuelle.

---

## 3. Matrice de conformité obligatoire

| ID | Exigence exacte | Fichier ou composant | Preuve vérifiable (2026-12-20) | Statut | Écart | Priorité |
| :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **EX-01** | Ingestion en flux avec Kafka Connect, Debezium ou NiFi | `src/ingestion/producer.py`, `docker/debezium/postgres-connector.json`, `fraudlens-connect` | `GET http://127.0.0.1:8083/connectors/fraudlens-postgres-cdc/status` → `RUNNING` (worker + task 0) ; topic `transactions_live` actif | **CONFORME** | Aucun | — |
| **EX-02** | Lakehouse Delta Lake ou Iceberg | `lakehouse/`, `src/streaming/`, `src/batch/` | `check_batch` (2026-12-20) lit `gold/batch_scores` (`318 131`), `gold/scores_reconciled` (`318 131`), `gold/mart` ; `doctor.ps1` : `bronze, silver, gold_features, gold_scores OK` | **CONFORME** | Aucun | — |
| **EX-03** | Contrôle de qualité des données avec Great Expectations | `src/streaming/gx_suites/silver_expectations.json`, `src/streaming/quality_validator.py` | Validation hybride Spark SQL (`100 %`) + GX échantillonné (`10 000`) + quarantaine Silver ; `tests/test_silver_quality_and_security.py` | **CONFORME** | Aucun | — |
| **EX-04** | Cube analytique avec Spark SQL ou équivalent | `src/batch/run_batch.py`, `docs/mart_queries.sql`, `mart.cube_kpis` | `python -m src.batch.check_batch` (2026-12-20) : `[OK] Mart cube_kpis : 68 lignes`, `[OK] Mart fact_transactions : 318,131 lignes` | **CONFORME** | Aucun | — |
| **EX-05** | Entraînement et évaluation d'au moins un modèle Spark MLlib | `src/models/train_mllib.py`, `src/models/compare.py` | Runs MLflow vérifiés (2026-12-20) : `gbt_mllib` (`test_pr_auc = 0.9833`), `logreg_mllib` (`test_pr_auc = 0.9731`) ; `XGBoost v3` distinct pour la production | **CONFORME** | Aucun | — |
| **EX-06** | Feature engineering sur le cas métier | `src/features/transaction_features.py` | `13` variables partagées batch/streaming + garde anti-fuite (`isFraud` exclu) ; `tests/test_features.py` | **CONFORME** | Aucun | — |
| **EX-07** | Orchestration complète dans un DAG Airflow | `dags/fraudlens_batch.py`, `fraudlens-airflow-webserver` / `scheduler` | `12` tâches chaînées + callback d'échec (`batch_runs` + notif admin) ; `airflow dags list-import-errors` → `No data found` (`0` erreur) | **CONFORME** | Aucun | — |
| **EX-08** | Suivi MLflow | `mlflow.db`, `src/models/select_production.py` | `fraudlens-detector@production` → `version=3`, `run_id=f819745cda354ed0901b9591fced9fd0`, `GET /health/ready` → `production_model: true` | **CONFORME** | Aucun | — |
| **EX-09** | Dashboard métier avec Superset ou équivalent | `src/ui/pages/transactions.py` (`Tendances de fraude`), `src/ui/pages/pilotage.py`, `docs/powerbi/` | UI Streamlit métier opérationnelle (`http://127.0.0.1:8501` → `200`) avec KPIs, graphiques Altair et export CSV Power BI *(Superset non requis car équivalent opérationnel)* | **CONFORME** | Aucun *(kit Power BI prêt en complément si souhaité)* | — |
| **EX-10** | Monitoring temps réel avec Grafana | `docker/grafana/dashboards/fraudlens_pipeline.json`, `fraudlens-grafana` | `GET http://127.0.0.1:3000/api/health` → `200`, rôle lecture seule `fraudlens_grafana`, `6` panneaux SQL (`pipeline_metrics`, `batch_runs`, `drift_reports`) | **CONFORME** | Aucun | — |
| **EX-11** | Catalogue de métadonnées | `src/governance/catalog.py`, `docs/catalog.md`, `src/ui/pages/plateforme.py` | Catalogue automatisé PostgreSQL (`catalog_tables`, `catalog_columns` : `56` tables, `539` colonnes) + page UI `Catalogue des données` *(OpenMetadata non requis)* | **CONFORME** | Aucun | — |
| **EX-12** | Sécurité (authentification, RBAC, moindre privilège) | `src/auth/app.py`, `src/api/app.py`, `docker/postgres/migrations/016..021` | `fraudlens-auth` (`8001`) + `fraudlens-api` (`8000`) `healthy` ; `scrypt`, JWT révocable, `7` rôles PG minimaux, `tests/test_db_roles.py`, `tests/test_auth_service.py`, `tests/test_api.py` | **CONFORME** | Aucun | — |
| **EX-13** | Conformité RGPD | `src/governance/retention.py`, `src/governance/erase.py`, `src/alerts/service.py` | Pseudonymisation HMAC-SHA256 dès Silver, triggers d'immuabilité (`alert_events`, `governance_events`), effacement `ERASURE_HMAC_KEY`, `tests/test_governance.py` | **CONFORME** | Aucun | — |
| **EX-14** | Fiche de proposition (1 page) validée avant développement | `README.md`, `docs/presentation_soutenance.md` | Les éléments de cadrage figurent dans le `README.md`, mais aucune fiche dédiée d'1 page signée/archivée n'est présente dans `docs/` | **PARTIELLEMENT CONFORME** | Pas de fichier `fiche_proposition` d'1 page archivé ni preuve de validation enseignante | **P2** |
| **EX-15** | Répartition explicite des rôles du trinôme | `docs/contribution.md` | Modèle structuré en 3 pôles présent, mais noms (`[Membre 1/2/3 — À compléter]`), pourcentages et signatures vides | **PARTIELLEMENT CONFORME** | Fiche nominative non complétée ; hashes Git anciens | **P0** |
| **EX-16** | Données volumineuses (traitement distribué) + batch + temps réel + faisabilité Docker Compose | `data/raw/paysim.csv` (`6,36 M`), `lakehouse/` (`318 131` tx), `src/models/eval_full_test.py` (`196 601` tx) | `12` conteneurs `healthy` en local ; Bronze `6,36 M` réussi dans `lakehouse_full/` mais Silver `6,36 M` arrêté au timeout `900 s` sur disque Windows | **PARTIELLEMENT CONFORME** | Pipeline complet démontré sur `318 131` tx (échantillon) ; Silver complet `6,36 M` non terminé sur machine locale | **P2** |
| **EX-17** | Architecture Lambda justifiée avec limites & schéma d'architecture | `README.md`, `docs/figures/01_architecture.png`, `docs/questions_jury.md` | Choix Lambda justifié, limites documentées (`double chemin`, `bind-mount Windows`), schéma Mermaid + PNG présent | **CONFORME** | Aucun | — |
| **EX-18** | Couches Bronze, Silver, Gold conformes au médaillon | `lakehouse/bronze`, `silver`, `gold/` | Bronze brut (`ingested_at`, `source`), Silver nettoyée/GX/HMAC, Gold features + cube + scores ; `check_batch` OK (2026-12-20) | **CONFORME** | Aucun | — |
| **EX-19** | Démonstration effective de la réconciliation Lambda (`batch` vs `speed`) | `src/batch/run_batch.py`, `src/batch/check_batch.py`, `src/mart/check_app_mart.py` | `check_batch` (2026-12-20) : `gold/scores_reconciled = 318 131` (`concordant=500`, `discordant=0`). En revanche `check_app_mart` relève un écart temporaire sur `dim_analyst` (`21 != 20`) et `fact_access_log` (`2334 != 2337`) avant le prochain `sync_app_mart` | **PARTIELLEMENT CONFORME** | Réconciliation Gold transactions **OK** ; `app_mart` applicatif désynchronisé de 1 analyste / 3 logs depuis les derniers tests UI | **P1** |
| **EX-20** | Livrable 1 : Dépôt Git (`README`, `docker-compose`, jeu de données / générateur) | `README.md`, `docker-compose.yml`, `data/raw/sample_paysim.csv`, `src/ingestion/producer.py` | `scripts/check_repo.ps1` : `40/40` fichiers, `0` lien cassé, `0` secret dans `git log -p` et `24` images | **CONFORME** | Aucun | — |
| **EX-21** | Livrable 2 : Rapport technique rédigé (15 à 20 pages) | `docs/rapport_plan.md` | Seul un plan de `18` pages en Markdown existe ; aucun rapport rédigé (`.pdf` / `.docx`) n'est présent dans le dépôt | **NON CONFORME** | Document final de 15–20 pages à rédiger/exporter | **P0** |
| **EX-22** | Livrable 3 : Support de soutenance (10 à 15 diapositives) | `docs/soutenance_plan.md`, `docs/presentation_soutenance.md` | Seuls des plans Markdown existent ; aucun diaporama (`.pptx` / `.pdf`) n'est présent | **NON CONFORME** | Jeu de 10–15 diapositives à générer | **P0** |
| **EX-23** | Livrable 4 : Démonstration en direct de la chaîne complète | `scripts/demo.ps1`, `scripts/start.ps1`, `docs/demo_checklist.md` | Tous les services (`postgres`, `kafka`, `debezium-connect`, `api`, `auth`, `ui`, `grafana`, `airflow`, `scoring`, `cdc-job`) sont démarrés et sains | **CONFORME** | Aucun (prêt pour le direct) | — |
| **EX-24** | Livrable 5 : Fiche de contribution individuelle | `docs/contribution.md` | Voir EX-15 : modèle vide non rempli (`[À compléter]`) | **PARTIELLEMENT CONFORME** | À compléter et signer par les 3 membres | **P0** |

---

## 4. Audit détaillé Big Data

- **Ingestion & CDC** : `fraudlens-kafka` (`apache/kafka:3.8.0`) et `fraudlens-connect` (`debezium/connect:3.2`) sont `healthy`. Le connecteur `fraudlens-postgres-cdc` est `RUNNING` (tâche `0` `RUNNING`).
- **Streaming & Bronze/Silver/Gold** : `fraudlens-scoring` et `fraudlens-cdc-job` sont actifs (`Up`). Les 3 couches Delta existent et sont lisibles.
- **Qualité & Cube** : `check_batch` (2026-12-20) confirme `gold/batch_scores` (`318 131` lignes, `0` doublon, `0` PII), `gold/scores_reconciled` (`318 131` lignes, `concordant=500`, `discordant=0`), `Mart cube_kpis` (`68` lignes) et `Mart fact_transactions` (`318 131` lignes).
- **Point d'attention mesuré (2026-12-20)** : `python -m src.mart.check_app_mart` a échoué sur `dim_analyst (21 != 20)` et `fact_access_log (2334 != 2337)` — conséquence normale des opérations UI récentes en attente de la prochaine exécution de `sync_app_mart` (dans le DAG Airflow).
- **Volumétrie** : Le jeu complet `data/raw/paysim.csv` (`6 362 620` lignes) est présent ; la chaîne complète est validée sur `318 131` lignes, Bronze seul sur `6,36 M` (`lakehouse_full/`), et l'inférence de test complète sur `196 601` lignes (`step > 550`).

---

## 5. Audit détaillé ML / MLOps

- **Distinction claire Spark MLlib vs XGBoost production** :
  - `src/models/train_mllib.py` entraîne réellement `GBTClassifier` (`test_pr_auc = 0.9833` sur `complet`) et `LogisticRegression` (`test_pr_auc = 0.9731`) en **Spark MLlib**, satisfaisant l'exigence « au moins un modèle Spark MLlib ».
  - Le modèle déployé en production (`fraudlens-detector@production` `v3`, `run_id=f819745cda354ed0901b9591fced9fd0`) est **XGBoost** (`2.1.1`) avec `13` variables (`compute_transaction_features`), sélectionné pour la latence temps réel et l'explicabilité exacte TreeSHAP (`pred_contribs=True`).
- **MLOps** : `MLflow` (`sqlite:///mlflow.db`) trace tous les runs comparatifs et verrouille `@production v3`. Le DAG `fraudlens_batch` (`12` tâches) ne promeut aucun modèle automatiquement et journalise ses échecs dans `batch_runs` + notifications admin.
- **Dérive** : Evidently (`0.7.23`) est configuré (`src/monitoring/drift_report.py`) avec rapports HTML et table PostgreSQL `drift_reports`.

---

## 6. Audit de la gouvernance et RGPD

- **Catalogue de métadonnées** : `src/governance/catalog.py` scanne Delta Lake et PostgreSQL (`56` tables, `539` colonnes classées), exposé dans `docs/catalog.md` et dans l'interface Admin (`Catalogue des données`). Conformité assurée sans nécessiter OpenMetadata.
- **Sécurité & Privilèges minimaux** : `7` rôles PostgreSQL dédiés (`fraudlens_auth`, `fraudlens_api`, `fraudlens_scoring`, `fraudlens_batch`, `fraudlens_grafana`, `fraudlens_cdc`, `fraudlens_powerbi`), aucun superutilisateur dans les services. Authentification séparée (`8001`), JWT révocable (`revoked_tokens`), persistance navigateur sur `F5`, verrouillage progressif.
- **RGPD** : Pseudonymisation HMAC-SHA256 des comptes dès Silver, déclencheurs d'immuabilité sur les journaux (`alert_events`, `governance_events`), politique de rétention (`retention.py`), effacement pseudonymisé (`ERASURE_HMAC_KEY` dans `erase.py`).

---

## 7. Audit des livrables académiques

| Livrable | Attendu | État réel dans le dépôt | Verdict |
| :--- | :--- | :--- | :---: |
| **1. Dépôt Git** | `README`, `docker-compose`, dataset / générateur | Présents, propres, `scripts/check_repo.ps1` OK | **CONFORME** |
| **2. Rapport technique** | **15 à 20 pages rédigées** | Plan `docs/rapport_plan.md` + figures PNG + résultats, **aucun rapport rédigé** | **NON CONFORME (P0)** |
| **3. Support de soutenance** | **10 à 15 diapositives** | Plans `docs/soutenance_plan.md` & `presentation_soutenance.md`, **aucun `.pptx`/`.pdf`** | **NON CONFORME (P0)** |
| **4. Démonstration en direct** | Chaîne complète de l'ingestion au dashboard | Services actifs, `demo.ps1` + checklist prêts | **CONFORME** |
| **5. Fiche de contribution** | Qui a fait quoi (nominatif) | Modèle `docs/contribution.md` **non rempli** (`[À compléter]`) | **PARTIELLEMENT CONFORME (P0)** |

---

## 8. Écarts classés par priorité

- **P0 — Bloquant pour la remise / soutenance** :
  1. **GAP-01** : Rédiger et exporter le **rapport technique final de 15 à 20 pages** (`.pdf` / `.docx`).
  2. **GAP-02** : Créer le **diaporama de soutenance de 10 à 15 diapositives** (`.pptx` / `.pdf`).
  3. **GAP-03** : Compléter **`docs/contribution.md`** avec les noms réels des 3 membres, leurs tâches exactes, pourcentages, commits actuels et signatures (et corriger la mention obsolète « UI sombre »).
- **P1 — Important avant démonstration** :
  4. **GAP-04** : Resynchroniser `app_mart` (`python -m src.mart.sync_app_mart`) afin que `python -m src.mart.check_app_mart` repasse à `100 % [OK]` (`dim_analyst` et `fact_access_log`).
  5. **GAP-05** : Mettre à jour `docs/conformite_cahier.md` (aligner sur `8` pages Analyste, `12` pages Admin, `157/157` tests).
- **P2 — Amélioration documentaire / scalabilité** :
  6. **GAP-06** : Archiver une **fiche de proposition d'1 page** (`docs/fiche_proposition.md`) résumant la validation initiale du sujet.
  7. **GAP-07** : Documenter explicitement dans le rapport final la limite matérielle Windows sur Silver `6,36 M` (`900 s`) face à l'échantillon `318 131` tx et au test complet `196 601` tx.

---

## 9. Plan de correction détaillé (pour Phase 2 après validation)

| ID | Problème | Correction proposée | Fichiers concernés | Risque | Validation attendue |
| :--- | :--- | :--- | :--- | :---: | :--- |
| **GAP-01** | Rapport 15–20 p. absent | Rédiger le rapport complet structuré selon `docs/rapport_plan.md` en y intégrant `docs/resultats.md` et `docs/figures/*.png`, puis exporter en PDF/DOCX. | `docs/rapport_technique_fraudlens.md` / `.pdf` | Nul | Pagination 15–20 p. vérifiée |
| **GAP-02** | Diaporama 10–15 slides absent | Générer `13` diapositives (`.pptx` / `.pdf`) basées sur `docs/soutenance_plan.md` et les figures générées. | `docs/soutenance_fraudlens.pptx` / `.pdf` | Nul | `10` à `15` slides lisibles |
| **GAP-03** | `docs/contribution.md` vide & obsolète | Renseigner les 3 noms, tâches, commits récents (`git log`) et retirer la mention « UI sombre ». | `docs/contribution.md` | Nul | Revue humaine + `check_repo.ps1` |
| **GAP-04** | `check_app_mart` en écart (`dim_analyst`, `fact_access_log`) | Exécuter `python -m src.mart.sync_app_mart` puis revalider `python -m src.mart.check_app_mart`. | Mart Delta (`lakehouse/gold/app_mart`) | Faible (sync idempotente) | `check_app_mart` exit `0` |
| **GAP-05** | `docs/conformite_cahier.md` désynchronisé | Actualiser les comptages de pages (`8` Analyste / `12` Admin) et tests (`157/157`). | `docs/conformite_cahier.md` | Nul | `scripts/check_repo.ps1` → `[OK GLOBAL]` |
| **GAP-06** | Fiche proposition 1 page absente | Créer `docs/fiche_proposition.md` synthétisant les 6 points de cadrage du §2. | `docs/fiche_proposition.md` | Nul | Vérification des 6 rubriques du §2 |

---

## 10. Verdict final

### **FraudLens est-il conforme à 100 % au cahier des charges officiel de l'enseignante ?**

**NON — pas encore à 100 % à ce jour, mais la plateforme technique est prête.**

- **Techniquement**, FraudLens satisfait **toutes** les exigences majeures du cahier des charges (Kafka + Debezium CDC, Delta Lake Bronze/Silver/Gold, Great Expectations, Cube Spark SQL, Spark MLlib + feature engineering, Airflow, MLflow, dashboard métier Streamlit + Grafana, catalogue de métadonnées, sécurité RBAC et RGPD), en tenant compte de la règle d'équivalence pour Superset et OpenMetadata.
- **Ce qui empêche la conformité à 100 % aujourd'hui** :
  1. Les **3 livrables académiques écrits** manquants ou incomplets : le **rapport technique rédigé de 15 à 20 pages** (`GAP-01`), le **support de soutenance de 10 à 15 diapositives** (`GAP-02`), et la **fiche de contribution nominative complétée** (`GAP-03`).
  2. La **resynchronisation ponctuelle de `app_mart`** (`GAP-04`) pour que `check_app_mart` repasse à `100 % [OK]`, ainsi que l'actualisation de `docs/conformite_cahier.md` (`GAP-05`).
