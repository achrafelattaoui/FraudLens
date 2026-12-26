# Présentation technique de soutenance — FraudLens

---

## 1. Contexte et problématique
Les plateformes de paiement et de mobile money traitent des volumes élevés de transactions où les fraudes représentent une minorité critique (`0,129 %` dans PaySim, soit `8 213` fraudes sur `6 362 620` transactions). Une détection purement manuelle est impossible, tandis qu'une règle statique génère soit trop de fausses alertes, soit des pertes financières importantes.

**Problématique** : comment détecter les transactions frauduleuses en **quasi temps réel** par micro-lots, expliquer chaque alerte à un analyste sans exposer de données personnelles en clair, tout en conservant une couche batch analytique et une gouvernance RGPD complète ?

---

## 2. Objectifs de FraudLens
1. **Détecter** les transactions suspectes via un pipeline streaming Kafka + Spark + XGBoost (`@production`) avec seuils à 3 niveaux (`laisser passer`, `vérifier`, `bloquer simulé`).
2. **Expliquer** chaque alerte avec les 3 principaux facteurs TreeSHAP (mention obligatoire : *contributions du modèle, pas une preuve de fraude*).
3. **Séparer** strictement les responsabilités Analyste (`9` pages) et Administrateur (`16` pages) via RBAC serveur et interface.
4. **Garantir** la traçabilité, la réconciliation Lambda (voie rapide vs voie batch), le suivi de dérive et la conformité RGPD (pseudonymisation HMAC, rétention, effacement, journaux immuables).

---

## 3. Architecture globale (Lambda + Médaillon + Micro-services)
- **Ingestion** : Producteur Kafka (`src/ingestion/producer.py`) vers `transactions_live` (`3` partitions).
- **Voie rapide (Speed Layer)** : `fraudlens-scoring` (`src/streaming/scoring_job.py`) score chaque micro-lot, écrit d'abord les alertes dans **PostgreSQL** (`alerts`, `alert_events`), puis commit dans **Delta Lake** (`lakehouse/gold/scores`).
- **Voie batch & Réconciliation (Batch Layer)** : Airflow (`dags/fraudlens_batch.py`, `12` tâches) exécute `bronze_job` → `silver_job` (pseudonymisation HMAC + Great Expectations) → `features_job` → `batch_score` → `reconcile` (`gold/scores_reconciled`) → `evaluate` → `drift_report` (Evidently) → `retrain` → `mart` (schéma en étoile).
- **CDC** : Debezium (`fraudlens-connect`) + `fraudlens-cdc-job` synchronisent les changements PostgreSQL vers le data mart applicatif.
- **Restitution & Sécurité** : Micro-service Auth (`127.0.0.1:8001`), API métier (`127.0.0.1:8000`), Interface Streamlit (`127.0.0.1:8501`), Grafana (`127.0.0.1:3000`, thème clair) et kit Power BI Desktop (`docs/powerbi/`).

---

## 4. Rôle des composants techniques
| Composant | Rôle dans FraudLens |
| :--- | :--- |
| **Apache Kafka** | Bus d'événements (`transactions_live` pour la production PaySim, `transactions_bench_cardhistory` isolé pour les benchmarks). |
| **Apache Spark + Delta Lake** | Traitement distribué en micro-lots et en batch, stockage ACID Bronze / Silver / Gold / Marts avec écritures idempotentes (`txnAppId` / `txnVersion`) et `coalesce(1)`. |
| **PostgreSQL** | Base opérationnelle transactionnelle (`alerts`, `escalations`, `notifications`, `analysts`, `access_log`, `model_settings`, `pipeline_metrics`) protégée par `7` rôles à privilèges minimaux. |
| **MLflow** | Suivi des expériences (`fraudlens`), registre de modèles (`fraudlens-detector`) et verrouillage automatique de l'alias unique `@production`. |
| **Evidently & Grafana** | Détection de dérive de données/scores (`drift_reports`) et supervision temps réel des débits, latences et retards Kafka. |

---

## 5. Fonctionnement du modèle XGBoost (`@production v3`)
- **Sélection automatique** : `fraudlens-detector@production` (`v3`, `run_id = f819745cda354ed0901b9591fced9fd0`, `13` variables PaySim).
- **Seuils opérationnels (`model_settings v2`)** : seuil bas `0.00040304` (`vérifier`), seuil haut `0.80052622` (`bloquer simulé`).
- **Pourquoi XGBoost en production plutôt que Spark MLlib `GBTClassifier`** : inférence driver en `~11–34 ms` par micro-lot et explicabilité exacte TreeSHAP (`pred_contribs`, écart max `~1e-8`) contre une latence Spark MLlib plus lourde sur petits lots streaming.
- **Performances mesurées** :
  - Échantillon test (`step > 550`, `117` fraudes) : `PR-AUC = 0,9832` (IC 95 % `[0,9569 ; 1,0000]`), rappel `0,9829`, précision `1,0000`.
  - PaySim complet test (`step > 550`, `196 601` tx, `2 148` fraudes) : `PR-AUC = 0,9954`, `0,00` unité monétaire manquée vs `547,72 M` pour la règle simple exacte.

---

## 6. Pipeline de détection par micro-lots
1. Réception JSON depuis `transactions_live` (`maxOffsetsPerTrigger = 2000`).
2. Validation légère, pseudonymisation HMAC (`nameOrig`, `nameDest`) et suppression des identifiants en clair.
3. Calcul des `13` variables partagées (`compute_transaction_features`).
4. Inférence XGBoost `@production`, attribution de la décision et calcul TreeSHAP (`3` principaux facteurs de risque).
5. Insertion idempotente dans PostgreSQL `alerts` **avant** le commit Delta (`coalesce(1)` + `snapshotPartitions=4`).

---

## 7. Fonctionnalités Analyste et Administrateur ([docs/menu.md](menu.md))
- **Espace Analyste (`4` sections, `8` pages)** : `FRAUDE` (*Mes alertes*, *Mes signalements*), `TRANSACTIONS` (*Explorer les transactions*, *Tendances de fraude*), `MODÈLE` (*Comprendre le modèle*, *Banc d'essai*), `MON ESPACE` (*Mon activité*, *Mon compte*).
- **Espace Administrateur (`6` sections, `12` pages)** : `SUPERVISION` (*Pilotage*, *État du système*), `FRAUDE` (*Fraudes signalées (N)*, *Toutes les alertes*), `TRANSACTIONS` (*Explorer les transactions*, *Gestion des données*), `ÉQUIPE` (*Utilisateurs*, *Demandes d'inscription (N)*, *Activité de l'équipe*), `GOUVERNANCE` (*Sécurité et journaux*, *Catalogue des données*), `MON ESPACE` (*Mon compte*).

---

## 8. Sécurité et contrôle d'accès RBAC
- **Authentification séparée (`fraudlens-auth`, `8001`)** : hachage `scrypt`, JWT courte durée avec `jti` révocable (`revoked_tokens`), verrouillage progressif après 5 échecs, réauthentification requise pour les actions admin sensibles.
- **RBAC strict** : vérification double (menu `st.navigation` disjoint + refus HTTP `403` côté serveur + `404` sur alerte d'un autre analyste).
- **Moindre privilège PostgreSQL** : `7` rôles dédiés (`fraudlens_auth`, `fraudlens_api`, `fraudlens_scoring`, `fraudlens_batch`, `fraudlens_grafana`, `fraudlens_cdc`, `fraudlens_powerbi`), aucun superutilisateur.
- **RGPD** : pseudonymisation HMAC, avertissement sur les champs libres, rétention `DRY-RUN` par défaut, effacement avec empreinte `HMAC-SHA256` (`ERASURE_HMAC_KEY`).

---

## 9. Résultats des tests et benchmarks
- **Suite rapide (`pytest -m "not slow"`)** : **`147 passed, 10 deselected`** (`503,88 s`), incluant `22` tests UI `AppTest` (couvrant les `20` pages et le non-recalcul hors `metrics.py`), `tests/test_api.py`, `tests/test_auth_service.py`, `tests/test_db_roles.py`, `tests/test_security_and_perf.py`.
- **Audit dépôt (`scripts/check_repo.ps1`)** : **`[OK GLOBAL]`** (`20` docs Markdown valides, `0` secret dans `git log -p` et `docker inspect`, `0` erreur `ruff`).
- **Charge soutenue PaySim (`10 min 16 s`, `10 500` tx à `17,0 msg/s`)** : `100 %` scorées (`19,47 tx/s` médiane), `kafka_lag` final `0`, latence alerte `p50 = 8,74 s` / `p95 = 9,66 s`, RAM Spark `1,935 GiB`.
- **Benchmark technique CardHistory-Fraud (`100 000` tx à `350,1 msg/s`)** : `100 %` scorées en `799,4 s`, débit médian **`148,15 tx/s`** (pic `214,39 tx/s`), `kafka_lag` final `0`, RAM Spark `2,13 GiB` (`13,8 %`). *(0 alerte car le dataset carte ne contient pas les soldes PaySim — flux désormais strictement isolé sur `transactions_bench_cardhistory` et `--benchmark-mode`.)*

---

### 10. Limites actuelles et perspectives d'amélioration
- **Limites assumées** : PaySim est un simulateur (`117` fraudes en test échantillon, `2 148` en test complet) ; les étiquettes tardives en batch sont simulées ; le bind-mount Windows ralentit les commits Delta (`~6,1 s` avec `coalesce(1)` vs `~2,7 s` sur `ext4` Linux) ; Superset et OpenMetadata ne sont pas déployés en conteneur sur cette machine (remplacés par Grafana, Power BI Desktop et le catalogue léger).
- **Perspectives** : déploiement sur stockage Linux natif (`ext4`), découplage asynchrone du commit Delta après écriture PostgreSQL, authentification TOTP 2FA, et entraînement éventuel d'un modèle carte dédié dans `src/experimental/cardhistory/`.
