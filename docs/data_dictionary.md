# Dictionnaire des données — FraudLens Lakehouse & Data Mart v1

Ce document recense l'ensemble des couches Delta Lake du projet FraudLens, du flux brut Kafka jusqu'au Data Mart analytique Gold v1.

---

## 1. Couche Bronze (`lakehouse/bronze/transactions`)

Table immuable conservant les messages bruts consommés depuis le topic Kafka `transactions`.

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `key` | `string` | Clé Kafka du message (éventuellement nulle ou identifiant brut). |
| `value` | `string` | Charge utile JSON brute sérialisée par le producteur. |
| `topic` | `string` | Nom du topic Kafka source (`transactions`). |
| `partition` | `int` | Numéro de partition Kafka. |
| `offset` | `long` | Offset séquentiel du message dans la partition. |
| `timestamp` | `timestamp` | Horodatage Kafka du message. |
| `ingested_at` | `timestamp` | Horodatage d'ingestion dans la couche Bronze. |

---

## 2. Couche Silver (`lakehouse/silver/transactions`) & Quarantaine (`lakehouse/silver/quarantine`)

Données typées, validées via Great Expectations, dédupliquées via `MERGE` Delta sur `transaction_id`, et pseudonymisées par HMAC-SHA256 (`nameOrig` / `nameDest` supprimés).

| Colonne | Type | Description | Gouvernance / Règles |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `long` | Identifiant unique technique de la transaction. | Clé de déduplication `MERGE`. |
| `step` | `int` | Heure simulée PaySim (`1` à `743`). | Sert au découpage chronologique (`<=400`, `<=550`, `>550`). |
| `type` | `string` | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). | Liste fermée validée par GX. |
| `amount` | `double` | Montant de la transaction (`>= 0`, en unités monétaires). | Strictement non nul. |
| `oldbalanceOrg` | `double` | Solde émetteur avant opération (en unités monétaires). | Strictement `>= 0`. |
| `newbalanceOrig` | `double` | Solde émetteur après opération (en unités monétaires). | Strictement `>= 0`. |
| `oldbalanceDest` | `double` | Solde destinataire avant opération (en unités monétaires). | Strictement `>= 0`. |
| `newbalanceDest` | `double` | Solde destinataire après opération (en unités monétaires). | Strictement `>= 0`. |
| `isFraud` | `int` | Vérité terrain fraude (`0` = normale, `1` = fraude). | Variable cible. |
| `isFlaggedFraud` | `int` | Alerte règle historique PaySim (`0` ou `1`). | Règle statique héritée. |
| `produced_at` | `string` | Horodatage ISO-8601 de production Kafka. | Traçabilité flux. |
| `customer_pseudo_id` | `string` | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. | Clé secrète stockée hors lakehouse (RGPD). |
| `counterparty_pseudo_id` | `string` | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameDest`. | Clé secrète stockée hors lakehouse (RGPD). |
| `silver_processed_at` | `timestamp` | Horodatage UTC de traitement Silver. | Audit pipeline. |

*La table de quarantaine (`lakehouse/silver/quarantine`) stocke les rejets bloquants Great Expectations avec le motif de rejet, sans conserver d'identifiants en clair.*

---

## 3. Couche Gold Features (`lakehouse/gold/features`)

Table des variables prédictives calculées sans état (`src/features/transaction_features.py`), sans aucune colonne d'identité ni fuite de données.

| Colonne | Type | Rôle | Formule / Définition |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `long` | Identifiant technique | Clé de jointure / `MERGE`. |
| `step` | `int` | Index temporel | Sert uniquement au découpage chronologique `split_by_step`. |
| `amount` | `double` | Feature (1) | Montant brut de l'opération. |
| `log_amount` | `double` | Feature (2) | $\ln(1 + \text{amount})$. |
| `type_CASH_IN` | `double` | Feature (3) | Indicatrice `1.0` si `type == 'CASH_IN'`, sinon `0.0`. |
| `type_CASH_OUT` | `double` | Feature (4) | Indicatrice `1.0` si `type == 'CASH_OUT'`, sinon `0.0`. |
| `type_DEBIT` | `double` | Feature (5) | Indicatrice `1.0` si `type == 'DEBIT'`, sinon `0.0`. |
| `type_PAYMENT` | `double` | Feature (6) | Indicatrice `1.0` si `type == 'PAYMENT'`, sinon `0.0`. |
| `type_TRANSFER` | `double` | Feature (7) | Indicatrice `1.0` si `type == 'TRANSFER'`, sinon `0.0`. |
| `orig_balance_error` | `double` | Feature (8) | `oldbalanceOrg + amount - newbalanceOrig` (si `CASH_IN`) sinon `oldbalanceOrg - amount - newbalanceOrig`. *(Exclue en A1)*. |
| `dest_balance_error` | `double` | Feature (9) | `oldbalanceDest - amount - newbalanceDest` (si `CASH_IN`) sinon `oldbalanceDest + amount - newbalanceDest`. *(Exclue en A1)*. |
| `amount_to_balance_ratio` | `double` | Feature (10) | `amount / (oldbalanceOrg + 1.0)`. *(Exclue en A1)*. |
| `orig_emptied` | `double` | Feature (11) | `1.0` si `oldbalanceOrg > 0` et `newbalanceOrig == 0`, sinon `0.0`. *(Exclue en A1)*. |
| `dest_balance_zero` | `double` | Feature (12) | `1.0` si `oldbalanceDest == 0` et `newbalanceDest == 0`, sinon `0.0`. *(Exclue en A2)*. |
| `hour_of_day` | `double` | Feature (13) | `step % 24`. |
| `isFraud` | `int` | Cible | `1` si fraude, `0` sinon. |

---

## 4. Couche Gold Data Mart v1 (`lakehouse/gold/mart/`)

Trois tables Delta analytiques construites de façon idempotente par `src/streaming/mart_job.py` et vérifiées par `src/streaming/check_mart.py`.

### 4.1 `hourly_kpis` (`lakehouse/gold/mart/hourly_kpis`)
Grain : `(step, hour_of_day, type)`.

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `step` | `int` | Heure simulée PaySim. |
| `hour_of_day` | `double` | Heure dans la journée (`step % 24`). |
| `type` | `string` | Type de transaction PaySim. |
| `nb_transactions` | `long` | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `long` | Nombre de fraudes confirmées (`isFraud == 1`). |
| `nb_flagged_rule` | `long` | Nombre d'alertes déclenchées par `isFlaggedFraud == 1`. |
| `total_amount` | `double` | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double` | Somme des montants des transactions frauduleuses (en unités monétaires). |
| `avg_amount` | `double` | Montant moyen par transaction (en unités monétaires). |
| `max_amount` | `double` | Montant maximal observé dans le créneau (en unités monétaires). |
| `nb_orig_emptied` | `long` | Nombre de comptes émetteurs vidés (`orig_emptied == 1.0`). |
| `nb_dest_balance_zero` | `long` | Nombre de comptes destinataires à solde nul avant et après. |
| `fraud_rate` | `double` | Taux de fraude (`nb_frauds / nb_transactions`). |

### 4.2 `operation_type_kpis` (`lakehouse/gold/mart/operation_type_kpis`)
Grain : `(tranche_temporelle, type)` — `Train` (`step <= 400`), `Validation` (`400 < step <= 550`), `Test` (`step > 550`).

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `tranche_ordre` | `int` | Ordre chronologique (`1`=Train, `2`=Validation, `3`=Test). |
| `tranche_temporelle` | `string` | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `type` | `string` | Type d'opération PaySim. |
| `nb_transactions` | `long` | Volume total de transactions. |
| `nb_frauds` | `long` | Nombre de fraudes confirmées. |
| `total_amount` | `double` | Volume financier cumulé (en unités monétaires). |
| `fraud_amount` | `double` | Volume financier frauduleux cumulé (en unités monétaires). |
| `nb_orig_emptied` | `long` | Nombre total de vidages de compte émetteur. |
| `nb_orig_emptied_frauds` | `long` | Nombre de fraudes associées à un vidage du compte émetteur. |
| `fraud_rate` | `double` | Taux de fraude (`nb_frauds / nb_transactions`). |
| `avg_fraud_amount` | `double` | Montant moyen d'une fraude en unités monétaires (`fraud_amount / nb_frauds`, `0.0` si aucune fraude). |

### 4.3 `customer_risk_summary` (`lakehouse/gold/mart/customer_risk_summary`)
Grain : `customer_pseudo_id` (RGPD : aucun identifiant en clair).

> **Limite connue (PaySim)** : il y a environ une transaction par client dans PaySim (318 110 clients émetteurs distincts pour 318 131 transactions), donc pas d'historique client longitudinal exploitable sur ce jeu de données ; cette table prépare néanmoins le schéma analytique pour des flux bancaires réels.

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `customer_pseudo_id` | `string` | Identifiant client pseudonymisé (HMAC-SHA256 hexadécimal sur 64 caractères). |
| `nb_transactions` | `long` | Nombre total d'opérations initiées par ce client. |
| `nb_frauds` | `long` | Nombre d'opérations frauduleuses associées. |
| `total_amount` | `double` | Montant total cumulé des opérations (en unités monétaires). |
| `fraud_amount` | `double` | Montant cumulé des opérations frauduleuses (en unités monétaires). |
| `max_amount` | `double` | Montant maximal observé pour ce client (en unités monétaires). |
| `nb_orig_emptied` | `long` | Nombre d'opérations ayant vidé le solde émetteur. |
| `distinct_counterparties` | `long` | Nombre de contreparties distinctes (`counterparty_pseudo_id`). |
| `first_step` | `int` | Premier `step` observé. |
| `last_step` | `int` | Dernier `step` observé. |
| `fraud_rate` | `double` | Proportion de transactions frauduleuses pour ce client. |

---

## 5. Voie rapide — Définitions de latence (`lakehouse/gold/scores` et `alerts`)

Trois mesures de latence distinctes sont suivies pour la voie rapide (`src/streaming/scoring_job.py`, vérifiées par `src/streaming/check_scores.py`) :

| Indicateur | Mesure exacte | Description |
| :--- | :--- | :--- |
| **Latence jusqu'au scoring** | `scored_at - produced_at` | Temps écoulé entre l'émission Kafka (`produced_at`) et le calcul du score + explication en mémoire (`scored_at`). Stockée en millisecondes dans `latency_ms`. |
| **Latence jusqu'à l'alerte** | `alerts.created_at - produced_at` | Temps écoulé entre l'émission Kafka et l'insertion transactionnelle de l'alerte dans PostgreSQL (`alerts`). |
| **Latence jusqu'à Delta** | `(scored_at - produced_at) + delta_commit_ms` | Latence jusqu'au scoring augmentée de la durée mesurée du commit Delta du micro-lot (`_delta_commit_timings.jsonl`). |

> **Limite d'architecture (voie rapide)** : dans `score_micro_batch`, chaque micro-lot exécute séquentiellement l'écriture Delta (`gold/scores`) et l'insertion PostgreSQL (`alerts`), si bien que le micro-lot suivant attend la fin du commit Delta précédent. Le découplage asynchrone des deux écritures (ou un double puits parallèle) constitue une piste d'amélioration future pour réduire la latence sous forte charge.

---

## 6. Couche Batch Lambda & Schéma en étoile (`src/batch/run_batch.py`)

### 6.1 Tables batch (`lakehouse/gold/`)
- `batch_scores` : scoring batch complet de `gold/features` par blocs de 200 000 lignes (`score`, `decision`, `model_version`, `model_alias`, `settings_version`, `label_vrai`, `scored_at_batch`).
- `scores_reconciled` : jointure externe `gold/scores` vs `gold/batch_scores` (`source` ∈ `{'les deux', 'batch seul', 'rapide seul'}`, `score_diff`, `reconcile_status` ∈ `{'concordant', 'discordant', 'non comparable'}`).
- `model_performance` : métriques journalières (fenêtres de 24 steps : `day_index`, `nb_transactions`, `nb_frauds`, `tp`, `fp`, `fn`, `tn`, `precision`, `recall`, `f1`, `pr_auc`, `business_cost_um`, `labels_source`).

### 6.2 Schéma en étoile & Cube Spark SQL (`lakehouse/gold/mart/`)
En complément des 3 tables agrégées v1 conservées (`hourly_kpis`, `operation_type_kpis`, `customer_risk_summary`) :
- `dim_time` (`time_key`, `step`, `day_index`, `hour_of_day`, `tranche_ordre`, `tranche_temporelle`)
- `dim_type` (`type_key`, `type`)
- `dim_decision` (`decision_key`, `decision`)
- `dim_customer` (`customer_key`, `customer_pseudo_id`, `nb_transactions`, `total_amount` — pseudonymisé HMAC-SHA256)
- `fact_transactions` (`transaction_id`, clés étrangères `time_key`, `type_key`, `customer_key`, `decision_key`, mesures `amount`, `score`, `isFraud`, `isFlaggedFraud`, `orig_emptied`, `dest_balance_zero`)
- `cube_kpis` : cube multidimensionnel calculé via Spark SQL `GROUP BY CUBE(type, tranche_temporelle, decision)` (colonnes `grp_type`, `grp_tranche`, `grp_decision`, `nb_transactions`, `nb_frauds`, `total_amount`, `fraud_amount` en unités monétaires).

### 6.3 Exécution driver vs distribuée et passage à l'échelle (6,3 millions de lignes)
- **Validation qualité Silver hybride (`silver_job.py --gx-sample-size N`)** :
  - **Compromis documenté** : la validation pandas ligne à ligne via Great Expectations et boucle Python est trop lente à l'échelle de `6,36 millions` de lignes. Avec `--gx-sample-size 10000`, **100 % des règles bloquantes** de `silver_expectations.json` (non-nullité, type autorisé, `amount >= 0`, `step >= 1`, `isFraud IN (0,1)`, déduplication sur `transaction_id`, taux d'incohérence de solde par type) sont vérifiées de façon **déterministe en Spark SQL** sur **toutes** les lignes et pseudonymisées nativement en Spark SQL (`HMAC-SHA256` RFC 2104 sans worker Python), tandis que **Great Expectations** s'exécute sur un échantillon borné (`10 000` lignes/lot) pour le rapport d'audit JSON.
- **Scoring batch (`step_score`)** : découpe `gold/features` par plages dynamiques de `step` (<= `200 000` lignes par bloc, sans `Window` global sur une seule partition) et écrit directement chaque bloc scoré par XGBoost `@production` vers `gold/batch_scores` (sans `pd.concat` en RAM driver).
- **Évaluation (`step_evaluate`)** : agrège TP/FP/FN/TN et coûts métier côté **Spark SQL** par `day_index` et par période, ne collectant que 3 colonnes compactes (`day_index`, `score`, `effective_label`) pour PR-AUC/ROC-AUC exactes.
- **Entraînement Spark MLlib (`src/models/train_mllib.py`)** : exécuté de façon **distribuée sur les exécuteurs Spark** (`VectorAssembler`, `LogisticRegression`, `GBTClassifier` avec `weightCol`, extraction des probabilités via `vector_to_array` sans UDF Python).

### 6.4 Limite du réentraînement (`step_retrain`)
- **Champion (`staging-a1`)** : entraîné sur `step <= 400`, seuils calibrés sur `401..550`.
- **Challenger** : entraîné sur `step <= 450` (voit les étiquettes `401..450`), seuils calibrés sur la validation réservée `451..550` (>= 30 fraudes requises).
- **Limite connue** : les étiquettes sont simulées (`isFraud` PaySim + verdicts analystes) et la comparaison champion contre challenger porte sur `117` fraudes de test (`step > 550`), ce qui limite la puissance statistique des différences observées.

---

## 7. Data Marts applicatifs (`lakehouse/gold/mart/`, `src/mart/sync_app_mart.py`)

Synchronisation incrémentale et idempotente (`MERGE` Delta Lake + filigrane par table dans `_app_watermarks.json`) depuis PostgreSQL, vérifiée par `src/mart/check_app_mart.py`.

> **Remplacement prévu par Debezium** : cette synchronisation batch/incrémentale est une solution transitoire ; elle sera remplacée par un connecteur CDC **Debezium** exploitant le journal WAL PostgreSQL (`wal_level=logical`) vers Kafka puis Delta Lake.

| Table Delta | Grain | Colonnes principales | Source PostgreSQL & filigrane |
| :--- | :--- | :--- | :--- |
| `bronze/cdc/events` | Événement WAL Kafka (`topic`, `partition`, `offset`) | `key`, `value` (enveloppe JSON Debezium `op`/`before`/`after`/`source`), `topic`, `partition`, `offset`, `kafka_timestamp`, `ingestion_timestamp`, `ingestion_date`, `table_name` *(partitionné par `table_name`)* | Flux Kafka Connect Debezium (`fraudlens_cdc.public.*`, 5 tables applicatives hors `analysts`) |
| `dim_analyst` | `analyst_id` | `analyst_id`, `role`, `active`, `created_at` *(JAMAIS `login`, `password_hash`, `failed_attempts` ni `locked_until`)* | `analysts` (`MERGE` sur `analyst_id`, hors CDC) |
| `fact_alerts` | `alert_id` | `alert_id`, `transaction_id`, `customer_pseudo_id`, `type`, `amount`, `score`, `decision`, `status`, `priority`, `analyst_id`, `verdict`, `verdict_at`, `model_version`, `settings_version`, `escalated`, `produced_at`, `scored_at`, `created_at`, `updated_at` | `alerts` via Debezium CDC (`cdc_bronze_job.py`, secours `sync_app_mart.py`) + jointure `analysts` |
| `fact_alert_events` | `event_id` | `event_id`, `alert_id`, `old_status`, `new_status`, `analyst_id`, `source`, `created_at` | `alert_events` via Debezium CDC (`cdc_bronze_job.py`, secours `sync_app_mart.py`) |
| `fact_escalations` | `escalation_id` | `escalation_id`, `alert_id`, `reported_by`, `reason`, `status`, `handled_by`, `admin_decision`, `created_at`, `handled_at`, `updated_at` | `escalations` via Debezium CDC (`cdc_bronze_job.py`, secours `sync_app_mart.py`) |
| `fact_escalation_events` | `event_id` | `event_id`, `escalation_id`, `actor_analyst_id`, `action`, `old_status`, `new_status`, `created_at` | `escalation_events` via Debezium CDC (`cdc_bronze_job.py`, secours `sync_app_mart.py`) |
| `fact_notifications` | `notification_id` | `notification_id`, `recipient_analyst_id`, `escalation_id`, `type`, `created_at`, `read_at` | `notifications` via Debezium CDC (`cdc_bronze_job.py`, secours `sync_app_mart.py`) |
| `fact_access_log` | `log_id` | `log_id`, `analyst_id`, `action`, `resource`, `result`, `created_at` | `access_log` (`log_id > filigrane`, hors CDC) |
| `agg_analyst_activity` | `(analyst_id, activity_day)` | `analyst_id`, `activity_day`, `traitees`, `confirmees`, `rejetees`, `delai_moyen_s` | Agrégat `alerts` + `alert_events` |
| `agg_escalations_daily` | `escalation_day` | `escalation_day`, `nb_escalations`, `fraude_confirmee`, `signalement_manuel`, `traitees`, `en_attente` | Agrégat `escalations` |

> [!NOTE]
> Les 5 tables métier transactionnelles (`alerts`, `alert_events`, `escalations`, `escalation_events`, `notifications`) sont capturées en streaming logique (`wal_level=logical`) par Debezium (`fraudlens-postgres-cdc`) vers `lakehouse/bronze/cdc/events` puis reconstruites (dernière version par clé et suppressions `op='d'`) par `src/streaming/cdc_bronze_job.py`. `src/mart/sync_app_mart.py` reste disponible en secours et synchronise `dim_analyst` (sans PII) et `fact_access_log`.

> [!WARNING]
> **Données personnelles dans les commentaires libres (RGPD)** : les champs de texte libre saisis côté application (`alerts.comment`, `alert_events.comment`, `escalations.comment`, `escalations.admin_comment`, `escalation_events.comment`) peuvent accidentellement contenir des données personnelles. Ils ne sont **jamais** projetés dans les tables Delta `fact_*` du data mart, un avertissement explicite s'affiche dans l'interface Streamlit (*« ne saisissez aucun identifiant ou nom »*), et ces champs seront inclus dans la procédure d'effacement / anonymisation de l'étape D (`src/governance/erase.py`).

---

## 8. Restitution BI (`mart.*` PostgreSQL) & Supervision Grafana (`pipeline_metrics`)

- **`src/mart/export_mart_to_postgres.py`** : exporte de façon idempotente vers le schéma PostgreSQL `mart` les tables agrégées (`hourly_kpis`, `operation_type_kpis`, `customer_risk_summary`, `cube_kpis`, `agg_analyst_activity`, `agg_escalations_daily`), les dimensions (`dim_time`, `dim_type`, `dim_customer`, `dim_decision`, `dim_analyst`), `model_performance`, `fact_alerts` et un échantillon borné de `fact_transactions` (`--fact-limit`, défaut `10 000`), sans aucun identifiant client en clair ni donnée secrète.
- **`pipeline_metrics`** (migration `012_create_pipeline_metrics.sql`) : alimentée à chaque micro-lot par `src/streaming/scoring_job.py` (`rows_scored`, `alerts_created`, `spark_ms`, `explain_ms`, `pg_ms`, `delta_ms`, `total_ms`, `throughput_tps`, `alert_latency_median_ms`, `alert_latency_p95_ms`, `kafka_lag`).
- **Grafana (`docker/grafana/`)** : connecté à `postgres:5432` (schémas `public` et `mart`) via provisioning sans secret, affichant débit, latence jusqu'à l'alerte, retard Kafka, alertes, état du DAG (`batch_runs`) et dérive (`drift_reports`).

---

## 9. Gouvernance RGPD & Catalogue léger (`src/governance/`)

> **OpenMetadata non déployé** : dans cet environnement local, le catalogue léger est généré automatiquement en Python (`src/governance/catalog.py`) dans les tables PostgreSQL `catalog_tables` / `catalog_columns` et dans [`docs/catalog.md`](file:///C:/Users/USER/Downloads/RedFlag/docs/catalog.md).

- **Catalogue léger (`src/governance/catalog.py`)** :
  - Inventorie automatiquement toutes les tables Delta Lake (`lakehouse/`) et PostgreSQL (`public` et `mart`), mesure les volumes et dernières mises à jour, documente le lignage (`Bronze -> Silver -> Gold -> Mart -> BI`) et classe chaque colonne en `personnelle`, `pseudonymisée` ou `non personnelle`.
- **Rétention RGPD (`src/governance/retention.py`)** :
  - Lit `RETENTION_BRONZE_DAYS`, `RETENTION_CDC_BRONZE_DAYS`, `RETENTION_QUARANTINE_DAYS`, `RETENTION_REPORTS_DAYS` et `RETENTION_VACUUM_HOURS` depuis `.env` (jamais codées en dur).
  - Mode **DRY-RUN par défaut** ; `--apply` supprime les lignes expirées, exécute `VACUUM` sur Delta Lake (`bronze/transactions`, `bronze/cdc/events`, `silver/quarantine`), purge les anciens rapports HTML/JSON et journalise l'exécution dans `governance_events` (table immuable, aucune donnée personnelle).
- **Effacement client (`src/governance/erase.py`)** :
  - `python -m src.governance.erase --customer-id <ID>` recalcule le pseudonyme HMAC sans jamais l'afficher ni le journaliser, supprime physiquement (+ `VACUUM`) les données correspondantes dans Delta Bronze (`value` JSON `nameOrig`/`nameDest`), Bronze CDC brut (`alerts`, `alert_events`, `escalations`, `notifications`), Silver, Gold (`features`, `scores`, `batch_scores`, `scores_reconciled`), Gold Mart et PostgreSQL `mart.*`.
  - Anonymise `alerts.customer_pseudo_id` (`ERASED_RGPD:<hash[:12]>`) ainsi que les commentaires libres `alerts.comment`, `escalations.comment` et `escalations.admin_comment`.
  - **Fondement juridique et limites documentées** : la prévention et la détection de la fraude financière justifient une conservation limitée et une piste d'audit non répudiable ; les journaux immuables `alert_events` et `escalation_events` (protégés contre `UPDATE`/`DELETE` par déclencheur SQL) restent intacts côté PostgreSQL, et `governance_events` conserve uniquement l'empreinte SHA-256 (`target_hash`) de la demande d'effacement.
