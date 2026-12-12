# Catalogue léger des données — FraudLens

> [!NOTE]
> **OpenMetadata n'est pas déployé** dans cette infrastructure (contrainte de ressources locales). Ce catalogue est généré automatiquement par [catalog.py](file:///C:/Users/USER/Downloads/RedFlag/src/governance/catalog.py) à partir des schémas réels Delta Lake et PostgreSQL et du dictionnaire [data_dictionary.md](file:///C:/Users/USER/Downloads/RedFlag/docs/data_dictionary.md).

Dernière génération UTC : `2026-12-11 15:21:36` — **56 tables**, **539 colonnes**.

## 1. Inventaire des tables et lignage

| Table | Stockage | Couche | Lignes | Dernière MÀJ | Amont | Aval |
| :--- | :--- | :--- | ---: | :--- | :--- | :--- |
| `delta.bronze.transactions` | delta | bronze | 318,131 | 2026-12-09 21:30 | Kafka topic `transactions` | Silver (`silver.transactions`, `silver.quarantine`) |
| `delta.bronze.cdc_events` | delta | bronze | 179 | 2026-12-10 11:44 | PostgreSQL WAL via Debezium (`fraudlens_cdc.public.*`) | Gold Mart (`mart.fact_*`) |
| `delta.silver.transactions` | delta | silver | 318,131 | 2026-12-03 11:16 | Bronze (`bronze.transactions`) + Great Expectations | Gold Features (`gold.features`), Mart v1 (`hourly_kpis`, `operation_type_kpis`, `customer_risk_summary`) |
| `delta.gold.features` | delta | gold | 318,131 | 2026-12-03 11:20 | Silver (`silver.transactions`) | Entraînement ML, Batch Scoring (`gold.batch_scores`), Étoile Mart (`mart.fact_transactions`), Drift (`drift_reports`) |
| `delta.gold.scores` | delta | gold | 11,330 | 2026-12-10 22:18 | Kafka `transactions_live` via `scoring_job.py` | Réconciliation Lambda (`gold.scores_reconciled`), Alertes PostgreSQL |
| `delta.gold.batch_scores` | delta | gold | 318,131 | 2026-12-09 22:49 | Gold Features (`gold.features`) via `run_batch.py` | Réconciliation (`gold.scores_reconciled`), Évaluation (`gold.model_performance`), Étoile Mart (`mart.fact_transactions`), Drift |
| `delta.gold.scores_reconciled` | delta | gold | 318,131 | 2026-12-09 22:51 | Gold Scores (rapide) + Gold Batch Scores | Contrôle cohérence Lambda (`check_batch.py`) |
| `delta.gold.model_performance` | delta | gold | 31 | 2026-12-09 22:52 | Gold Batch Scores + étiquettes simulées | PostgreSQL `mart.model_performance`, UI Admin & BI |
| `delta.mart.agg_analyst_activity` | delta | mart | 1 | 2026-12-10 11:47 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.agg_analyst_activity -> Tableaux de bord BI |
| `delta.mart.agg_escalations_daily` | delta | mart | 1 | 2026-12-10 11:48 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.agg_escalations_daily -> Tableaux de bord BI |
| `delta.mart.cube_kpis` | delta | mart | 71 | 2026-12-09 22:57 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.cube_kpis -> Tableaux de bord BI |
| `delta.mart.customer_risk_summary` | delta | mart | 318,110 | 2026-12-09 22:55 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.customer_risk_summary -> Tableaux de bord BI |
| `delta.mart.dim_analyst` | delta | mart | 5 | 2026-12-10 11:45 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.dim_analyst -> Tableaux de bord BI |
| `delta.mart.dim_customer` | delta | mart | 318,110 | 2026-12-09 22:56 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.dim_customer -> Tableaux de bord BI |
| `delta.mart.dim_decision` | delta | mart | 3 | 2026-12-09 22:56 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.dim_decision -> Tableaux de bord BI |
| `delta.mart.dim_time` | delta | mart | 609 | 2026-12-09 22:56 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.dim_time -> Tableaux de bord BI |
| `delta.mart.dim_type` | delta | mart | 5 | 2026-12-09 22:56 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.dim_type -> Tableaux de bord BI |
| `delta.mart.fact_access_log` | delta | mart | 108 | 2026-12-10 11:46 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.fact_access_log -> Tableaux de bord BI |
| `delta.mart.fact_alert_events` | delta | mart | 86 | 2026-12-10 11:47 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.fact_alert_events -> Tableaux de bord BI |
| `delta.mart.fact_alerts` | delta | mart | 78 | 2026-12-10 11:46 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.fact_alerts -> Tableaux de bord BI |
| `delta.mart.fact_escalation_events` | delta | mart | 3 | 2026-12-10 09:56 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.fact_escalation_events -> Tableaux de bord BI |
| `delta.mart.fact_escalations` | delta | mart | 1 | 2026-12-10 09:56 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.fact_escalations -> Tableaux de bord BI |
| `delta.mart.fact_notifications` | delta | mart | 5 | 2026-12-10 09:57 | PostgreSQL WAL -> Debezium -> delta.bronze.cdc_events | PostgreSQL mart.fact_notifications -> Tableaux de bord BI |
| `delta.mart.fact_transactions` | delta | mart | 318,131 | 2026-12-09 22:56 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.fact_transactions -> Tableaux de bord BI |
| `delta.mart.hourly_kpis` | delta | mart | 2,153 | 2026-12-09 22:55 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.hourly_kpis -> Tableaux de bord BI |
| `delta.mart.operation_type_kpis` | delta | mart | 15 | 2026-12-09 22:55 | delta.silver.transactions + delta.gold.features + delta.gold.batch_scores | PostgreSQL mart.operation_type_kpis -> Tableaux de bord BI |
| `pg.public.access_log` | postgresql | operationnel | 132 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.alert_events` | postgresql | operationnel | 145 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.alerts` | postgresql | operationnel | 145 | 2026-12-11 15:21 | scoring_job.py / API FastAPI | Debezium CDC -> delta.mart.fact_alerts & Grafana |
| `pg.public.analysts` | postgresql | operationnel | 5 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.batch_runs` | postgresql | operationnel | 39 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.catalog_columns` | postgresql | operationnel | 0 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.catalog_tables` | postgresql | operationnel | 0 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.drift_reports` | postgresql | operationnel | 4 | 2026-12-11 15:21 | drift_report.py (Evidently) | UI Admin & Grafana |
| `pg.public.escalation_events` | postgresql | operationnel | 0 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.escalations` | postgresql | operationnel | 0 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.governance_events` | postgresql | operationnel | 0 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.model_decisions` | postgresql | operationnel | 2 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.model_settings` | postgresql | operationnel | 2 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.notifications` | postgresql | operationnel | 0 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.public.pipeline_metrics` | postgresql | operationnel | 22 | 2026-12-11 15:21 | scoring_job.py (par micro-lot) | Grafana (FraudLens - Supervision Pipeline) |
| `pg.public.schema_migrations` | postgresql | operationnel | 14 | 2026-12-11 15:21 | Couche applicative / Orchestration | Audit interne / API / Grafana |
| `pg.mart.agg_analyst_activity` | postgresql | mart | 1 | 2026-12-11 15:21 | delta.mart.agg_analyst_activity (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.agg_escalations_daily` | postgresql | mart | 1 | 2026-12-11 15:21 | delta.mart.agg_escalations_daily (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.cube_kpis` | postgresql | mart | 71 | 2026-12-11 15:21 | delta.mart.cube_kpis (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.customer_risk_summary` | postgresql | mart | 10,000 | 2026-12-11 15:21 | delta.mart.customer_risk_summary (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.dim_analyst` | postgresql | mart | 5 | 2026-12-11 15:21 | delta.mart.dim_analyst (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.dim_customer` | postgresql | mart | 10,000 | 2026-12-11 15:21 | delta.mart.dim_customer (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.dim_decision` | postgresql | mart | 3 | 2026-12-11 15:21 | delta.mart.dim_decision (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.dim_time` | postgresql | mart | 609 | 2026-12-11 15:21 | delta.mart.dim_time (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.dim_type` | postgresql | mart | 5 | 2026-12-11 15:21 | delta.mart.dim_type (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.fact_alerts` | postgresql | mart | 78 | 2026-12-11 15:21 | delta.mart.fact_alerts (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.fact_transactions` | postgresql | mart | 10,000 | 2026-12-11 15:21 | delta.mart.fact_transactions (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.hourly_kpis` | postgresql | mart | 2,153 | 2026-12-11 15:21 | delta.mart.hourly_kpis (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.model_performance` | postgresql | mart | 31 | 2026-12-11 15:21 | delta.mart.model_performance (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |
| `pg.mart.operation_type_kpis` | postgresql | mart | 15 | 2026-12-11 15:21 | delta.mart.operation_type_kpis (export_mart_to_postgres.py) | Page BI Streamlit / Grafana / Modèle Superset |

## 2. Classification RGPD des colonnes

### `delta.bronze.transactions` (`318,131` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `key` | `string` | **personnelle** | Clé Kafka du message (éventuellement nulle ou identifiant brut). |
| `value` | `string` | **personnelle** | Charge utile JSON brute sérialisée par le producteur. |
| `topic` | `string` | **non personnelle** | Nom du topic Kafka source (`transactions`). |
| `partition` | `int` | **non personnelle** | Numéro de partition Kafka. |
| `offset` | `bigint` | **non personnelle** | Offset séquentiel du message dans la partition. |
| `kafka_timestamp` | `timestamp` | **non personnelle** | — |
| `timestampType` | `int` | **non personnelle** | — |
| `ingestion_timestamp` | `timestamp` | **non personnelle** | — |
| `source` | `string` | **non personnelle** | — |
| `ingestion_date` | `date` | **non personnelle** | — |

### `delta.bronze.cdc_events` (`179` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `key` | `string` | **personnelle** | Clé Kafka du message (éventuellement nulle ou identifiant brut). |
| `value` | `string` | **personnelle** | Charge utile JSON brute sérialisée par le producteur. |
| `topic` | `string` | **non personnelle** | Nom du topic Kafka source (`transactions`). |
| `partition` | `int` | **non personnelle** | Numéro de partition Kafka. |
| `offset` | `bigint` | **non personnelle** | Offset séquentiel du message dans la partition. |
| `kafka_timestamp` | `timestamp` | **non personnelle** | — |
| `table_name` | `string` | **non personnelle** | — |
| `ingestion_timestamp` | `timestamp` | **non personnelle** | — |
| `ingestion_date` | `date` | **non personnelle** | — |

### `delta.silver.transactions` (`318,131` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `amount` | `double` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `oldbalanceOrg` | `double` | **non personnelle** | Solde émetteur avant opération (en unités monétaires). |
| `newbalanceOrig` | `double` | **non personnelle** | Solde émetteur après opération (en unités monétaires). |
| `oldbalanceDest` | `double` | **non personnelle** | Solde destinataire avant opération (en unités monétaires). |
| `newbalanceDest` | `double` | **non personnelle** | Solde destinataire après opération (en unités monétaires). |
| `isFraud` | `bigint` | **non personnelle** | Vérité terrain fraude (`0` = normale, `1` = fraude). |
| `isFlaggedFraud` | `bigint` | **non personnelle** | Alerte règle historique PaySim (`0` ou `1`). |
| `produced_at` | `timestamp` | **non personnelle** | Horodatage ISO-8601 de production Kafka. |
| `customer_pseudo_id` | `string` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `counterparty_pseudo_id` | `string` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameDest`. |
| `silver_processed_at` | `timestamp` | **non personnelle** | Horodatage UTC de traitement Silver. |

### `delta.gold.features` (`318,131` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `amount` | `double` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `log_amount` | `double` | **non personnelle** | Feature (2) |
| `type_CASH_IN` | `double` | **non personnelle** | Feature (3) |
| `type_CASH_OUT` | `double` | **non personnelle** | Feature (4) |
| `type_DEBIT` | `double` | **non personnelle** | Feature (5) |
| `type_PAYMENT` | `double` | **non personnelle** | Feature (6) |
| `type_TRANSFER` | `double` | **non personnelle** | Feature (7) |
| `orig_balance_error` | `double` | **non personnelle** | Feature (8) |
| `dest_balance_error` | `double` | **non personnelle** | Feature (9) |
| `amount_to_balance_ratio` | `double` | **non personnelle** | Feature (10) |
| `orig_emptied` | `double` | **non personnelle** | Feature (11) |
| `dest_balance_zero` | `double` | **non personnelle** | Feature (12) |
| `hour_of_day` | `int` | **non personnelle** | Feature (13) |
| `isFraud` | `bigint` | **non personnelle** | Vérité terrain fraude (`0` = normale, `1` = fraude). |

### `delta.gold.scores` (`11,330` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `step` | `int` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `amount` | `double` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `customer_pseudo_id` | `string` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `score` | `double` | **non personnelle** | — |
| `decision` | `string` | **non personnelle** | — |
| `model_version` | `string` | **non personnelle** | — |
| `model_alias` | `string` | **non personnelle** | — |
| `produced_at` | `timestamp` | **non personnelle** | Horodatage ISO-8601 de production Kafka. |
| `scored_at` | `timestamp` | **non personnelle** | — |
| `latency_ms` | `double` | **non personnelle** | — |
| `label_vrai` | `int` | **non personnelle** | — |
| `settings_version` | `int` | **non personnelle** | — |
| `job_started_at` | `timestamp` | **non personnelle** | — |

### `delta.gold.batch_scores` (`318,131` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `amount` | `double` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `customer_pseudo_id` | `string` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `score` | `double` | **non personnelle** | — |
| `decision` | `string` | **non personnelle** | — |
| `model_version` | `string` | **non personnelle** | — |
| `model_alias` | `string` | **non personnelle** | — |
| `settings_version` | `bigint` | **non personnelle** | — |
| `label_vrai` | `bigint` | **non personnelle** | — |
| `scored_at_batch` | `timestamp` | **non personnelle** | — |

### `delta.gold.scores_reconciled` (`318,131` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `batch_step` | `bigint` | **non personnelle** | — |
| `batch_type` | `string` | **non personnelle** | — |
| `batch_amount` | `double` | **non personnelle** | — |
| `batch_score` | `double` | **non personnelle** | — |
| `batch_decision` | `string` | **non personnelle** | — |
| `batch_model_version` | `string` | **non personnelle** | — |
| `label_vrai` | `bigint` | **non personnelle** | — |
| `rapide_step` | `int` | **non personnelle** | — |
| `rapide_score` | `double` | **non personnelle** | — |
| `rapide_decision` | `string` | **non personnelle** | — |
| `rapide_model_version` | `string` | **non personnelle** | — |
| `source` | `string` | **non personnelle** | — |
| `score_diff` | `double` | **non personnelle** | — |
| `reconcile_status` | `string` | **non personnelle** | — |

### `delta.gold.model_performance` (`31` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `day_index` | `bigint` | **non personnelle** | — |
| `step_min` | `bigint` | **non personnelle** | — |
| `step_max` | `bigint` | **non personnelle** | — |
| `period` | `string` | **non personnelle** | — |
| `period_note` | `string` | **non personnelle** | — |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `nb_flagged` | `bigint` | **non personnelle** | — |
| `tp` | `bigint` | **non personnelle** | — |
| `fp` | `bigint` | **non personnelle** | — |
| `fn` | `bigint` | **non personnelle** | — |
| `tn` | `bigint` | **non personnelle** | — |
| `precision` | `double` | **non personnelle** | — |
| `recall` | `double` | **non personnelle** | — |
| `f1` | `double` | **non personnelle** | — |
| `pr_auc` | `double` | **non personnelle** | — |
| `business_cost_um` | `double` | **non personnelle** | — |
| `labels_source` | `string` | **non personnelle** | — |

### `delta.mart.agg_analyst_activity` (`1` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `analyst_id` | `bigint` | **non personnelle** | — |
| `activity_day` | `string` | **non personnelle** | — |
| `traitees` | `bigint` | **non personnelle** | — |
| `confirmees` | `bigint` | **non personnelle** | — |
| `rejetees` | `bigint` | **non personnelle** | — |
| `delai_moyen_s` | `double` | **non personnelle** | — |

### `delta.mart.agg_escalations_daily` (`1` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `escalation_day` | `string` | **non personnelle** | — |
| `nb_escalations` | `bigint` | **non personnelle** | — |
| `fraude_confirmee` | `bigint` | **non personnelle** | — |
| `signalement_manuel` | `bigint` | **non personnelle** | — |
| `traitees` | `bigint` | **non personnelle** | — |
| `en_attente` | `bigint` | **non personnelle** | — |

### `delta.mart.cube_kpis` (`71` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `tranche_temporelle` | `string` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `decision` | `string` | **non personnelle** | — |
| `grp_type` | `tinyint` | **non personnelle** | — |
| `grp_tranche` | `tinyint` | **non personnelle** | — |
| `grp_decision` | `tinyint` | **non personnelle** | — |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `total_amount` | `double` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |

### `delta.mart.customer_risk_summary` (`318,110` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `customer_pseudo_id` | `string` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `total_amount` | `double` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |
| `max_amount` | `double` | **non personnelle** | Montant maximal observé dans le créneau (en unités monétaires). |
| `nb_orig_emptied` | `bigint` | **non personnelle** | Nombre de comptes émetteurs vidés (`orig_emptied == 1.0`). |
| `distinct_counterparties` | `bigint` | **non personnelle** | Nombre de contreparties distinctes (`counterparty_pseudo_id`). |
| `first_step` | `int` | **non personnelle** | Premier `step` observé. |
| `last_step` | `int` | **non personnelle** | Dernier `step` observé. |
| `fraud_rate` | `double` | **non personnelle** | Taux de fraude (`nb_frauds / nb_transactions`). |

### `delta.mart.dim_analyst` (`5` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `analyst_id` | `bigint` | **non personnelle** | — |
| `role` | `string` | **non personnelle** | — |
| `active` | `boolean` | **non personnelle** | — |
| `created_at` | `timestamp` | **non personnelle** | — |

### `delta.mart.dim_customer` (`318,110` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `customer_pseudo_id` | `string` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `total_amount` | `double` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `customer_key` | `string` | **pseudonymisée** | — |

### `delta.mart.dim_decision` (`3` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `decision` | `string` | **non personnelle** | — |
| `decision_key` | `bigint` | **non personnelle** | — |

### `delta.mart.dim_time` (`609` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `hour_of_day` | `int` | **non personnelle** | Feature (13) |
| `tranche_ordre` | `int` | **non personnelle** | Ordre chronologique (`1`=Train, `2`=Validation, `3`=Test). |
| `tranche_temporelle` | `string` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `day_index` | `bigint` | **non personnelle** | — |
| `time_key` | `int` | **non personnelle** | — |

### `delta.mart.dim_type` (`5` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `type_key` | `bigint` | **non personnelle** | — |

### `delta.mart.fact_access_log` (`108` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `log_id` | `bigint` | **non personnelle** | — |
| `analyst_id` | `double` | **non personnelle** | — |
| `action` | `string` | **non personnelle** | — |
| `resource` | `string` | **non personnelle** | — |
| `result` | `string` | **non personnelle** | — |
| `created_at` | `timestamp` | **non personnelle** | — |

### `delta.mart.fact_alert_events` (`86` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `event_id` | `bigint` | **non personnelle** | — |
| `alert_id` | `bigint` | **non personnelle** | — |
| `old_status` | `string` | **non personnelle** | — |
| `new_status` | `string` | **non personnelle** | — |
| `analyst_id` | `double` | **non personnelle** | — |
| `source` | `string` | **non personnelle** | — |
| `created_at` | `timestamp` | **non personnelle** | — |

### `delta.mart.fact_alerts` (`78` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `alert_id` | `bigint` | **non personnelle** | — |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `customer_pseudo_id` | `string` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `amount` | `double` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `score` | `double` | **non personnelle** | — |
| `decision` | `string` | **non personnelle** | — |
| `status` | `string` | **non personnelle** | — |
| `priority` | `bigint` | **non personnelle** | — |
| `analyst_id` | `double` | **non personnelle** | — |
| `verdict` | `string` | **non personnelle** | — |
| `verdict_at` | `timestamp` | **non personnelle** | — |
| `model_version` | `string` | **non personnelle** | — |
| `settings_version` | `bigint` | **non personnelle** | — |
| `escalated` | `boolean` | **non personnelle** | — |
| `produced_at` | `timestamp` | **non personnelle** | Horodatage ISO-8601 de production Kafka. |
| `scored_at` | `timestamp` | **non personnelle** | — |
| `created_at` | `timestamp` | **non personnelle** | — |

### `delta.mart.fact_escalation_events` (`3` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `event_id` | `bigint` | **non personnelle** | — |
| `escalation_id` | `bigint` | **non personnelle** | — |
| `actor_analyst_id` | `bigint` | **non personnelle** | — |
| `action` | `string` | **non personnelle** | — |
| `old_status` | `string` | **non personnelle** | — |
| `new_status` | `string` | **non personnelle** | — |
| `created_at` | `timestamp` | **non personnelle** | — |

### `delta.mart.fact_escalations` (`1` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `escalation_id` | `bigint` | **non personnelle** | — |
| `alert_id` | `bigint` | **non personnelle** | — |
| `reported_by` | `bigint` | **non personnelle** | — |
| `reason` | `string` | **non personnelle** | — |
| `status` | `string` | **non personnelle** | — |
| `handled_by` | `bigint` | **non personnelle** | — |
| `admin_decision` | `string` | **non personnelle** | — |
| `created_at` | `timestamp` | **non personnelle** | — |
| `handled_at` | `timestamp` | **non personnelle** | — |

### `delta.mart.fact_notifications` (`5` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `notification_id` | `bigint` | **non personnelle** | — |
| `recipient_analyst_id` | `bigint` | **non personnelle** | — |
| `escalation_id` | `bigint` | **non personnelle** | — |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `created_at` | `timestamp` | **non personnelle** | — |
| `read_at` | `timestamp` | **non personnelle** | — |

### `delta.mart.fact_transactions` (`318,131` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `time_key` | `int` | **non personnelle** | — |
| `type_key` | `bigint` | **non personnelle** | — |
| `customer_key` | `string` | **pseudonymisée** | — |
| `decision_key` | `bigint` | **non personnelle** | — |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `tranche_temporelle` | `string` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `decision` | `string` | **non personnelle** | — |
| `amount` | `double` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `score` | `double` | **non personnelle** | — |
| `isFraud` | `bigint` | **non personnelle** | Vérité terrain fraude (`0` = normale, `1` = fraude). |
| `isFlaggedFraud` | `bigint` | **non personnelle** | Alerte règle historique PaySim (`0` ou `1`). |
| `orig_emptied` | `double` | **non personnelle** | Feature (11) |
| `dest_balance_zero` | `double` | **non personnelle** | Feature (12) |

### `delta.mart.hourly_kpis` (`2,153` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `hour_of_day` | `int` | **non personnelle** | Feature (13) |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `nb_flagged_rule` | `bigint` | **non personnelle** | Nombre d'alertes déclenchées par `isFlaggedFraud == 1`. |
| `total_amount` | `double` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |
| `avg_amount` | `double` | **non personnelle** | Montant moyen par transaction (en unités monétaires). |
| `max_amount` | `double` | **non personnelle** | Montant maximal observé dans le créneau (en unités monétaires). |
| `nb_orig_emptied` | `bigint` | **non personnelle** | Nombre de comptes émetteurs vidés (`orig_emptied == 1.0`). |
| `nb_dest_balance_zero` | `bigint` | **non personnelle** | Nombre de comptes destinataires à solde nul avant et après. |
| `fraud_rate` | `double` | **non personnelle** | Taux de fraude (`nb_frauds / nb_transactions`). |

### `delta.mart.operation_type_kpis` (`15` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `tranche_ordre` | `int` | **non personnelle** | Ordre chronologique (`1`=Train, `2`=Validation, `3`=Test). |
| `tranche_temporelle` | `string` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `type` | `string` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `total_amount` | `double` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |
| `nb_orig_emptied` | `bigint` | **non personnelle** | Nombre de comptes émetteurs vidés (`orig_emptied == 1.0`). |
| `nb_orig_emptied_frauds` | `bigint` | **non personnelle** | Nombre de fraudes associées à un vidage du compte émetteur. |
| `fraud_rate` | `double` | **non personnelle** | Taux de fraude (`nb_frauds / nb_transactions`). |
| `avg_fraud_amount` | `double` | **non personnelle** | Montant moyen d'une fraude en unités monétaires (`fraud_amount / nb_frauds`, `0.0` si aucune fraude). |

### `pg.public.access_log` (`132` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `log_id` | `bigint` | **non personnelle** | — |
| `analyst_id` | `bigint` | **non personnelle** | — |
| `action` | `text` | **non personnelle** | — |
| `resource` | `text` | **non personnelle** | — |
| `result` | `text` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.alert_events` (`145` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `event_id` | `bigint` | **non personnelle** | — |
| `alert_id` | `bigint` | **non personnelle** | — |
| `old_status` | `character varying` | **non personnelle** | — |
| `new_status` | `character varying` | **non personnelle** | — |
| `analyst` | `character varying` | **non personnelle** | — |
| `source` | `character varying` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |
| `comment` | `text` | **personnelle** | — |

### `pg.public.alerts` (`145` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `alert_id` | `bigint` | **non personnelle** | — |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `customer_pseudo_id` | `character varying` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `type` | `character varying` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `amount` | `double precision` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `score` | `double precision` | **non personnelle** | — |
| `decision` | `character varying` | **non personnelle** | — |
| `status` | `character varying` | **non personnelle** | — |
| `priority` | `integer` | **non personnelle** | — |
| `analyst` | `character varying` | **non personnelle** | — |
| `verdict` | `character varying` | **non personnelle** | — |
| `verdict_at` | `timestamp with time zone` | **non personnelle** | — |
| `comment` | `text` | **personnelle** | — |
| `model_version` | `character varying` | **non personnelle** | — |
| `explanation` | `jsonb` | **non personnelle** | — |
| `explanation_text` | `text` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |
| `settings_version` | `integer` | **non personnelle** | — |
| `produced_at` | `timestamp with time zone` | **non personnelle** | Horodatage ISO-8601 de production Kafka. |
| `scored_at` | `timestamp with time zone` | **non personnelle** | — |
| `escalated` | `boolean` | **non personnelle** | — |
| `updated_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.analysts` (`5` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `analyst_id` | `bigint` | **non personnelle** | — |
| `login` | `character varying` | **personnelle** | — |
| `role` | `character varying` | **non personnelle** | — |
| `password_hash` | `text` | **personnelle** | — |
| `failed_attempts` | `integer` | **non personnelle** | — |
| `locked_until` | `timestamp with time zone` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |
| `active` | `boolean` | **non personnelle** | — |
| `must_change_password` | `boolean` | **personnelle** | — |

### `pg.public.batch_runs` (`39` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `run_id` | `bigint` | **non personnelle** | — |
| `step_name` | `text` | **non personnelle** | — |
| `status` | `text` | **non personnelle** | — |
| `started_at` | `timestamp with time zone` | **non personnelle** | — |
| `finished_at` | `timestamp with time zone` | **non personnelle** | — |
| `rows_processed` | `bigint` | **non personnelle** | — |
| `details` | `jsonb` | **non personnelle** | — |
| `error_message` | `text` | **non personnelle** | — |

### `pg.public.catalog_columns` (`0` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `column_id` | `bigint` | **non personnelle** | — |
| `table_name` | `character varying` | **non personnelle** | — |
| `column_name` | `character varying` | **non personnelle** | — |
| `data_type` | `character varying` | **non personnelle** | — |
| `pii_classification` | `character varying` | **non personnelle** | — |
| `description` | `text` | **non personnelle** | — |

### `pg.public.catalog_tables` (`0` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `table_id` | `bigint` | **non personnelle** | — |
| `storage_kind` | `character varying` | **non personnelle** | — |
| `layer` | `character varying` | **non personnelle** | — |
| `table_name` | `character varying` | **non personnelle** | — |
| `location` | `text` | **non personnelle** | — |
| `row_count` | `bigint` | **non personnelle** | — |
| `last_updated_at` | `timestamp with time zone` | **non personnelle** | — |
| `description` | `text` | **non personnelle** | — |
| `lineage_upstream` | `text` | **non personnelle** | — |
| `lineage_downstream` | `text` | **non personnelle** | — |
| `scanned_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.drift_reports` (`4` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `report_id` | `bigint` | **non personnelle** | — |
| `window_label` | `text` | **non personnelle** | — |
| `reference_window` | `text` | **non personnelle** | — |
| `drifted_share` | `double precision` | **non personnelle** | — |
| `dataset_drift` | `boolean` | **non personnelle** | — |
| `score_drift` | `boolean` | **non personnelle** | — |
| `score_drift_p_value` | `double precision` | **non personnelle** | — |
| `drifted_features_count` | `integer` | **non personnelle** | — |
| `total_features_count` | `integer` | **non personnelle** | — |
| `report_path` | `text` | **non personnelle** | — |
| `mlflow_run_id` | `text` | **non personnelle** | — |
| `details` | `jsonb` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.escalation_events` (`0` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `event_id` | `bigint` | **non personnelle** | — |
| `escalation_id` | `bigint` | **non personnelle** | — |
| `actor_analyst_id` | `bigint` | **non personnelle** | — |
| `action` | `text` | **non personnelle** | — |
| `old_status` | `text` | **non personnelle** | — |
| `new_status` | `text` | **non personnelle** | — |
| `details` | `jsonb` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.escalations` (`0` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `escalation_id` | `bigint` | **non personnelle** | — |
| `alert_id` | `bigint` | **non personnelle** | — |
| `reported_by` | `bigint` | **non personnelle** | — |
| `reason` | `text` | **non personnelle** | — |
| `comment` | `text` | **personnelle** | — |
| `status` | `text` | **non personnelle** | — |
| `handled_by` | `bigint` | **non personnelle** | — |
| `admin_decision` | `text` | **non personnelle** | — |
| `admin_comment` | `text` | **personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |
| `handled_at` | `timestamp with time zone` | **non personnelle** | — |
| `updated_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.governance_events` (`0` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `event_id` | `bigint` | **non personnelle** | — |
| `event_type` | `character varying` | **non personnelle** | — |
| `actor` | `character varying` | **non personnelle** | — |
| `mode` | `character varying` | **non personnelle** | — |
| `target_hash` | `character varying` | **pseudonymisée** | — |
| `affected_counts` | `jsonb` | **non personnelle** | — |
| `details` | `text` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.model_decisions` (`2` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `decision_id` | `bigint` | **non personnelle** | — |
| `decided_at` | `timestamp with time zone` | **non personnelle** | — |
| `action` | `character varying` | **non personnelle** | — |
| `winner_run_id` | `character varying` | **non personnelle** | — |
| `winner_model_name` | `character varying` | **non personnelle** | — |
| `winner_version` | `character varying` | **non personnelle** | — |
| `previous_version` | `character varying` | **non personnelle** | — |
| `val_pr_auc` | `double precision` | **non personnelle** | — |
| `val_recall` | `double precision` | **non personnelle** | — |
| `val_fp` | `integer` | **non personnelle** | — |
| `inference_ms` | `double precision` | **non personnelle** | — |
| `exact_explainability` | `boolean` | **non personnelle** | — |
| `reason` | `text` | **non personnelle** | — |
| `candidates_summary` | `jsonb` | **non personnelle** | — |
| `settings_version` | `integer` | **non personnelle** | — |

### `pg.public.model_settings` (`2` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `setting_id` | `integer` | **non personnelle** | — |
| `version` | `integer` | **non personnelle** | — |
| `low_threshold` | `double precision` | **non personnelle** | — |
| `high_threshold` | `double precision` | **non personnelle** | — |
| `author` | `character varying` | **non personnelle** | — |
| `reason` | `text` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.notifications` (`0` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `notification_id` | `bigint` | **non personnelle** | — |
| `recipient_analyst_id` | `bigint` | **non personnelle** | — |
| `escalation_id` | `bigint` | **non personnelle** | — |
| `type` | `text` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |
| `read_at` | `timestamp with time zone` | **non personnelle** | — |
| `drift_report_id` | `bigint` | **non personnelle** | — |

### `pg.public.pipeline_metrics` (`22` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `metric_id` | `bigint` | **non personnelle** | — |
| `batch_id` | `integer` | **non personnelle** | — |
| `topic` | `character varying` | **non personnelle** | Nom du topic Kafka source (`transactions`). |
| `model_version` | `character varying` | **non personnelle** | — |
| `model_alias` | `character varying` | **non personnelle** | — |
| `settings_version` | `integer` | **non personnelle** | — |
| `rows_scored` | `integer` | **non personnelle** | — |
| `alerts_created` | `integer` | **non personnelle** | — |
| `spark_ms` | `double precision` | **non personnelle** | — |
| `explain_ms` | `double precision` | **non personnelle** | — |
| `pg_ms` | `double precision` | **non personnelle** | — |
| `delta_ms` | `double precision` | **non personnelle** | — |
| `total_ms` | `double precision` | **non personnelle** | — |
| `throughput_tps` | `double precision` | **non personnelle** | — |
| `alert_latency_median_ms` | `double precision` | **non personnelle** | — |
| `alert_latency_p95_ms` | `double precision` | **non personnelle** | — |
| `kafka_lag` | `bigint` | **non personnelle** | — |
| `recorded_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.public.schema_migrations` (`14` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `version` | `character varying` | **non personnelle** | — |
| `checksum` | `character varying` | **non personnelle** | — |
| `applied_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.mart.agg_analyst_activity` (`1` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `analyst_id` | `bigint` | **non personnelle** | — |
| `activity_day` | `text` | **non personnelle** | — |
| `traitees` | `bigint` | **non personnelle** | — |
| `confirmees` | `bigint` | **non personnelle** | — |
| `rejetees` | `bigint` | **non personnelle** | — |
| `delai_moyen_s` | `double precision` | **non personnelle** | — |

### `pg.mart.agg_escalations_daily` (`1` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `escalation_day` | `text` | **non personnelle** | — |
| `nb_escalations` | `bigint` | **non personnelle** | — |
| `fraude_confirmee` | `bigint` | **non personnelle** | — |
| `signalement_manuel` | `bigint` | **non personnelle** | — |
| `traitees` | `bigint` | **non personnelle** | — |
| `en_attente` | `bigint` | **non personnelle** | — |

### `pg.mart.cube_kpis` (`71` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `type` | `text` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `tranche_temporelle` | `text` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `decision` | `text` | **non personnelle** | — |
| `grp_type` | `bigint` | **non personnelle** | — |
| `grp_tranche` | `bigint` | **non personnelle** | — |
| `grp_decision` | `bigint` | **non personnelle** | — |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `total_amount` | `double precision` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double precision` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |

### `pg.mart.customer_risk_summary` (`10,000` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `customer_pseudo_id` | `text` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `total_amount` | `double precision` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double precision` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |
| `max_amount` | `double precision` | **non personnelle** | Montant maximal observé dans le créneau (en unités monétaires). |
| `nb_orig_emptied` | `bigint` | **non personnelle** | Nombre de comptes émetteurs vidés (`orig_emptied == 1.0`). |
| `distinct_counterparties` | `bigint` | **non personnelle** | Nombre de contreparties distinctes (`counterparty_pseudo_id`). |
| `first_step` | `bigint` | **non personnelle** | Premier `step` observé. |
| `last_step` | `bigint` | **non personnelle** | Dernier `step` observé. |
| `fraud_rate` | `double precision` | **non personnelle** | Taux de fraude (`nb_frauds / nb_transactions`). |

### `pg.mart.dim_analyst` (`5` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `analyst_id` | `bigint` | **non personnelle** | — |
| `role` | `text` | **non personnelle** | — |
| `active` | `boolean` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.mart.dim_customer` (`10,000` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `customer_pseudo_id` | `text` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `total_amount` | `double precision` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `customer_key` | `text` | **pseudonymisée** | — |

### `pg.mart.dim_decision` (`3` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `decision` | `text` | **non personnelle** | — |
| `decision_key` | `bigint` | **non personnelle** | — |

### `pg.mart.dim_time` (`609` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `hour_of_day` | `bigint` | **non personnelle** | Feature (13) |
| `tranche_ordre` | `bigint` | **non personnelle** | Ordre chronologique (`1`=Train, `2`=Validation, `3`=Test). |
| `tranche_temporelle` | `text` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `day_index` | `bigint` | **non personnelle** | — |
| `time_key` | `bigint` | **non personnelle** | — |

### `pg.mart.dim_type` (`5` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `type` | `text` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `type_key` | `bigint` | **non personnelle** | — |

### `pg.mart.fact_alerts` (`78` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `alert_id` | `bigint` | **non personnelle** | — |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `customer_pseudo_id` | `text` | **pseudonymisée** | Pseudonyme HMAC-SHA256 (64 car. hex) de `nameOrig`. |
| `type` | `text` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `amount` | `double precision` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `score` | `double precision` | **non personnelle** | — |
| `decision` | `text` | **non personnelle** | — |
| `status` | `text` | **non personnelle** | — |
| `priority` | `bigint` | **non personnelle** | — |
| `analyst_id` | `double precision` | **non personnelle** | — |
| `verdict` | `text` | **non personnelle** | — |
| `verdict_at` | `timestamp with time zone` | **non personnelle** | — |
| `model_version` | `text` | **non personnelle** | — |
| `settings_version` | `bigint` | **non personnelle** | — |
| `escalated` | `boolean` | **non personnelle** | — |
| `produced_at` | `timestamp with time zone` | **non personnelle** | Horodatage ISO-8601 de production Kafka. |
| `scored_at` | `timestamp with time zone` | **non personnelle** | — |
| `created_at` | `timestamp with time zone` | **non personnelle** | — |

### `pg.mart.fact_transactions` (`10,000` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `transaction_id` | `bigint` | **non personnelle** | Identifiant unique technique de la transaction. |
| `time_key` | `bigint` | **non personnelle** | — |
| `type_key` | `bigint` | **non personnelle** | — |
| `customer_key` | `text` | **pseudonymisée** | — |
| `decision_key` | `bigint` | **non personnelle** | — |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `type` | `text` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `tranche_temporelle` | `text` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `decision` | `text` | **non personnelle** | — |
| `amount` | `double precision` | **non personnelle** | Montant de la transaction (`>= 0`, en unités monétaires). |
| `score` | `double precision` | **non personnelle** | — |
| `isFraud` | `bigint` | **non personnelle** | Vérité terrain fraude (`0` = normale, `1` = fraude). |
| `isFlaggedFraud` | `bigint` | **non personnelle** | Alerte règle historique PaySim (`0` ou `1`). |
| `orig_emptied` | `double precision` | **non personnelle** | Feature (11) |
| `dest_balance_zero` | `double precision` | **non personnelle** | Feature (12) |

### `pg.mart.hourly_kpis` (`2,153` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `step` | `bigint` | **non personnelle** | Heure simulée PaySim (`1` à `743`). |
| `hour_of_day` | `bigint` | **non personnelle** | Feature (13) |
| `type` | `text` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `nb_flagged_rule` | `bigint` | **non personnelle** | Nombre d'alertes déclenchées par `isFlaggedFraud == 1`. |
| `total_amount` | `double precision` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double precision` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |
| `avg_amount` | `double precision` | **non personnelle** | Montant moyen par transaction (en unités monétaires). |
| `max_amount` | `double precision` | **non personnelle** | Montant maximal observé dans le créneau (en unités monétaires). |
| `nb_orig_emptied` | `bigint` | **non personnelle** | Nombre de comptes émetteurs vidés (`orig_emptied == 1.0`). |
| `nb_dest_balance_zero` | `bigint` | **non personnelle** | Nombre de comptes destinataires à solde nul avant et après. |
| `fraud_rate` | `double precision` | **non personnelle** | Taux de fraude (`nb_frauds / nb_transactions`). |

### `pg.mart.model_performance` (`31` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `day_index` | `bigint` | **non personnelle** | — |
| `step_min` | `bigint` | **non personnelle** | — |
| `step_max` | `bigint` | **non personnelle** | — |
| `period` | `text` | **non personnelle** | — |
| `period_note` | `text` | **non personnelle** | — |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `nb_flagged` | `bigint` | **non personnelle** | — |
| `tp` | `bigint` | **non personnelle** | — |
| `fp` | `bigint` | **non personnelle** | — |
| `fn` | `bigint` | **non personnelle** | — |
| `tn` | `bigint` | **non personnelle** | — |
| `precision` | `double precision` | **non personnelle** | — |
| `recall` | `double precision` | **non personnelle** | — |
| `f1` | `double precision` | **non personnelle** | — |
| `pr_auc` | `double precision` | **non personnelle** | — |
| `business_cost_um` | `double precision` | **non personnelle** | — |
| `labels_source` | `text` | **non personnelle** | — |

### `pg.mart.operation_type_kpis` (`15` lignes)

| Colonne | Type | Classification RGPD | Description |
| :--- | :--- | :--- | :--- |
| `tranche_ordre` | `bigint` | **non personnelle** | Ordre chronologique (`1`=Train, `2`=Validation, `3`=Test). |
| `tranche_temporelle` | `text` | **non personnelle** | Libellé de la tranche (`Train`, `Validation`, `Test`). |
| `type` | `text` | **non personnelle** | Type d'opération (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`). |
| `nb_transactions` | `bigint` | **non personnelle** | Nombre total de transactions dans le créneau. |
| `nb_frauds` | `bigint` | **non personnelle** | Nombre de fraudes confirmées (`isFraud == 1`). |
| `total_amount` | `double precision` | **non personnelle** | Somme des montants transigés (en unités monétaires). |
| `fraud_amount` | `double precision` | **non personnelle** | Somme des montants des transactions frauduleuses (en unités monétaires). |
| `nb_orig_emptied` | `bigint` | **non personnelle** | Nombre de comptes émetteurs vidés (`orig_emptied == 1.0`). |
| `nb_orig_emptied_frauds` | `bigint` | **non personnelle** | Nombre de fraudes associées à un vidage du compte émetteur. |
| `fraud_rate` | `double precision` | **non personnelle** | Taux de fraude (`nb_frauds / nb_transactions`). |
| `avg_fraud_amount` | `double precision` | **non personnelle** | Montant moyen d'une fraude en unités monétaires (`fraud_amount / nb_frauds`, `0.0` si aucune fraude). |
