# Modèle de données Power BI Desktop — Schéma `bi`

> **Source unique** : schéma PostgreSQL `bi` alimenté de façon idempotente par `python -m src.mart.export_bi` et `scripts/refresh_bi.ps1`.  
> **Confidentialité** : aucune donnée personnelle en clair, aucun commentaire libre, aucun identifiant de connexion ni hachage de mot de passe.

## 1. Relations en étoile (Modèle analytique)

| Table de faits / vue | Colonne source | Table de dimension | Colonne cible | Cardinalité | Sens du filtre |
| :--- | :--- | :--- | :--- | :---: | :--- |
| `bi.fact_transactions_sample` | `customer_pseudo_id` | `bi.dim_customer` | `customer_pseudo_id` | `*:1` | Unique (`dim_customer` → `fact_transactions_sample`) |
| `bi.fact_transactions_sample` | `type` | `bi.dim_type` | `type` | `*:1` | Unique (`dim_type` → `fact_transactions_sample`) |
| `bi.fact_transactions_sample` | `step` | `bi.dim_time` | `step` | `*:1` | Unique (`dim_time` → `fact_transactions_sample`) |
| `bi.fact_transactions_sample` | `decision` | `bi.dim_decision` | `decision` | `*:1` | Unique (`dim_decision` → `fact_transactions_sample`) |

## 2. Relations opérationnelles (Alertes, Équipe & Signalements)

| Table / Vue | Colonne source | Table / Vue cible | Colonne cible | Cardinalité | Sens du filtre |
| :--- | :--- | :--- | :--- | :---: | :--- |
| `bi.v_alerts` | `analyst_id` | `bi.v_analyst_activity` | `analyst_id` | `*:1` | Unique (`v_analyst_activity` → `v_alerts`) |
| `bi.v_alerts` | `decision` | `bi.dim_decision` | `decision` | `*:1` | Unique (`dim_decision` → `v_alerts`) |
| `bi.v_alerts` | `type` | `bi.dim_type` | `type` | `*:1` | Unique (`dim_type` → `v_alerts`) |
| `bi.v_escalations` | `alert_id` | `bi.v_alerts` | `alert_id` | `*:1` | Unique (`v_alerts` → `v_escalations`) |

## 3. Tables & vues autonomes (Modèle ML & Pipeline)

- `bi.v_daily_overview` : vue agrégée par jour simulé (`sim_day`).
- `bi.v_fraud_by_type_hour_amount` : vue issue du cube analytique (`mart.cube_kpis`).
- `bi.model_comparison`, `bi.model_thresholds`, `bi.confusion_matrix` : tables MLflow/benchmark liées sur `model_name` (`1:1`).
- `bi.v_drift_reports`, `bi.v_pipeline_metrics`, `bi.v_batch_runs` : séries chronologiques d'observabilité.
