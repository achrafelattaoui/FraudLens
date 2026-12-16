# Guide de construction Power BI Desktop — FraudLens

> **Important** : Power BI Desktop est une application Windows installée sur l'hôte. Ce guide permet de construire le rapport `.pbix` à partir du schéma PostgreSQL `bi` (aucun `.pbix` n'est pré-généré ni versionné dans Git).

---

## 1. Prérequis et sécurité

- **Power BI Desktop** (Windows, dernière version stable via Microsoft Store ou installeur officiel).
- **Pilote PostgreSQL Npgsql** : si Power BI Desktop affiche *"Ce connecteur nécessite un ou plusieurs composants supplémentaires"*, installez **Npgsql** (ex. `4.0.10` avec option *Npgsql GAC Installation* cochée) puis redémarrez Power BI Desktop.
- **Rôle dédié en lecture seule** : `fraudlens_powerbi` (mot de passe dans `.env` sous `POWERBI_PG_PASSWORD`, jamais affiché en clair). Ce rôle a uniquement `SELECT` sur le schéma `bi` et **aucun accès** à `public`, `mart` ou `analysts`.

> **Avertissements de gouvernance** :
> - Un fichier `.pbix` embarque une copie des données importées : **il ne doit JAMAIS être commité** (`*.pbix` est ignoré dans `.gitignore`).
> - Seul un modèle vide `.pbit` (sans données) peut être versionné.
> - **Ne publiez jamais** ce rapport publiquement sur le web (*Publish to Web*).

---

## 2. Connexion à PostgreSQL (`127.0.0.1:5432`)

1. Ouvrez Power BI Desktop → **Obtenir des données** → **Base de données PostgreSQL**.
2. **Serveur** : `127.0.0.1:5432` (ne pas utiliser `localhost` pour éviter les lenteurs IPv6 `::1`).
3. **Base de données** : valeur de `POSTGRES_DB` (par défaut `fraudlens`).
4. **Mode de connectivité des données** : **Importer** (*Import*).
5. Authentification **Base de données** :
   - Utilisateur : `fraudlens_powerbi`
   - Mot de passe : valeur de `POWERBI_PG_PASSWORD` dans `.env`.
6. Sélectionnez uniquement les objets du schéma **`bi`** :
   - Vues : `v_daily_overview`, `v_fraud_by_type_hour_amount`, `v_alerts`, `v_analyst_activity`, `v_escalations`, `v_model_performance`, `v_drift_reports`, `v_pipeline_metrics`, `v_batch_runs`.
   - Tables : `fact_transactions_sample`, `dim_customer`, `dim_type`, `dim_time`, `dim_decision`, `model_comparison`, `model_thresholds`, `confusion_matrix`.
7. Cliquez sur **Charger**, puis vérifiez les relations dans l'onglet **Modèle** selon [modele_de_donnees.md](modele_de_donnees.md).

---

## 3. Thème clair et mesures DAX

1. Onglet **Affichage** → **Thèmes** → **Parcourir les thèmes** → sélectionnez [fraudlens_theme.json](fraudlens_theme.json).
2. Créez une table dédiée `Mesures` (ou attachez-les aux tables sources) et copiez les 22 formules depuis [measures.dax](measures.dax).

---

## 4. Les 5 pages à construire

### Page 1 — Vue d'ensemble
- **Cartes KPI** : `[Transactions totales]`, `[Fraudes détectées]`, `[Taux de fraude (%)]`, `[Montant exposé (unités monétaires)]`, `[Alertes à prendre]` (sources : `bi.fact_transactions_sample`, `bi.v_alerts`).
- **Courbe d'évolution** : transactions et fraudes par jour simulé (`sim_day`) — source : `bi.v_daily_overview`.
- **Anneau / Barres** : répartition des alertes par niveau de décision (`decision`) — source : `bi.v_alerts`.
- **Filtres** : `type`, `decision`, `sim_day`.

### Page 2 — Fraude (type, heure, montant, évolution)
- **Histogramme groupé** : fraudes et taux de fraude par type d'opération (`operation_type`) — source : `bi.v_fraud_by_type_hour_amount`.
- **Carte thermique / Matrice** : fraude par heure (`hour_of_day`) et tranche de montant (`amount_bucket`) — source : `bi.v_fraud_by_type_hour_amount`.
- **Courbe temporelle** : montant exposé par jour — source : `bi.v_daily_overview`.
- **Piste d'exploration (Drill-through)** : clic droit sur un type ou une tranche → détail des transactions pseudonymisées (`bi.fact_transactions_sample`).

### Page 3 — Alertes et équipe
- **Cartes KPI** : `[Alertes totales]`, `[Taux de confirmation (%)]`, `[Délai moyen de traitement (min)]`, `[Signalements en attente]` (sources : `bi.v_alerts`, `bi.v_analyst_activity`, `bi.v_escalations`).
- **Barres horizontales** : charge et confirmations par `analyst_label` (anonymisé par défaut `Analyste #ID`) — source : `bi.v_analyst_activity`.
- **Entonnoir** : signalements par `status` et `admin_decision` — source : `bi.v_escalations`.
- **Tableau** : alertes récentes sans commentaire libre — source : `bi.v_alerts`.

### Page 4 — Modèle (comparaison, ablation, seuils, confusion, dérive)
- **Tableau comparatif** : `model_name`, `library`, `feature_config`, `val_pr_auc`, `test_pr_auc` `[test_pr_auc_ci_low ; test_pr_auc_ci_high]`, `test_recall`, `test_precision`, `test_cost_um` — source : `bi.model_comparison`.
- **Barres groupées** : comparaison `complet` vs ablation `A1` — source : `bi.v_model_performance`.
- **Matrice de confusion** : `tn`, `fp`, `fn`, `tp` — source : `bi.confusion_matrix`.
- **Carte / Table seuils** : `settings_version`, `low_threshold`, `high_threshold`, `reason` — source : `bi.model_thresholds`.
- **Courbe dérive** : `drifted_share`, `dataset_drift`, `score_drift` — source : `bi.v_drift_reports`.

### Page 5 — Pipeline et qualité
- **Cartes KPI** : `[Débit moyen voie rapide (tx/s)]`, `[Part variables en dérive (%)]` (sources : `bi.v_pipeline_metrics`, `bi.v_drift_reports`).
- **Courbes** : `throughput_tps` et latences `alert_latency_median_ms` / `alert_latency_p95_ms` dans le temps — source : `bi.v_pipeline_metrics`.
- **Tableau exécutions batch** : `run_id`, `step_name`, `status`, `rows_processed`, `started_at`, `finished_at` — source : `bi.v_batch_runs`.

---

## 5. Rafraîchissement des données

Avant d'actualiser le rapport dans Power BI Desktop (**Accueil → Actualiser**), exécutez sur l'hôte :
```powershell
.\scripts\refresh_bi.ps1
```
