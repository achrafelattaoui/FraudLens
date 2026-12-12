-- ============================================================================
-- FraudLens — Requêtes analytiques SQL du Data Mart Gold v1
-- Tables Delta Lake cibles (montées sous les alias SQL ci-dessous) :
--   * mart_hourly_kpis           (lakehouse/gold/mart/hourly_kpis)
--   * mart_operation_type_kpis   (lakehouse/gold/mart/operation_type_kpis)
--   * mart_customer_risk_summary (lakehouse/gold/mart/customer_risk_summary)
-- ============================================================================

-- 1. Dérive de prévalence et exposition financière par tranche temporelle
SELECT
    tranche_ordre,
    tranche_temporelle,
    SUM(nb_transactions) AS total_transactions,
    SUM(nb_frauds) AS total_fraudes,
    ROUND(SUM(nb_frauds) * 100.0 / NULLIF(SUM(nb_transactions), 0), 4) AS prevalence_pct,
    ROUND(SUM(total_amount), 2) AS montant_total,
    ROUND(SUM(fraud_amount), 2) AS montant_fraude
FROM mart_operation_type_kpis
GROUP BY tranche_ordre, tranche_temporelle
ORDER BY tranche_ordre;

-- 2. Concentration des fraudes par type d'opération et tranche
SELECT
    tranche_temporelle,
    type,
    nb_transactions,
    nb_frauds,
    ROUND(fraud_rate * 100.0, 4) AS taux_fraude_pct,
    ROUND(fraud_amount, 2) AS montant_fraude,
    ROUND(avg_fraud_amount, 2) AS montant_moyen_fraude,
    nb_orig_emptied_frauds
FROM mart_operation_type_kpis
ORDER BY tranche_ordre, fraud_amount DESC;

-- 3. Profilage des heures de la journée les plus exposées (tous steps confondus)
SELECT
    hour_of_day,
    SUM(nb_transactions) AS nb_transactions,
    SUM(nb_frauds) AS nb_frauds,
    ROUND(SUM(nb_frauds) * 100.0 / NULLIF(SUM(nb_transactions), 0), 4) AS taux_fraude_pct,
    ROUND(SUM(fraud_amount), 2) AS montant_fraude_cumule,
    SUM(nb_orig_emptied) AS comptes_vides
FROM mart_hourly_kpis
GROUP BY hour_of_day
ORDER BY montant_fraude_cumule DESC;

-- 4. Top 20 des créneaux horaires critiques (step x type)
SELECT
    step,
    hour_of_day,
    type,
    nb_transactions,
    nb_frauds,
    ROUND(fraud_amount, 2) AS montant_fraude,
    ROUND(max_amount, 2) AS montant_max,
    nb_orig_emptied
FROM mart_hourly_kpis
WHERE nb_frauds > 0
ORDER BY fraud_amount DESC
LIMIT 20;

-- 5. Top 20 des clients émetteurs à risque (identifiants pseudonymisés RGPD)
SELECT
    customer_pseudo_id,
    nb_transactions,
    nb_frauds,
    ROUND(fraud_rate * 100.0, 2) AS taux_fraude_pct,
    ROUND(fraud_amount, 2) AS montant_fraude,
    ROUND(total_amount, 2) AS montant_total,
    nb_orig_emptied,
    distinct_counterparties,
    first_step,
    last_step
FROM mart_customer_risk_summary
WHERE nb_frauds > 0
ORDER BY fraud_amount DESC, nb_frauds DESC
LIMIT 20;

-- 6. Requête de réconciliation inter-tables du Data Mart v1
SELECT
    'hourly_kpis' AS table_mart,
    SUM(nb_transactions) AS nb_transactions,
    SUM(nb_frauds) AS nb_frauds,
    ROUND(SUM(total_amount), 2) AS total_amount,
    ROUND(SUM(fraud_amount), 2) AS fraud_amount
FROM mart_hourly_kpis
UNION ALL
SELECT
    'operation_type_kpis' AS table_mart,
    SUM(nb_transactions) AS nb_transactions,
    SUM(nb_frauds) AS nb_frauds,
    ROUND(SUM(total_amount), 2) AS total_amount,
    ROUND(SUM(fraud_amount), 2) AS fraud_amount
FROM mart_operation_type_kpis
UNION ALL
SELECT
    'customer_risk_summary' AS table_mart,
    SUM(nb_transactions) AS nb_transactions,
    SUM(nb_frauds) AS nb_frauds,
    ROUND(SUM(total_amount), 2) AS total_amount,
    ROUND(SUM(fraud_amount), 2) AS fraud_amount
FROM mart_customer_risk_summary;

-- 7. Schéma en étoile : jointure fait x dimensions (temps, type, décision)
SELECT
    tm.tranche_temporelle,
    tp.type,
    d.decision,
    COUNT(*) AS nb_transactions,
    SUM(CAST(f.isFraud AS BIGINT)) AS nb_frauds,
    ROUND(SUM(f.amount), 2) AS montant_total_um,
    ROUND(AVG(f.score), 4) AS score_moyen
FROM fact_transactions f
JOIN dim_time tm ON f.time_key = tm.time_key
JOIN dim_type tp ON f.type_key = tp.type_key
JOIN dim_decision d ON f.decision_key = d.decision_key
GROUP BY tm.tranche_temporelle, tp.type, d.decision
ORDER BY tm.tranche_temporelle, nb_frauds DESC;

-- 8. Cube analytique Spark SQL (GROUP BY CUBE -> table lakehouse/gold/mart/cube_kpis)
SELECT
    COALESCE(type, 'TOUS') AS type,
    COALESCE(tranche_temporelle, 'TOUTES') AS tranche_temporelle,
    COALESCE(decision, 'TOUTES') AS decision,
    GROUPING(type) AS grp_type,
    GROUPING(tranche_temporelle) AS grp_tranche,
    GROUPING(decision) AS grp_decision,
    COUNT(*) AS nb_transactions,
    SUM(CAST(isFraud AS BIGINT)) AS nb_frauds,
    SUM(amount) AS total_amount,
    SUM(CASE WHEN isFraud = 1 THEN amount ELSE 0.0 END) AS fraud_amount
FROM fact_transactions
GROUP BY CUBE(type, tranche_temporelle, decision);
