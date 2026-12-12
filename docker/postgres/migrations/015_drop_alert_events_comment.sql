-- Migration 015 : Suppression de la colonne comment du journal immuable alert_events (RGPD).
-- Les commentaires libres restent uniquement dans les tables modifiables/effaçables (alerts, escalations).

ALTER TABLE alert_events DROP COLUMN IF EXISTS comment;
