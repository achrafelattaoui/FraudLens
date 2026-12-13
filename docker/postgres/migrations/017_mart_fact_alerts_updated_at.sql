-- Migration 017 : aligne mart.fact_alerts avec le schéma Delta Lake (colonne updated_at)
-- Exécutée par le propriétaire (scripts/migrate_db.py) afin que fraudlens_batch puisse
-- rafraîchir mart.fact_alerts par DELETE + INSERT sans aucun privilège DDL.

DO $$
BEGIN
    IF to_regclass('mart.fact_alerts') IS NOT NULL THEN
        EXECUTE 'ALTER TABLE mart.fact_alerts ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ';
    END IF;
END
$$;
