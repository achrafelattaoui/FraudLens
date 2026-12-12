-- Migration 005 : version des seuils (model_settings) utilisée pour chaque alerte (idempotente)

ALTER TABLE alerts ADD COLUMN IF NOT EXISTS settings_version INTEGER;
