-- Migration 006 : horodatages produced_at et scored_at sur alerts (idempotente)

ALTER TABLE alerts ADD COLUMN IF NOT EXISTS produced_at TIMESTAMPTZ;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS scored_at TIMESTAMPTZ;
