-- Migration 004 : Table versionnée des seuils du modèle (idempotente)

CREATE TABLE IF NOT EXISTS model_settings (
    setting_id SERIAL PRIMARY KEY,
    version INTEGER NOT NULL UNIQUE CHECK (version >= 1),
    low_threshold DOUBLE PRECISION NOT NULL CHECK (low_threshold >= 0.0 AND low_threshold <= 1.0),
    high_threshold DOUBLE PRECISION NOT NULL CHECK (high_threshold >= low_threshold AND high_threshold <= 1.0),
    author VARCHAR(128) NOT NULL,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
