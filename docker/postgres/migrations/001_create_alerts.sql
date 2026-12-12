-- Migration 001 : Création de la table des alertes de fraude (idempotente)

CREATE TABLE IF NOT EXISTS alerts (
    alert_id BIGSERIAL PRIMARY KEY,
    transaction_id BIGINT NOT NULL UNIQUE,
    customer_pseudo_id VARCHAR(128) NOT NULL,
    type VARCHAR(32) NOT NULL,
    amount DOUBLE PRECISION NOT NULL CHECK (amount >= 0),
    score DOUBLE PRECISION NOT NULL,
    decision VARCHAR(32) NOT NULL CHECK (decision IN ('vérifier', 'bloquer simulé')),
    status VARCHAR(32) NOT NULL DEFAULT 'nouvelle'
        CHECK (status IN ('nouvelle', 'en_cours', 'confirmée', 'rejetée')),
    priority INTEGER NOT NULL CHECK (priority >= 1),
    analyst VARCHAR(128),
    verdict VARCHAR(64),
    verdict_at TIMESTAMPTZ,
    comment TEXT,
    model_version VARCHAR(64) NOT NULL,
    explanation JSONB,
    explanation_text TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alerts_queue
    ON alerts (status, priority ASC, score DESC, amount DESC, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_alerts_analyst_status
    ON alerts (analyst, status);
