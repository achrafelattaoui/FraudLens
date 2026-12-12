-- Migration 007 : Journalisation des exécutions de la couche batch Lambda (batch_runs)

CREATE TABLE IF NOT EXISTS batch_runs (
    run_id          BIGSERIAL PRIMARY KEY,
    step_name       TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at     TIMESTAMPTZ,
    rows_processed  BIGINT DEFAULT 0,
    details         JSONB DEFAULT '{}'::jsonb,
    error_message   TEXT
);

CREATE INDEX IF NOT EXISTS idx_batch_runs_step_started ON batch_runs (step_name, started_at DESC);
