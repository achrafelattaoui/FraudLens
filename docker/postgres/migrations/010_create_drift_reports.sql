-- Migration 010 : Table des rapports de dérive Evidently (drift_reports, idempotente)

CREATE TABLE IF NOT EXISTS drift_reports (
    report_id               BIGSERIAL PRIMARY KEY,
    window_label            TEXT NOT NULL,
    reference_window        TEXT NOT NULL,
    drifted_share           DOUBLE PRECISION NOT NULL,
    dataset_drift           BOOLEAN NOT NULL,
    score_drift             BOOLEAN NOT NULL,
    score_drift_p_value     DOUBLE PRECISION,
    drifted_features_count  INTEGER NOT NULL,
    total_features_count    INTEGER NOT NULL,
    report_path             TEXT NOT NULL,
    mlflow_run_id           TEXT,
    details                 JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_drift_reports_created ON drift_reports (created_at DESC);
