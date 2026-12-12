-- Migration 012 : Métriques de pipeline par micro-lot pour Grafana (profil bi).

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric_id               BIGSERIAL PRIMARY KEY,
    batch_id                INTEGER NOT NULL,
    topic                   VARCHAR(128) NOT NULL,
    model_version           VARCHAR(32),
    model_alias             VARCHAR(64),
    settings_version        INTEGER,
    rows_scored             INTEGER NOT NULL CHECK (rows_scored >= 0),
    alerts_created          INTEGER NOT NULL DEFAULT 0 CHECK (alerts_created >= 0),
    spark_ms                DOUBLE PRECISION NOT NULL DEFAULT 0,
    explain_ms              DOUBLE PRECISION NOT NULL DEFAULT 0,
    pg_ms                   DOUBLE PRECISION NOT NULL DEFAULT 0,
    delta_ms                DOUBLE PRECISION NOT NULL DEFAULT 0,
    total_ms                DOUBLE PRECISION NOT NULL DEFAULT 0,
    throughput_tps          DOUBLE PRECISION NOT NULL DEFAULT 0,
    alert_latency_median_ms DOUBLE PRECISION,
    alert_latency_p95_ms    DOUBLE PRECISION,
    kafka_lag               BIGINT NOT NULL DEFAULT 0 CHECK (kafka_lag >= 0),
    recorded_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_recorded_at ON pipeline_metrics (recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_topic_batch ON pipeline_metrics (topic, batch_id);
