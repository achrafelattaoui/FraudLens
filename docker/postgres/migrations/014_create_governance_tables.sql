-- Migration 014 : Tables de gouvernance RGPD et catalogue léger de métadonnées.

CREATE TABLE IF NOT EXISTS catalog_tables (
    table_id            BIGSERIAL PRIMARY KEY,
    storage_kind        VARCHAR(32) NOT NULL CHECK (storage_kind IN ('delta', 'postgresql')),
    layer               VARCHAR(32) NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold', 'mart', 'operationnel')),
    table_name          VARCHAR(256) NOT NULL UNIQUE,
    location            TEXT NOT NULL,
    row_count           BIGINT NOT NULL DEFAULT 0,
    last_updated_at     TIMESTAMPTZ,
    description         TEXT,
    lineage_upstream    TEXT,
    lineage_downstream  TEXT,
    scanned_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS catalog_columns (
    column_id           BIGSERIAL PRIMARY KEY,
    table_name          VARCHAR(256) NOT NULL REFERENCES catalog_tables (table_name) ON DELETE CASCADE,
    column_name         VARCHAR(128) NOT NULL,
    data_type           VARCHAR(128) NOT NULL,
    pii_classification  VARCHAR(32) NOT NULL CHECK (pii_classification IN ('personnelle', 'pseudonymisée', 'non personnelle')),
    description         TEXT,
    UNIQUE (table_name, column_name)
);

CREATE INDEX IF NOT EXISTS idx_catalog_columns_pii ON catalog_columns (pii_classification);

CREATE TABLE IF NOT EXISTS governance_events (
    event_id            BIGSERIAL PRIMARY KEY,
    event_type          VARCHAR(32) NOT NULL CHECK (event_type IN ('catalog_scan', 'retention_dry_run', 'retention_apply', 'erasure')),
    actor               VARCHAR(128) NOT NULL DEFAULT 'system',
    mode                VARCHAR(32) NOT NULL DEFAULT 'apply',
    target_hash         VARCHAR(64),
    affected_counts     JSONB NOT NULL DEFAULT '{}'::jsonb,
    details             TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_governance_events_created_at ON governance_events (created_at DESC);

CREATE OR REPLACE FUNCTION prevent_governance_events_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'La table governance_events est un journal immuable : opération % interdite.', TG_OP
        USING ERRCODE = '42501';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_governance_events_no_update_delete ON governance_events;
CREATE TRIGGER trg_governance_events_no_update_delete
    BEFORE UPDATE OR DELETE ON governance_events
    FOR EACH ROW
    EXECUTE FUNCTION prevent_governance_events_mutation();
