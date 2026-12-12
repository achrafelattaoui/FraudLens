-- Migration 002 : Journal immuable des événements sur les alertes (idempotente)

CREATE TABLE IF NOT EXISTS alert_events (
    event_id BIGSERIAL PRIMARY KEY,
    alert_id BIGINT NOT NULL REFERENCES alerts (alert_id) ON DELETE RESTRICT,
    old_status VARCHAR(32),
    new_status VARCHAR(32) NOT NULL
        CHECK (new_status IN ('nouvelle', 'en_cours', 'confirmée', 'rejetée')),
    analyst VARCHAR(128),
    source VARCHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    comment TEXT
);

CREATE INDEX IF NOT EXISTS idx_alert_events_alert_time
    ON alert_events (alert_id, created_at ASC, event_id ASC);

CREATE OR REPLACE FUNCTION prevent_alert_events_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'La table alert_events est un journal immuable : opération % interdite.', TG_OP
        USING ERRCODE = '42501';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_alert_events_no_update_delete ON alert_events;
CREATE TRIGGER trg_alert_events_no_update_delete
    BEFORE UPDATE OR DELETE ON alert_events
    FOR EACH ROW
    EXECUTE FUNCTION prevent_alert_events_mutation();
