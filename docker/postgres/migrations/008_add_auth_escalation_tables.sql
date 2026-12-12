-- Migration 008 : Authentification, escalades, notifications et journal d'accès RGPD (idempotente)

ALTER TABLE analysts
    ADD COLUMN IF NOT EXISTS active BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS must_change_password BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE alerts
    ADD COLUMN IF NOT EXISTS escalated BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS escalations (
    escalation_id   BIGSERIAL PRIMARY KEY,
    alert_id        BIGINT NOT NULL UNIQUE REFERENCES alerts(alert_id) ON DELETE CASCADE,
    reported_by     BIGINT NOT NULL REFERENCES analysts(analyst_id),
    reason          TEXT NOT NULL CHECK (reason IN ('fraude_confirmée', 'signalement_manuel')),
    comment         TEXT,
    status          TEXT NOT NULL DEFAULT 'reçue'
                        CHECK (status IN ('reçue', 'en_traitement', 'traitée')),
    handled_by      BIGINT REFERENCES analysts(analyst_id),
    admin_decision  TEXT CHECK (admin_decision IS NULL OR admin_decision IN (
                        'blocage_confirmé', 'classée_sans_suite', 'à_investiguer'
                    )),
    admin_comment   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    handled_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_escalations_status_created ON escalations (status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_escalations_reported_by ON escalations (reported_by);

CREATE TABLE IF NOT EXISTS escalation_events (
    event_id            BIGSERIAL PRIMARY KEY,
    escalation_id       BIGINT NOT NULL REFERENCES escalations(escalation_id) ON DELETE CASCADE,
    actor_analyst_id    BIGINT REFERENCES analysts(analyst_id),
    action              TEXT NOT NULL,
    old_status          TEXT,
    new_status          TEXT,
    details             JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION prevent_escalation_events_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'escalation_events est un journal immuable : % interdit.', TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_escalation_events_immutable ON escalation_events;
CREATE TRIGGER trg_escalation_events_immutable
BEFORE UPDATE OR DELETE ON escalation_events
FOR EACH ROW EXECUTE FUNCTION prevent_escalation_events_mutation();

CREATE TABLE IF NOT EXISTS notifications (
    notification_id         BIGSERIAL PRIMARY KEY,
    recipient_analyst_id    BIGINT NOT NULL REFERENCES analysts(analyst_id),
    escalation_id           BIGINT NOT NULL REFERENCES escalations(escalation_id) ON DELETE CASCADE,
    type                    TEXT NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    read_at                 TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_notifications_recipient_unread
    ON notifications (recipient_analyst_id, read_at, created_at DESC);

CREATE TABLE IF NOT EXISTS access_log (
    log_id      BIGSERIAL PRIMARY KEY,
    analyst_id  BIGINT REFERENCES analysts(analyst_id),
    action      TEXT NOT NULL,
    resource    TEXT NOT NULL,
    result      TEXT NOT NULL CHECK (result IN ('autorisé', 'refusé')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_access_log_created ON access_log (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_access_log_analyst ON access_log (analyst_id, created_at DESC);
