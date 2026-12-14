-- Migration 019 : Cycle de vie des comptes, révocation JWT (jti), réauthentification,
-- notifications d'inscription et droits à privilèges minimaux (idempotente).

-- 1. Extension de analysts (sans TOTP à cette étape)
ALTER TABLE analysts
    ADD COLUMN IF NOT EXISTS status VARCHAR(32) NOT NULL DEFAULT 'active',
    ADD COLUMN IF NOT EXISTS display_name VARCHAR(128),
    ADD COLUMN IF NOT EXISTS requested_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS approved_by BIGINT REFERENCES analysts(analyst_id),
    ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS rejection_reason TEXT,
    ADD COLUMN IF NOT EXISTS registration_note VARCHAR(200),
    ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS password_changed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS reauth_at TIMESTAMPTZ;

ALTER TABLE analysts DROP CONSTRAINT IF EXISTS analysts_status_check;
ALTER TABLE analysts
    ADD CONSTRAINT analysts_status_check
    CHECK (status IN ('pending', 'active', 'disabled', 'rejected'));

CREATE INDEX IF NOT EXISTS idx_analysts_status_role ON analysts (status, role, active);

-- 2. Table de révocation des jetons JWT (jti)
CREATE TABLE IF NOT EXISTS revoked_tokens (
    jti         VARCHAR(64) PRIMARY KEY,
    analyst_id  BIGINT REFERENCES analysts(analyst_id) ON DELETE CASCADE,
    revoked_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at  TIMESTAMPTZ NOT NULL,
    reason      VARCHAR(64) NOT NULL DEFAULT 'logout'
);

CREATE INDEX IF NOT EXISTS idx_revoked_tokens_expires ON revoked_tokens (expires_at);

-- 3. Notifications d'inscription liées au compte demandé
ALTER TABLE notifications
    ADD COLUMN IF NOT EXISTS related_analyst_id BIGINT REFERENCES analysts(analyst_id) ON DELETE CASCADE;

-- 4. Extension des types d'événements de gouvernance (comptes & inscriptions sans secret)
ALTER TABLE governance_events DROP CONSTRAINT IF EXISTS governance_events_event_type_check;
ALTER TABLE governance_events
    ADD CONSTRAINT governance_events_event_type_check
    CHECK (event_type IN (
        'catalog_scan',
        'retention_dry_run',
        'retention_apply',
        'erasure',
        'account_register',
        'account_approve',
        'account_reject',
        'admin_create',
        'admin_update',
        'admin_delete',
        'admin_password_reset',
        'account_unlock'
    ));

-- 5. Mise à jour des droits à privilèges minimaux (fraudlens_auth, fraudlens_api, fraudlens_batch)
DO $$
DECLARE
    s TEXT := current_schema();
    seq_name TEXT;
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fraudlens_auth') THEN
        IF to_regclass(format('%I.analysts', s)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE %I.analysts TO fraudlens_auth;', s);
            seq_name := pg_get_serial_sequence(format('%I.analysts', s), 'analyst_id');
            IF seq_name IS NOT NULL THEN
                EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_auth;', seq_name);
            END IF;
        END IF;
        IF to_regclass(format('%I.revoked_tokens', s)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT, DELETE ON TABLE %I.revoked_tokens TO fraudlens_auth;', s);
        END IF;
        IF to_regclass(format('%I.notifications', s)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT, UPDATE ON TABLE %I.notifications TO fraudlens_auth;', s);
            seq_name := pg_get_serial_sequence(format('%I.notifications', s), 'notification_id');
            IF seq_name IS NOT NULL THEN
                EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_auth;', seq_name);
            END IF;
        END IF;
        IF to_regclass(format('%I.governance_events', s)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT ON TABLE %I.governance_events TO fraudlens_auth;', s);
            seq_name := pg_get_serial_sequence(format('%I.governance_events', s), 'event_id');
            IF seq_name IS NOT NULL THEN
                EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_auth;', seq_name);
            END IF;
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fraudlens_api') THEN
        IF to_regclass(format('%I.analysts', s)) IS NOT NULL THEN
            EXECUTE format('REVOKE ALL ON TABLE %I.analysts FROM fraudlens_api;', s);
            EXECUTE format(
                'GRANT SELECT (analyst_id, login, display_name, role, active, status, must_change_password, created_at, last_login_at, password_changed_at, reauth_at) ON TABLE %I.analysts TO fraudlens_api;',
                s
            );
        END IF;
        IF to_regclass(format('%I.revoked_tokens', s)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT ON TABLE %I.revoked_tokens TO fraudlens_api;', s);
        END IF;
        IF to_regclass(format('%I.governance_events', s)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT ON TABLE %I.governance_events TO fraudlens_api;', s);
            seq_name := pg_get_serial_sequence(format('%I.governance_events', s), 'event_id');
            IF seq_name IS NOT NULL THEN
                EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_api;', seq_name);
            END IF;
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fraudlens_batch') THEN
        IF to_regclass(format('%I.analysts', s)) IS NOT NULL THEN
            EXECUTE format(
                'GRANT SELECT (analyst_id, role, active, status, created_at) ON TABLE %I.analysts TO fraudlens_batch;',
                s
            );
        END IF;
    END IF;
END
$$;
