-- Migration 018 : Microservice d'authentification — rôle dédié fraudlens_auth
-- et restriction des droits de fraudlens_api sur la table analysts (idempotente).
-- Seul fraudlens_auth peut lire password_hash/failed_attempts/locked_until et écrire dans analysts.

DO $$
DECLARE
    role_name TEXT := 'fraudlens_auth';
    s TEXT := current_schema();
    db_name TEXT := current_database();
    seq_name TEXT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
        EXECUTE format(
            'CREATE ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;',
            role_name
        );
    ELSE
        EXECUTE format(
            'ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;',
            role_name
        );
    END IF;

    -- Privilèges minimaux : aucun DDL, aucune création d'objet
    EXECUTE format('REVOKE CREATE ON DATABASE %I FROM %I;', db_name, role_name);
    EXECUTE format('REVOKE ALL ON SCHEMA %I FROM %I;', s, role_name);
    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM %I;', s, role_name);
    EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM %I;', s, role_name);
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I;', s, role_name);

    -- fraudlens_auth : gestion exclusive des identifiants et comptes (analysts) + journal d'accès (access_log)
    IF to_regclass(format('%I.analysts', s)) IS NOT NULL THEN
        EXECUTE format('GRANT SELECT, INSERT, UPDATE ON TABLE %I.analysts TO fraudlens_auth;', s);
        seq_name := pg_get_serial_sequence(format('%I.analysts', s), 'analyst_id');
        IF seq_name IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_auth;', seq_name);
        END IF;

        -- Réduit fraudlens_api à la lecture seule des colonnes non secrètes d'analysts
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fraudlens_api') THEN
            EXECUTE format('REVOKE ALL ON TABLE %I.analysts FROM fraudlens_api;', s);
            EXECUTE format(
                'GRANT SELECT (analyst_id, login, role, active, must_change_password, created_at) ON TABLE %I.analysts TO fraudlens_api;',
                s
            );
            IF seq_name IS NOT NULL THEN
                EXECUTE format('REVOKE ALL ON SEQUENCE %s FROM fraudlens_api;', seq_name);
            END IF;
        END IF;
    END IF;

    IF to_regclass(format('%I.access_log', s)) IS NOT NULL THEN
        EXECUTE format('GRANT SELECT, INSERT ON TABLE %I.access_log TO fraudlens_auth;', s);
        seq_name := pg_get_serial_sequence(format('%I.access_log', s), 'log_id');
        IF seq_name IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_auth;', seq_name);
        END IF;
    END IF;

    -- Aucun accès au schéma analytique mart pour fraudlens_auth
    IF EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'mart') THEN
        EXECUTE 'REVOKE ALL ON SCHEMA mart FROM fraudlens_auth;';
        EXECUTE 'REVOKE ALL ON ALL TABLES IN SCHEMA mart FROM fraudlens_auth;';
    END IF;
END
$$;
