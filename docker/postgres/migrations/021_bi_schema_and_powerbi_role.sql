-- Migration 021 : Schéma PostgreSQL `bi` (vues et tables Power BI sans PII ni commentaires libres),
-- rôle en lecture seule `fraudlens_powerbi`, et droit SELECT Grafana sur `model_decisions` (idempotente).

CREATE SCHEMA IF NOT EXISTS bi;

DO $$
DECLARE
    pbi_role TEXT := 'fraudlens_powerbi';
    db_name TEXT := current_database();
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = pbi_role) THEN
        EXECUTE format(
            'CREATE ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;',
            pbi_role
        );
    ELSE
        EXECUTE format(
            'ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;',
            pbi_role
        );
    END IF;

    -- Privilèges minimaux : aucun DDL, aucun accès à public ou mart
    EXECUTE format('REVOKE CREATE ON DATABASE %I FROM %I;', db_name, pbi_role);
    EXECUTE format('REVOKE ALL ON SCHEMA public FROM %I;', pbi_role);
    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA public FROM %I;', pbi_role);
    EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM %I;', pbi_role);

    IF EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'mart') THEN
        EXECUTE format('REVOKE ALL ON SCHEMA mart FROM %I;', pbi_role);
        EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA mart FROM %I;', pbi_role);
    END IF;

    EXECUTE format('GRANT USAGE ON SCHEMA bi TO %I;', pbi_role);
    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA bi TO %I;', pbi_role);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA bi GRANT SELECT ON TABLES TO %I;', pbi_role);

    -- Droit d'annotations Grafana sur model_decisions
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fraudlens_grafana')
       AND to_regclass('public.model_decisions') IS NOT NULL THEN
        EXECUTE 'GRANT SELECT ON TABLE public.model_decisions TO fraudlens_grafana;';
    END IF;
END
$$;
