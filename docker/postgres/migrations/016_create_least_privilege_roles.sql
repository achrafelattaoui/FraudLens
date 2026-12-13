-- Migration 016 : Rôles PostgreSQL à privilèges minimaux par service (idempotente)
-- Rôles : fraudlens_scoring, fraudlens_api, fraudlens_batch, fraudlens_grafana.
-- Aucun mot de passe en clair ni codé en dur ici (définis par src.governance.db_roles depuis .env).
-- Aucun de ces rôles n'est superutilisateur, ne possède de table ni ne peut créer de schéma/rôle.

DO $$
DECLARE
    role_name TEXT;
    s TEXT := current_schema();
    db_name TEXT := current_database();
    tbl TEXT;
    seq_name TEXT;
BEGIN
    FOREACH role_name IN ARRAY ARRAY[
        'fraudlens_scoring',
        'fraudlens_api',
        'fraudlens_batch',
        'fraudlens_grafana'
    ]
    LOOP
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

        -- Interdit toute création de schéma/objet au niveau base ou schéma
        EXECUTE format('REVOKE CREATE ON DATABASE %I FROM %I;', db_name, role_name);
        EXECUTE format('REVOKE ALL ON SCHEMA %I FROM %I;', s, role_name);
        EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM %I;', s, role_name);
        EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM %I;', s, role_name);
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I;', s, role_name);
    END LOOP;

    -- Supprime le droit CREATE sur le schéma courant et les accès par défaut pour PUBLIC
    EXECUTE format('REVOKE CREATE ON SCHEMA %I FROM PUBLIC;', s);
    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM PUBLIC;', s);

    -- Fonction utilitaire sécurisée (sans exposer analysts.login ni password_hash au rôle batch)
    EXECUTE format(
        $fn$
        CREATE OR REPLACE FUNCTION %I.resolve_analyst_id(p_login TEXT)
        RETURNS BIGINT
        LANGUAGE sql
        STABLE
        SECURITY DEFINER
        AS $body$
            SELECT analyst_id FROM %I.analysts WHERE login = p_login LIMIT 1;
        $body$;
        $fn$,
        s, s
    );
    EXECUTE format('REVOKE ALL ON FUNCTION %I.resolve_analyst_id(TEXT) FROM PUBLIC;', s);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %I.resolve_analyst_id(TEXT) TO fraudlens_batch;', s);

    -- ------------------------------------------------------------------
    -- 1. fraudlens_scoring : alerts (INSERT, SELECT), alert_events (INSERT),
    --    pipeline_metrics (INSERT), model_settings (SELECT).
    --    AUCUN accès à analysts, escalations, notifications, access_log, etc.
    -- ------------------------------------------------------------------
    IF to_regclass(format('%I.alerts', s)) IS NOT NULL THEN
        EXECUTE format('GRANT SELECT, INSERT ON TABLE %I.alerts TO fraudlens_scoring;', s);
        seq_name := pg_get_serial_sequence(format('%I.alerts', s), 'alert_id');
        IF seq_name IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_scoring;', seq_name);
        END IF;
    END IF;
    IF to_regclass(format('%I.alert_events', s)) IS NOT NULL THEN
        EXECUTE format('GRANT INSERT ON TABLE %I.alert_events TO fraudlens_scoring;', s);
        seq_name := pg_get_serial_sequence(format('%I.alert_events', s), 'event_id');
        IF seq_name IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_scoring;', seq_name);
        END IF;
    END IF;
    IF to_regclass(format('%I.pipeline_metrics', s)) IS NOT NULL THEN
        EXECUTE format('GRANT INSERT ON TABLE %I.pipeline_metrics TO fraudlens_scoring;', s);
        seq_name := pg_get_serial_sequence(format('%I.pipeline_metrics', s), 'metric_id');
        IF seq_name IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_scoring;', seq_name);
        END IF;
    END IF;
    IF to_regclass(format('%I.model_settings', s)) IS NOT NULL THEN
        EXECUTE format('GRANT SELECT ON TABLE %I.model_settings TO fraudlens_scoring;', s);
    END IF;

    -- ------------------------------------------------------------------
    -- 2. fraudlens_api :
    --    - alerts, escalations, notifications, analysts, access_log : SELECT, INSERT, UPDATE
    --    - alert_events, escalation_events : INSERT, SELECT uniquement (jamais UPDATE/DELETE)
    --    - model_settings : SELECT, INSERT, UPDATE (UPDATE requis pour LOCK TABLE SHARE ROW EXCLUSIVE)
    --    - tables de suivi en lecture seule (+ mart.* si présent)
    -- ------------------------------------------------------------------
    FOREACH tbl IN ARRAY ARRAY['alerts', 'escalations', 'notifications', 'analysts', 'access_log', 'model_settings']
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT, UPDATE ON TABLE %I.%I TO fraudlens_api;', s, tbl);
        END IF;
    END LOOP;
    FOREACH tbl IN ARRAY ARRAY['alert_events', 'escalation_events']
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT ON TABLE %I.%I TO fraudlens_api;', s, tbl);
        END IF;
    END LOOP;
    FOREACH tbl IN ARRAY ARRAY[
        'model_decisions', 'batch_runs', 'drift_reports',
        'pipeline_metrics', 'catalog_tables', 'catalog_columns', 'governance_events'
    ]
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT ON TABLE %I.%I TO fraudlens_api;', s, tbl);
        END IF;
    END LOOP;
    FOR tbl, seq_name IN
        SELECT c.relname, pg_get_serial_sequence(format('%I.%I', s, c.relname), a.attname)
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        WHERE n.nspname = s AND c.relkind = 'r'
          AND c.relname IN (
              'alerts', 'alert_events', 'escalations', 'escalation_events',
              'notifications', 'analysts', 'access_log', 'model_settings'
          )
    LOOP
        IF seq_name IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_api;', seq_name);
        END IF;
    END LOOP;

    -- ------------------------------------------------------------------
    -- 3. fraudlens_batch :
    --    - analysts : SELECT limité aux colonnes (analyst_id, role, active, created_at)
    --    - lecture tables opérationnelles/référence
    --    - batch_runs, drift_reports, governance_events, catalog_* : SELECT, INSERT, UPDATE (+ DELETE catalog_*)
    --    - model_decisions : SELECT, INSERT uniquement
    --    - notifications : SELECT, INSERT
    --    - alerts, escalations : UPDATE (effacement RGPD)
    -- ------------------------------------------------------------------
    IF to_regclass(format('%I.analysts', s)) IS NOT NULL THEN
        EXECUTE format(
            'GRANT SELECT (analyst_id, role, active, created_at) ON TABLE %I.analysts TO fraudlens_batch;',
            s
        );
    END IF;
    FOREACH tbl IN ARRAY ARRAY[
        'alerts', 'alert_events', 'escalations', 'escalation_events',
        'model_settings', 'access_log', 'pipeline_metrics', 'schema_migrations'
    ]
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT ON TABLE %I.%I TO fraudlens_batch;', s, tbl);
        END IF;
    END LOOP;
    FOREACH tbl IN ARRAY ARRAY['batch_runs', 'drift_reports', 'governance_events']
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT, UPDATE ON TABLE %I.%I TO fraudlens_batch;', s, tbl);
        END IF;
    END LOOP;
    FOREACH tbl IN ARRAY ARRAY['catalog_tables', 'catalog_columns']
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE %I.%I TO fraudlens_batch;', s, tbl);
        END IF;
    END LOOP;
    FOREACH tbl IN ARRAY ARRAY['model_decisions', 'notifications']
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT, INSERT ON TABLE %I.%I TO fraudlens_batch;', s, tbl);
        END IF;
    END LOOP;
    FOREACH tbl IN ARRAY ARRAY['alerts', 'escalations']
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT UPDATE ON TABLE %I.%I TO fraudlens_batch;', s, tbl);
        END IF;
    END LOOP;
    FOR tbl, seq_name IN
        SELECT c.relname, pg_get_serial_sequence(format('%I.%I', s, c.relname), a.attname)
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        WHERE n.nspname = s AND c.relkind = 'r'
          AND c.relname IN (
              'batch_runs', 'drift_reports', 'governance_events',
              'catalog_tables', 'catalog_columns', 'model_decisions', 'notifications'
          )
    LOOP
        IF seq_name IS NOT NULL THEN
            EXECUTE format('GRANT USAGE, SELECT, UPDATE ON SEQUENCE %s TO fraudlens_batch;', seq_name);
        END IF;
    END LOOP;

    -- ------------------------------------------------------------------
    -- 4. fraudlens_grafana : SELECT uniquement sur pipeline_metrics,
    --    batch_runs, drift_reports et schéma mart.
    -- ------------------------------------------------------------------
    FOREACH tbl IN ARRAY ARRAY['pipeline_metrics', 'batch_runs', 'drift_reports']
    LOOP
        IF to_regclass(format('%I.%I', s, tbl)) IS NOT NULL THEN
            EXECUTE format('GRANT SELECT ON TABLE %I.%I TO fraudlens_grafana;', s, tbl);
        END IF;
    END LOOP;

    -- Droits sur le schéma analytique mart (si déjà créé dans la base)
    IF EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'mart') THEN
        REVOKE CREATE ON SCHEMA mart FROM PUBLIC;
        REVOKE ALL ON SCHEMA mart FROM fraudlens_scoring, fraudlens_api, fraudlens_batch, fraudlens_grafana;
        REVOKE ALL ON ALL TABLES IN SCHEMA mart FROM fraudlens_scoring, fraudlens_api, fraudlens_batch, fraudlens_grafana;

        GRANT USAGE ON SCHEMA mart TO fraudlens_api, fraudlens_batch, fraudlens_grafana;
        GRANT SELECT ON ALL TABLES IN SCHEMA mart TO fraudlens_api, fraudlens_grafana;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mart TO fraudlens_batch;
    END IF;
END
$$;
