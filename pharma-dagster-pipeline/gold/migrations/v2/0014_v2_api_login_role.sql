-- 0014_v2_api_login_role.sql
-- Gold Database v2 (Migration 0014): Least-Privilege Login Role (`pharma_api_ro`)
-- inheriting non-login RLS group role `app_reader`.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pharma_api_ro') THEN
        CREATE ROLE pharma_api_ro
            LOGIN
            INHERIT
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOBYPASSRLS;
    ELSE
        ALTER ROLE pharma_api_ro
            LOGIN
            INHERIT
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOBYPASSRLS;
    END IF;
END $$;

GRANT app_reader TO pharma_api_ro;

DO $$
DECLARE
    v_schema TEXT;
BEGIN
    SELECT n.nspname INTO v_schema
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = 'gold.tenants'::regclass;

    EXECUTE format('GRANT USAGE ON SCHEMA %I TO pharma_api_ro', v_schema);
    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO pharma_api_ro', v_schema);
    IF EXISTS (
        SELECT 1
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = v_schema
          AND p.proname = 'fn_search_candidate_presentations'
    ) THEN
        EXECUTE format(
            'GRANT EXECUTE ON FUNCTION %I.fn_search_candidate_presentations(TEXT, TEXT, TEXT, TEXT, TEXT, BOOLEAN) TO pharma_api_ro',
            v_schema
        );
    END IF;
END $$;
