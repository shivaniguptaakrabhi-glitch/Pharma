-- 0005_v2_database_versioning_and_tenants_sources.sql
-- Gold Database v2 (Migration 0005+): Database Versioning, Tenants, Auth, Sources,
-- Durable Source-Record Registry, and Append-Only Audit / History Tables.
--
-- Version 1 = 0001..0004 (10 Tata 1mg tables in gold schema)
-- Version 2 = 0005..0008 (37 tables, 3 security_invoker views: Unified ABDM + 1mg + Aptus + Hospitals)

CREATE SCHEMA IF NOT EXISTS gold;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS btree_gin;

-- ============================================================================
-- 1. SCHEMA VERSIONING (v1 -> v2 Tracking inside schema_migrations)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.schema_migrations (
    version TEXT PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE gold.schema_migrations
    ADD COLUMN IF NOT EXISTS major_version INTEGER NOT NULL DEFAULT 2,
    ADD COLUMN IF NOT EXISTS version_label TEXT NOT NULL DEFAULT 'v2';

-- Ensure any previously applied v1 migrations remain explicitly labeled as v1.
UPDATE gold.schema_migrations
SET major_version = 1,
    version_label = 'v1'
WHERE version ~ '^000[1-4](_|$)';

CREATE OR REPLACE FUNCTION gold.fn_tag_schema_migration_version()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.version ~ '^000[1-4](_|$)' THEN
        NEW.major_version := 1;
        NEW.version_label := 'v1';
    ELSE
        NEW.major_version := 2;
        NEW.version_label := 'v2';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_tag_schema_migration_version ON gold.schema_migrations;
CREATE TRIGGER trg_tag_schema_migration_version
    BEFORE INSERT ON gold.schema_migrations
    FOR EACH ROW
    EXECUTE FUNCTION gold.fn_tag_schema_migration_version();

-- Safe UUID parser & session context helpers (strictly fail-closed when unset or malformed).
CREATE OR REPLACE FUNCTION gold.fn_try_uuid(p_val TEXT)
RETURNS UUID
LANGUAGE sql
IMMUTABLE
AS $$
    SELECT CASE
        WHEN p_val ~ '^\s*[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\s*$'
        THEN btrim(p_val)::uuid
        ELSE NULL
    END;
$$;

CREATE OR REPLACE FUNCTION gold.fn_current_tenant_id()
RETURNS UUID
LANGUAGE sql
STABLE
AS $$
    SELECT gold.fn_try_uuid(current_setting('app.current_tenant_id', true));
$$;

CREATE OR REPLACE FUNCTION gold.fn_current_user_subject()
RETURNS TEXT
LANGUAGE sql
STABLE
AS $$
    SELECT NULLIF(current_setting('app.current_user_subject', true), '');
$$;

-- Create & deterministically harden non-inheriting, non-superuser, NOBYPASSRLS roles.
DO $$
DECLARE
    v_role TEXT;
BEGIN
    FOREACH v_role IN ARRAY ARRAY[
        'app_reader',
        'hospital_app_writer',
        'bronze_ingest',
        'silver_transform',
        'gold_publisher',
        'platform_admin'
    ] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_role) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS', v_role);
        ELSE
            EXECUTE format('ALTER ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS', v_role);
        END IF;
    END LOOP;
END $$;

REVOKE bronze_ingest, silver_transform, gold_publisher, platform_admin FROM app_reader, hospital_app_writer;
REVOKE hospital_app_writer FROM app_reader;

-- ============================================================================
-- 2. TENANTS, SETTINGS & MEMBERSHIPS (Hospital Customers Only)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.tenants (
    tenant_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_code TEXT NOT NULL UNIQUE,
    tenant_name TEXT NOT NULL,
    tenant_type TEXT NOT NULL DEFAULT 'hospital'
        CHECK (tenant_type IN ('hospital', 'clinic', 'pharmacy_chain', 'internal_platform')),
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'suspended', 'offboarded')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- Reserve zero UUID as explicit global-scope sentinel in composite ownership keys.
    CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'::uuid)
);

CREATE TABLE IF NOT EXISTS gold.tenant_settings (
    tenant_id UUID PRIMARY KEY
        REFERENCES gold.tenants (tenant_id) ON DELETE CASCADE,
    default_currency TEXT NOT NULL DEFAULT 'INR',
    candidate_matching_policy TEXT NOT NULL DEFAULT 'strict_clinical_drug'
        CHECK (candidate_matching_policy IN ('strict_clinical_drug', 'same_ingredient_and_form', 'same_ingredients')),
    show_unverified_crosswalks BOOLEAN NOT NULL DEFAULT FALSE,
    api_freshness_ttl_hours INTEGER NOT NULL DEFAULT 24 CHECK (api_freshness_ttl_hours > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.tenant_memberships (
    tenant_id UUID NOT NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE CASCADE,
    user_subject TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'reader'
        CHECK (role IN ('reader', 'analyst', 'tenant_admin')),
    allowed_classifications TEXT[] NOT NULL DEFAULT ARRAY['public_catalog', 'commercial_licensed']::TEXT[],
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    verified_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, user_subject)
);

CREATE INDEX IF NOT EXISTS idx_tenant_memberships_subject
    ON gold.tenant_memberships (user_subject)
    WHERE is_active = TRUE;

-- ============================================================================
-- 3. SOURCES, POLICIES, ENTITLEMENTS & INGESTION BATCHES
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.sources (
    source_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_code TEXT NOT NULL UNIQUE,
    source_name TEXT NOT NULL,
    source_type TEXT NOT NULL
        CHECK (source_type IN ('national_registry', 'commercial_catalog', 'hospital_local', 'curated_reference')),
    owner_tenant_id UUID NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    owner_scope_key UUID GENERATED ALWAYS AS (COALESCE(owner_tenant_id, '00000000-0000-0000-0000-000000000000'::uuid)) STORED,
    visibility_scope TEXT NOT NULL DEFAULT 'global'
        CHECK (visibility_scope IN ('global', 'licensed', 'tenant_private')),
    trust_priority INTEGER NOT NULL DEFAULT 100 CHECK (trust_priority >= 0),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_sources_id_scope UNIQUE (source_id, owner_scope_key),
    CHECK (
        (visibility_scope = 'tenant_private' AND owner_tenant_id IS NOT NULL) OR
        (visibility_scope IN ('global', 'licensed') AND owner_tenant_id IS NULL)
    )
);

CREATE TABLE IF NOT EXISTS gold.source_policies (
    source_id UUID PRIMARY KEY
        REFERENCES gold.sources (source_id) ON DELETE CASCADE,
    retention_days INTEGER CHECK (retention_days IS NULL OR retention_days > 0),
    history_retention_days INTEGER CHECK (history_retention_days IS NULL OR history_retention_days > 0),
    redistribution_allowed BOOLEAN NOT NULL DEFAULT FALSE,
    clinical_display_allowed BOOLEAN NOT NULL DEFAULT TRUE,
    commercial_display_allowed BOOLEAN NOT NULL DEFAULT TRUE,
    deletion_policy TEXT NOT NULL DEFAULT 'soft_supersede'
        CHECK (deletion_policy IN ('retain_forever', 'soft_supersede', 'hard_purge_on_expiry')),
    license_expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.tenant_source_entitlements (
    tenant_id UUID NOT NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE CASCADE,
    is_allowed BOOLEAN NOT NULL DEFAULT TRUE,
    allowed_classifications TEXT[] NOT NULL DEFAULT ARRAY['public_catalog', 'commercial_licensed']::TEXT[],
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, source_id)
);

CREATE TABLE IF NOT EXISTS gold.ingestion_batches (
    batch_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    tenant_id UUID NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    owner_scope_key UUID GENERATED ALWAYS AS (COALESCE(tenant_id, '00000000-0000-0000-0000-000000000000'::uuid)) STORED,
    source_version TEXT NOT NULL,
    snomed_edition TEXT,
    snomed_release_version TEXT,
    snomed_effective_time DATE,
    pipeline_run_id TEXT,
    artifact_uri TEXT,
    record_count INTEGER NOT NULL DEFAULT 0 CHECK (record_count >= 0),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CONSTRAINT uq_ingestion_batches_source UNIQUE (batch_id, source_id),
    CONSTRAINT uq_ingestion_batches_source_scope UNIQUE (batch_id, source_id, owner_scope_key)
);

CREATE INDEX IF NOT EXISTS idx_ingestion_batches_source
    ON gold.ingestion_batches (source_id, started_at DESC);

-- ============================================================================
-- 4. DURABLE SOURCE-RECORD IDENTITY REGISTRY
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.source_medicine_records (
    source_record_uuid UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    owner_scope_key UUID GENERATED ALWAYS AS (COALESCE(tenant_id, '00000000-0000-0000-0000-000000000000'::uuid)) STORED,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    external_record_id TEXT NOT NULL,
    entity_scope TEXT NOT NULL
        CHECK (entity_scope IN ('substance', 'dose_form', 'route', 'party', 'brand_family', 'clinical_drug', 'branded_drug', 'presentation', 'offer', 'formulary')),
    batch_id UUID NOT NULL,
    source_version TEXT,
    raw_object_uri TEXT,
    raw_hash TEXT NOT NULL,
    source_updated_at TIMESTAMPTZ,
    retrieved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    fresh_until TIMESTAMPTZ,
    record_status TEXT NOT NULL DEFAULT 'active'
        CHECK (record_status IN ('active', 'withdrawn', 'superseded')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_src_med_rec_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_source_medicine_records_source UNIQUE (source_record_uuid, source_id),
    CONSTRAINT uq_source_medicine_records_source_scope UNIQUE (source_record_uuid, source_id, owner_scope_key)
);

-- ============================================================================
-- 4B. FAIL-CLOSED SECURITY & ENTITLEMENT HELPERS (SECURITY DEFINER, FIXED PATH)
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.fn_has_active_tenant_session()
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM gold.tenants t
        JOIN gold.tenant_memberships tm
          ON tm.tenant_id = t.tenant_id
        WHERE t.tenant_id = gold.fn_current_tenant_id()
          AND t.status = 'active'
          AND tm.user_subject = gold.fn_current_user_subject()
          AND tm.is_active = TRUE
    );
$$;

CREATE OR REPLACE FUNCTION gold.fn_is_tenant_admin()
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM gold.tenants t
        JOIN gold.tenant_memberships tm
          ON tm.tenant_id = t.tenant_id
        WHERE t.tenant_id = gold.fn_current_tenant_id()
          AND t.status = 'active'
          AND tm.user_subject = gold.fn_current_user_subject()
          AND tm.is_active = TRUE
          AND tm.role = 'tenant_admin'
    );
$$;

CREATE OR REPLACE FUNCTION gold.fn_can_access_source(
    p_source_id UUID,
    p_classification TEXT DEFAULT 'public_catalog'
)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM gold.tenants t
        JOIN gold.tenant_memberships tm
          ON tm.tenant_id = t.tenant_id
        JOIN gold.sources s
          ON s.source_id = p_source_id
        JOIN gold.source_policies sp
          ON sp.source_id = s.source_id
        JOIN gold.tenant_source_entitlements tse
          ON tse.tenant_id = t.tenant_id
         AND tse.source_id = s.source_id
        WHERE t.tenant_id = gold.fn_current_tenant_id()
          AND t.status = 'active'
          AND tm.user_subject = gold.fn_current_user_subject()
          AND tm.is_active = TRUE
          AND p_classification IS NOT NULL
          AND p_classification = ANY(tm.allowed_classifications)
          AND s.is_active = TRUE
          AND (s.visibility_scope <> 'tenant_private' OR s.owner_tenant_id = t.tenant_id)
          -- Separate clinical evidence gating from commercial offer gating.
          AND (
              (p_classification = 'public_catalog' AND sp.clinical_display_allowed = TRUE)
              OR (p_classification IN ('commercial_licensed', 'restricted') AND sp.commercial_display_allowed = TRUE)
          )
          AND (sp.license_expires_at IS NULL OR sp.license_expires_at > NOW())
          AND tse.is_allowed = TRUE
          AND (tse.expires_at IS NULL OR tse.expires_at > NOW())
          AND p_classification = ANY(tse.allowed_classifications)
    );
$$;

CREATE OR REPLACE FUNCTION gold.fn_allowed_source_ids(
    p_classification TEXT DEFAULT 'public_catalog'
)
RETURNS SETOF UUID
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
    SELECT DISTINCT s.source_id
    FROM gold.tenants t
    JOIN gold.tenant_memberships tm
      ON tm.tenant_id = t.tenant_id
    JOIN gold.sources s
      ON TRUE
    JOIN gold.source_policies sp
      ON sp.source_id = s.source_id
    JOIN gold.tenant_source_entitlements tse
      ON tse.tenant_id = t.tenant_id
     AND tse.source_id = s.source_id
    WHERE t.tenant_id = gold.fn_current_tenant_id()
      AND t.status = 'active'
      AND tm.user_subject = gold.fn_current_user_subject()
      AND tm.is_active = TRUE
      AND p_classification IS NOT NULL
      AND p_classification = ANY(tm.allowed_classifications)
      AND s.is_active = TRUE
      AND (s.visibility_scope <> 'tenant_private' OR s.owner_tenant_id = t.tenant_id)
      AND (
          (p_classification = 'public_catalog' AND sp.clinical_display_allowed = TRUE)
          OR (p_classification IN ('commercial_licensed', 'restricted') AND sp.commercial_display_allowed = TRUE)
      )
      AND (sp.license_expires_at IS NULL OR sp.license_expires_at > NOW())
      AND tse.is_allowed = TRUE
      AND (tse.expires_at IS NULL OR tse.expires_at > NOW())
      AND p_classification = ANY(tse.allowed_classifications);
$$;

REVOKE ALL ON FUNCTION gold.fn_try_uuid(TEXT) FROM PUBLIC;
REVOKE ALL ON FUNCTION gold.fn_current_tenant_id() FROM PUBLIC;
REVOKE ALL ON FUNCTION gold.fn_current_user_subject() FROM PUBLIC;
REVOKE ALL ON FUNCTION gold.fn_has_active_tenant_session() FROM PUBLIC;
REVOKE ALL ON FUNCTION gold.fn_is_tenant_admin() FROM PUBLIC;
REVOKE ALL ON FUNCTION gold.fn_can_access_source(UUID, TEXT) FROM PUBLIC;
REVOKE ALL ON FUNCTION gold.fn_allowed_source_ids(TEXT) FROM PUBLIC;

GRANT EXECUTE ON FUNCTION gold.fn_try_uuid(TEXT) TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin;
GRANT EXECUTE ON FUNCTION gold.fn_current_tenant_id() TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin;
GRANT EXECUTE ON FUNCTION gold.fn_current_user_subject() TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin;
GRANT EXECUTE ON FUNCTION gold.fn_has_active_tenant_session() TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin;
GRANT EXECUTE ON FUNCTION gold.fn_is_tenant_admin() TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin;
GRANT EXECUTE ON FUNCTION gold.fn_can_access_source(UUID, TEXT) TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin;
GRANT EXECUTE ON FUNCTION gold.fn_allowed_source_ids(TEXT) TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin;

CREATE UNIQUE INDEX IF NOT EXISTS uq_global_source_medicine_records
    ON gold.source_medicine_records (source_id, external_record_id)
    WHERE tenant_id IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_tenant_source_medicine_records
    ON gold.source_medicine_records (tenant_id, source_id, external_record_id)
    WHERE tenant_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_source_medicine_records_batch
    ON gold.source_medicine_records (batch_id);
CREATE INDEX IF NOT EXISTS idx_source_medicine_records_status
    ON gold.source_medicine_records (source_id, record_status, retrieved_at DESC);

-- ============================================================================
-- 5. APPEND-ONLY AUDIT & HISTORY TABLES (INSERT / UPDATE / DELETE / SUPERSEDE)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.audit_events (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_category TEXT NOT NULL
        CHECK (event_category IN ('ingest', 'mapping', 'override', 'approval', 'admin', 'delete', 'publish')),
    tenant_id UUID NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    source_id UUID NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NULL
        REFERENCES gold.ingestion_batches (batch_id) ON DELETE RESTRICT,
    actor_id TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id UUID,
    action TEXT NOT NULL,
    old_state JSONB,
    new_state JSONB,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_events_tenant_time
    ON gold.audit_events (tenant_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_events_entity
    ON gold.audit_events (entity_type, entity_id, occurred_at DESC);

CREATE TABLE IF NOT EXISTS gold.medicine_audit_log (
    history_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    entity_table TEXT NOT NULL,
    entity_uuid UUID NOT NULL,
    tenant_id UUID NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    source_id UUID NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NULL
        REFERENCES gold.ingestion_batches (batch_id) ON DELETE RESTRICT,
    operation TEXT NOT NULL
        CHECK (operation IN ('INSERT', 'UPDATE', 'DELETE', 'SUPERSEDE')),
    valid_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_to TIMESTAMPTZ,
    old_row_data JSONB,
    new_row_data JSONB,
    row_hash TEXT,
    changed_by TEXT NOT NULL DEFAULT current_user,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_medicine_audit_log_entity
    ON gold.medicine_audit_log (entity_table, entity_uuid, changed_at DESC);
CREATE INDEX IF NOT EXISTS idx_medicine_audit_log_tenant
    ON gold.medicine_audit_log (tenant_id, changed_at DESC);

CREATE TABLE IF NOT EXISTS gold.crosswalk_history (
    history_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    crosswalk_id UUID NOT NULL,
    tenant_id UUID NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NULL
        REFERENCES gold.ingestion_batches (batch_id) ON DELETE RESTRICT,
    old_canonical_id UUID,
    new_canonical_id UUID,
    match_method TEXT,
    changed_by TEXT NOT NULL DEFAULT current_user,
    reason TEXT,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_crosswalk_history_cw
    ON gold.crosswalk_history (crosswalk_id, changed_at DESC);
