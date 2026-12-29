-- 0008_v2_hospital_private_tables.sql
-- Gold Database v2 (Migration 0008): Hospital Private Zone
-- (hospital_formulary, hospital_pricing_stock, hospital_aliases + presentation guards & indexes).

-- 1. HOSPITAL PRIVATE ZONE (Tenant-Scoped Tables + Composite Consistency)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.hospital_formulary (
    formulary_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    -- Optional source/batch/record provenance (manual canonical mappings need not have ETL batch).
    source_record_uuid UUID NULL,
    source_id UUID NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NULL,
    local_drug_code TEXT NOT NULL,
    local_name TEXT NOT NULL,
    clinical_drug_id UUID NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE RESTRICT,
    branded_drug_id UUID NULL
        REFERENCES gold.branded_drugs (branded_drug_id) ON DELETE RESTRICT,
    presentation_id UUID NULL
        REFERENCES gold.presentations (presentation_id) ON DELETE RESTRICT,
    formulary_status TEXT NOT NULL DEFAULT 'active'
        CHECK (formulary_status IN ('active', 'restricted', 'non_formulary', 'retired')),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_hospital_formulary_tenant_id UNIQUE (tenant_id, formulary_id),
    CONSTRAINT uq_hospital_formulary_tenant_code UNIQUE (tenant_id, local_drug_code),
    CONSTRAINT fk_hosp_formulary_record_source
        FOREIGN KEY (source_record_uuid, source_id)
        REFERENCES gold.source_medicine_records (source_record_uuid, source_id) ON DELETE RESTRICT,
    CONSTRAINT fk_hosp_formulary_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT chk_hosp_formulary_source_pairs
        CHECK (
            (source_record_uuid IS NULL OR source_id IS NOT NULL) AND
            (batch_id IS NULL OR source_id IS NOT NULL)
        ),
    -- Ensures Hospital brand matches generic and prevents PostgreSQL MATCH SIMPLE NULL bypass.
    CONSTRAINT fk_hosp_formulary_clinical_branded
        FOREIGN KEY (clinical_drug_id, branded_drug_id)
        REFERENCES gold.branded_drugs (clinical_drug_id, branded_drug_id) ON DELETE RESTRICT,
    CONSTRAINT chk_hosp_formulary_match_simple_nulls
        CHECK (
            (branded_drug_id IS NULL OR clinical_drug_id IS NOT NULL) AND
            (presentation_id IS NULL OR clinical_drug_id IS NOT NULL)
        )
);

CREATE OR REPLACE FUNCTION gold.fn_validate_hospital_formulary_presentation()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    v_pres_clinical_id UUID;
    v_pres_branded_id UUID;
BEGIN
    IF NEW.presentation_id IS NOT NULL THEN
        SELECT p.clinical_drug_id, p.branded_drug_id
        INTO v_pres_clinical_id, v_pres_branded_id
        FROM gold.presentations p
        WHERE p.presentation_id = NEW.presentation_id;

        IF NOT FOUND THEN
            RAISE EXCEPTION 'hospital_formulary presentation_id % does not exist', NEW.presentation_id;
        END IF;

        IF v_pres_clinical_id IS DISTINCT FROM NEW.clinical_drug_id THEN
            RAISE EXCEPTION 'hospital_formulary presentation_id % belongs to clinical_drug_id %, not %',
                NEW.presentation_id, v_pres_clinical_id, NEW.clinical_drug_id;
        END IF;

        IF NEW.branded_drug_id IS NOT NULL AND v_pres_branded_id IS DISTINCT FROM NEW.branded_drug_id THEN
            RAISE EXCEPTION 'hospital_formulary presentation_id % belongs to branded_drug_id %, not %',
                NEW.presentation_id, v_pres_branded_id, NEW.branded_drug_id;
        END IF;

        -- Auto-align branded_drug_id when linking to a branded presentation without supplying it.
        IF NEW.branded_drug_id IS NULL AND v_pres_branded_id IS NOT NULL THEN
            NEW.branded_drug_id := v_pres_branded_id;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION gold.fn_guard_presentation_update_for_formulary()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
BEGIN
    IF (NEW.clinical_drug_id IS DISTINCT FROM OLD.clinical_drug_id)
       OR (NEW.branded_drug_id IS DISTINCT FROM OLD.branded_drug_id) THEN
        IF EXISTS (
            SELECT 1
            FROM gold.hospital_formulary hf
            WHERE hf.presentation_id = NEW.presentation_id
              AND (
                  hf.clinical_drug_id IS DISTINCT FROM NEW.clinical_drug_id
                  OR hf.branded_drug_id IS DISTINCT FROM NEW.branded_drug_id
              )
        ) THEN
            RAISE EXCEPTION 'Cannot change presentation % clinical_drug/brand because hospital_formulary references it',
                NEW.presentation_id;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_guard_presentations_formulary ON gold.presentations;
CREATE TRIGGER trg_guard_presentations_formulary
    AFTER UPDATE OF clinical_drug_id, branded_drug_id ON gold.presentations
    FOR EACH ROW
    EXECUTE FUNCTION gold.fn_guard_presentation_update_for_formulary();

DROP TRIGGER IF EXISTS trg_validate_hospital_formulary_presentation ON gold.hospital_formulary;
CREATE TRIGGER trg_validate_hospital_formulary_presentation
    BEFORE INSERT OR UPDATE ON gold.hospital_formulary
    FOR EACH ROW
    EXECUTE FUNCTION gold.fn_validate_hospital_formulary_presentation();

CREATE TABLE IF NOT EXISTS gold.hospital_pricing_stock (
    pricing_stock_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    formulary_id UUID NOT NULL,
    source_id UUID NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NULL,
    mrp NUMERIC(12, 4) CHECK (mrp IS NULL OR mrp >= 0),
    procurement_cost NUMERIC(12, 4) CHECK (procurement_cost IS NULL OR procurement_cost >= 0),
    stock_qty NUMERIC(14, 4) NOT NULL DEFAULT 0 CHECK (stock_qty >= 0),
    availability_status TEXT NOT NULL DEFAULT 'in_stock'
        CHECK (availability_status IN ('in_stock', 'low_stock', 'out_of_stock', 'discontinued')),
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_hosp_stock_tenant_formulary
        FOREIGN KEY (tenant_id, formulary_id)
        REFERENCES gold.hospital_formulary (tenant_id, formulary_id) ON DELETE CASCADE,
    CONSTRAINT fk_hosp_stock_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT chk_hosp_stock_source_pairs
        CHECK (batch_id IS NULL OR source_id IS NOT NULL),
    -- Strictly enforces ONE current pricing/stock row per formulary item.
    CONSTRAINT uq_hosp_stock_one_current_row UNIQUE (tenant_id, formulary_id)
);

CREATE INDEX IF NOT EXISTS idx_hospital_pricing_stock_avail
    ON gold.hospital_pricing_stock (tenant_id, availability_status, mrp);

CREATE TABLE IF NOT EXISTS gold.hospital_aliases (
    alias_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    formulary_id UUID NULL,
    ingredient_id UUID NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE CASCADE,
    clinical_drug_id UUID NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    branded_drug_id UUID NULL
        REFERENCES gold.branded_drugs (branded_drug_id) ON DELETE CASCADE,
    presentation_id UUID NULL
        REFERENCES gold.presentations (presentation_id) ON DELETE CASCADE,
    alias_text TEXT NOT NULL,
    alias_kind TEXT NOT NULL DEFAULT 'local_name',
    source_id UUID NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_hosp_alias_tenant_formulary
        FOREIGN KEY (tenant_id, formulary_id)
        REFERENCES gold.hospital_formulary (tenant_id, formulary_id) ON DELETE CASCADE,
    CONSTRAINT fk_hosp_alias_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT chk_hosp_alias_source_pairs
        CHECK (batch_id IS NULL OR source_id IS NOT NULL),
    CONSTRAINT chk_hosp_alias_single_canonical
        CHECK (num_nonnulls(ingredient_id, clinical_drug_id, branded_drug_id, presentation_id) <= 1)
);

CREATE INDEX IF NOT EXISTS idx_hospital_aliases_tenant_formulary
    ON gold.hospital_aliases (tenant_id, formulary_id);

CREATE INDEX IF NOT EXISTS idx_hospital_aliases_trgm
    ON gold.hospital_aliases USING GIN (alias_text gin_trgm_ops);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_opclass oc
        JOIN pg_am am ON am.oid = oc.opcmethod
        WHERE am.amname = 'gin' AND oc.opcname = 'uuid_ops'
    ) THEN
        EXECUTE 'CREATE INDEX IF NOT EXISTS idx_hospital_aliases_tenant_trgm ON gold.hospital_aliases USING GIN (tenant_id, alias_text gin_trgm_ops)';
    END IF;
END $$;

