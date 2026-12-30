-- 0006_v2_core_medicine_entities_and_crosswalk.sql
-- Gold Database v2 (Migration 0006): Reference Lookups with SNOMED Release Governance,
-- Ingredients, Clinical Drugs, Dissected Ingredients, Branded Drugs, Presentations
-- (with true pack-level uniqueness & NULL-safe composite FKs), Canonical Crosswalk,
-- and Entity Aliases.

-- ============================================================================
-- 1. CLINICAL REFERENCE LOOKUPS (Built-in ABDM SNOMED SCTIDs + Release Governance)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.dose_forms (
    dose_form_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    snomed_sctid BIGINT UNIQUE,
    name TEXT NOT NULL,
    snomed_edition TEXT,
    snomed_release_version TEXT,
    snomed_effective_time DATE,
    snomed_is_active BOOLEAN NOT NULL DEFAULT TRUE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_dose_forms_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS gold.routes_of_administration (
    route_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    snomed_sctid BIGINT UNIQUE,
    name TEXT NOT NULL,
    snomed_edition TEXT,
    snomed_release_version TEXT,
    snomed_effective_time DATE,
    snomed_is_active BOOLEAN NOT NULL DEFAULT TRUE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_routes_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS gold.brand_families (
    brand_family_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    abdm_product_sctid BIGINT UNIQUE,
    family_name TEXT NOT NULL,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_brand_families_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS gold.parties (
    party_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    abdm_supplier_sctid BIGINT UNIQUE,
    party_name TEXT NOT NULL,
    normalized_slug TEXT NOT NULL UNIQUE,
    country TEXT,
    address TEXT,
    pincode TEXT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_parties_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_parties_name_trgm
    ON gold.parties USING GIN (party_name gin_trgm_ops);

-- ============================================================================
-- 2. INGREDIENTS (Individually Searchable Active Substances)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.ingredients (
    ingredient_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    snomed_sctid BIGINT UNIQUE,
    ingredient_name TEXT NOT NULL,
    ingredient_slug TEXT NOT NULL UNIQUE,
    snomed_edition TEXT,
    snomed_release_version TEXT,
    snomed_effective_time DATE,
    snomed_is_active BOOLEAN NOT NULL DEFAULT TRUE,
    cas_number TEXT,
    unii TEXT,
    molecular_formula TEXT,
    molecular_weight TEXT,
    smiles TEXT,
    inchi TEXT,
    iupac_name TEXT,
    description TEXT,
    toxicity TEXT,
    merged_into_id UUID NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'merged', 'inactive')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_ingredients_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CHECK (merged_into_id IS DISTINCT FROM ingredient_id)
);

CREATE INDEX IF NOT EXISTS idx_ingredients_name_trgm
    ON gold.ingredients USING GIN (ingredient_name gin_trgm_ops);

-- ============================================================================
-- 3. CLINICAL DRUGS + ROUTES + DISSECTED INGREDIENTS
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.clinical_drugs (
    clinical_drug_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    abdm_generic_sctid BIGINT UNIQUE,
    canonical_name TEXT NOT NULL,
    snomed_edition TEXT,
    snomed_release_version TEXT,
    snomed_effective_time DATE,
    snomed_is_active BOOLEAN NOT NULL DEFAULT TRUE,
    salt_composition_display TEXT,
    ingredient_count SMALLINT NOT NULL DEFAULT 0 CHECK (ingredient_count >= 0),
    dose_form_id UUID NULL
        REFERENCES gold.dose_forms (dose_form_id) ON DELETE RESTRICT,
    release_characteristic TEXT,
    therapeutic_role TEXT,
    indication TEXT,
    contraindication TEXT,
    abdm_classification TEXT,
    regulatory_source TEXT,
    merged_into_id UUID NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'merged', 'inactive')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_clinical_drugs_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CHECK (merged_into_id IS DISTINCT FROM clinical_drug_id)
);

CREATE INDEX IF NOT EXISTS idx_clinical_drugs_name_trgm
    ON gold.clinical_drugs USING GIN (canonical_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_clinical_drugs_attributes
    ON gold.clinical_drugs (dose_form_id, release_characteristic, ingredient_count);

CREATE TABLE IF NOT EXISTS gold.clinical_drug_routes (
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    route_id UUID NOT NULL
        REFERENCES gold.routes_of_administration (route_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_clinical_drug_routes_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    PRIMARY KEY (clinical_drug_id, route_id)
);

CREATE TABLE IF NOT EXISTS gold.clinical_drug_ingredients (
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    ingredient_id UUID NOT NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE RESTRICT,
    ingredient_order INTEGER NOT NULL CHECK (ingredient_order > 0),
    ingredient_name TEXT NOT NULL,
    strength_raw TEXT,
    strength_value NUMERIC(14, 6),
    strength_unit TEXT,
    strength_mg NUMERIC(18, 6) NULL CHECK (strength_mg IS NULL OR strength_mg >= 0),
    normalized_value NUMERIC(18, 6) CHECK (normalized_value IS NULL OR normalized_value >= 0),
    normalized_unit TEXT,
    denominator_value NUMERIC(14, 6) CHECK (denominator_value IS NULL OR denominator_value > 0),
    denominator_unit TEXT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_clinical_drug_ing_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    -- ingredient_order is intentionally excluded from PK so duplicate salt cannot be entered twice.
    PRIMARY KEY (clinical_drug_id, ingredient_id),
    CONSTRAINT uq_clinical_drug_ingredients_order UNIQUE (clinical_drug_id, ingredient_order)
);

CREATE INDEX IF NOT EXISTS idx_clinical_drug_ing_search
    ON gold.clinical_drug_ingredients (ingredient_id, normalized_unit, normalized_value, clinical_drug_id);
CREATE INDEX IF NOT EXISTS idx_clinical_drug_ing_mg
    ON gold.clinical_drug_ingredients (ingredient_id, strength_mg, clinical_drug_id)
    WHERE strength_mg IS NOT NULL;

-- ============================================================================
-- 4. BRANDED DRUGS & COMMERCIAL PRESENTATIONS (Pack SKUs)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.branded_drugs (
    branded_drug_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    abdm_brand_sctid BIGINT UNIQUE,
    clinical_drug_id UUID NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE RESTRICT,
    brand_family_id UUID NULL
        REFERENCES gold.brand_families (brand_family_id) ON DELETE RESTRICT,
    supplier_id UUID NULL
        REFERENCES gold.parties (party_id) ON DELETE RESTRICT,
    brand_drug_name TEXT NOT NULL,
    license_number TEXT,
    license_status TEXT,
    excipient TEXT,
    merged_into_id UUID NULL
        REFERENCES gold.branded_drugs (branded_drug_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'merged', 'inactive')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_branded_drugs_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    -- Strictly a PostgreSQL composite-FK parent key so presentations can enforce
    -- (clinical_drug_id, branded_drug_id) match; multiple presentations per brand remain allowed.
    CONSTRAINT uq_branded_drugs_clinical_parent UNIQUE (clinical_drug_id, branded_drug_id),
    CHECK (merged_into_id IS DISTINCT FROM branded_drug_id)
);

CREATE INDEX IF NOT EXISTS idx_branded_drugs_name_trgm
    ON gold.branded_drugs USING GIN (brand_drug_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_branded_drugs_clinical_supplier
    ON gold.branded_drugs (clinical_drug_id, supplier_id);

CREATE TABLE IF NOT EXISTS gold.presentations (
    presentation_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE RESTRICT,
    branded_drug_id UUID NULL
        REFERENCES gold.branded_drugs (branded_drug_id) ON DELETE RESTRICT,
    manufacturer_id UUID NULL
        REFERENCES gold.parties (party_id) ON DELETE RESTRICT,
    marketer_id UUID NULL
        REFERENCES gold.parties (party_id) ON DELETE RESTRICT,
    presentation_name TEXT NOT NULL,
    pack_quantity NUMERIC(12, 4) CHECK (pack_quantity IS NULL OR pack_quantity > 0),
    pack_unit TEXT,
    packaging_type TEXT,
    gtin_ean TEXT,
    prescription_required BOOLEAN,
    merged_into_id UUID NULL
        REFERENCES gold.presentations (presentation_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'merged', 'inactive')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_presentations_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    -- Because clinical_drug_id is NOT NULL, whenever branded_drug_id IS NOT NULL both columns
    -- are non-null so PostgreSQL MATCH SIMPLE enforces brand<->clinical_drug consistency.
    CONSTRAINT fk_presentations_clinical_branded
        FOREIGN KEY (clinical_drug_id, branded_drug_id)
        REFERENCES gold.branded_drugs (clinical_drug_id, branded_drug_id) ON DELETE RESTRICT,
    CONSTRAINT chk_presentations_pack_fields
        CHECK (pack_quantity IS NULL OR pack_unit IS NOT NULL),
    CHECK (merged_into_id IS DISTINCT FROM presentation_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_presentations_gtin_ean
    ON gold.presentations (gtin_ean)
    WHERE gtin_ean IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_presentations_pack_config
    ON gold.presentations (
        clinical_drug_id,
        branded_drug_id,
        manufacturer_id,
        pack_quantity,
        pack_unit,
        packaging_type
    ) NULLS NOT DISTINCT
    WHERE pack_quantity IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_presentations_clinical_brand
    ON gold.presentations (clinical_drug_id, branded_drug_id);

-- ============================================================================
-- 5. CANONICAL CROSSWALK & ENTITY ALIASES (Typed FKs, Approval & Validity)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.canonical_crosswalk (
    crosswalk_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_record_uuid UUID NOT NULL,
    tenant_id UUID NULL
        REFERENCES gold.tenants (tenant_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    entity_type TEXT NOT NULL
        CHECK (entity_type IN ('ingredient', 'clinical_drug', 'branded_drug', 'presentation')),
    ingredient_id UUID NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE RESTRICT,
    clinical_drug_id UUID NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE RESTRICT,
    branded_drug_id UUID NULL
        REFERENCES gold.branded_drugs (branded_drug_id) ON DELETE RESTRICT,
    presentation_id UUID NULL
        REFERENCES gold.presentations (presentation_id) ON DELETE RESTRICT,
    match_method TEXT NOT NULL
        CHECK (match_method IN ('built_in_sctid', 'deterministic_rule', 'intelligence_layer', 'manual_override', 'source_self_presentation')),
    confidence_score NUMERIC(5, 4) NOT NULL DEFAULT 1.0000
        CHECK (confidence_score >= 0.0000 AND confidence_score <= 1.0000),
    verification_status TEXT NOT NULL DEFAULT 'pending_review'
        CHECK (verification_status IN ('auto_approved', 'pending_review', 'approved', 'rejected')),
    reviewed_by TEXT,
    reviewed_at TIMESTAMPTZ,
    valid_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_to TIMESTAMPTZ,
    mapping_validity_status TEXT NOT NULL DEFAULT 'current'
        CHECK (mapping_validity_status IN ('current', 'superseded', 'invalidated')),
    batch_id UUID NOT NULL,
    merged_into_id UUID NULL
        REFERENCES gold.canonical_crosswalk (crosswalk_id) ON DELETE RESTRICT,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_crosswalk_source_record_source
        FOREIGN KEY (source_record_uuid, source_id)
        REFERENCES gold.source_medicine_records (source_record_uuid, source_id) ON DELETE RESTRICT,
    CONSTRAINT fk_crosswalk_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CHECK (
        (entity_type = 'ingredient'    AND ingredient_id IS NOT NULL    AND clinical_drug_id IS NULL AND branded_drug_id IS NULL AND presentation_id IS NULL) OR
        (entity_type = 'clinical_drug' AND clinical_drug_id IS NOT NULL AND ingredient_id IS NULL    AND branded_drug_id IS NULL AND presentation_id IS NULL) OR
        (entity_type = 'branded_drug'  AND branded_drug_id IS NOT NULL  AND ingredient_id IS NULL    AND clinical_drug_id IS NULL AND presentation_id IS NULL) OR
        (entity_type = 'presentation'  AND presentation_id IS NOT NULL  AND ingredient_id IS NULL    AND clinical_drug_id IS NULL AND branded_drug_id IS NULL)
    ),
    CHECK (valid_to IS NULL OR valid_to >= valid_from),
    CHECK (merged_into_id IS DISTINCT FROM crosswalk_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_global_canonical_crosswalk
    ON gold.canonical_crosswalk (source_record_uuid)
    WHERE tenant_id IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_tenant_canonical_crosswalk
    ON gold.canonical_crosswalk (tenant_id, source_record_uuid)
    WHERE tenant_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_canonical_crosswalk_status
    ON gold.canonical_crosswalk (verification_status, mapping_validity_status, source_id);

CREATE TABLE IF NOT EXISTS gold.entity_aliases (
    alias_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    alias_text TEXT NOT NULL,
    alias_kind TEXT NOT NULL DEFAULT 'synonym'
        CHECK (alias_kind IN ('preferred_term', 'synonym', 'brand_variant', 'transliteration', 'abbreviation')),
    language_code TEXT NOT NULL DEFAULT 'en',
    ingredient_id UUID NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE CASCADE,
    clinical_drug_id UUID NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    branded_drug_id UUID NULL
        REFERENCES gold.branded_drugs (branded_drug_id) ON DELETE CASCADE,
    presentation_id UUID NULL
        REFERENCES gold.presentations (presentation_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_entity_aliases_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CHECK (num_nonnulls(ingredient_id, clinical_drug_id, branded_drug_id, presentation_id) = 1)
);

CREATE INDEX IF NOT EXISTS idx_entity_aliases_trgm
    ON gold.entity_aliases USING GIN (alias_text gin_trgm_ops);
