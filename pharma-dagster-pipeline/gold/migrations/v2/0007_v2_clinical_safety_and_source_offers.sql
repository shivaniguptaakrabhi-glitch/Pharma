-- 0007_v2_clinical_safety_and_source_offers.sql
-- Gold Database v2 (Migration 0007): Source-Explicit Ingredient Safety (with A < B guard),
-- Formulation/Clinical-Drug Knowledge & Safety (Per-Source Evidence Preserved),
-- Presentation Images, and 3NF Source Offers (with Freshness & API Verification Fields).

-- ============================================================================
-- 1. INGREDIENT-LEVEL CLINICAL SAFETY (Source-Explicit Only)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.ingredient_interactions (
    interaction_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ingredient_a_id UUID NOT NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE RESTRICT,
    ingredient_b_id UUID NOT NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE RESTRICT,
    severity TEXT,
    effect TEXT,
    advice TEXT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_ing_interactions_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    -- Canonical ordering prevents self-interactions (A-A) and duplicate A-B / B-A rows.
    CONSTRAINT chk_ingredient_interactions_order CHECK (ingredient_a_id < ingredient_b_id),
    CONSTRAINT uq_ingredient_interactions_src_hash UNIQUE (ingredient_a_id, ingredient_b_id, source_id, content_hash)
);

CREATE INDEX IF NOT EXISTS idx_ing_interactions_b
    ON gold.ingredient_interactions (ingredient_b_id, ingredient_a_id);

CREATE TABLE IF NOT EXISTS gold.ingredient_safety_advice (
    safety_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ingredient_id UUID NOT NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE CASCADE,
    safety_type TEXT NOT NULL,
    status TEXT,
    description TEXT NOT NULL,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_ing_safety_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_ingredient_safety_src_hash UNIQUE (ingredient_id, source_id, safety_type, content_hash)
);

-- ============================================================================
-- 2. CLINICAL-DRUG KNOWLEDGE & SAFETY (Combo-Safe + Per-Source Evidence)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.clinical_drug_uses (
    use_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    use_order INTEGER NOT NULL DEFAULT 1 CHECK (use_order > 0),
    use_text TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_cd_uses_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_clinical_drug_uses_src_hash UNIQUE (clinical_drug_id, source_id, content_hash)
);

CREATE TABLE IF NOT EXISTS gold.clinical_drug_warnings (
    warning_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    warning_order INTEGER NOT NULL DEFAULT 1 CHECK (warning_order > 0),
    warning_text TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_cd_warnings_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_clinical_drug_warnings_src_hash UNIQUE (clinical_drug_id, source_id, content_hash)
);

CREATE TABLE IF NOT EXISTS gold.clinical_drug_side_effects (
    side_effect_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    side_effect_order INTEGER NOT NULL DEFAULT 1 CHECK (side_effect_order > 0),
    side_effect_text TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_cd_side_effects_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_clinical_drug_side_effects_src_hash UNIQUE (clinical_drug_id, source_id, content_hash)
);

CREATE TABLE IF NOT EXISTS gold.clinical_drug_food_interactions (
    food_interaction_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    factor TEXT NOT NULL,
    severity TEXT,
    effect TEXT,
    advice TEXT,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_cd_food_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_clinical_drug_food_src_hash UNIQUE (clinical_drug_id, source_id, content_hash)
);

CREATE TABLE IF NOT EXISTS gold.clinical_drug_interactions (
    drug_interaction_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    interaction_order INTEGER NOT NULL DEFAULT 1 CHECK (interaction_order > 0),
    interacting_drug_name TEXT NOT NULL,
    interacting_ingredient_id UUID NULL
        REFERENCES gold.ingredients (ingredient_id) ON DELETE SET NULL,
    interacting_clinical_drug_id UUID NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE SET NULL,
    severity TEXT,
    route TEXT,
    effect TEXT,
    advice TEXT,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_cd_ddi_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_clinical_drug_ddi_src_hash UNIQUE (clinical_drug_id, source_id, content_hash)
);

CREATE INDEX IF NOT EXISTS idx_clinical_drug_ddi_interacting_ing
    ON gold.clinical_drug_interactions (interacting_ingredient_id)
    WHERE interacting_ingredient_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS gold.clinical_drug_safety_advice (
    safety_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    clinical_drug_id UUID NOT NULL
        REFERENCES gold.clinical_drugs (clinical_drug_id) ON DELETE CASCADE,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    interaction_type TEXT NOT NULL,
    status TEXT,
    description TEXT,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    additional_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_cd_safety_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_clinical_drug_safety_src_type_hash UNIQUE (clinical_drug_id, source_id, interaction_type, content_hash)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_clinical_drug_safety_current
    ON gold.clinical_drug_safety_advice (clinical_drug_id, source_id, interaction_type)
    WHERE is_current = TRUE;

-- ============================================================================
-- 3. PRESENTATION IMAGES & 3NF SOURCE OFFERS (Tata 1mg / Aptus / Live API)
-- ============================================================================
CREATE TABLE IF NOT EXISTS gold.presentation_images (
    image_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    presentation_id UUID NOT NULL
        REFERENCES gold.presentations (presentation_id) ON DELETE CASCADE,
    image_url TEXT NOT NULL,
    image_s3_key TEXT,
    image_storage_url TEXT,
    local_image_path TEXT,
    is_primary BOOLEAN NOT NULL DEFAULT FALSE,
    image_order INTEGER NOT NULL DEFAULT 1 CHECK (image_order > 0),
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_pres_images_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT,
    CONSTRAINT uq_presentation_images_src_url UNIQUE (presentation_id, source_id, image_url)
);

CREATE INDEX IF NOT EXISTS idx_presentation_images_primary
    ON gold.presentation_images (presentation_id, is_primary DESC, image_order ASC);

CREATE TABLE IF NOT EXISTS gold.source_offers (
    offer_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_record_uuid UUID NOT NULL UNIQUE,
    -- Strict 3NF: clinical_drug_id is derived from presentations (eliminates redundant FK-target UQ).
    presentation_id UUID NOT NULL
        REFERENCES gold.presentations (presentation_id) ON DELETE RESTRICT,
    source_id UUID NOT NULL
        REFERENCES gold.sources (source_id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL,
    legacy_medicine_id TEXT UNIQUE,
    source_title TEXT NOT NULL,
    raw_salt_text TEXT,
    source_url TEXT,
    mrp NUMERIC(12, 4) CHECK (mrp IS NULL OR mrp > 0),
    price_per_unit NUMERIC(12, 4) CHECK (price_per_unit IS NULL OR price_per_unit > 0),
    price_currency TEXT NOT NULL DEFAULT 'INR',
    availability_status TEXT NOT NULL DEFAULT 'unknown',
    data_classification TEXT NOT NULL DEFAULT 'commercial_licensed'
        CHECK (data_classification IN ('public_catalog', 'commercial_licensed', 'restricted')),
    -- Hybrid freshness & API verification fields (distinct from legal license_expires_at).
    fresh_until TIMESTAMPTZ,
    last_verified_at TIMESTAMPTZ,
    verified_by TEXT,
    verification_status TEXT NOT NULL DEFAULT 'unverified'
        CHECK (verification_status IN ('unverified', 'auto_verified', 'verified', 'rejected')),
    source_updated_at TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    additional_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    content_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_source_offers_record_source
        FOREIGN KEY (source_record_uuid, source_id)
        REFERENCES gold.source_medicine_records (source_record_uuid, source_id) ON DELETE RESTRICT,
    CONSTRAINT fk_source_offers_batch_source
        FOREIGN KEY (batch_id, source_id)
        REFERENCES gold.ingestion_batches (batch_id, source_id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_source_offers_pres_price
    ON gold.source_offers (presentation_id, price_per_unit ASC NULLS LAST, mrp ASC NULLS LAST);

CREATE INDEX IF NOT EXISTS idx_source_offers_in_stock_price
    ON gold.source_offers (presentation_id, price_per_unit ASC, mrp ASC)
    WHERE availability_status = 'in_stock' AND price_per_unit > 0;

CREATE INDEX IF NOT EXISTS idx_source_offers_freshness
    ON gold.source_offers (source_id, fresh_until, verification_status);
