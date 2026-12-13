-- 0001_initial_gold_schema.sql
-- Fixed persistent Gold schema for Tata 1mg API-serving tables.
-- Tables are created once and evolved only via additive versioned migrations.

CREATE SCHEMA IF NOT EXISTS gold;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS gold.schema_migrations (
    version TEXT PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.api_medicines (
    medicine_id TEXT PRIMARY KEY,
    medicine_name TEXT NOT NULL,
    generic_name TEXT,
    brand_name TEXT,
    medicine_type TEXT NOT NULL,
    dosage_form TEXT,
    strength TEXT,
    route_of_administration TEXT,
    salt_composition TEXT,
    combination_type TEXT,
    prescription_required BOOLEAN,
    therapeutic_class TEXT,
    drug_category TEXT,
    habit_forming BOOLEAN,
    introduction TEXT,
    benefits TEXT,
    description TEXT,
    mechanism_of_action TEXT,
    how_to_use TEXT,
    if_miss TEXT,
    alcohol_interaction__status TEXT,
    alcohol_interaction__description TEXT,
    pregnancy_interaction__status TEXT,
    pregnancy_interaction__description TEXT,
    lactation_interaction__status TEXT,
    lactation_interaction__description TEXT,
    driving_interaction__status TEXT,
    driving_interaction__description TEXT,
    kidney_interaction__status TEXT,
    kidney_interaction__description TEXT,
    liver_interaction__status TEXT,
    liver_interaction__description TEXT,
    manufacturers TEXT,
    manufacturer_pincode TEXT,
    marketer_name TEXT,
    pack_quantity DOUBLE PRECISION,
    pack_unit TEXT,
    mrp DOUBLE PRECISION,
    price_currency TEXT,
    price_per_unit DOUBLE PRECISION,
    availability_status TEXT,
    image_url TEXT,
    image_s3_key TEXT,
    source_url TEXT NOT NULL,
    source_last_updated TIMESTAMPTZ,
    extracted_at TIMESTAMPTZ NOT NULL,
    ingredients JSONB NOT NULL DEFAULT '[]'::jsonb,
    use_of JSONB NOT NULL DEFAULT '[]'::jsonb,
    common_side_effect JSONB NOT NULL DEFAULT '[]'::jsonb,
    warnings_and_precautions JSONB NOT NULL DEFAULT '[]'::jsonb,
    drug_drug_interactions JSONB NOT NULL DEFAULT '[]'::jsonb,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gold_api_med_name
    ON gold.api_medicines (medicine_name);
CREATE INDEX IF NOT EXISTS idx_gold_api_med_name_id
    ON gold.api_medicines (medicine_name, medicine_id);
CREATE INDEX IF NOT EXISTS idx_gold_api_salt
    ON gold.api_medicines (salt_composition);
CREATE INDEX IF NOT EXISTS idx_gold_api_avail
    ON gold.api_medicines (availability_status);
CREATE INDEX IF NOT EXISTS idx_gold_api_updated_at
    ON gold.api_medicines (updated_at DESC, medicine_id);
CREATE INDEX IF NOT EXISTS idx_gold_api_med_trgm
    ON gold.api_medicines USING GIN (medicine_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_api_salt_trgm
    ON gold.api_medicines USING GIN (salt_composition gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_api_generic_trgm
    ON gold.api_medicines USING GIN (generic_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_api_fts
    ON gold.api_medicines USING GIN (
        to_tsvector(
            'english',
            coalesce(medicine_name, '') || ' ' || coalesce(salt_composition, '') || ' ' || coalesce(generic_name, '')
        )
    );

CREATE TABLE IF NOT EXISTS gold.medicine_substitutes (
    medicine_id TEXT PRIMARY KEY
        REFERENCES gold.api_medicines (medicine_id) ON DELETE CASCADE,
    salt_composition TEXT NOT NULL,
    medicine_name TEXT NOT NULL,
    generic_name TEXT,
    dosage_form TEXT,
    prescription_required BOOLEAN,
    manufacturers TEXT,
    pack_quantity DOUBLE PRECISION,
    pack_unit TEXT,
    mrp DOUBLE PRECISION,
    price_per_unit DOUBLE PRECISION,
    availability_status TEXT,
    image_url TEXT,
    source_url TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gold_sub_salt_price
    ON gold.medicine_substitutes (
        salt_composition,
        price_per_unit ASC NULLS LAST,
        mrp ASC NULLS LAST,
        medicine_id ASC
    );
CREATE INDEX IF NOT EXISTS idx_gold_sub_salt_trgm
    ON gold.medicine_substitutes USING GIN (salt_composition gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_sub_updated_at
    ON gold.medicine_substitutes (updated_at DESC, medicine_id);
