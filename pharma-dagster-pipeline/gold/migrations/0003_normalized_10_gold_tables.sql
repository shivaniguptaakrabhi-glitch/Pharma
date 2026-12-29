-- 0003_normalized_10_gold_tables.sql
-- Implement exactly 10 normalized business tables in the gold schema,
-- preserving all 63+ source JSON fields, 70 NormalizedMedicine fields,
-- extra dynamic fields (via JSONB additional_data), and backward-compatible API views.

CREATE SCHEMA IF NOT EXISTS gold;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- Replace legacy denormalized base tables (if present from 0001/0002) with normalized tables + views.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_tables
        WHERE schemaname = 'gold' AND tablename = 'medicine_substitutes'
    ) THEN
        DROP TABLE gold.medicine_substitutes CASCADE;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_tables
        WHERE schemaname = 'gold' AND tablename = 'api_medicines'
    ) THEN
        DROP TABLE gold.api_medicines CASCADE;
    END IF;
END $$;

-- 1. Core medicines table
CREATE TABLE IF NOT EXISTS gold.medicines (
    medicine_uuid UUID PRIMARY KEY,
    medicine_id TEXT NOT NULL UNIQUE,
    medicine_name TEXT,
    generic_name TEXT,
    brand_name TEXT,
    medicine_type TEXT,
    dosage_form TEXT,
    strength TEXT,
    route_of_administration TEXT,
    salt_composition TEXT,
    combination_type TEXT,
    prescription_required BOOLEAN,
    therapeutic_class TEXT,
    drug_category TEXT,
    dosage_unit TEXT,
    habit_forming BOOLEAN,
    introduction TEXT,
    benefits TEXT,
    description TEXT,
    mechanism_of_action TEXT,
    how_to_use TEXT,
    if_miss TEXT,
    fact_box JSONB NOT NULL DEFAULT '{}'::jsonb,
    composition_per_unit TEXT,
    packaging TEXT,
    package TEXT,
    pack_quantity NUMERIC(12, 4),
    pack_unit TEXT,
    packaging_type TEXT,
    storage TEXT,
    storage_temperature_min NUMERIC(12, 4),
    storage_temperature_max NUMERIC(12, 4),
    protect_from_light BOOLEAN,
    protect_from_moisture BOOLEAN,
    mrp NUMERIC(12, 4),
    price_currency TEXT,
    price_per_unit NUMERIC(12, 4),
    availability_status TEXT,
    source_name TEXT,
    source_url TEXT,
    source_product_id TEXT,
    source_last_updated TIMESTAMPTZ,
    lastupdate TIMESTAMPTZ,
    reviewed_by TEXT,
    extracted_at TIMESTAMPTZ,
    extraction_version TEXT,
    content_hash TEXT,
    additional_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gold_med_name
    ON gold.medicines (medicine_name);
CREATE INDEX IF NOT EXISTS idx_gold_med_name_id
    ON gold.medicines (medicine_name, medicine_id);
CREATE INDEX IF NOT EXISTS idx_gold_med_salt_price
    ON gold.medicines (salt_composition, price_per_unit ASC NULLS LAST, mrp ASC NULLS LAST, medicine_id ASC);
CREATE INDEX IF NOT EXISTS idx_gold_med_avail
    ON gold.medicines (availability_status);
CREATE INDEX IF NOT EXISTS idx_gold_med_updated_at
    ON gold.medicines (updated_at DESC, medicine_id);
CREATE INDEX IF NOT EXISTS idx_gold_med_trgm
    ON gold.medicines USING GIN (medicine_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_med_salt_trgm
    ON gold.medicines USING GIN (salt_composition gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_med_generic_trgm
    ON gold.medicines USING GIN (generic_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_med_fts
    ON gold.medicines USING GIN (
        to_tsvector(
            'english',
            coalesce(medicine_name, '') || ' ' || coalesce(salt_composition, '') || ' ' || coalesce(generic_name, '')
        )
    );

-- 2. Ingredients
CREATE TABLE IF NOT EXISTS gold.medicine_ingredients (
    ingredient_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    ingredient_order INTEGER NOT NULL,
    ingredient_name TEXT NOT NULL,
    ingredient_slug TEXT,
    ingredient_strength_raw TEXT,
    strength_value NUMERIC(12, 4),
    strength_unit TEXT,
    strength_mg NUMERIC(18, 6),
    additional_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, ingredient_order)
);
CREATE INDEX IF NOT EXISTS idx_gold_ing_med ON gold.medicine_ingredients (medicine_uuid, ingredient_order);
CREATE INDEX IF NOT EXISTS idx_gold_ing_med_id ON gold.medicine_ingredients (medicine_id);
CREATE INDEX IF NOT EXISTS idx_gold_ing_slug ON gold.medicine_ingredients (ingredient_slug);
CREATE INDEX IF NOT EXISTS idx_gold_ing_name_trgm ON gold.medicine_ingredients USING GIN (ingredient_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_gold_ing_strength_mg ON gold.medicine_ingredients (ingredient_slug, strength_mg) WHERE strength_mg IS NOT NULL;

-- 3. Uses
CREATE TABLE IF NOT EXISTS gold.medicine_uses (
    use_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    use_order INTEGER NOT NULL,
    use_text TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, use_order)
);
CREATE INDEX IF NOT EXISTS idx_gold_uses_med ON gold.medicine_uses (medicine_uuid, use_order);
CREATE INDEX IF NOT EXISTS idx_gold_uses_med_id ON gold.medicine_uses (medicine_id);

-- 4. Warnings and precautions
CREATE TABLE IF NOT EXISTS gold.medicine_warnings (
    warning_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    warning_order INTEGER NOT NULL,
    warning_text TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, warning_order)
);
CREATE INDEX IF NOT EXISTS idx_gold_warnings_med ON gold.medicine_warnings (medicine_uuid, warning_order);
CREATE INDEX IF NOT EXISTS idx_gold_warnings_med_id ON gold.medicine_warnings (medicine_id);

-- 5. Side effects
CREATE TABLE IF NOT EXISTS gold.medicine_side_effects (
    side_effect_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    side_effect_order INTEGER NOT NULL,
    side_effect_text TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, side_effect_order)
);
CREATE INDEX IF NOT EXISTS idx_gold_se_med ON gold.medicine_side_effects (medicine_uuid, side_effect_order);
CREATE INDEX IF NOT EXISTS idx_gold_se_med_id ON gold.medicine_side_effects (medicine_id);

-- 6. Drug-drug interactions
CREATE TABLE IF NOT EXISTS gold.medicine_drug_interactions (
    drug_interaction_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    interaction_order INTEGER NOT NULL,
    drug TEXT NOT NULL,
    severity TEXT,
    route TEXT,
    effect TEXT,
    advice TEXT,
    additional_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, interaction_order)
);
CREATE INDEX IF NOT EXISTS idx_gold_ddi_med ON gold.medicine_drug_interactions (medicine_uuid, interaction_order);
CREATE INDEX IF NOT EXISTS idx_gold_ddi_med_id ON gold.medicine_drug_interactions (medicine_id);

-- 7. Food interactions
CREATE TABLE IF NOT EXISTS gold.medicine_food_interactions (
    food_interaction_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    interaction_order INTEGER NOT NULL,
    factor TEXT NOT NULL,
    severity TEXT,
    effect TEXT,
    advice TEXT,
    additional_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, interaction_order)
);
CREATE INDEX IF NOT EXISTS idx_gold_food_med ON gold.medicine_food_interactions (medicine_uuid, interaction_order);
CREATE INDEX IF NOT EXISTS idx_gold_food_med_id ON gold.medicine_food_interactions (medicine_id);

-- 8. Safety interactions (safety_advise + alcoholInteraction..liverInteraction)
CREATE TABLE IF NOT EXISTS gold.medicine_safety_interactions (
    interaction_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    interaction_type TEXT NOT NULL,
    status TEXT,
    description TEXT,
    additional_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, interaction_type)
);
CREATE INDEX IF NOT EXISTS idx_gold_safety_med ON gold.medicine_safety_interactions (medicine_uuid, interaction_type);
CREATE INDEX IF NOT EXISTS idx_gold_safety_med_id ON gold.medicine_safety_interactions (medicine_id);

-- 9. Medicine images (primary + gallery deduplicated)
CREATE TABLE IF NOT EXISTS gold.medicine_images (
    image_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    image_url TEXT NOT NULL,
    image_s3_key TEXT,
    local_image_path TEXT,
    is_primary BOOLEAN NOT NULL DEFAULT FALSE,
    image_order INTEGER NOT NULL,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, image_url)
);
CREATE INDEX IF NOT EXISTS idx_gold_images_med ON gold.medicine_images (medicine_uuid, is_primary DESC, image_order ASC);
CREATE INDEX IF NOT EXISTS idx_gold_images_med_id ON gold.medicine_images (medicine_id);

-- 10. Medicine parties (manufacturer & marketer roles)
CREATE TABLE IF NOT EXISTS gold.medicine_parties (
    party_id UUID PRIMARY KEY,
    medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE,
    medicine_id TEXT NOT NULL,
    party_role TEXT NOT NULL CHECK (party_role IN ('manufacturer', 'marketer')),
    party_name TEXT,
    party_external_id TEXT,
    address TEXT,
    pincode TEXT,
    row_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (medicine_uuid, party_role)
);
CREATE INDEX IF NOT EXISTS idx_gold_parties_med ON gold.medicine_parties (medicine_uuid, party_role);
CREATE INDEX IF NOT EXISTS idx_gold_parties_med_id ON gold.medicine_parties (medicine_id);

-- API compatibility views over normalized tables (no extra storage tables)
CREATE OR REPLACE VIEW gold.api_medicines AS
SELECT
    m.medicine_id,
    m.medicine_uuid,
    m.medicine_name,
    m.generic_name,
    m.brand_name,
    m.medicine_type,
    m.dosage_form,
    m.strength,
    m.route_of_administration,
    m.salt_composition,
    m.combination_type,
    m.prescription_required,
    m.therapeutic_class,
    m.drug_category,
    m.dosage_unit,
    m.habit_forming,
    m.introduction,
    m.benefits,
    m.description,
    m.mechanism_of_action,
    m.how_to_use,
    m.if_miss,
    m.fact_box,
    m.composition_per_unit,
    m.packaging,
    m.package,
    m.pack_quantity,
    m.pack_unit,
    m.packaging_type,
    m.storage,
    m.storage_temperature_min,
    m.storage_temperature_max,
    m.protect_from_light,
    m.protect_from_moisture,
    m.mrp,
    m.price_currency,
    m.price_per_unit,
    m.availability_status,
    m.source_name,
    m.source_url,
    m.source_product_id,
    m.source_last_updated,
    m.lastupdate,
    m.reviewed_by,
    m.extracted_at,
    m.extraction_version,
    m.content_hash,
    m.additional_data,
    m.created_at,
    m.updated_at,
    img.image_url,
    img.image_s3_key,
    img.local_image_path,
    mfr.party_name AS manufacturers,
    mfr.party_external_id AS manufacturer_id,
    mfr.address AS manufacturer_address,
    mfr.pincode AS manufacturer_pincode,
    mkt.party_name AS marketer_name,
    mkt.address AS marketer_address,
    mkt.pincode AS marketer_pincode,
    COALESCE(ing.ingredients, '[]'::jsonb) AS ingredients,
    COALESCE(u.use_of, '[]'::jsonb) AS use_of,
    COALESCE(w.warnings_and_precautions, '[]'::jsonb) AS warnings_and_precautions,
    COALESCE(se.common_side_effect, '[]'::jsonb) AS common_side_effect,
    COALESCE(ddi.drug_drug_interactions, '[]'::jsonb) AS drug_drug_interactions,
    COALESCE(fi.food_interactions, '[]'::jsonb) AS food_interactions,
    COALESCE(si.safety_interactions, '[]'::jsonb) AS safety_interactions
FROM gold.medicines m
LEFT JOIN LATERAL (
    SELECT mi.image_url, mi.image_s3_key, mi.local_image_path
    FROM gold.medicine_images mi
    WHERE mi.medicine_uuid = m.medicine_uuid
    ORDER BY mi.is_primary DESC, mi.image_order ASC
    LIMIT 1
) img ON TRUE
LEFT JOIN gold.medicine_parties mfr
    ON mfr.medicine_uuid = m.medicine_uuid AND mfr.party_role = 'manufacturer'
LEFT JOIN gold.medicine_parties mkt
    ON mkt.medicine_uuid = m.medicine_uuid AND mkt.party_role = 'marketer'
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'name', i.ingredient_name,
            'slug', i.ingredient_slug,
            'strength_raw', i.ingredient_strength_raw,
            'strength_value', i.strength_value,
            'strength_unit', i.strength_unit,
            'strength_mg', i.strength_mg,
            'additional_data', NULLIF(i.additional_data, '{}'::jsonb)
        ))
        ORDER BY i.ingredient_order
    ) AS ingredients
    FROM gold.medicine_ingredients i
    WHERE i.medicine_uuid = m.medicine_uuid
) ing ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(u2.use_text ORDER BY u2.use_order) AS use_of
    FROM gold.medicine_uses u2
    WHERE u2.medicine_uuid = m.medicine_uuid
) u ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(w2.warning_text ORDER BY w2.warning_order) AS warnings_and_precautions
    FROM gold.medicine_warnings w2
    WHERE w2.medicine_uuid = m.medicine_uuid
) w ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(se2.side_effect_text ORDER BY se2.side_effect_order) AS common_side_effect
    FROM gold.medicine_side_effects se2
    WHERE se2.medicine_uuid = m.medicine_uuid
) se ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'drug', d.drug,
            'severity', d.severity,
            'route', d.route,
            'effect', d.effect,
            'advice', d.advice,
            'additional_data', NULLIF(d.additional_data, '{}'::jsonb)
        ))
        ORDER BY d.interaction_order
    ) AS drug_drug_interactions
    FROM gold.medicine_drug_interactions d
    WHERE d.medicine_uuid = m.medicine_uuid
) ddi ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'factor', f.factor,
            'severity', f.severity,
            'effect', f.effect,
            'advice', f.advice,
            'additional_data', NULLIF(f.additional_data, '{}'::jsonb)
        ))
        ORDER BY f.interaction_order
    ) AS food_interactions
    FROM gold.medicine_food_interactions f
    WHERE f.medicine_uuid = m.medicine_uuid
) fi ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'interaction_type', s.interaction_type,
            'status', s.status,
            'description', s.description,
            'additional_data', NULLIF(s.additional_data, '{}'::jsonb)
        ))
        ORDER BY s.interaction_type
    ) AS safety_interactions
    FROM gold.medicine_safety_interactions s
    WHERE s.medicine_uuid = m.medicine_uuid
) si ON TRUE;

CREATE OR REPLACE VIEW gold.medicine_substitutes AS
SELECT
    m.salt_composition,
    m.medicine_id,
    m.medicine_uuid,
    m.medicine_name,
    m.generic_name,
    m.dosage_form,
    m.prescription_required,
    mfr.party_name AS manufacturers,
    m.pack_quantity,
    m.pack_unit,
    m.mrp,
    m.price_per_unit,
    m.availability_status,
    img.image_url,
    m.source_url,
    m.created_at,
    m.updated_at
FROM gold.medicines m
LEFT JOIN LATERAL (
    SELECT mi.image_url
    FROM gold.medicine_images mi
    WHERE mi.medicine_uuid = m.medicine_uuid
    ORDER BY mi.is_primary DESC, mi.image_order ASC
    LIMIT 1
) img ON TRUE
LEFT JOIN gold.medicine_parties mfr
    ON mfr.medicine_uuid = m.medicine_uuid AND mfr.party_role = 'manufacturer'
WHERE m.medicine_type <> 'generic'
  AND m.salt_composition IS NOT NULL
  AND m.salt_composition <> '';
