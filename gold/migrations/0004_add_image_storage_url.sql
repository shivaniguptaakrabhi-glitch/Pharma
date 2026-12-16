-- 0004_add_image_storage_url.sql: Add public object-storage URL column to gold.medicine_images
-- and append it at the end of API views to preserve existing column ordinals.

ALTER TABLE gold.medicine_images
    ADD COLUMN IF NOT EXISTS image_storage_url TEXT;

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
    COALESCE(si.safety_interactions, '[]'::jsonb) AS safety_interactions,
    img.image_storage_url
FROM gold.medicines m
LEFT JOIN LATERAL (
    SELECT mi.image_url, mi.image_s3_key, mi.local_image_path, mi.image_storage_url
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
    m.updated_at,
    img.image_storage_url
FROM gold.medicines m
LEFT JOIN LATERAL (
    SELECT mi.image_url, mi.image_storage_url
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
