-- 0011_v2_read_views.sql
-- Gold Database v2 (Migration 0011): security_invoker = true Read Views
-- (v_unified_medicines, api_medicines, v_composition_candidates).

-- ============================================================================
-- 5. UNIFIED READ VIEWS (WITH security_invoker = true, 3-Tier Access,
--    Fail-Closed Session Gate, Lossless Evidence & TEXT-Safe 18-Digit SCTIDs)
-- ============================================================================

-- View 1: v_unified_medicines
CREATE OR REPLACE VIEW gold.v_unified_medicines
WITH (security_invoker = true) AS
SELECT
    p.presentation_id,
    p.presentation_name,
    p.pack_quantity,
    p.pack_unit,
    p.packaging_type,
    p.gtin_ean,
    p.prescription_required,
    cd.clinical_drug_id,
    cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
    cd.canonical_name,
    cd.snomed_edition,
    cd.snomed_release_version,
    cd.snomed_effective_time,
    cd.snomed_is_active,
    cd.salt_composition_display,
    cd.ingredient_count,
    df.name AS dosage_form,
    df.snomed_sctid::TEXT AS dosage_form_sctid,
    cd.release_characteristic,
    bd.branded_drug_id,
    bd.abdm_brand_sctid::TEXT AS abdm_brand_sctid,
    bd.brand_drug_name,
    mfr.party_name AS manufacturer_name,
    mkt.party_name AS marketer_name,
    so.offer_id,
    so.legacy_medicine_id,
    so.source_id,
    s.source_code,
    so.source_title,
    so.raw_salt_text,
    so.source_url,
    so.mrp,
    so.price_per_unit,
    so.price_currency,
    so.availability_status,
    so.fresh_until,
    so.last_verified_at,
    so.verification_status,
    img.image_url,
    img.image_storage_url,
    COALESCE(ing.ingredients, '[]'::jsonb) AS ingredients,
    COALESCE(u.uses, '[]'::jsonb) AS uses,
    COALESCE(w.warnings, '[]'::jsonb) AS warnings,
    COALESCE(se.side_effects, '[]'::jsonb) AS side_effects,
    COALESCE(sa.safety_advice, '[]'::jsonb) AS safety_advice,
    COALESCE(ddi.drug_interactions, '[]'::jsonb) AS drug_interactions,
    COALESCE(fi.food_interactions, '[]'::jsonb) AS food_interactions
FROM gold.presentations p
JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
LEFT JOIN gold.dose_forms df ON df.dose_form_id = cd.dose_form_id
LEFT JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
LEFT JOIN gold.parties mfr ON mfr.party_id = p.manufacturer_id
LEFT JOIN gold.parties mkt ON mkt.party_id = p.marketer_id
-- Commercial offers are strictly entitlement-gated in the LEFT JOIN so un-entitled,
-- rejected, or withdrawn offers hide commercial prices without erasing shared canonical presentations.
LEFT JOIN gold.source_offers so
    ON so.presentation_id = p.presentation_id
   AND so.verification_status <> 'rejected'
   AND gold.fn_can_access_source(so.source_id, so.data_classification)
   AND (so.fresh_until IS NULL OR so.fresh_until > NOW())
   AND EXISTS (
       SELECT 1
       FROM gold.source_medicine_records smr
       WHERE smr.source_record_uuid = so.source_record_uuid
         AND smr.record_status = 'active'
   )
LEFT JOIN gold.sources s ON s.source_id = so.source_id
LEFT JOIN LATERAL (
    SELECT pi.image_url, pi.image_storage_url
    FROM gold.presentation_images pi
    WHERE pi.presentation_id = p.presentation_id
      AND gold.fn_can_access_source(pi.source_id, 'public_catalog')
    ORDER BY pi.is_primary DESC, pi.image_order ASC
    LIMIT 1
) img ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'ingredient_id', cdi.ingredient_id,
            'snomed_sctid', i.snomed_sctid::TEXT,
            'ingredient_name', cdi.ingredient_name,
            'ingredient_slug', i.ingredient_slug,
            'strength_raw', cdi.strength_raw,
            'strength_value', cdi.strength_value,
            'strength_unit', cdi.strength_unit,
            'strength_mg', cdi.strength_mg,
            'normalized_value', cdi.normalized_value,
            'normalized_unit', cdi.normalized_unit
        ))
        ORDER BY cdi.ingredient_order
    ) AS ingredients
    FROM gold.clinical_drug_ingredients cdi
    JOIN gold.ingredients i ON i.ingredient_id = cdi.ingredient_id
    WHERE cdi.clinical_drug_id = cd.clinical_drug_id
) ing ON TRUE
-- Lossless evidence aggregation: strictly fail-closed per source entitlement & policy.
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_build_object(
            'text', grp.use_text,
            'supporting_sources', grp.supporting_sources
        )
        ORDER BY grp.min_order
    ) AS uses
    FROM (
        SELECT
            MIN(u2.use_order) AS min_order,
            (ARRAY_AGG(u2.use_text ORDER BY src.trust_priority ASC, u2.use_order ASC))[1] AS use_text,
            jsonb_agg(jsonb_build_object(
                'source_id', src.source_id,
                'source_code', src.source_code,
                'batch_id', u2.batch_id
            ) ORDER BY src.trust_priority ASC) AS supporting_sources
        FROM gold.clinical_drug_uses u2
        JOIN gold.sources src ON src.source_id = u2.source_id
        WHERE u2.clinical_drug_id = cd.clinical_drug_id
          AND gold.fn_can_access_source(u2.source_id, 'public_catalog')
        GROUP BY u2.content_hash
    ) grp
) u ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_build_object(
            'text', grp.warning_text,
            'supporting_sources', grp.supporting_sources
        )
        ORDER BY grp.min_order
    ) AS warnings
    FROM (
        SELECT
            MIN(w2.warning_order) AS min_order,
            (ARRAY_AGG(w2.warning_text ORDER BY src.trust_priority ASC, w2.warning_order ASC))[1] AS warning_text,
            jsonb_agg(jsonb_build_object(
                'source_id', src.source_id,
                'source_code', src.source_code,
                'batch_id', w2.batch_id
            ) ORDER BY src.trust_priority ASC) AS supporting_sources
        FROM gold.clinical_drug_warnings w2
        JOIN gold.sources src ON src.source_id = w2.source_id
        WHERE w2.clinical_drug_id = cd.clinical_drug_id
          AND gold.fn_can_access_source(w2.source_id, 'public_catalog')
        GROUP BY w2.content_hash
    ) grp
) w ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_build_object(
            'text', grp.side_effect_text,
            'supporting_sources', grp.supporting_sources
        )
        ORDER BY grp.min_order
    ) AS side_effects
    FROM (
        SELECT
            MIN(se2.side_effect_order) AS min_order,
            (ARRAY_AGG(se2.side_effect_text ORDER BY src.trust_priority ASC, se2.side_effect_order ASC))[1] AS side_effect_text,
            jsonb_agg(jsonb_build_object(
                'source_id', src.source_id,
                'source_code', src.source_code,
                'batch_id', se2.batch_id
            ) ORDER BY src.trust_priority ASC) AS supporting_sources
        FROM gold.clinical_drug_side_effects se2
        JOIN gold.sources src ON src.source_id = se2.source_id
        WHERE se2.clinical_drug_id = cd.clinical_drug_id
          AND gold.fn_can_access_source(se2.source_id, 'public_catalog')
        GROUP BY se2.content_hash
    ) grp
) se ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'interaction_type', grp.interaction_type,
            'status', grp.status,
            'description', grp.description,
            'supporting_sources', grp.supporting_sources
        ))
        ORDER BY grp.interaction_type
    ) AS safety_advice
    FROM (
        SELECT
            sa2.interaction_type,
            (ARRAY_AGG(sa2.status ORDER BY src.trust_priority ASC))[1] AS status,
            (ARRAY_AGG(sa2.description ORDER BY src.trust_priority ASC))[1] AS description,
            jsonb_agg(jsonb_build_object(
                'source_id', src.source_id,
                'source_code', src.source_code,
                'batch_id', sa2.batch_id
            ) ORDER BY src.trust_priority ASC) AS supporting_sources
        FROM gold.clinical_drug_safety_advice sa2
        JOIN gold.sources src ON src.source_id = sa2.source_id
        WHERE sa2.clinical_drug_id = cd.clinical_drug_id
          AND sa2.is_current = TRUE
          AND gold.fn_can_access_source(sa2.source_id, 'public_catalog')
        GROUP BY sa2.interaction_type, sa2.content_hash
    ) grp
) sa ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'interacting_drug_name', grp.interacting_drug_name,
            'severity', grp.severity,
            'route', grp.route,
            'effect', grp.effect,
            'advice', grp.advice,
            'supporting_sources', grp.supporting_sources
        ))
        ORDER BY grp.min_order
    ) AS drug_interactions
    FROM (
        SELECT
            MIN(d2.interaction_order) AS min_order,
            (ARRAY_AGG(d2.interacting_drug_name ORDER BY src.trust_priority ASC))[1] AS interacting_drug_name,
            (ARRAY_AGG(d2.severity ORDER BY src.trust_priority ASC))[1] AS severity,
            (ARRAY_AGG(d2.route ORDER BY src.trust_priority ASC))[1] AS route,
            (ARRAY_AGG(d2.effect ORDER BY src.trust_priority ASC))[1] AS effect,
            (ARRAY_AGG(d2.advice ORDER BY src.trust_priority ASC))[1] AS advice,
            jsonb_agg(jsonb_build_object(
                'source_id', src.source_id,
                'source_code', src.source_code,
                'batch_id', d2.batch_id
            ) ORDER BY src.trust_priority ASC) AS supporting_sources
        FROM gold.clinical_drug_interactions d2
        JOIN gold.sources src ON src.source_id = d2.source_id
        WHERE d2.clinical_drug_id = cd.clinical_drug_id
          AND gold.fn_can_access_source(d2.source_id, 'public_catalog')
        GROUP BY d2.content_hash
    ) grp
) ddi ON TRUE
LEFT JOIN LATERAL (
    SELECT jsonb_agg(
        jsonb_strip_nulls(jsonb_build_object(
            'factor', grp.factor,
            'severity', grp.severity,
            'effect', grp.effect,
            'advice', grp.advice,
            'supporting_sources', grp.supporting_sources
        ))
        ORDER BY grp.factor
    ) AS food_interactions
    FROM (
        SELECT
            (ARRAY_AGG(f2.factor ORDER BY src.trust_priority ASC))[1] AS factor,
            (ARRAY_AGG(f2.severity ORDER BY src.trust_priority ASC))[1] AS severity,
            (ARRAY_AGG(f2.effect ORDER BY src.trust_priority ASC))[1] AS effect,
            (ARRAY_AGG(f2.advice ORDER BY src.trust_priority ASC))[1] AS advice,
            jsonb_agg(jsonb_build_object(
                'source_id', src.source_id,
                'source_code', src.source_code,
                'batch_id', f2.batch_id
            ) ORDER BY src.trust_priority ASC) AS supporting_sources
        FROM gold.clinical_drug_food_interactions f2
        JOIN gold.sources src ON src.source_id = f2.source_id
        WHERE f2.clinical_drug_id = cd.clinical_drug_id
          AND gold.fn_can_access_source(f2.source_id, 'public_catalog')
        GROUP BY f2.content_hash
    ) grp
) fi ON TRUE
WHERE gold.fn_has_active_tenant_session()
  AND cd.status = 'active'
  AND p.status = 'active';

-- View 2: api_medicines
DROP VIEW IF EXISTS gold.api_medicines;
CREATE VIEW gold.api_medicines
WITH (security_invoker = true) AS
SELECT
    v.*,
    hf.formulary_id AS hospital_formulary_id,
    hf.local_drug_code AS hospital_local_drug_code,
    hf.local_name AS hospital_local_name,
    hps.mrp AS hospital_mrp,
    hps.stock_qty AS hospital_stock_qty,
    hps.availability_status AS hospital_availability_status
FROM gold.v_unified_medicines v
LEFT JOIN gold.hospital_formulary hf
    ON hf.tenant_id = gold.fn_current_tenant_id()
   AND hf.presentation_id = v.presentation_id
   AND hf.is_active = TRUE
LEFT JOIN gold.hospital_pricing_stock hps
    ON hps.tenant_id = hf.tenant_id
   AND hps.formulary_id = hf.formulary_id;

-- View 3: v_composition_candidates
CREATE OR REPLACE VIEW gold.v_composition_candidates
WITH (security_invoker = true) AS
SELECT
    cd.clinical_drug_id,
    cd.abdm_generic_sctid::TEXT AS abdm_generic_sctid,
    cd.canonical_name,
    cd.salt_composition_display,
    cd.dose_form_id,
    df.name AS dosage_form,
    cd.release_characteristic,
    p.presentation_id,
    p.presentation_name,
    bd.brand_drug_name,
    mfr.party_name AS manufacturer_name,
    p.pack_quantity,
    p.pack_unit,
    p.packaging_type,
    p.prescription_required,
    so.source_code,
    so.mrp,
    so.price_per_unit,
    so.availability_status,
    'same_clinical_drug_composition_and_form'::TEXT AS equivalence_basis,
    'Composition candidate only; verify NTI status, release profile, excipients, and pharmacist approval before dispensing.'::TEXT AS clinical_review_disclaimer
FROM gold.clinical_drugs cd
JOIN gold.presentations p ON p.clinical_drug_id = cd.clinical_drug_id
LEFT JOIN gold.dose_forms df ON df.dose_form_id = cd.dose_form_id
LEFT JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
LEFT JOIN gold.parties mfr ON mfr.party_id = p.manufacturer_id
LEFT JOIN LATERAL (
    SELECT
        src.source_code,
        o.mrp,
        o.price_per_unit,
        o.availability_status
    FROM gold.source_offers o
    JOIN gold.sources src ON src.source_id = o.source_id
    JOIN gold.source_medicine_records smr ON smr.source_record_uuid = o.source_record_uuid
    WHERE o.presentation_id = p.presentation_id
      AND o.verification_status <> 'rejected'
      AND smr.record_status = 'active'
      AND gold.fn_can_access_source(o.source_id, o.data_classification)
      AND (o.fresh_until IS NULL OR o.fresh_until > NOW())
    ORDER BY o.price_per_unit ASC NULLS LAST, o.mrp ASC NULLS LAST
    LIMIT 1
) so ON TRUE
WHERE gold.fn_has_active_tenant_session()
  AND cd.status = 'active'
  AND p.status = 'active';

