-- Gold v2 P0 & P1 Scale Indexes for 400k+ row search, crosswalk, and formulary performance.

-- P0: Trigram, lowercase, and full-text indexes on gold.presentations(presentation_name)
CREATE INDEX IF NOT EXISTS idx_presentations_name_trgm
    ON gold.presentations USING GIN (presentation_name gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_presentations_lower_name
    ON gold.presentations (LOWER(presentation_name));

CREATE INDEX IF NOT EXISTS idx_presentations_name_fts
    ON gold.presentations USING GIN (to_tsvector('simple', presentation_name));

-- P0: Trigram index on gold.source_offers(source_title) for offer title candidate branch
CREATE INDEX IF NOT EXISTS idx_source_offers_title_trgm
    ON gold.source_offers USING GIN (source_title gin_trgm_ops);

-- P0: Partial B-tree indexes on gold.canonical_crosswalk for presentation/clinical_drug joins
CREATE INDEX IF NOT EXISTS idx_cw_presentation_current
    ON gold.canonical_crosswalk (presentation_id, verification_status)
    WHERE mapping_validity_status = 'current' AND presentation_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_cw_clinical_current
    ON gold.canonical_crosswalk (clinical_drug_id, verification_status)
    WHERE mapping_validity_status = 'current' AND clinical_drug_id IS NOT NULL;

-- P1: Hot-path B-tree & partial indexes
CREATE INDEX IF NOT EXISTS idx_source_offers_legacy_med
    ON gold.source_offers (legacy_medicine_id)
    WHERE legacy_medicine_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_cdi_ingredient_strength
    ON gold.clinical_drug_ingredients (ingredient_id, strength_mg);

CREATE INDEX IF NOT EXISTS idx_hospital_formulary_tenant_active_pres
    ON gold.hospital_formulary (tenant_id, presentation_id)
    WHERE is_active = TRUE;

CREATE INDEX IF NOT EXISTS idx_branded_drugs_abdm_sctid
    ON gold.branded_drugs (abdm_brand_sctid)
    WHERE abdm_brand_sctid IS NOT NULL;

-- P0 RLS-safe indexed candidate pre-filter:
-- Owned by platform_admin (NOSUPERUSER NOBYPASSRLS) so pg_trgm GIN indexes are not
-- blocked by the app_reader security barrier, while explicitly enforcing active
-- tenant session, allowed source entitlements, and hospital tenant_id inside.
CREATE OR REPLACE FUNCTION gold.fn_search_candidate_presentations(
    p_clean_text TEXT,
    p_clean_lower TEXT,
    p_clean_pat TEXT,
    p_tok_pat TEXT,
    p_longest_tok TEXT,
    p_is_numeric_sctid BOOLEAN DEFAULT FALSE
)
RETURNS SETOF UUID
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH
    has_session AS (SELECT gold.fn_has_active_tenant_session() AS ok),
    cur_tenant AS (SELECT gold.fn_current_tenant_id() AS tid),
    allowed_pub AS (SELECT gold.fn_allowed_source_ids('public_catalog') AS sid),
    allowed_comm AS (SELECT gold.fn_allowed_source_ids('commercial_licensed') AS sid),
    allowed_rest AS (SELECT gold.fn_allowed_source_ids('restricted') AS sid),
    allowed_pres AS (
        SELECT sid FROM allowed_pub
        UNION
        SELECT sid FROM allowed_comm
    ),
    raw_cands AS (
        SELECT p.presentation_id
        FROM gold.presentations p
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND p.gtin_ean = p_clean_text

        UNION ALL
        SELECT p.presentation_id
        FROM gold.presentations p
        JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p_is_numeric_sctid
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND cd.source_id IN (SELECT sid FROM allowed_pub)
          AND cd.abdm_generic_sctid = p_clean_text::bigint

        UNION ALL
        SELECT p.presentation_id
        FROM gold.presentations p
        JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p_is_numeric_sctid
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND bd.source_id IN (SELECT sid FROM allowed_pres)
          AND bd.abdm_brand_sctid = p_clean_text::bigint

        UNION ALL
        SELECT p.presentation_id
        FROM gold.presentations p
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND LOWER(p.presentation_name) = p_clean_lower

        UNION ALL
        SELECT p.presentation_id
        FROM gold.presentations p
        JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND cd.source_id IN (SELECT sid FROM allowed_pub)
          AND LOWER(cd.canonical_name) = p_clean_lower

        UNION ALL
        SELECT p.presentation_id
        FROM gold.presentations p
        JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND bd.source_id IN (SELECT sid FROM allowed_pres)
          AND LOWER(bd.brand_drug_name) = p_clean_lower

        UNION ALL
        SELECT hf.presentation_id
        FROM gold.hospital_formulary hf
        WHERE (SELECT ok FROM has_session)
          AND hf.tenant_id = (SELECT tid FROM cur_tenant)
          AND hf.presentation_id IS NOT NULL
          AND (LOWER(hf.local_drug_code) = p_clean_lower OR hf.local_name ILIKE p_clean_pat ESCAPE '\')

        UNION ALL
        (
            SELECT p.presentation_id
            FROM gold.presentations p
            WHERE (SELECT ok FROM has_session)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND (p.presentation_name ILIKE p_tok_pat ESCAPE '\' OR p.presentation_name % p_longest_tok)
            ORDER BY similarity(LOWER(p.presentation_name), LOWER(p_longest_tok)) DESC, p.presentation_name ASC
            LIMIT 300
        )

        UNION ALL
        (
            SELECT p.presentation_id
            FROM gold.presentations p
            JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
            WHERE (SELECT ok FROM has_session)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND cd.source_id IN (SELECT sid FROM allowed_pub)
              AND (cd.canonical_name ILIKE p_tok_pat ESCAPE '\' OR cd.canonical_name % p_longest_tok)
            ORDER BY similarity(LOWER(cd.canonical_name), LOWER(p_longest_tok)) DESC, p.presentation_name ASC
            LIMIT 300
        )

        UNION ALL
        (
            SELECT p.presentation_id
            FROM gold.presentations p
            JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
            WHERE (SELECT ok FROM has_session)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND bd.source_id IN (SELECT sid FROM allowed_pres)
              AND (bd.brand_drug_name ILIKE p_tok_pat ESCAPE '\' OR bd.brand_drug_name % p_longest_tok)
            ORDER BY similarity(LOWER(bd.brand_drug_name), LOWER(p_longest_tok)) DESC, p.presentation_name ASC
            LIMIT 300
        )

        UNION ALL
        (
            WITH matched_ea AS (
                SELECT ea.presentation_id, ea.clinical_drug_id, ea.branded_drug_id, ea.ingredient_id
                FROM gold.entity_aliases ea
                WHERE (SELECT ok FROM has_session)
                  AND ea.source_id IN (SELECT sid FROM allowed_pub)
                  AND (ea.alias_text ILIKE p_tok_pat ESCAPE '\' OR ea.alias_text % p_longest_tok)
                ORDER BY ea.alias_text ASC
                LIMIT 150
            )
            SELECT presentation_id FROM (
                SELECT presentation_id FROM matched_ea WHERE presentation_id IS NOT NULL
                UNION ALL
                SELECT p.presentation_id FROM matched_ea m JOIN gold.presentations p ON p.clinical_drug_id = m.clinical_drug_id WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id FROM matched_ea m JOIN gold.presentations p ON p.branded_drug_id = m.branded_drug_id WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id FROM matched_ea m JOIN gold.clinical_drug_ingredients cdi ON cdi.ingredient_id = m.ingredient_id JOIN gold.presentations p ON p.clinical_drug_id = cdi.clinical_drug_id WHERE p.source_id IN (SELECT sid FROM allowed_pres)
            ) ea_sub
            ORDER BY presentation_id ASC
            LIMIT 150
        )

        UNION ALL
        (
            WITH matched_ha AS (
                SELECT ha.presentation_id, ha.formulary_id, ha.clinical_drug_id, ha.branded_drug_id, ha.ingredient_id
                FROM gold.hospital_aliases ha
                WHERE (SELECT ok FROM has_session)
                  AND ha.tenant_id = (SELECT tid FROM cur_tenant)
                  AND (ha.alias_text ILIKE p_tok_pat ESCAPE '\' OR ha.alias_text % p_longest_tok)
                ORDER BY ha.alias_text ASC
                LIMIT 150
            )
            SELECT presentation_id FROM (
                SELECT presentation_id FROM matched_ha WHERE presentation_id IS NOT NULL
                UNION ALL
                SELECT hf.presentation_id FROM matched_ha m JOIN gold.hospital_formulary hf ON hf.formulary_id = m.formulary_id WHERE hf.tenant_id = (SELECT tid FROM cur_tenant) AND hf.presentation_id IS NOT NULL
                UNION ALL
                SELECT p.presentation_id FROM matched_ha m JOIN gold.presentations p ON p.clinical_drug_id = m.clinical_drug_id WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id FROM matched_ha m JOIN gold.presentations p ON p.branded_drug_id = m.branded_drug_id WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id FROM matched_ha m JOIN gold.clinical_drug_ingredients cdi ON cdi.ingredient_id = m.ingredient_id JOIN gold.presentations p ON p.clinical_drug_id = cdi.clinical_drug_id WHERE p.source_id IN (SELECT sid FROM allowed_pres)
            ) ha_sub
            ORDER BY presentation_id ASC
            LIMIT 150
        )

        UNION ALL
        (
            SELECT so.presentation_id
            FROM gold.source_offers so
            WHERE (SELECT ok FROM has_session)
              AND (
                  (so.data_classification = 'public_catalog' AND so.source_id IN (SELECT sid FROM allowed_pub))
                  OR (so.data_classification = 'commercial_licensed' AND so.source_id IN (SELECT sid FROM allowed_comm))
                  OR (so.data_classification = 'restricted' AND so.source_id IN (SELECT sid FROM allowed_rest))
              )
              AND so.source_title ILIKE p_tok_pat ESCAPE '\'
            ORDER BY so.source_title ASC, so.presentation_id ASC
            LIMIT 150
        )
    )
    SELECT DISTINCT presentation_id
    FROM raw_cands
    WHERE presentation_id IS NOT NULL
    ORDER BY presentation_id ASC
    LIMIT 500;
$$;

REVOKE ALL ON FUNCTION gold.fn_search_candidate_presentations(TEXT, TEXT, TEXT, TEXT, TEXT, BOOLEAN) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION gold.fn_search_candidate_presentations(TEXT, TEXT, TEXT, TEXT, TEXT, BOOLEAN) TO app_reader, hospital_app_writer, platform_admin;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'platform_admin') THEN
        ALTER FUNCTION gold.fn_search_candidate_presentations(TEXT, TEXT, TEXT, TEXT, TEXT, BOOLEAN) OWNER TO platform_admin;
    END IF;
END $$;
