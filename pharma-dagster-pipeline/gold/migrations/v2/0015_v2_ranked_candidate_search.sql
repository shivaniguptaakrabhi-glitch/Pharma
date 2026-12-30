-- 0015_v2_ranked_candidate_search.sql
-- Gold v2: Supersedes gold.fn_search_candidate_presentations(...) originally introduced in
-- 0013_v2_scale_indexes.sql (0013 is kept immutable as historical migration record).
-- Improvements:
--   1. Priority + trigram-similarity ranked candidate pre-filtering before LIMIT 500
--      + hospital_formulary.local_name trigram GIN index (idx_hospital_formulary_local_name_trgm).
--   2. Source-authorization enforcement on every direct presentation_id return
--      (hospital_formulary, hospital_aliases, entity_aliases, source_offers) against allowed_pres.
--   3. Restricted SECURITY DEFINER search_path = pg_catalog with schema-qualified pg_trgm resolution.

CREATE INDEX IF NOT EXISTS idx_hospital_formulary_local_name_trgm
    ON gold.hospital_formulary USING GIN (local_name gin_trgm_ops);

DO $mig$
DECLARE
    v_trgm_schema TEXT;
    v_sql TEXT;
BEGIN
    SELECT n.nspname
    INTO v_trgm_schema
    FROM pg_catalog.pg_extension e
    JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_trgm';

    IF v_trgm_schema IS NULL THEN
        RAISE EXCEPTION 'Extension pg_trgm must be installed before creating gold.fn_search_candidate_presentations';
    END IF;

    v_sql := format($fmt$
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
SET search_path = pg_catalog
AS $fn$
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
        UNION
        SELECT s.source_id AS sid
        FROM allowed_rest ar
        JOIN gold.sources s ON s.source_id = ar.sid
        WHERE s.visibility_scope = 'tenant_private'
          AND s.owner_tenant_id = (SELECT tid FROM cur_tenant)
    ),
    raw_cands AS (
        -- Priority 1: Exact GTIN / ABDM SCTID identifiers
        SELECT p.presentation_id, 1 AS prio, 1.0::float8 AS sim
        FROM gold.presentations p
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND p.gtin_ean = p_clean_text

        UNION ALL
        SELECT p.presentation_id, 1 AS prio, 1.0::float8 AS sim
        FROM gold.presentations p
        JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p_is_numeric_sctid
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND cd.source_id IN (SELECT sid FROM allowed_pub)
          AND cd.abdm_generic_sctid = p_clean_text::bigint

        UNION ALL
        SELECT p.presentation_id, 1 AS prio, 1.0::float8 AS sim
        FROM gold.presentations p
        JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p_is_numeric_sctid
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND bd.source_id IN (SELECT sid FROM allowed_pres)
          AND bd.abdm_brand_sctid = p_clean_text::bigint

        -- Priority 2: Exact name / hospital local drug code matches
        UNION ALL
        SELECT p.presentation_id, 2 AS prio, 0.99::float8 AS sim
        FROM gold.presentations p
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND LOWER(p.presentation_name) = p_clean_lower

        UNION ALL
        SELECT p.presentation_id, 2 AS prio, 0.98::float8 AS sim
        FROM gold.presentations p
        JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND bd.source_id IN (SELECT sid FROM allowed_pres)
          AND LOWER(bd.brand_drug_name) = p_clean_lower

        UNION ALL
        SELECT p.presentation_id, 2 AS prio, 0.97::float8 AS sim
        FROM gold.presentations p
        JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
        WHERE (SELECT ok FROM has_session)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND cd.source_id IN (SELECT sid FROM allowed_pub)
          AND LOWER(cd.canonical_name) = p_clean_lower

        UNION ALL
        SELECT hf.presentation_id, 2 AS prio, 0.99::float8 AS sim
        FROM gold.hospital_formulary hf
        JOIN gold.presentations p ON p.presentation_id = hf.presentation_id
        WHERE (SELECT ok FROM has_session)
          AND hf.tenant_id = (SELECT tid FROM cur_tenant)
          AND p.source_id IN (SELECT sid FROM allowed_pres)
          AND LOWER(hf.local_drug_code) = p_clean_lower

        -- Priority 3: Similarity-ranked hospital and entity aliases
        UNION ALL
        (
            WITH matched_ha AS (
                SELECT ha.presentation_id, ha.formulary_id, ha.clinical_drug_id, ha.branded_drug_id, ha.ingredient_id,
                       GREATEST(
                           %1$I.similarity(LOWER(ha.alias_text), p_clean_lower),
                           %1$I.similarity(LOWER(ha.alias_text), LOWER(p_longest_tok))
                       )::float8 AS sim
                FROM gold.hospital_aliases ha
                WHERE (SELECT ok FROM has_session)
                  AND ha.tenant_id = (SELECT tid FROM cur_tenant)
                  AND (
                      ha.alias_text ILIKE p_tok_pat ESCAPE '\'
                      OR ha.alias_text OPERATOR(%1$I.%%) p_longest_tok
                      OR ha.alias_text OPERATOR(%1$I.%%) p_clean_text
                  )
                ORDER BY GREATEST(
                    %1$I.similarity(LOWER(ha.alias_text), p_clean_lower),
                    %1$I.similarity(LOWER(ha.alias_text), LOWER(p_longest_tok))
                ) DESC, ha.alias_text ASC
                LIMIT 150
            )
            SELECT presentation_id, 3 AS prio, MAX(sim) AS sim
            FROM (
                SELECT p.presentation_id, m.sim
                FROM matched_ha m
                JOIN gold.presentations p ON p.presentation_id = m.presentation_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT hf.presentation_id, m.sim
                FROM matched_ha m
                JOIN gold.hospital_formulary hf ON hf.formulary_id = m.formulary_id
                JOIN gold.presentations p ON p.presentation_id = hf.presentation_id
                WHERE hf.tenant_id = (SELECT tid FROM cur_tenant)
                  AND p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id, m.sim
                FROM matched_ha m
                JOIN gold.presentations p ON p.clinical_drug_id = m.clinical_drug_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id, m.sim
                FROM matched_ha m
                JOIN gold.presentations p ON p.branded_drug_id = m.branded_drug_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id, m.sim
                FROM matched_ha m
                JOIN gold.clinical_drug_ingredients cdi ON cdi.ingredient_id = m.ingredient_id
                JOIN gold.presentations p ON p.clinical_drug_id = cdi.clinical_drug_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
            ) ha_sub
            WHERE presentation_id IS NOT NULL
            GROUP BY presentation_id
            ORDER BY MAX(sim) DESC, presentation_id ASC
            LIMIT 150
        )

        UNION ALL
        (
            WITH matched_ea AS (
                SELECT ea.presentation_id, ea.clinical_drug_id, ea.branded_drug_id, ea.ingredient_id,
                       GREATEST(
                           %1$I.similarity(LOWER(ea.alias_text), p_clean_lower),
                           %1$I.similarity(LOWER(ea.alias_text), LOWER(p_longest_tok))
                       )::float8 AS sim
                FROM gold.entity_aliases ea
                WHERE (SELECT ok FROM has_session)
                  AND ea.source_id IN (SELECT sid FROM allowed_pub)
                  AND (
                      ea.alias_text ILIKE p_tok_pat ESCAPE '\'
                      OR ea.alias_text OPERATOR(%1$I.%%) p_longest_tok
                      OR ea.alias_text OPERATOR(%1$I.%%) p_clean_text
                  )
                ORDER BY GREATEST(
                    %1$I.similarity(LOWER(ea.alias_text), p_clean_lower),
                    %1$I.similarity(LOWER(ea.alias_text), LOWER(p_longest_tok))
                ) DESC, ea.alias_text ASC
                LIMIT 150
            )
            SELECT presentation_id, 3 AS prio, MAX(sim) AS sim
            FROM (
                SELECT p.presentation_id, m.sim
                FROM matched_ea m
                JOIN gold.presentations p ON p.presentation_id = m.presentation_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id, m.sim
                FROM matched_ea m
                JOIN gold.presentations p ON p.clinical_drug_id = m.clinical_drug_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id, m.sim
                FROM matched_ea m
                JOIN gold.presentations p ON p.branded_drug_id = m.branded_drug_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
                UNION ALL
                SELECT p.presentation_id, m.sim
                FROM matched_ea m
                JOIN gold.clinical_drug_ingredients cdi ON cdi.ingredient_id = m.ingredient_id
                JOIN gold.presentations p ON p.clinical_drug_id = cdi.clinical_drug_id
                WHERE p.source_id IN (SELECT sid FROM allowed_pres)
            ) ea_sub
            WHERE presentation_id IS NOT NULL
            GROUP BY presentation_id
            ORDER BY MAX(sim) DESC, presentation_id ASC
            LIMIT 150
        )

        -- Priority 4: Hospital formulary local_name ILIKE & trigram similarity
        UNION ALL
        (
            SELECT hf.presentation_id, 4 AS prio,
                   GREATEST(
                       %1$I.similarity(LOWER(hf.local_name), p_clean_lower),
                       %1$I.similarity(LOWER(hf.local_name), LOWER(p_longest_tok))
                   )::float8 AS sim
            FROM gold.hospital_formulary hf
            JOIN gold.presentations p ON p.presentation_id = hf.presentation_id
            WHERE (SELECT ok FROM has_session)
              AND hf.tenant_id = (SELECT tid FROM cur_tenant)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND (
                  hf.local_name ILIKE p_clean_pat ESCAPE '\'
                  OR hf.local_name OPERATOR(%1$I.%%) p_longest_tok
                  OR hf.local_name OPERATOR(%1$I.%%) p_clean_text
              )
            ORDER BY GREATEST(
                %1$I.similarity(LOWER(hf.local_name), p_clean_lower),
                %1$I.similarity(LOWER(hf.local_name), LOWER(p_longest_tok))
            ) DESC, hf.local_name ASC
            LIMIT 150
        )

        -- Priority 5: Trigram / ILIKE fuzzy catalog matches
        UNION ALL
        (
            SELECT p.presentation_id, 5 AS prio,
                   GREATEST(
                       %1$I.similarity(LOWER(p.presentation_name), p_clean_lower),
                       %1$I.similarity(LOWER(p.presentation_name), LOWER(p_longest_tok))
                   )::float8 AS sim
            FROM gold.presentations p
            WHERE (SELECT ok FROM has_session)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND (
                  p.presentation_name ILIKE p_tok_pat ESCAPE '\'
                  OR p.presentation_name OPERATOR(%1$I.%%) p_longest_tok
                  OR p.presentation_name OPERATOR(%1$I.%%) p_clean_text
              )
            ORDER BY GREATEST(
                %1$I.similarity(LOWER(p.presentation_name), p_clean_lower),
                %1$I.similarity(LOWER(p.presentation_name), LOWER(p_longest_tok))
            ) DESC, p.presentation_name ASC
            LIMIT 300
        )

        UNION ALL
        (
            SELECT p.presentation_id, 5 AS prio,
                   GREATEST(
                       %1$I.similarity(LOWER(cd.canonical_name), p_clean_lower),
                       %1$I.similarity(LOWER(cd.canonical_name), LOWER(p_longest_tok))
                   )::float8 AS sim
            FROM gold.presentations p
            JOIN gold.clinical_drugs cd ON cd.clinical_drug_id = p.clinical_drug_id
            WHERE (SELECT ok FROM has_session)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND cd.source_id IN (SELECT sid FROM allowed_pub)
              AND (
                  cd.canonical_name ILIKE p_tok_pat ESCAPE '\'
                  OR cd.canonical_name OPERATOR(%1$I.%%) p_longest_tok
                  OR cd.canonical_name OPERATOR(%1$I.%%) p_clean_text
              )
            ORDER BY GREATEST(
                %1$I.similarity(LOWER(cd.canonical_name), p_clean_lower),
                %1$I.similarity(LOWER(cd.canonical_name), LOWER(p_longest_tok))
            ) DESC, p.presentation_name ASC
            LIMIT 300
        )

        UNION ALL
        (
            SELECT p.presentation_id, 5 AS prio,
                   GREATEST(
                       %1$I.similarity(LOWER(bd.brand_drug_name), p_clean_lower),
                       %1$I.similarity(LOWER(bd.brand_drug_name), LOWER(p_longest_tok))
                   )::float8 AS sim
            FROM gold.presentations p
            JOIN gold.branded_drugs bd ON bd.branded_drug_id = p.branded_drug_id
            WHERE (SELECT ok FROM has_session)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND bd.source_id IN (SELECT sid FROM allowed_pres)
              AND (
                  bd.brand_drug_name ILIKE p_tok_pat ESCAPE '\'
                  OR bd.brand_drug_name OPERATOR(%1$I.%%) p_longest_tok
                  OR bd.brand_drug_name OPERATOR(%1$I.%%) p_clean_text
              )
            ORDER BY GREATEST(
                %1$I.similarity(LOWER(bd.brand_drug_name), p_clean_lower),
                %1$I.similarity(LOWER(bd.brand_drug_name), LOWER(p_longest_tok))
            ) DESC, p.presentation_name ASC
            LIMIT 300
        )

        UNION ALL
        (
            SELECT so.presentation_id, 5 AS prio,
                   GREATEST(
                       %1$I.similarity(LOWER(so.source_title), p_clean_lower),
                       %1$I.similarity(LOWER(so.source_title), LOWER(p_longest_tok))
                   )::float8 AS sim
            FROM gold.source_offers so
            JOIN gold.presentations p ON p.presentation_id = so.presentation_id
            WHERE (SELECT ok FROM has_session)
              AND p.source_id IN (SELECT sid FROM allowed_pres)
              AND (
                  (so.data_classification = 'public_catalog' AND so.source_id IN (SELECT sid FROM allowed_pub))
                  OR (so.data_classification = 'commercial_licensed' AND so.source_id IN (SELECT sid FROM allowed_comm))
                  OR (so.data_classification = 'restricted' AND so.source_id IN (SELECT sid FROM allowed_rest))
              )
              AND (
                  so.source_title ILIKE p_tok_pat ESCAPE '\'
                  OR so.source_title OPERATOR(%1$I.%%) p_longest_tok
                  OR so.source_title OPERATOR(%1$I.%%) p_clean_text
              )
            ORDER BY GREATEST(
                %1$I.similarity(LOWER(so.source_title), p_clean_lower),
                %1$I.similarity(LOWER(so.source_title), LOWER(p_longest_tok))
            ) DESC, so.source_title ASC, so.presentation_id ASC
            LIMIT 150
        )
    ),
    ranked AS (
        SELECT presentation_id, MIN(prio) AS best_prio, MAX(sim) AS best_sim
        FROM raw_cands
        WHERE presentation_id IS NOT NULL
        GROUP BY presentation_id
    )
    SELECT presentation_id
    FROM ranked
    ORDER BY best_prio ASC, best_sim DESC, presentation_id ASC
    LIMIT 500;
$fn$;
$fmt$, v_trgm_schema);

    EXECUTE v_sql;
END $mig$;

REVOKE ALL ON FUNCTION gold.fn_search_candidate_presentations(TEXT, TEXT, TEXT, TEXT, TEXT, BOOLEAN) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION gold.fn_search_candidate_presentations(TEXT, TEXT, TEXT, TEXT, TEXT, BOOLEAN) TO app_reader, hospital_app_writer, platform_admin, pharma_api_ro;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'platform_admin') THEN
        ALTER FUNCTION gold.fn_search_candidate_presentations(TEXT, TEXT, TEXT, TEXT, TEXT, BOOLEAN) OWNER TO platform_admin;
    END IF;
END $$;
