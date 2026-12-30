-- 0012_v2_grants_and_definer_ownership.sql
-- Gold Database v2 (Migration 0012): Least-Privilege Role Grants,
-- Audit Revocations, and Deterministic SECURITY DEFINER Ownership Assertions.

-- ============================================================================
-- 6. LEAST-PRIVILEGE GRANTS & DEFINER OWNERSHIP HARDENING
-- ============================================================================
DO $$
DECLARE
    v_schema TEXT;
BEGIN
    SELECT n.nspname INTO v_schema
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = 'gold.tenants'::regclass;

    EXECUTE format('REVOKE ALL ON SCHEMA %I FROM PUBLIC', v_schema);
    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM PUBLIC', v_schema);
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin', v_schema);
    EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO app_reader, hospital_app_writer', v_schema);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA %I TO platform_admin', v_schema);

    -- Enforce append-only audit tables (zero UPDATE / DELETE / TRUNCATE for any role).
    EXECUTE format('REVOKE UPDATE, DELETE, TRUNCATE ON %I.audit_events, %I.medicine_audit_log, %I.crosswalk_history FROM PUBLIC, app_reader, hospital_app_writer, bronze_ingest, silver_transform, gold_publisher, platform_admin', v_schema, v_schema, v_schema);
END $$;

-- gold_publisher: strictly global/catalog publishing & audit writes (ZERO hospital-private or tenant admin access).
GRANT SELECT, INSERT, UPDATE, DELETE ON
    gold.sources,
    gold.source_policies,
    gold.ingestion_batches,
    gold.source_medicine_records,
    gold.canonical_crosswalk,
    gold.entity_aliases,
    gold.dose_forms,
    gold.routes_of_administration,
    gold.brand_families,
    gold.parties,
    gold.ingredients,
    gold.clinical_drugs,
    gold.clinical_drug_routes,
    gold.clinical_drug_ingredients,
    gold.branded_drugs,
    gold.presentations,
    gold.ingredient_interactions,
    gold.ingredient_safety_advice,
    gold.clinical_drug_uses,
    gold.clinical_drug_warnings,
    gold.clinical_drug_side_effects,
    gold.clinical_drug_food_interactions,
    gold.clinical_drug_interactions,
    gold.clinical_drug_safety_advice,
    gold.presentation_images,
    gold.source_offers,
    gold.schema_migrations
TO gold_publisher;
GRANT SELECT, INSERT ON gold.audit_events, gold.medicine_audit_log, gold.crosswalk_history TO gold_publisher;

-- hospital_app_writer: restricted strictly to hospital-owned private tables + admin-gated settings/memberships
-- (ZERO write permissions on canonical tables, crosswalks, sources, batches, or source_medicine_records).
GRANT INSERT, UPDATE, DELETE ON
    gold.hospital_formulary,
    gold.hospital_pricing_stock,
    gold.hospital_aliases,
    gold.tenant_memberships,
    gold.tenant_settings
TO hospital_app_writer;
GRANT INSERT ON gold.audit_events TO hospital_app_writer;

GRANT SELECT, INSERT, UPDATE ON
    gold.ingestion_batches,
    gold.source_medicine_records,
    gold.audit_events
TO bronze_ingest;
GRANT SELECT, INSERT, UPDATE ON
    gold.ingestion_batches,
    gold.source_medicine_records,
    gold.canonical_crosswalk,
    gold.entity_aliases,
    gold.dose_forms,
    gold.routes_of_administration,
    gold.brand_families,
    gold.parties,
    gold.ingredients,
    gold.clinical_drugs,
    gold.clinical_drug_routes,
    gold.clinical_drug_ingredients,
    gold.branded_drugs,
    gold.presentations,
    gold.ingredient_interactions,
    gold.ingredient_safety_advice,
    gold.clinical_drug_uses,
    gold.clinical_drug_warnings,
    gold.clinical_drug_side_effects,
    gold.clinical_drug_food_interactions,
    gold.clinical_drug_interactions,
    gold.clinical_drug_safety_advice,
    gold.presentation_images,
    gold.source_offers,
    gold.crosswalk_history,
    gold.audit_events
TO silver_transform;

-- Deterministically assign SECURITY DEFINER ownership to platform_admin and assert after deployment.
DO $$
DECLARE
    v_fn TEXT;
    v_owner TEXT;
    v_schema TEXT;
BEGIN
    SELECT n.nspname INTO v_schema
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.oid = 'gold.tenants'::regclass;

    IF NOT pg_has_role(current_user, 'platform_admin', 'SET') THEN
        RAISE EXCEPTION 'Deployment user % must hold SET privilege on platform_admin to own SECURITY DEFINER functions deterministically', current_user;
    END IF;

    FOREACH v_fn IN ARRAY ARRAY[
        'fn_has_active_tenant_session()',
        'fn_is_tenant_admin()',
        'fn_can_access_source(uuid, text)',
        'fn_allowed_source_ids(text)',
        'fn_validate_hospital_formulary_presentation()',
        'fn_guard_presentation_update_for_formulary()',
        'fn_validate_tenant_source_ownership()',
        'fn_log_medicine_audit()'
    ] LOOP
        EXECUTE format('ALTER FUNCTION %I.%s OWNER TO platform_admin', v_schema, v_fn);
    END LOOP;

    -- Assert every SECURITY DEFINER function in target schema is owned by platform_admin.
    FOR v_fn, v_owner IN
        SELECT p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')', r.rolname
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        JOIN pg_roles r ON r.oid = p.proowner
        WHERE n.nspname = v_schema
          AND p.prosecdef = TRUE
    LOOP
        IF v_owner <> 'platform_admin' THEN
            RAISE EXCEPTION 'SECURITY DEFINER function %.% has unexpected owner % (expected platform_admin)',
                v_schema, v_fn, v_owner;
        END IF;
    END LOOP;
END $$;
