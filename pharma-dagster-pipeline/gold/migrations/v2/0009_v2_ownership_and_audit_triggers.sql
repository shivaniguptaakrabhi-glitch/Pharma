-- 0009_v2_ownership_and_audit_triggers.sql
-- Gold Database v2 (Migration 0009): Tenant Ownership Triggers, Audit Logging Triggers,
-- and Append-Only Immutability Triggers (blocking UPDATE / DELETE / TRUNCATE).

-- ============================================================================
-- 2. SCOPED TENANT-OWNERSHIP VALIDATION (Blocks Hospital A -> Hospital B refs)
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.fn_validate_tenant_source_ownership()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    v_row JSONB := to_jsonb(NEW);
    v_row_tenant UUID := NULLIF(v_row ->> 'tenant_id', '')::uuid;
    v_source_id UUID := NULLIF(v_row ->> 'source_id', '')::uuid;
    v_batch_id UUID := NULLIF(v_row ->> 'batch_id', '')::uuid;
    v_src_rec_uuid UUID := NULLIF(v_row ->> 'source_record_uuid', '')::uuid;
    v_src_owner UUID;
    v_batch_tenant UUID;
    v_rec_tenant UUID;
BEGIN
    IF v_source_id IS NOT NULL THEN
        SELECT s.owner_tenant_id INTO v_src_owner
        FROM gold.sources s
        WHERE s.source_id = v_source_id;

        IF v_row_tenant IS NULL AND v_src_owner IS NOT NULL THEN
            RAISE EXCEPTION 'Global row on % cannot reference tenant-private source_id %', TG_TABLE_NAME, v_source_id;
        END IF;
        IF v_row_tenant IS NOT NULL AND v_src_owner IS NOT NULL AND v_src_owner IS DISTINCT FROM v_row_tenant THEN
            RAISE EXCEPTION 'Tenant % on % cannot reference source_id % owned by tenant %', v_row_tenant, TG_TABLE_NAME, v_source_id, v_src_owner;
        END IF;
    END IF;

    IF v_batch_id IS NOT NULL THEN
        SELECT ib.tenant_id INTO v_batch_tenant
        FROM gold.ingestion_batches ib
        WHERE ib.batch_id = v_batch_id;

        IF v_row_tenant IS NULL AND v_batch_tenant IS NOT NULL THEN
            RAISE EXCEPTION 'Global row on % cannot reference tenant batch_id %', TG_TABLE_NAME, v_batch_id;
        END IF;
        IF v_row_tenant IS NOT NULL AND v_batch_tenant IS NOT NULL AND v_batch_tenant IS DISTINCT FROM v_row_tenant THEN
            RAISE EXCEPTION 'Tenant % on % cannot reference batch_id % owned by tenant %', v_row_tenant, TG_TABLE_NAME, v_batch_id, v_batch_tenant;
        END IF;
    END IF;

    IF v_src_rec_uuid IS NOT NULL THEN
        SELECT smr.tenant_id INTO v_rec_tenant
        FROM gold.source_medicine_records smr
        WHERE smr.source_record_uuid = v_src_rec_uuid;

        IF v_row_tenant IS NULL AND v_rec_tenant IS NOT NULL THEN
            RAISE EXCEPTION 'Global row on % cannot reference tenant source_record_uuid %', TG_TABLE_NAME, v_src_rec_uuid;
        END IF;
        IF v_row_tenant IS NOT NULL AND v_rec_tenant IS NOT NULL AND v_rec_tenant IS DISTINCT FROM v_row_tenant THEN
            RAISE EXCEPTION 'Tenant % on % cannot reference source_record_uuid % owned by tenant %', v_row_tenant, TG_TABLE_NAME, v_src_rec_uuid, v_rec_tenant;
        END IF;
    END IF;

    -- source_offers is strictly for global/licensed catalog offers (hospital pricing lives in hospital_pricing_stock).
    IF TG_TABLE_NAME = 'source_offers' THEN
        IF v_source_id IS NOT NULL THEN
            PERFORM 1
            FROM gold.sources s
            WHERE s.source_id = v_source_id
              AND (s.visibility_scope = 'tenant_private' OR s.owner_tenant_id IS NOT NULL);
            IF FOUND THEN
                RAISE EXCEPTION 'source_offers cannot reference tenant_private source_id % (use hospital_pricing_stock)', v_source_id;
            END IF;
        END IF;
        IF v_rec_tenant IS NOT NULL THEN
            RAISE EXCEPTION 'source_offers cannot reference tenant-owned source_record_uuid %', v_src_rec_uuid;
        END IF;
    END IF;

    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_own_source_offers ON gold.source_offers;
CREATE TRIGGER trg_own_source_offers
    BEFORE INSERT OR UPDATE ON gold.source_offers
    FOR EACH ROW EXECUTE FUNCTION gold.fn_validate_tenant_source_ownership();

DROP TRIGGER IF EXISTS trg_own_ingestion_batches ON gold.ingestion_batches;
CREATE TRIGGER trg_own_ingestion_batches
    BEFORE INSERT OR UPDATE ON gold.ingestion_batches
    FOR EACH ROW EXECUTE FUNCTION gold.fn_validate_tenant_source_ownership();

DROP TRIGGER IF EXISTS trg_own_source_medicine_records ON gold.source_medicine_records;
CREATE TRIGGER trg_own_source_medicine_records
    BEFORE INSERT OR UPDATE ON gold.source_medicine_records
    FOR EACH ROW EXECUTE FUNCTION gold.fn_validate_tenant_source_ownership();

DROP TRIGGER IF EXISTS trg_own_canonical_crosswalk ON gold.canonical_crosswalk;
CREATE TRIGGER trg_own_canonical_crosswalk
    BEFORE INSERT OR UPDATE ON gold.canonical_crosswalk
    FOR EACH ROW EXECUTE FUNCTION gold.fn_validate_tenant_source_ownership();

DROP TRIGGER IF EXISTS trg_own_hospital_formulary ON gold.hospital_formulary;
CREATE TRIGGER trg_own_hospital_formulary
    BEFORE INSERT OR UPDATE ON gold.hospital_formulary
    FOR EACH ROW EXECUTE FUNCTION gold.fn_validate_tenant_source_ownership();

DROP TRIGGER IF EXISTS trg_own_hospital_pricing_stock ON gold.hospital_pricing_stock;
CREATE TRIGGER trg_own_hospital_pricing_stock
    BEFORE INSERT OR UPDATE ON gold.hospital_pricing_stock
    FOR EACH ROW EXECUTE FUNCTION gold.fn_validate_tenant_source_ownership();

DROP TRIGGER IF EXISTS trg_own_hospital_aliases ON gold.hospital_aliases;
CREATE TRIGGER trg_own_hospital_aliases
    BEFORE INSERT OR UPDATE ON gold.hospital_aliases
    FOR EACH ROW EXECUTE FUNCTION gold.fn_validate_tenant_source_ownership();

-- ============================================================================
-- 3. TAMPER-PROOF AUDIT TRIGGERS (INSERT / UPDATE / DELETE / SUPERSEDE)
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.fn_log_medicine_audit()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    v_entity_uuid UUID;
    v_tenant_id UUID;
    v_source_id UUID;
    v_batch_id UUID;
    v_row_hash TEXT;
    v_old_json JSONB;
    v_new_json JSONB;
BEGIN
    IF TG_OP = 'DELETE' THEN
        v_old_json := to_jsonb(OLD);
        v_new_json := NULL;
        v_entity_uuid := COALESCE(
            (v_old_json ->> 'formulary_id')::uuid,
            (v_old_json ->> 'pricing_stock_id')::uuid,
            (v_old_json ->> 'offer_id')::uuid,
            (v_old_json ->> 'presentation_id')::uuid,
            (v_old_json ->> 'branded_drug_id')::uuid,
            (v_old_json ->> 'interaction_id')::uuid,
            (v_old_json ->> 'safety_id')::uuid,
            (v_old_json ->> 'drug_interaction_id')::uuid,
            (v_old_json ->> 'warning_id')::uuid,
            (v_old_json ->> 'food_interaction_id')::uuid,
            (v_old_json ->> 'use_id')::uuid,
            (v_old_json ->> 'side_effect_id')::uuid,
            (v_old_json ->> 'clinical_drug_id')::uuid,
            (v_old_json ->> 'ingredient_id')::uuid,
            (v_old_json ->> 'crosswalk_id')::uuid
        );
        v_tenant_id := NULLIF(v_old_json ->> 'tenant_id', '')::uuid;
        v_source_id := NULLIF(v_old_json ->> 'source_id', '')::uuid;
        v_batch_id  := NULLIF(v_old_json ->> 'batch_id', '')::uuid;
        v_row_hash  := v_old_json ->> 'row_hash';
    ELSE
        v_old_json := CASE WHEN TG_OP = 'UPDATE' THEN to_jsonb(OLD) ELSE NULL END;
        v_new_json := to_jsonb(NEW);
        v_entity_uuid := COALESCE(
            (v_new_json ->> 'formulary_id')::uuid,
            (v_new_json ->> 'pricing_stock_id')::uuid,
            (v_new_json ->> 'offer_id')::uuid,
            (v_new_json ->> 'presentation_id')::uuid,
            (v_new_json ->> 'branded_drug_id')::uuid,
            (v_new_json ->> 'interaction_id')::uuid,
            (v_new_json ->> 'safety_id')::uuid,
            (v_new_json ->> 'drug_interaction_id')::uuid,
            (v_new_json ->> 'warning_id')::uuid,
            (v_new_json ->> 'food_interaction_id')::uuid,
            (v_new_json ->> 'use_id')::uuid,
            (v_new_json ->> 'side_effect_id')::uuid,
            (v_new_json ->> 'clinical_drug_id')::uuid,
            (v_new_json ->> 'ingredient_id')::uuid,
            (v_new_json ->> 'crosswalk_id')::uuid
        );
        v_tenant_id := NULLIF(v_new_json ->> 'tenant_id', '')::uuid;
        v_source_id := NULLIF(v_new_json ->> 'source_id', '')::uuid;
        v_batch_id  := NULLIF(v_new_json ->> 'batch_id', '')::uuid;
        v_row_hash  := v_new_json ->> 'row_hash';
    END IF;

    INSERT INTO gold.medicine_audit_log (
        entity_table, entity_uuid, tenant_id, source_id, batch_id,
        operation, old_row_data, new_row_data, row_hash
    )
    VALUES (
        TG_TABLE_NAME, v_entity_uuid, v_tenant_id, v_source_id, v_batch_id,
        TG_OP, v_old_json, v_new_json, v_row_hash
    );

    RETURN COALESCE(NEW, OLD);
END;
$$;

DROP TRIGGER IF EXISTS trg_audit_hospital_formulary ON gold.hospital_formulary;
CREATE TRIGGER trg_audit_hospital_formulary
    AFTER INSERT OR UPDATE OR DELETE ON gold.hospital_formulary
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_hospital_pricing_stock ON gold.hospital_pricing_stock;
CREATE TRIGGER trg_audit_hospital_pricing_stock
    AFTER INSERT OR UPDATE OR DELETE ON gold.hospital_pricing_stock
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_source_offers ON gold.source_offers;
CREATE TRIGGER trg_audit_source_offers
    AFTER INSERT OR UPDATE OR DELETE ON gold.source_offers
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_presentations ON gold.presentations;
CREATE TRIGGER trg_audit_presentations
    AFTER INSERT OR UPDATE OR DELETE ON gold.presentations
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drugs ON gold.clinical_drugs;
CREATE TRIGGER trg_audit_clinical_drugs
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drugs
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_branded_drugs ON gold.branded_drugs;
CREATE TRIGGER trg_audit_branded_drugs
    AFTER INSERT OR UPDATE OR DELETE ON gold.branded_drugs
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_ingredients ON gold.ingredients;
CREATE TRIGGER trg_audit_ingredients
    AFTER INSERT OR UPDATE OR DELETE ON gold.ingredients
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_canonical_crosswalk ON gold.canonical_crosswalk;
CREATE TRIGGER trg_audit_canonical_crosswalk
    AFTER INSERT OR UPDATE OR DELETE ON gold.canonical_crosswalk
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drug_ingredients ON gold.clinical_drug_ingredients;
CREATE TRIGGER trg_audit_clinical_drug_ingredients
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drug_ingredients
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_ingredient_interactions ON gold.ingredient_interactions;
CREATE TRIGGER trg_audit_ingredient_interactions
    AFTER INSERT OR UPDATE OR DELETE ON gold.ingredient_interactions
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_ingredient_safety_advice ON gold.ingredient_safety_advice;
CREATE TRIGGER trg_audit_ingredient_safety_advice
    AFTER INSERT OR UPDATE OR DELETE ON gold.ingredient_safety_advice
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drug_interactions ON gold.clinical_drug_interactions;
CREATE TRIGGER trg_audit_clinical_drug_interactions
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drug_interactions
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drug_safety_advice ON gold.clinical_drug_safety_advice;
CREATE TRIGGER trg_audit_clinical_drug_safety_advice
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drug_safety_advice
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drug_warnings ON gold.clinical_drug_warnings;
CREATE TRIGGER trg_audit_clinical_drug_warnings
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drug_warnings
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drug_food_interactions ON gold.clinical_drug_food_interactions;
CREATE TRIGGER trg_audit_clinical_drug_food_interactions
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drug_food_interactions
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drug_uses ON gold.clinical_drug_uses;
CREATE TRIGGER trg_audit_clinical_drug_uses
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drug_uses
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

DROP TRIGGER IF EXISTS trg_audit_clinical_drug_side_effects ON gold.clinical_drug_side_effects;
CREATE TRIGGER trg_audit_clinical_drug_side_effects
    AFTER INSERT OR UPDATE OR DELETE ON gold.clinical_drug_side_effects
    FOR EACH ROW EXECUTE FUNCTION gold.fn_log_medicine_audit();

-- Hard append-only protection against UPDATE / DELETE / TRUNCATE on all audit logs.
CREATE OR REPLACE FUNCTION gold.fn_prevent_audit_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Audit table % is append-only; % is prohibited', TG_TABLE_NAME, TG_OP;
END;
$$;

DROP TRIGGER IF EXISTS trg_immutable_audit_events_row ON gold.audit_events;
CREATE TRIGGER trg_immutable_audit_events_row
    BEFORE UPDATE OR DELETE ON gold.audit_events
    FOR EACH ROW EXECUTE FUNCTION gold.fn_prevent_audit_mutation();
DROP TRIGGER IF EXISTS trg_immutable_audit_events_trunc ON gold.audit_events;
CREATE TRIGGER trg_immutable_audit_events_trunc
    BEFORE TRUNCATE ON gold.audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION gold.fn_prevent_audit_mutation();

DROP TRIGGER IF EXISTS trg_immutable_medicine_audit_log_row ON gold.medicine_audit_log;
CREATE TRIGGER trg_immutable_medicine_audit_log_row
    BEFORE UPDATE OR DELETE ON gold.medicine_audit_log
    FOR EACH ROW EXECUTE FUNCTION gold.fn_prevent_audit_mutation();
DROP TRIGGER IF EXISTS trg_immutable_medicine_audit_log_trunc ON gold.medicine_audit_log;
CREATE TRIGGER trg_immutable_medicine_audit_log_trunc
    BEFORE TRUNCATE ON gold.medicine_audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION gold.fn_prevent_audit_mutation();

DROP TRIGGER IF EXISTS trg_immutable_crosswalk_history_row ON gold.crosswalk_history;
CREATE TRIGGER trg_immutable_crosswalk_history_row
    BEFORE UPDATE OR DELETE ON gold.crosswalk_history
    FOR EACH ROW EXECUTE FUNCTION gold.fn_prevent_audit_mutation();
DROP TRIGGER IF EXISTS trg_immutable_crosswalk_history_trunc ON gold.crosswalk_history;
CREATE TRIGGER trg_immutable_crosswalk_history_trunc
    BEFORE TRUNCATE ON gold.crosswalk_history
    FOR EACH STATEMENT EXECUTE FUNCTION gold.fn_prevent_audit_mutation();

