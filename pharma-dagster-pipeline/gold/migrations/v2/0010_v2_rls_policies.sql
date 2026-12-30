-- 0010_v2_rls_policies.sql
-- Gold Database v2 (Migration 0010): Three-Tier Fail-Closed FORCE Row-Level Security Policies
-- (Tenants/Admin, Sources/Crosswalk, Canonical Identity, Source Evidence, Offers, Hospital, Audit).

-- ============================================================================
-- 4. FAIL-CLOSED FORCE ROW LEVEL SECURITY (Split Read/Write + 3-Tier Catalog)
-- ============================================================================

-- A. Tenants, Settings, Memberships & Entitlements (Admin-Only Writes)
ALTER TABLE gold.tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.tenants FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_tenants_isolation ON gold.tenants;
DROP POLICY IF EXISTS p_tenants_app_read ON gold.tenants;
DROP POLICY IF EXISTS p_tenants_platform_all ON gold.tenants;
CREATE POLICY p_tenants_app_read ON gold.tenants
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tenants_platform_all ON gold.tenants
    FOR ALL TO platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.tenant_settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.tenant_settings FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_tenant_settings_isolation ON gold.tenant_settings;
DROP POLICY IF EXISTS p_tenant_settings_app_read ON gold.tenant_settings;
DROP POLICY IF EXISTS p_tenant_settings_admin_write ON gold.tenant_settings;
DROP POLICY IF EXISTS p_tenant_settings_platform_all ON gold.tenant_settings;
CREATE POLICY p_tenant_settings_app_read ON gold.tenant_settings
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tenant_settings_admin_write ON gold.tenant_settings
    FOR ALL TO hospital_app_writer
    USING (gold.fn_is_tenant_admin() AND tenant_id = (SELECT gold.fn_current_tenant_id()))
    WITH CHECK (gold.fn_is_tenant_admin() AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tenant_settings_platform_all ON gold.tenant_settings
    FOR ALL TO platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.tenant_memberships ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.tenant_memberships FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_tenant_memberships_isolation ON gold.tenant_memberships;
DROP POLICY IF EXISTS p_tenant_memberships_app_read ON gold.tenant_memberships;
DROP POLICY IF EXISTS p_tenant_memberships_admin_insert ON gold.tenant_memberships;
DROP POLICY IF EXISTS p_tenant_memberships_admin_update ON gold.tenant_memberships;
DROP POLICY IF EXISTS p_tenant_memberships_admin_delete ON gold.tenant_memberships;
DROP POLICY IF EXISTS p_tenant_memberships_platform_all ON gold.tenant_memberships;
CREATE POLICY p_tenant_memberships_app_read ON gold.tenant_memberships
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tenant_memberships_admin_insert ON gold.tenant_memberships
    FOR INSERT TO hospital_app_writer
    WITH CHECK (gold.fn_is_tenant_admin() AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tenant_memberships_admin_update ON gold.tenant_memberships
    FOR UPDATE TO hospital_app_writer
    USING (gold.fn_is_tenant_admin() AND tenant_id = (SELECT gold.fn_current_tenant_id()))
    WITH CHECK (gold.fn_is_tenant_admin() AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tenant_memberships_admin_delete ON gold.tenant_memberships
    FOR DELETE TO hospital_app_writer
    USING (gold.fn_is_tenant_admin() AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tenant_memberships_platform_all ON gold.tenant_memberships
    FOR ALL TO platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.tenant_source_entitlements ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.tenant_source_entitlements FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_tse_app_read ON gold.tenant_source_entitlements;
DROP POLICY IF EXISTS p_tse_platform_all ON gold.tenant_source_entitlements;
CREATE POLICY p_tse_app_read ON gold.tenant_source_entitlements
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_tse_platform_all ON gold.tenant_source_entitlements
    FOR ALL TO platform_admin
    USING (TRUE) WITH CHECK (TRUE);

-- B. Sources, Policies, Batches & Source Records (Split Tenant vs ETL Writes)
ALTER TABLE gold.sources ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.sources FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_sources_visibility ON gold.sources;
DROP POLICY IF EXISTS p_sources_app_read ON gold.sources;
DROP POLICY IF EXISTS p_sources_tenant_write ON gold.sources;
DROP POLICY IF EXISTS p_sources_etl_all ON gold.sources;
CREATE POLICY p_sources_app_read ON gold.sources
    FOR SELECT TO app_reader, hospital_app_writer
    USING (
        (SELECT gold.fn_has_active_tenant_session()) AND (
            source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog'))
            OR source_id IN (SELECT gold.fn_allowed_source_ids('commercial_licensed'))
            OR (gold.fn_is_tenant_admin() AND owner_tenant_id = (SELECT gold.fn_current_tenant_id()))
        )
    );
CREATE POLICY p_sources_etl_all ON gold.sources
    FOR ALL TO bronze_ingest, silver_transform, gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.source_policies ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.source_policies FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_source_policies_app_read ON gold.source_policies;
DROP POLICY IF EXISTS p_source_policies_etl_all ON gold.source_policies;
CREATE POLICY p_source_policies_app_read ON gold.source_policies
    FOR SELECT TO app_reader, hospital_app_writer
    USING (
        (SELECT gold.fn_has_active_tenant_session()) AND (
            source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog'))
            OR source_id IN (SELECT gold.fn_allowed_source_ids('commercial_licensed'))
        )
    );
CREATE POLICY p_source_policies_etl_all ON gold.source_policies
    FOR ALL TO gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.ingestion_batches ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.ingestion_batches FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_batches_app_read ON gold.ingestion_batches;
DROP POLICY IF EXISTS p_batches_tenant_write ON gold.ingestion_batches;
DROP POLICY IF EXISTS p_batches_etl_all ON gold.ingestion_batches;
CREATE POLICY p_batches_app_read ON gold.ingestion_batches
    FOR SELECT TO app_reader, hospital_app_writer
    USING (
        (SELECT gold.fn_has_active_tenant_session())
        AND (tenant_id IS NULL OR tenant_id = (SELECT gold.fn_current_tenant_id()))
        AND source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog'))
    );
CREATE POLICY p_batches_etl_all ON gold.ingestion_batches
    FOR ALL TO bronze_ingest, silver_transform, gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.source_medicine_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.source_medicine_records FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_source_medicine_records_isolation ON gold.source_medicine_records;
DROP POLICY IF EXISTS p_smr_app_read ON gold.source_medicine_records;
DROP POLICY IF EXISTS p_smr_tenant_write ON gold.source_medicine_records;
DROP POLICY IF EXISTS p_smr_etl_all ON gold.source_medicine_records;
CREATE POLICY p_smr_app_read ON gold.source_medicine_records
    FOR SELECT TO app_reader, hospital_app_writer
    USING (
        (SELECT gold.fn_has_active_tenant_session())
        AND (tenant_id IS NULL OR tenant_id = (SELECT gold.fn_current_tenant_id()))
        AND (
            source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog'))
            OR source_id IN (SELECT gold.fn_allowed_source_ids('commercial_licensed'))
        )
    );
CREATE POLICY p_smr_etl_all ON gold.source_medicine_records
    FOR ALL TO bronze_ingest, silver_transform, gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.canonical_crosswalk ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.canonical_crosswalk FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_canonical_crosswalk_isolation ON gold.canonical_crosswalk;
DROP POLICY IF EXISTS p_cw_app_read ON gold.canonical_crosswalk;
DROP POLICY IF EXISTS p_cw_tenant_write ON gold.canonical_crosswalk;
DROP POLICY IF EXISTS p_cw_etl_all ON gold.canonical_crosswalk;
CREATE POLICY p_cw_app_read ON gold.canonical_crosswalk
    FOR SELECT TO app_reader, hospital_app_writer
    USING (
        (SELECT gold.fn_has_active_tenant_session())
        AND (tenant_id IS NULL OR tenant_id = (SELECT gold.fn_current_tenant_id()))
        AND (
            source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog'))
            OR source_id IN (SELECT gold.fn_allowed_source_ids('commercial_licensed'))
        )
    );
CREATE POLICY p_cw_etl_all ON gold.canonical_crosswalk
    FOR ALL TO silver_transform, gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

-- C. Tier 1: Canonical Identity Tables (Require Active Tenant Session; Independent of Source License)
ALTER TABLE gold.dose_forms ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.dose_forms FORCE ROW LEVEL SECURITY;
CREATE POLICY p_dose_forms_app_read ON gold.dose_forms FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_dose_forms_etl_all ON gold.dose_forms FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.routes_of_administration ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.routes_of_administration FORCE ROW LEVEL SECURITY;
CREATE POLICY p_routes_app_read ON gold.routes_of_administration FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_routes_etl_all ON gold.routes_of_administration FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.brand_families ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.brand_families FORCE ROW LEVEL SECURITY;
CREATE POLICY p_brand_families_app_read ON gold.brand_families FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_brand_families_etl_all ON gold.brand_families FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.parties ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.parties FORCE ROW LEVEL SECURITY;
CREATE POLICY p_parties_app_read ON gold.parties FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_parties_etl_all ON gold.parties FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.ingredients ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.ingredients FORCE ROW LEVEL SECURITY;
CREATE POLICY p_ingredients_app_read ON gold.ingredients FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_ingredients_etl_all ON gold.ingredients FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drugs ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drugs FORCE ROW LEVEL SECURITY;
CREATE POLICY p_clinical_drugs_app_read ON gold.clinical_drugs FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_clinical_drugs_etl_all ON gold.clinical_drugs FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_routes ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_routes FORCE ROW LEVEL SECURITY;
CREATE POLICY p_clinical_drug_routes_app_read ON gold.clinical_drug_routes FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_clinical_drug_routes_etl_all ON gold.clinical_drug_routes FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_ingredients ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_ingredients FORCE ROW LEVEL SECURITY;
CREATE POLICY p_clinical_drug_ing_app_read ON gold.clinical_drug_ingredients FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_clinical_drug_ing_etl_all ON gold.clinical_drug_ingredients FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.branded_drugs ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.branded_drugs FORCE ROW LEVEL SECURITY;
CREATE POLICY p_branded_drugs_app_read ON gold.branded_drugs FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_branded_drugs_etl_all ON gold.branded_drugs FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.presentations ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.presentations FORCE ROW LEVEL SECURITY;
CREATE POLICY p_presentations_app_read ON gold.presentations FOR SELECT TO app_reader, hospital_app_writer USING ((SELECT gold.fn_has_active_tenant_session()));
CREATE POLICY p_presentations_etl_all ON gold.presentations FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

-- D. Tier 2: Source Evidence & Aliases (Strictly Entitlement-Gated per Source)
ALTER TABLE gold.entity_aliases ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.entity_aliases FORCE ROW LEVEL SECURITY;
CREATE POLICY p_entity_aliases_app_read ON gold.entity_aliases FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_entity_aliases_etl_all ON gold.entity_aliases FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.ingredient_interactions ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.ingredient_interactions FORCE ROW LEVEL SECURITY;
CREATE POLICY p_ing_int_app_read ON gold.ingredient_interactions FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_ing_int_etl_all ON gold.ingredient_interactions FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.ingredient_safety_advice ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.ingredient_safety_advice FORCE ROW LEVEL SECURITY;
CREATE POLICY p_ing_safety_app_read ON gold.ingredient_safety_advice FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_ing_safety_etl_all ON gold.ingredient_safety_advice FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_uses ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_uses FORCE ROW LEVEL SECURITY;
CREATE POLICY p_cd_uses_app_read ON gold.clinical_drug_uses FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_cd_uses_etl_all ON gold.clinical_drug_uses FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_warnings ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_warnings FORCE ROW LEVEL SECURITY;
CREATE POLICY p_cd_warnings_app_read ON gold.clinical_drug_warnings FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_cd_warnings_etl_all ON gold.clinical_drug_warnings FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_side_effects ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_side_effects FORCE ROW LEVEL SECURITY;
CREATE POLICY p_cd_side_eff_app_read ON gold.clinical_drug_side_effects FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_cd_side_eff_etl_all ON gold.clinical_drug_side_effects FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_food_interactions ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_food_interactions FORCE ROW LEVEL SECURITY;
CREATE POLICY p_cd_food_app_read ON gold.clinical_drug_food_interactions FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_cd_food_etl_all ON gold.clinical_drug_food_interactions FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_interactions ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_interactions FORCE ROW LEVEL SECURITY;
CREATE POLICY p_cd_ddi_app_read ON gold.clinical_drug_interactions FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_cd_ddi_etl_all ON gold.clinical_drug_interactions FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.clinical_drug_safety_advice ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.clinical_drug_safety_advice FORCE ROW LEVEL SECURITY;
CREATE POLICY p_cd_safety_app_read ON gold.clinical_drug_safety_advice FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_cd_safety_etl_all ON gold.clinical_drug_safety_advice FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.presentation_images ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.presentation_images FORCE ROW LEVEL SECURITY;
CREATE POLICY p_pres_images_app_read ON gold.presentation_images FOR SELECT TO app_reader, hospital_app_writer USING (source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')));
CREATE POLICY p_pres_images_etl_all ON gold.presentation_images FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

-- E. Tier 3: Commercial Offers (Strictly Entitlement + Classification + License Gated)
ALTER TABLE gold.source_offers ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.source_offers FORCE ROW LEVEL SECURITY;
CREATE POLICY p_source_offers_app_read ON gold.source_offers FOR SELECT TO app_reader, hospital_app_writer USING ((
            (data_classification = 'public_catalog' AND source_id IN (SELECT gold.fn_allowed_source_ids('public_catalog')))
            OR (data_classification = 'commercial_licensed' AND source_id IN (SELECT gold.fn_allowed_source_ids('commercial_licensed')))
            OR (data_classification = 'restricted' AND source_id IN (SELECT gold.fn_allowed_source_ids('restricted')))
        ));
CREATE POLICY p_source_offers_etl_all ON gold.source_offers FOR ALL TO silver_transform, gold_publisher, platform_admin USING (TRUE) WITH CHECK (TRUE);

-- F. Hospital Private Zone (Strictly Tenant-Owned Read & Write)
ALTER TABLE gold.hospital_formulary ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.hospital_formulary FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_hospital_formulary_isolation ON gold.hospital_formulary;
DROP POLICY IF EXISTS p_hf_app_read ON gold.hospital_formulary;
DROP POLICY IF EXISTS p_hf_tenant_write ON gold.hospital_formulary;
DROP POLICY IF EXISTS p_hf_etl_all ON gold.hospital_formulary;
CREATE POLICY p_hf_app_read ON gold.hospital_formulary
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_hf_tenant_write ON gold.hospital_formulary
    FOR ALL TO hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()))
    WITH CHECK ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_hf_etl_all ON gold.hospital_formulary
    FOR ALL TO platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.hospital_pricing_stock ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.hospital_pricing_stock FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_hospital_pricing_stock_isolation ON gold.hospital_pricing_stock;
DROP POLICY IF EXISTS p_hps_app_read ON gold.hospital_pricing_stock;
DROP POLICY IF EXISTS p_hps_tenant_write ON gold.hospital_pricing_stock;
DROP POLICY IF EXISTS p_hps_etl_all ON gold.hospital_pricing_stock;
CREATE POLICY p_hps_app_read ON gold.hospital_pricing_stock
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_hps_tenant_write ON gold.hospital_pricing_stock
    FOR ALL TO hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()))
    WITH CHECK ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_hps_etl_all ON gold.hospital_pricing_stock
    FOR ALL TO platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.hospital_aliases ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.hospital_aliases FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_hospital_aliases_isolation ON gold.hospital_aliases;
DROP POLICY IF EXISTS p_ha_app_read ON gold.hospital_aliases;
DROP POLICY IF EXISTS p_ha_tenant_write ON gold.hospital_aliases;
DROP POLICY IF EXISTS p_ha_etl_all ON gold.hospital_aliases;
CREATE POLICY p_ha_app_read ON gold.hospital_aliases
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_ha_tenant_write ON gold.hospital_aliases
    FOR ALL TO hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()))
    WITH CHECK ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_ha_etl_all ON gold.hospital_aliases
    FOR ALL TO platform_admin
    USING (TRUE) WITH CHECK (TRUE);

-- G. Audit & History Tables (App Read Own Only; ETL/Platform Write Only)
ALTER TABLE gold.audit_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.audit_events FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_audit_events_isolation ON gold.audit_events;
DROP POLICY IF EXISTS p_ae_app_read ON gold.audit_events;
DROP POLICY IF EXISTS p_ae_tenant_insert ON gold.audit_events;
DROP POLICY IF EXISTS p_ae_etl_all ON gold.audit_events;
CREATE POLICY p_ae_app_read ON gold.audit_events
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_ae_tenant_insert ON gold.audit_events
    FOR INSERT TO hospital_app_writer
    WITH CHECK ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_ae_etl_all ON gold.audit_events
    FOR ALL TO bronze_ingest, silver_transform, gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.medicine_audit_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.medicine_audit_log FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_medicine_audit_log_isolation ON gold.medicine_audit_log;
DROP POLICY IF EXISTS p_mal_app_read ON gold.medicine_audit_log;
DROP POLICY IF EXISTS p_mal_etl_all ON gold.medicine_audit_log;
CREATE POLICY p_mal_app_read ON gold.medicine_audit_log
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_mal_etl_all ON gold.medicine_audit_log
    FOR ALL TO gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

ALTER TABLE gold.crosswalk_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.crosswalk_history FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS p_cwh_app_read ON gold.crosswalk_history;
DROP POLICY IF EXISTS p_cwh_tenant_insert ON gold.crosswalk_history;
DROP POLICY IF EXISTS p_cwh_etl_all ON gold.crosswalk_history;
CREATE POLICY p_cwh_app_read ON gold.crosswalk_history
    FOR SELECT TO app_reader, hospital_app_writer
    USING ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_cwh_tenant_insert ON gold.crosswalk_history
    FOR INSERT TO hospital_app_writer
    WITH CHECK ((SELECT gold.fn_has_active_tenant_session()) AND tenant_id IS NOT NULL AND tenant_id = (SELECT gold.fn_current_tenant_id()));
CREATE POLICY p_cwh_etl_all ON gold.crosswalk_history
    FOR ALL TO silver_transform, gold_publisher, platform_admin
    USING (TRUE) WITH CHECK (TRUE);

