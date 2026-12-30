# pharma-dagster-pipeline Engineering & Architecture Decisions

## 1. `dlt` Across All Three Silver Pipelines with Explicit Column Hints
- **Decision:** Use `dlt` in `silver/dlt_loader.py` (Tata 1mg), `silver/abdm_dlt.py` (ABDM), and `silver/hospital_loader.py` (Hospital), keeping each source in its own separate module and schema (`pharma`, `silver_abdm`, `silver_hospital`).
- **Why:** Standardizes locking (`_SilverDb` advisory locks), pre-load `max_error_rate` quality gates, quarantine tables, and merge/replace semantics.
- **Critical Guard:** All `@dlt.resource` definitions in `abdm_dlt.py` and `hospital_loader.py` declare explicit `columns={...}` type hints so `dlt` never omits nullable columns when a batch contains only `NULL`s.
- **Per-Tenant `dlt` State Isolation:** `hospital_loader.py` scopes `pipeline_name` and `pipelines_dir` per `tenant_id` so concurrent hospital runs never race on shared `dlt` state.

## 2. PostgreSQL for Both Silver and Gold v2 (Instead of Parquet or Vector DBs)
- **Decision:** Store Silver and Gold v2 in PostgreSQL with `pg_trgm` GIN indexes (`idx_presentations_name_trgm`) and partial crosswalk/FK indexes.
- **Why:** At ~5–6 lakh medicine records, PostgreSQL provides ACID transactions, native `dlt` merges, sub-second trigram/exact search, and zero extra lakehouse/vector infrastructure. Vector embeddings are avoided for drug matching because similar vectors across different strengths (`500 mg` vs `1000 mg SR`) are clinically unsafe.

## 3. Preserve Colleague's Partitioned Tata 1mg Pipeline Untouched
- **Decision:** Keep `bronze/`, `pharma_pipeline/assets/bronze.py`, `pharma_pipeline/assets/silver.py`, `sensors.py`, and `gold/builders/build_tables.py` (Gold v1) intact, layering Gold v2 (`0005`–`0015.sql`, `gold/builders/build_tables_v2.py` + `v2_*_loader.py`, `gold_v2_catalog`) downstream.
- **Why:** The 10-shard R2 ETag sensor, `dlt` recovery, and `POSTGRES_POOL` serialization were already proven in production for Tata 1mg.

## 4. Strict Tenant Isolation for Hospital Data (`FORCE ROW LEVEL SECURITY`)
- **Decision:** Hospital formulary items link to global `clinical_drugs` / `presentations` when matched, while `local_drug_code`, `formulary_status`, `mrp`, `procurement_cost`, `stock_qty`, and `hospital_aliases` stay isolated per `tenant_id` with `FORCE ROW LEVEL SECURITY` (`0010_v2_rls_policies.sql`).
- **Operational Rule:** Application/API connections must use the dedicated non-superuser, `NOBYPASSRLS` login role **`pharma_api_ro`** (`0014_v2_api_login_role.sql`, inheriting `app_reader`) because superusers bypass RLS. `0015_v2_ranked_candidate_search.sql` enforces source-entitlement and tenant validation inside `fn_search_candidate_presentations` (`SECURITY DEFINER SET search_path = pg_catalog`).

## 5. Unique-Salt Caching Instead of Bulk Snowstorm API Calls
- **Decision:** Never call Snowstorm per product across 4–5 lakh rows. Match deterministically in PostgreSQL first (`_match_abdm_clinical_drug`), and use self-hosted Snowstorm live at query time or once per unique unmapped salt.

## 6. Dagster `GOLD_AUTOMATION` Dependency Gating
- **Decision:** `gold_v2_catalog` uses `AutomationCondition.eager()` across `[gold_medicines, gold_child_tables, silver_abdm_tables, silver_hospital_tables]`.
- **Operational Rule:** Materialize `abdm_job` and `hospital_job` at least once (empty `file_path` skips cleanly) so `gold_automation_sensor` auto-triggers `gold_v2_catalog` on subsequent Tata 1mg updates.
