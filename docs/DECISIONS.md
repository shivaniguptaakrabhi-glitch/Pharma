# Pharma Platform — Architecture & Engineering Decisions

This document records the core technical decisions across the entire **Pharma Platform** (`pharma-dagster-pipeline`, `pharma-intelligence-core`, `pharma-rest-api-py`, `pharma-mcp-server-v2-py`, and `pharma-ai-host-v2-py`).

---

## 1. Pipeline & Storage Decisions (`pharma-dagster-pipeline`)

### 1.1 `dlt` Across All Three Silver Stages with Explicit Column Hints
- **Decision:** Power Tata 1mg (`silver/dlt_loader.py`), ABDM (`silver/abdm_dlt.py`), and Hospital (`silver/hospital_loader.py`) Silver pipelines with `dlt`, keeping each source in its own module and schema (`pharma`, `silver_abdm`, `silver_hospital`).
- **Rationale:** Standardizes advisory locking (`_SilverDb`), pre-commit `max_error_rate` quality gates, quarantine tables, and merge/replace semantics.
- **Guardrail:** Every `@dlt.resource` in `abdm_dlt.py` and `hospital_loader.py` declares explicit `columns={...}` type hints so `dlt` always materializes nullable columns even when a batch contains `NULL`s.
- **Per-Tenant State Isolation:** `hospital_loader.py` scopes `pipeline_name` and `pipelines_dir` by `tenant_id` so concurrent hospital imports never race on shared `dlt` state.

### 1.2 PostgreSQL for Silver & Gold v2 (Instead of Parquet or Vector Databases)
- **Decision:** Store Silver and Gold v2 in PostgreSQL with `pg_trgm` GIN indexes (`idx_presentations_name_trgm`) and partial crosswalk/FK indexes.
- **Rationale:** At ~5–6 lakh medicine rows, PostgreSQL delivers ACID transactions, native `dlt` merging, and sub-second exact/trigram search without Spark/Iceberg lakehouse complexity.
- **Why Not Vectors for Drug Search:** Vector similarity can conflate different strengths or release forms (`Metformin 500 mg` vs `Metformin 1000 mg SR`). Deterministic salt + strength + dose-form + trigram matching is clinically safer and exact.

### 1.3 Preserve Partitioned Tata 1mg Bronze/Silver & Gold v1 Alongside Gold v2
- **Decision:** Keep the 10-shard R2 ETag sensor (`r2_shards_sensor`), `BRONZE_POOL`/`POSTGRES_POOL` isolation, and Gold v1 sync intact, layering Gold v2 (`gold_v2_catalog` + `gold_v2_quality_check`) downstream.
- **Rationale:** Preserves proven Tata 1mg incremental shard recovery while merging ABDM and Hospital Silver into one unified Gold v2 database.

### 1.4 Unique-Salt Snowstorm Strategy (No 100k Bulk API Calls)
- **Decision:** Match 1mg ↔ ABDM deterministically in PostgreSQL first (`_match_abdm_clinical_drug`), and use self-hosted Snowstorm live at API/MCP query time or cached once per unique unmapped salt.
- **Rationale:** Calling Snowstorm per SKU across 4–5 lakh products does not scale; deduplicating by unique salt reduces lookup volume to a few thousand cached concepts.

---

## 2. Gold v2 Schema & Multi-Tenant Security Decisions

### 2.1 One Canonical Identity + Preserved Native Source IDs
- **Decision:** Use deterministic/UUID primary keys internally (`clinical_drug_id`, `presentation_id`), while storing source-native IDs (`1mg_drug_...`, ABDM/SNOMED numeric SCTIDs, hospital `local_drug_code`) in `gold.source_medicine_records` and surfacing them in `source_ids`.
- **Rationale:** Prevents cross-source ID collisions while giving clinicians, APIs, and audits verifiable proof of origin without leaking internal UUIDs in chat responses.

### 2.2 Tenant-Isolated Hospital Zone with `FORCE ROW LEVEL SECURITY`
- **Decision:** Link hospital formulary items to canonical `clinical_drugs` / `presentations`, while isolating `local_drug_code`, `formulary_status`, `mrp`, `procurement_cost`, `stock_qty`, and `hospital_aliases` behind `tenant_id` + PostgreSQL RLS (`0010_v2_rls_policies.sql`).
- **Production Requirement:** REST API connections must use the dedicated non-superuser, `NOBYPASSRLS` login role **`pharma_api_ro`** (`0014_v2_api_login_role.sql`) inheriting non-login group role `app_reader`, verified at startup (`verify_db_role_and_rls`). Read-only mode alone never suffices because PostgreSQL superusers bypass `FORCE ROW LEVEL SECURITY`.
- **Hardened Candidate Pre-Filter (`0015`):** `fn_search_candidate_presentations` runs as `SECURITY DEFINER SET search_path = pg_catalog` (schema-qualifying `pg_trgm`) and enforces tenant session validation plus source entitlements on every branch (`presentations`, `source_offers`, `hospital_formulary`, `hospital_aliases`, `entity_aliases`).

---

## 3. Intelligence Core, REST API & Caching Decisions

### 3.1 Adapter-Agnostic Intelligence Core (`pharma-intelligence-core`)
- **Decision:** Centralize all search, substitute, clinical safety, trust/freshness, caching, and security logic in `pharma_core` rather than duplicating business logic across REST and MCP.
- **Rationale:** Both `pharma-rest-api-py` and `pharma-mcp-server-v2-py` share identical authorization, clinical rules, and provenance behavior.

### 3.2 Three-Step Search, Bounded Provenance Rollup & O(1) Redis Epoch Invalidation
- **Decision:** Execute search in three steps inside `search_queries.py`: (1) pre-filter `<= 500` authorized `presentation_id`s via `fn_search_candidate_presentations`, (2) rank and paginate against lightweight base tables, and (3) hydrate only the winning `<= limit` rows from `api_medicines`, followed by bounded (`LIMIT 10` per source, `hosp_links AS MATERIALIZED`) provenance enrichment in `provenance_queries.py`. Key Redis caches by tenant + entitlement fingerprint + epoch counter (`INCR` for O(1) invalidation instead of `KEYS`/`SCAN`), falling back safely when Redis is unavailable. Optional live ABDM write-back (`AbdmLivePersister` in `abdm_persistence.py`) uses a separate writer DSN and never uses `pharma_api_ro`.

### 3.3 Hardened Production REST API (`pharma-rest-api-py`)
- **Decision:** Disable `/docs`, `/redoc`, and `/openapi.json` (`docs_url=None`, `redoc_url=None`, `openapi_url=None`); enforce HS256 JWT and constant-time (`hmac.compare_digest`) API-key verification, RBAC (`reader`/`analyst`/`admin`), sliding-window rate limiting, `Cache-Control: no-store`, and `/v1/metrics` (`p50`, `p95`, `zero_result_rate`, alerts).

---

## 4. MCP Server & AI Host Decisions

### 4.1 Zero-Trust MCP Boundary (`pharma-mcp-server-v2-py`)
- **Decision:** Authenticate every MCP → REST call with short-lived (60s) HS256 JWTs (`ShortLivedJwtProvider`), preserve `/v1` reverse-proxy path prefixes in `PharmaRestApiClient`, and enforce HTTPS + Bearer JWT on remote Streamable HTTP.
- **Secret Isolation:** `pharma-ai-host-v2-py` scrubs `GEMINI_API_KEY` and `APP_API_KEYS` from `stdio` MCP subprocess environments (`build_scrubbed_subprocess_env()`).

### 4.2 Anti-Hallucination & Provenance Guardrails (`pharma-ai-host-v2-py` & MCP `instructions`)
- **Decision:** Run Gemini at `temperature=0.0`, embed strict clinical/provenance rules in `FastMCP(..., instructions=...)`, and enforce deterministic post-processing (`_enforce_grounding_and_provenance()`) in `agent.py` to redact any leaked UUIDs and guarantee `Source Information` + `Confidence` on every clinical reply.
