# Pharma Platform — Complete System Architecture

This document defines the end-to-end architecture for the **Pharma Platform**, uniting the **Dagster + `dlt` Data Pipeline (`pharma-dagster-pipeline`)**, **PostgreSQL Gold v2**, **Medicine Intelligence Core (`pharma-intelligence-core`)**, **FastAPI REST API (`pharma-rest-api-py`)**, **MCP Server (`pharma-mcp-server-v2-py`)**, and **Gemini/Claude AI Host (`pharma-ai-host-v2-py`)**.

---

## 1. End-to-End Platform Architecture

```mermaid
flowchart TB
    subgraph Sources["1. Medicine & Clinical Sources"]
        MG["Tata 1mg (10 Partitioned Shards)"]
        ABDM["ABDM Drug Registry (Flat Files + Live API)"]
        SNOMED["SNOMED CT (Self-Hosted Snowstorm)"]
        HOSP["Hospital Formularies (Tenant-Scoped CSV / JSON)"]
    end

    subgraph Bronze["2. Bronze Layer (Immutable Snapshots)"]
        R2["Cloudflare R2 (partitions/, abdm/raw/snapshots/<run_id>/, hospital/raw/)"]
    end

    subgraph Silver["3. Silver Layer (dlt + Quality Gates)"]
        SVMG["pharma.* (Tata 1mg dlt merge + child tables)"]
        SVAB["silver_abdm.* (10 dlt resources + quarantine)"]
        SVHS["silver_hospital.* (per-tenant dlt + quarantine)"]
    end

    subgraph Gold["4. Gold v2 Layer (PostgreSQL 0005..0015.sql)"]
        CAN["Canonical Entities (ingredients, clinical_drugs, branded_drugs, presentations)"]
        PROV["Provenance & Crosswalk (sources, source_medicine_records, canonical_crosswalk)"]
        CLIN["Clinical Advisories (uses, warnings, side_effects, interactions, safety_advice)"]
        RLS["Tenant-Private Hospital Zone (FORCE RLS: hospital_formulary, pricing_stock, aliases)"]
    end

    subgraph Intelligence["5. Medicine Intelligence Core (pharma-intelligence-core)"]
        SE["Search Engine (fn_search_candidate_presentations -> Light Rank -> Hydrate)"]
        RE["Relationship & Substitute Engine"]
        CR["Clinical Rules Engine (Allergy, Organ, Pregnancy, DDI)"]
        TF["Trust, Crosswalk & Freshness Engine"]
        SEC["Security, Redis Cache & p50/p95 Metrics"]
    end

    subgraph Interfaces["6. Serving & AI Interfaces"]
        API["pharma-rest-api-py (FastAPI /v1/...)"]
        MCP["pharma-mcp-server-v2-py (22 Tools, 4 Resources)"]
        HOST["pharma-ai-host-v2-py / Gemini / Claude"]
    end

    MG --> R2 --> SVMG --> CAN
    ABDM --> R2 --> SVAB --> CAN
    HOSP --> R2 --> SVHS --> RLS
    SVMG --> PROV
    SVMG --> CLIN
    SVAB --> PROV
    SVHS --> PROV
    CAN --> Intelligence
    PROV --> Intelligence
    CLIN --> Intelligence
    RLS --> Intelligence
    ABDM -.->|"Hybrid Live Fallback"| Intelligence
    SNOMED -.->|"Hybrid Lookup"| Intelligence
    Intelligence --> API --> MCP --> HOST
```

---

## 2. Dagster Pipeline & Automation Flow (`pharma-dagster-pipeline`)

```mermaid
flowchart TD
    BCS["bronze_cycle_sensor"] --> BCJ["bronze_cycle_job (BRONZE_POOL)"]
    BCJ --> R2S["r2_shards_sensor (ETag check per part_01..10)"]
    R2S --> SPM["silver_postgres_medicines (POSTGRES_POOL)"]

    ABJ["abdm_job: abdm_raw_in_r2 -> silver_abdm_tables"]
    HSJ["hospital_job: hospital_raw_in_r2 -> silver_hospital_tables"]

    SPM -->|"AllPartitionMapping"| GM["gold_medicines"]
    GM --> GC["gold_child_tables"]
    GC --> GV2["gold_v2_catalog (sync_gold_v2_from_silver)"]
    ABJ --> GV2
    HSJ --> GV2
    GV2 --> GVC["gold_v2_quality_check (auto_link_rate, orphan_crosswalks)"]
```

- **Pool Separation:** `BRONZE_POOL` (`bronze_crawl`) isolates network crawling from `POSTGRES_POOL` (`pharma_postgres`), ensuring Silver/Gold database writes serialize cleanly without blocking Bronze crawls.
- **Pre-Commit Quality Gates:** Every Silver loader (`dlt_loader.py`, `abdm_dlt.py`, `hospital_loader.py`) acquires a PostgreSQL advisory lock (`_SilverDb`) and checks `max_error_rate` before committing business tables, routing malformed records to quarantine tables.

---

## 3. Gold v2 Data Model & Source Provenance

```mermaid
flowchart LR
    SRC["gold.sources (abdm, tata_1mg, hospital_*)"]
    SMR["gold.source_medicine_records (external_record_id, tenant_id, raw_hash)"]
    CW["gold.canonical_crosswalk (confidence_score, verification_status, match_method)"]
    ING["gold.ingredients (snomed_sctid)"]
    CD["gold.clinical_drugs (abdm_generic_sctid, canonical_name, dose_form_id)"]
    CDI["gold.clinical_drug_ingredients (strength_value, strength_unit, strength_mg)"]
    BD["gold.branded_drugs (abdm_brand_sctid, brand_drug_name)"]
    PR["gold.presentations (presentation_id, pack_quantity, pack_unit)"]
    SO["gold.source_offers (legacy_medicine_id, mrp, price_per_unit)"]
    HF["gold.hospital_formulary (FORCE RLS, local_drug_code)"]
    HPS["gold.hospital_pricing_stock (mrp, procurement_cost, stock_qty)"]

    SRC --> SMR --> CW
    CW --> CD
    CW --> PR
    CD --> CDI --> ING
    CD --> BD --> PR
    PR --> SO
    PR --> HF --> HPS
```

- **Migrations (`0005`–`0015.sql`):**
  - `0005`: Versioning, `tenants`, `tenant_memberships`, `tenant_settings`, `sources`, `source_policies`, `tenant_source_entitlements`, `ingestion_batches`, `source_medicine_records`.
  - `0006`: `dose_forms`, `routes_of_administration`, `brand_families`, `parties`, `ingredients`, `clinical_drugs`, `clinical_drug_ingredients`, `clinical_drug_routes`, `branded_drugs`, `presentations`, `canonical_crosswalk`, `entity_aliases`.
  - `0007`: `presentation_images`, `source_offers`, `clinical_drug_uses`, `warnings`, `side_effects`, `food_interactions`, `drug_interactions`, `safety_advice`, `ingredient_interactions`, `ingredient_safety_advice`.
  - `0008`: `hospital_formulary`, `hospital_pricing_stock`, `hospital_aliases` + presentation consistency triggers.
  - `0009`–`0012`: Ownership/audit triggers (`audit_events`, `medicine_audit_log`, `crosswalk_history`), `FORCE ROW LEVEL SECURITY` policies, unified read views (`v_unified_medicines`, `v_composition_candidates`), and least-privilege grants.
  - `0013`–`0015`: Scale GIN/partial B-tree indexes, least-privilege `pharma_api_ro` (`LOGIN NOSUPERUSER NOBYPASSRLS`) inheriting `app_reader`, `idx_hospital_formulary_local_name_trgm`, and hardened `SECURITY DEFINER SET search_path = pg_catalog` candidate search (`fn_search_candidate_presentations`) with source-entitlement checks.

---

## 4. Serving, Security & AI Provenance Sequence

```mermaid
sequenceDiagram
    participant User as Clinician / Client
    participant Host as pharma-ai-host-v2-py / Gemini / Claude
    participant MCP as pharma-mcp-server-v2-py
    participant API as pharma-rest-api-py
    participant Core as pharma-intelligence-core
    participant DB as PostgreSQL Gold v2 + Redis

    User->>Host: Query medicine, composition, safety, or substitutes
    Host->>MCP: JSON-RPC tool call (scrubbed stdio or HS256 JWT HTTP)
    MCP->>API: REST call (short-lived HS256 JWT + tenant_id)
    API->>Core: Rate-limited, schema-validated request
    Core->>DB: Check Redis cache -> SET LOCAL app.current_tenant_id -> SQL
    DB-->>Core: Rows + source_ids (1mg_drug_..., SCTID, HOSP-...) + confidence_score
    Core-->>API: Trust-annotated payload + p50/p95 telemetry
    API-->>MCP: JSON response (Cache-Control: no-store, no /docs exposed)
    MCP-->>Host: Grounded tool result
    Host-->>User: Plain-text clinical summary + Source Information + Confidence
```

---

## 5. Layer Responsibilities

| Layer | Directory | Responsibilities |
| :--- | :--- | :--- |
| **Data Pipeline** | `pharma-dagster-pipeline/` | Bronze R2/Postgres ingestion, `dlt` Silver normalization (`pharma.*`, `silver_abdm.*`, `silver_hospital.*`), Gold v2 migrations (`0005`–`0015.sql`) & builders (`gold/builders/`), quality checks, replay CLI (`gold/ops_replay.py`). |
| **Intelligence Core** | `pharma-intelligence-core/` | 3-step search ranking (`search_queries.py`), bounded (`LIMIT 10`) provenance rollup (`provenance_queries.py`), substitute policies, clinical safety & DDI rules, ABDM/Snowstorm hybrid clients + optional `AbdmLivePersister`, Redis epoch caching, JWT/API-key/RBAC security, `p50`/`p95`/alert telemetry. |
| **REST API** | `pharma-rest-api-py/` | FastAPI `/v1/...` endpoints (medicines, clinical drugs, discovery, clinical safety, terminology, hospital formulary, audit, `/v1/metrics`), sliding-window rate limiting, disabled `/docs`/`/redoc`/`/openapi.json`. |
| **MCP Server** | `pharma-mcp-server-v2-py/` | 22 tools (21 core + 1 conditional governance tool) + 4 resources, `stdio` & JWT-secured Streamable HTTP, embedded anti-hallucination `instructions`. |
| **AI Host** | `pharma-ai-host-v2-py/` | Gemini `temperature=0.0` agent, SQLite persistent chat threads, `stdio` env scrubbing, UUID redaction, mandatory `Source Information` + `Confidence` verification. |
