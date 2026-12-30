# pharma-dagster-pipeline Architecture

This document describes the architecture of `pharma-dagster-pipeline` from raw Bronze ingestion through `dlt` Silver normalization to the unified Gold v2 PostgreSQL database.

---

## 1. End-to-End Pipeline Architecture

```mermaid
flowchart LR
    subgraph Sources["External & Tenant Sources"]
        S1["Tata 1mg (10 Shards)"]
        S2["ABDM Drug Registry (*Master.txt)"]
        S3["Hospital Catalogues (CSV / JSON)"]
        S4["Self-Hosted Snowstorm (SNOMED CT)"]
    end

    subgraph Bronze["Bronze Layer (Immutable)"]
        B1["R2: partitions/part_01..10.json"]
        B2["R2: abdm/raw/snapshots/<run_id>/ (*Master.txt + manifest.json)"]
        B3["R2: hospital/raw/<tenant_code>/"]
    end

    subgraph Silver["Silver Layer (dlt + Quality Gates)"]
        SV1["pharma.* (dlt merge + child tables)"]
        SV2["silver_abdm.* (10 dlt resources)"]
        SV3["silver_hospital.* (per-tenant dlt)"]
        Q["Quarantine Tables + max_error_rate Gate"]
    end

    subgraph Gold["Gold v2 Layer (PostgreSQL 0005..0015)"]
        G1["Canonical Entities (ingredients, clinical_drugs, branded_drugs, presentations)"]
        G2["Provenance & Crosswalk (sources, source_medicine_records, canonical_crosswalk)"]
        G3["Tenant-Isolated Hospital Zone (RLS: hospital_formulary, pricing_stock, aliases)"]
    end

    S1 --> B1 --> SV1 --> G1
    S2 --> B2 --> SV2 --> G1
    S3 --> B3 --> SV3 --> G3
    SV1 --> G2
    SV2 --> G2
    SV3 --> G2
    SV1 -.-> Q
    SV2 -.-> Q
    SV3 -.-> Q
    S4 -.->|"Unique-Salt Lookup"| G2
```

---

## 2. Dagster Orchestration, Pools & Automation

```mermaid
flowchart TD
    BCS["bronze_cycle_sensor"] --> BCJ["bronze_cycle_job (BRONZE_POOL)"]
    BCJ --> R2S["r2_shards_sensor (ETag check per part_01..10)"]
    R2S --> SPM["silver_postgres_medicines (POSTGRES_POOL)"]

    ABJ["abdm_job: abdm_raw_in_r2 -> silver_abdm_tables"]
    HSJ["hospital_job: hospital_raw_in_r2 -> silver_hospital_tables"]

    SPM -->|"AllPartitionMapping"| GM["gold_medicines (GOLD_AUTOMATION)"]
    GM --> GC["gold_child_tables"]
    GC --> GV2["gold_v2_catalog (sync_gold_v2_from_silver)"]
    ABJ --> GV2
    HSJ --> GV2
    GV2 --> GVC["gold_v2_quality_check (auto_link_rate, orphan_crosswalks)"]
```

- **Pool Isolation:** `BRONZE_POOL` (`bronze_crawl`) and `POSTGRES_POOL` (`pharma_postgres`) are separated so crawling never blocks Silver/Gold database writes, and concurrent Silver/Gold Postgres writes serialize cleanly.
- **Blocking & Quality Checks:** `gold_quality_check` and `gold_child_quality_check` guard Gold v1, and `gold_v2_quality_check` tracks `total_presentations`, `auto_link_rate`, `orphan_crosswalks`, and `alerts`.

---

## 3. Multi-Source Gold v2 & Tenant RLS Data Model

```mermaid
flowchart TB
    SMR["gold.source_medicine_records (source_id, external_record_id, tenant_id)"]
    CW["gold.canonical_crosswalk (confidence_score, verification_status, match_method)"]
    CD["gold.clinical_drugs (abdm_generic_sctid, canonical_name, dose_form_id)"]
    PR["gold.presentations (presentation_id, clinical_drug_id, branded_drug_id)"]
    SO["gold.source_offers (legacy_medicine_id, mrp, price_per_unit)"]
    HF["gold.hospital_formulary (FORCE RLS by tenant_id, local_drug_code)"]
    HPS["gold.hospital_pricing_stock (mrp, procurement_cost, stock_qty)"]

    SMR --> CW
    CW --> CD
    CW --> PR
    CD --> PR
    PR --> SO
    PR --> HF
    HF --> HPS
```
