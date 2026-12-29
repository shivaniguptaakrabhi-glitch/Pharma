# Tata 1mg Pharma Data & AI Serving Pipeline — Presentation & Architecture Guide

> **End-to-end automated healthcare data platform:** crawling `1mg.com` into Cloudflare R2 (**Bronze**), validating & streaming into PostgreSQL (**Silver** via `dlt`), reconciling 10 relational tables (**Gold**), orchestrating with **Dagster**, and serving grounded clinical answers through **gRPC → MCP v2 → Google Gemini Chatbot UI**.

*(See [PHARMA_PIPELINE_PRESENTATION.pdf](./PHARMA_PIPELINE_PRESENTATION.pdf) for the slide-ready visual deck with vector architecture diagrams.)*

---

## 1. Executive Summary

1. **Automated Discovery & Resumable Scraping (Bronze):** Discovers `/drugs/*` and `/generics/*` URLs via weekly schedule, on-demand triggers, or `urls.txt` sensor; deterministically shards into 10 CRC32 partitions (`part_01..10`) with SQLite & R2 checkpoints so partial crawls (e.g., 2.1L records) never overwrite progress.
2. **Bounded-Memory Streaming & Quality Gate (Silver):** Streams 1 MB chunks from Cloudflare R2, validates every record with Pydantic, skips unchanged rows via 2,000-row Postgres hash lookups, isolates bad records into `quarantine_medicines`, and enforces a pre-commit `5%` error threshold (`SilverQualityGateError`).
3. **Incremental Relational Modeling (Gold):** Syncs 10 normalized PostgreSQL tables (`gold.medicines` + 9 child tables + 2 API views) using pure SQL MD5 `row_hash` `ON CONFLICT` delta upserts and two blocking Dagster quality checks.
4. **Zero-Direct-DB AI Serving Layer:** Exposes read-only Gold data (`pharma_api_ro`) over a 26-RPC authenticated **gRPC API** (`pharma-grpc-api-py`), wrapped by 9 clinical/recommendation **MCP v2** tools (`pharma-mcp-server-py`), powering a **Google Gemini** web & CLI assistant (`pharma-ai-app-py`).

---

## 2. Diagram 1 — Complete End-to-End Pipeline Architecture

```mermaid
flowchart TB
    subgraph SRC["External Source & Manual Feeds"]
        WEB["1mg.com\n(/drugs/*, /generics/*, product images)"]
        TXT["urls.txt / Partner Crawl\n(Local output/urls.txt or R2 urls.txt)"]
    end

    subgraph ORCH["Dagster Orchestration (pharma_pipeline/)"]
        SCHED["bronze_crawl_schedule\nWeekly Sun 02:00 IST + Manual"]
        USENS["urls_txt_sensor\n60s Poll (SHA-256 diff, scan_live=False)"]
        BASENS["bronze_automation_sensor\nAutomationCondition.eager()"]
        RSENS["r2_shards_sensor\n60s ETag Poll (15m x3 -> 6h probe)"]
        GASENS["gold_automation_sensor\nAll 10 Silver partitions healthy"]
    end

    subgraph BRONZE["1. Bronze Layer (Pool: bronze_crawl)"]
        MAP["bronze_mapped_urls (bronze/mapper.py)\nDomainMapper + urls.txt merge -> cycle_id"]
        CRAWL["bronze_r2_partitions (bronze/crawler.py)\n10 CRC32 Shards + SQLite checkpoint"]
        EXT["bronze/extractor.py\n__INITIAL_STATE__ + JSON-LD parser"]
        UP["bronze/r2_upload.py\nMultipart upload + stream JSON splitter"]
    end

    subgraph R2["Cloudflare R2 (S3-Compatible Object Store)"]
        R2URL["{prefix}/urls.txt & mapped_urls.json"]
        R2PART["{prefix}/partitions/part_01..10.json"]
        R2CHK["{prefix}/checkpoints/crawl_state_part_01..10.sqlite"]
        R2IMG["{prefix}/images/{medicine_id}.{ext}"]
        R2RAW["{prefix}/raw/{medicine_id}.html.gz"]
    end

    subgraph SILVER["2. Silver Layer (Pool: pharma_postgres, limit=1)"]
        SPART["silver_postgres_medicines (silver/dlt_loader.py)\n1 MB stream + Pydantic + 2,000-row hash skip"]
        PG_SILVER[("PostgreSQL: pharma.*\nmedicines, medicines__*, quarantine_medicines")]
    end

    subgraph GOLD["3. Gold Layer (Pool: pharma_postgres, limit=1)"]
        GMED["gold_medicines + gold_quality_check (blocking)\nPure SQL MD5 row_hash upserts"]
        GCHILD["gold_child_tables + gold_child_quality_check (blocking)\n9 normalized child tables + ordering check"]
        PG_GOLD[("PostgreSQL: gold.*\n10 Tables + 2 API Views (pharma_api_ro)")]
    end

    subgraph SERVING["4. Secure API, MCP & AI Chatbot Layer"]
        GRPC["pharma-grpc-api-py (:50051)\n26 Unary RPCs | API Key / JWT RBAC | Rate Limit"]
        MCP["pharma-mcp-server-py (MCP v2)\n9 Read-Only Tools + Savings/Potency Ranking\n(stdio or Streamable HTTP :3000/mcp)"]
        AI["pharma-ai-app-py (:8080 & CLI)\nFastAPI Web UI + Google Gemini Tool Loop"]
    end

    WEB --> MAP
    TXT --> USENS --> MAP
    SCHED --> MAP
    MAP -->|"mapped_urls.json + cycle_id"| BASENS --> CRAWL
    CRAWL --> EXT --> UP
    UP --> R2URL
    UP --> R2PART
    UP --> R2CHK
    UP --> R2IMG
    UP --> R2RAW

    R2PART -->|"ETag changed"| RSENS --> SPART
    R2IMG -. "Existence check" .-> SPART
    SPART --> PG_SILVER
    PG_SILVER --> GASENS --> GMED --> GCHILD --> PG_GOLD

    PG_GOLD -->|"SELECT only (pharma_api_ro)"| GRPC
    GRPC -->|"Authenticated gRPC"| MCP
    MCP <-->|"Tool calls & grounded JSON"| AI
```

---

## 3. Diagram 2 — How Data Moves & Incremental Delta Flow

```mermaid
flowchart TD
    A["1. URL Manifest Sync (bronze_mapped_urls)\nMerge live DomainMapper + local/R2 urls.txt + previous manifest"] --> B["2. Deterministic CRC32 Sharding\nzlib.crc32(url) % 10 -> part_01 .. part_10"]
    B --> C{"3. Checkpoint Restore\n_restore_partition_checkpoint()"}
    C -->|"Download R2 SQLite + larger part_XX.json"| D["Seed SQLite 'ok' state from existing source_url rows\n(Preserves partial 2.1L data)"]
    D --> E["4. Async Crawl & Extraction (bronze/crawler.py)\nSkip 'ok' URLs; stop safely on CAPTCHA; persist SQLite + JSON on exit"]
    E --> F["5. R2 Upload (bronze/r2_upload.py)\nUpload SQLite + part_XX.json; skip_existing=True for images"]
    F --> G["6. r2_shards_sensor (60s poll)\nCompare R2 ETag vs latest Silver materialization source_etag"]
    G -->|"ETag differs"| H["7. Streaming Silver ETL (1 MB chunks, O(1) RAM)\niter_s3_records() -> NormalizedMedicine (Pydantic)"]
    H -->|"Invalid / Conflicting dup"| I["Log JSONL + Stage in quarantine_staging_path"]
    H -->|"Valid (2,000-row batch)"| J{"fetch_chunk_hashes()\ncontent_hash == Silver DB?"}
    J -->|"Match (Unchanged)"| K["Skip row (No DB write)"]
    J -->|"New or Modified"| L["Yield to dlt medicines (merge on medicine_id)"]
    I -->|"After EOF (NEXT_ITEM_MODE=fifo)"| M{"Error rate <= 5%\nand rows > 0?"}
    M -->|"No"| N["Raise SilverQualityGateError\n(Abort BEFORE Postgres commit!)"]
    M -->|"Yes"| O["Commit dlt merge -> pharma.medicines & quarantine_medicines"]
    O --> P{"All 10 Silver partitions healthy?"}
    P -->|"Yes (gold_automation_sensor)"| Q["8. Gold Bulk SQL Delta Sync (gold/build_tables.py)\nmd5(row) -> ON CONFLICT (medicine_uuid) DO UPDATE\nWHERE gold.medicines.row_hash IS DISTINCT FROM EXCLUDED.row_hash"]
    Q --> R["9. Blocking Asset Checks\ngold_quality_check + gold_child_quality_check\nProvision read-only pharma_api_ro role"]
```

---

## 4. Diagram 3 — Gold Relational Data Model (10 Tables + 2 Views)

```mermaid
erDiagram
    "gold.medicines" {
        uuid medicine_uuid PK "md5('tata-1mg:' || medicine_id)::uuid"
        text medicine_id UK "NOT NULL (external 1mg ID)"
        text medicine_name
        text salt_composition
        numeric mrp
        numeric price_per_unit
        text availability_status
        jsonb fact_box
        jsonb additional_data
        text row_hash "MD5 delta guard"
        timestamptz updated_at
    }
    "gold.medicine_ingredients" {
        uuid ingredient_id PK
        uuid medicine_uuid FK
        int ingredient_order
        text ingredient_name
        numeric strength_value
        text strength_unit
    }
    "gold.medicine_uses" {
        uuid use_id PK
        uuid medicine_uuid FK
        int use_order
        text use_text
    }
    "gold.medicine_warnings" {
        uuid warning_id PK
        uuid medicine_uuid FK
        int warning_order
        text warning_text
    }
    "gold.medicine_side_effects" {
        uuid side_effect_id PK
        uuid medicine_uuid FK
        int side_effect_order
        text side_effect_text
    }
    "gold.medicine_drug_interactions" {
        uuid drug_interaction_id PK
        uuid medicine_uuid FK
        int interaction_order
        text drug
        text severity
    }
    "gold.medicine_food_interactions" {
        uuid food_interaction_id PK
        uuid medicine_uuid FK
        int interaction_order
        text factor
        text severity
    }
    "gold.medicine_safety_interactions" {
        uuid interaction_id PK
        uuid medicine_uuid FK
        text interaction_type "Canonical topic"
        text status
        text description
    }
    "gold.medicine_images" {
        uuid image_id PK
        uuid medicine_uuid FK
        text image_url
        text image_s3_key
        text image_storage_url
        bool is_primary
    }
    "gold.medicine_parties" {
        uuid party_id PK
        uuid medicine_uuid FK
        text party_role "manufacturer | marketer"
        text party_name
    }

    "gold.medicines" ||--o{ "gold.medicine_ingredients" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_uses" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_warnings" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_side_effects" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_drug_interactions" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_food_interactions" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_safety_interactions" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_images" : "medicine_uuid CASCADE"
    "gold.medicines" ||--o{ "gold.medicine_parties" : "medicine_uuid CASCADE"
```

---

## 5. Diagram 4 — AI Query & Security Isolation Flow

```mermaid
sequenceDiagram
    actor User as User (Browser :8080 / CLI)
    participant Host as Host App (pharma-ai-app-py)\nFastAPI + Gemini Agent
    participant MCP as MCP Server (pharma-mcp-server-py)\n9 Read-Only Tools
    participant gRPC as gRPC API (pharma-grpc-api-py :50051)\n26 RPCs + RBAC + Rate Limit
    participant DB as PostgreSQL (gold.*)\nRole: pharma_api_ro (SELECT only)

    User->>Host: "Find cheaper substitutes for Unodol & check liver warnings"
    Host->>Host: Send prompt + MCP tool schemas to Google Gemini
    Host-->>MCP: Call recommend_substitutes(medicine_id / salt)
    MCP->>gRPC: GetMedicineById + GetSubstitutes (x-api-key / Bearer JWT)
    gRPC->>gRPC: Validate RBAC role (reader) & rate limit (120 req/min)
    gRPC->>DB: Query gold.medicine_substitutes (read-only)
    DB-->>gRPC: Exact same-salt candidates + pricing
    gRPC-->>MCP: Verified protobuf response
    MCP->>MCP: Compute savings/unit & % savings (recommendations.py)
    MCP-->>Host: Grounded JSON tool result
    Host-->>MCP: Call check_interactions_and_safety(medicine_id, safety_type="Liver")
    MCP->>gRPC: Concurrent drug + food + safety RPCs
    gRPC->>DB: Query gold child safety tables
    DB-->>gRPC: Clinical interaction rows
    MCP-->>Host: Safety advisories JSON
    Host->>Host: Gemini synthesizes final grounded answer
    Host-->>User: Verified prices, savings %, stock status & clinical warnings
```
