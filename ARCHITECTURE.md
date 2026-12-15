# Tata 1mg Pharma Data Pipeline — Engineering Handover & Architecture Guide

This document explains the end-to-end architecture, runtime data flows, database schemas, orchestration model, and responsibility of every file in this repository so a new engineer can understand, debug, extend, and operate the pipeline safely.

---

## 1. High-Level System Overview

The system scrapes medicine catalog pages from `1mg.com`, archives raw payloads and images in **Cloudflare R2** (S3-compatible), validates and lands typed staging data into PostgreSQL **Silver** (`pharma_db.pharma`) via **`dlt`**, reconciles 10 normalized relational **Gold** tables (`pharma_db.gold`) in PostgreSQL, exposes a pure JSON **FastAPI** service, and automates the entire workflow with **Dagster**.

```mermaid
flowchart TB
    subgraph SRC["Source (1mg.com)"]
        WEB["1mg.com (/drugs/*, /generics/*, product images)"]
    end

    subgraph BRONZE["Bronze Layer (bronze/)"]
        MAP["bronze/mapper.py\n(DomainMapper URL discovery)"]
        CRAWL["bronze/crawler.py\n(Async httpx + SQLite checkpoints)"]
        EXT["bronze/extractor.py\n(__INITIAL_STATE__ + JSON-LD parser)"]
        REP["bronze/reparse.py\n(Offline *.html.gz re-extractor)"]
        UP["bronze/r2_upload.py\n(Multipart upload + JSON splitter)"]
    end

    subgraph R2["Cloudflare R2 (S3-Compatible)"]
        R2MAP["{prefix}/mapped_urls.json"]
        R2PART["{prefix}/partitions/part_01..10.json"]
        R2IMG["{prefix}/images/{medicine_id}.{ext}"]
        R2RAW["{prefix}/raw/{medicine_id}.html.gz"]
    end

    subgraph SILVER["Silver Layer (silver/ + dlt)"]
        NORM["silver/normalize.py\n(1 MB streaming parser + Pydantic)"]
        RES["silver/resources.py\n(2,000-row hash skip + quality gate)"]
        DLT["silver/dlt_loader.py\n(dlt merge pipeline + recovery)"]
        PGOPS["silver/pg_ops.py\n(Advisory lock + chunk lookups)"]
        COV["silver/coverage.py\n(schema/medicine_schema.yaml audit)"]
    end

    subgraph PG["PostgreSQL (pharma_db)"]
        PHARMA["Schema: pharma\n(medicines, medicines__*, quarantine_medicines)"]
        GOLDDB["Schema: gold\n(10 normalized tables + 2 API views)"]
    end

    subgraph GOLD["Gold Layer (gold/)"]
        MIG["gold/migrate.py\n(0001..0004 SQL migrations)"]
        BUILD["gold/build_tables.py\n(Bulk SQL ON CONFLICT upserts + checks)"]
        QRY["gold/queries.py\n(pg_trgm search + detail queries)"]
    end

    subgraph API["Read API (api/)"]
        FAST["api/app.py\n(FastAPI JSON endpoints, docs disabled)"]
    end

    WEB --> MAP --> CRAWL
    CRAWL --> EXT --> UP
    REP --> EXT
    UP --> R2MAP
    UP --> R2PART
    UP --> R2IMG
    UP --> R2RAW

    R2PART --> NORM
    R2IMG -. "Existence check" .-> NORM
    NORM --> RES --> DLT
    PGOPS <--> DLT
    DLT --> PHARMA
    PHARMA --> COV

    MIG --> GOLDDB
    PHARMA -->|"Pure SQL bulk sync"| BUILD --> GOLDDB
    GOLDDB --> QRY --> FAST
```

---

## 2. How Data Moves Across Layers (Step-by-Step)

### 2.1 Bronze: URL Discovery → Partitioned Crawling → R2

1. **URL Mapping (`bronze/mapper.py`):**
   `map_required_urls()` runs Crawl4AI `DomainMapper` across `sitemap+cc+wayback+robots+feed+homepage` on `1mg.com` and retains depth-2 `/drugs/*` and `/generics/*` URLs without query parameters (`is_required_url()`).
2. **Deterministic Partitioning (`bronze/crawler.py` & `pharma_pipeline/assets/bronze.py`):**
   Every URL is assigned deterministically to one of 10 static partitions (`part_01`..`part_10`) using `zlib.crc32(url.encode("utf-8")) % 10`.
3. **Resumable Async Fetch & Extraction (`bronze/crawler.py` + `bronze/extractor.py`):**
   - `run_urls()` initializes a per-partition SQLite database (`crawl_state_part_XX.sqlite`) and skips URLs already marked `'ok'`.
   - `fetch_and_extract()` uses `httpx.AsyncClient`, detects anti-bot/CAPTCHA challenges (`cf-turnstile`, `g-recaptcha`) and stops immediately while preserving the SQLite checkpoint, retries `429`/`5xx`, and calls `extract_1mg_record(url, html)`.
   - `CombinedWriter` streams records incrementally into a valid JSON array file (`[\n...\n]\n`) that can even be reopened and appended cleanly after a clean close.
   - Optional flags: `--download-images` saves non-placeholder images (`<medicine_id>.<ext>`), and `--save-html` stores `<medicine_id>.html.gz` for offline re-extraction via `bronze/reparse.py`.
4. **Object Storage Upload (`bronze/r2_upload.py`):**
   Uploads `<prefix>/partitions/part_01..10.json`, `<prefix>/images/`, and optionally `<prefix>/raw/`. If a single giant combined JSON array already exists in R2 (e.g., from a manual upload), `split_s3_json_to_partitions()` (`--split-s3-key`) streams it in 1 MB chunks and emits `<prefix>/partitions/part_01..10.json` without loading the whole dataset into memory.

### 2.2 R2 → Normalization → DLT → Silver (`pharma_db.pharma`)

Silver runs **streaming, bounded-memory batch processing** — a 200,000+ record file never sits in RAM all at once:

```mermaid
flowchart TD
    S3["R2 JSON Array\n(1 MB byte chunks)"] --> DEC["iter_json_stream()\nIncremental UTF-8 + raw_decode"]
    DEC --> VAL["normalize_record()\nNormalizedMedicine (Pydantic)"]
    VAL -->|"Valid"| DEDUP["First-wins within-run dedup\n(seen_hashes[medicine_id])"]
    VAL -->|"ValidationError"| ERR["Append to errors JSONL\n+ quarantine_staging_path"]
    DEDUP -->|"Conflicting duplicate"| ERR
    DEDUP -->|"Accumulate 2,000 rows"| CHK["fetch_chunk_hashes()\nfetch_chunk_image_state()"]
    CHK -->|"content_hash matches DB"| SKIP["Skip (unchanged)"]
    CHK -->|"New or changed"| YIELD["Yield dict to dlt medicines"]
    ERR -->|"After medicines hits EOF\n(NEXT_ITEM_MODE=fifo)"| GATE{"error_rate <= max_error_rate (5%)?"}
    GATE -->|"No (or 0 records)"| FAIL["Raise SilverQualityGateError\n(Before Postgres commit!)"]
    GATE -->|"Yes"| QRES["Yield staged rows to\ndlt quarantine_medicines"]
    YIELD --> DLT["dlt.pipeline merge\n(staging -> pharma.*)"]
    QRES --> DLT
```

Key mechanics:

- **Streaming Parser (`silver/normalize.py`):** `iter_s3_records()` wraps `s3.get_object(...)["Body"].iter_chunks(1 MB)` (closing the HTTP stream in `finally`) and feeds `iter_json_array_stream()` / `iter_jsonl_stream()`. Unclosed JSON arrays (`]` missing) and invalid JSON syntax raise `JSONStreamError` with exact file/line/column/char offset rather than silently dropping trailing data.
- **Validation & Normalization (`NormalizedMedicine`):**
  - Preserves all 63+ observed fields and dynamic extras (`ConfigDict(extra="allow")`).
  - Converts IST/UTC/ISO timestamps cleanly (`source_last_updated`, `lastupdate`, `extracted_at`) and rejects invalid non-empty timestamps.
  - Parses prices/quantities as `Decimal`, normalizes `dosage_form`/`therapeutic_class`/`drug_category` casing with acronym preservation (`CNS`, `GI`, `ENT`), and normalizes `pack_unit` to canonical singular units (`tablet`, `capsule`, `ml`, `gm`, `injection`, `suppository`, `powder for injection`).
  - Splits active ingredient strength strings into `strength_value` (`Decimal`), `strength_unit`, and `ingredient_strength_raw`.
  - Sets `image_s3_key` and `image_storage_url` (`R2_PUBLIC_BASE_URL/...`) **only** when R2 object existence is verified (`verified_image_keys`), and preserves prior image keys/URLs when running without R2 verification (`fetch_chunk_image_state`).
  - Computes `content_hash` (`SHA-256`) over normalized content excluding `extracted_at`, `extraction_version`, and `content_hash`.
- **Two-Stage FIFO Extraction + Quality Gate (`silver/resources.py` + `silver/dlt_loader.py`):**
  - `os.environ["EXTRACT__NEXT_ITEM_MODE"] = "fifo"` guarantees `tata_1mg_medicines` extracts completely to EOF before `quarantine_medicines` reads `quarantine_staging_path` (fixing round-robin truncation on shards > 1 chunk).
  - If total errors exceed `max_error_rate` (default `5%`) or 0 records were read, `SilverQualityGateError` aborts **before** DLT loads anything into Postgres.
- **DLT Merge into Silver (`pharma_db.pharma`):**
  - `SILVER_SCHEMA_CONTRACT` (`tables="evolve"`, `columns="evolve"`, `data_type="freeze"`) lets new fields evolve safely while failing loudly on incompatible column type flips (e.g., `bigint` column receiving text instead of silently creating `__v_text` columns).
  - Scalar + JSONB fields (`fact_box`, `safety_advise`, and the 6 `*_interaction` dicts) land in `pharma.medicines`. Nested lists (`ingredients`, `use_of`, `warnings_and_precautions`, `common_side_effect`, `drug_drug_interactions`, `food_interactions`, `product_images`) are shredded by DLT into `pharma.medicines__*` child tables with `_dlt_parent_id` and list order `_dlt_list_idx`.
  - Failed/duplicate rows merge into `pharma.quarantine_medicines` (deterministic UUIDv5 `quarantine_id`), and stale quarantine rows for a repaired `source_key` are pruned after a clean load.

### 2.3 Silver (`pharma.*`) → Gold (`gold.*`)

Gold does **not** loop row-by-row in Python. `sync_all_gold_tables()` ensures schema migrations `0001`–`0004` are applied, then executes **pure PostgreSQL SQL CTEs** (`WITH src AS (...) INSERT INTO gold.* ... ON CONFLICT ... DO UPDATE ... WHERE row_hash IS DISTINCT FROM EXCLUDED.row_hash`):

```mermaid
erDiagram
    "gold.medicines" {
        uuid medicine_uuid PK "md5('tata-1mg:' || medicine_id)::uuid"
        text medicine_id UK "NOT NULL (external 1mg ID)"
        text medicine_name
        text salt_composition
        numeric mrp
        numeric price_per_unit
        jsonb fact_box
        jsonb additional_data
        text row_hash
        timestamptz updated_at
    }
    "gold.medicine_ingredients" {
        uuid ingredient_id PK
        uuid medicine_uuid FK
        text medicine_id
        int ingredient_order
        text ingredient_name
        numeric strength_value
        text strength_unit
    }
    "gold.medicine_uses" {
        uuid use_id PK
        uuid medicine_uuid FK
        text medicine_id
        int use_order
        text use_text
    }
    "gold.medicine_warnings" {
        uuid warning_id PK
        uuid medicine_uuid FK
        text medicine_id
        int warning_order
        text warning_text
    }
    "gold.medicine_side_effects" {
        uuid side_effect_id PK
        uuid medicine_uuid FK
        text medicine_id
        int side_effect_order
        text side_effect_text
    }
    "gold.medicine_drug_interactions" {
        uuid drug_interaction_id PK
        uuid medicine_uuid FK
        text medicine_id
        int interaction_order
        text drug
        text severity
    }
    "gold.medicine_food_interactions" {
        uuid food_interaction_id PK
        uuid medicine_uuid FK
        text medicine_id
        int interaction_order
        text factor
        text severity
    }
    "gold.medicine_safety_interactions" {
        uuid interaction_id PK
        uuid medicine_uuid FK
        text medicine_id
        text interaction_type "canonical topic"
        text status
        text description
        jsonb additional_data
    }
    "gold.medicine_images" {
        uuid image_id PK
        uuid medicine_uuid FK
        text medicine_id
        text image_url
        text image_s3_key
        text image_storage_url
        bool is_primary
        int image_order
    }
    "gold.medicine_parties" {
        uuid party_id PK
        uuid medicine_uuid FK
        text medicine_id
        text party_role "manufacturer | marketer"
        text party_name
    }

    "gold.medicines" ||--o{ "gold.medicine_ingredients" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_uses" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_warnings" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_side_effects" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_drug_interactions" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_food_interactions" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_safety_interactions" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_images" : "medicine_uuid (CASCADE)"
    "gold.medicines" ||--o{ "gold.medicine_parties" : "medicine_uuid (CASCADE)"
```

Key Gold behaviors:

- **Both UUID and Human ID kept:** `gold.medicines` uses `medicine_uuid UUID PRIMARY KEY` (`medicine_id TEXT NOT NULL UNIQUE`), and all 9 child tables have their own `<entity>_id UUID PRIMARY KEY`, `medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE`, and `medicine_id TEXT NOT NULL` for readability. Views (`gold.api_medicines`, `gold.medicine_substitutes`) and SQL queries join via `medicine_uuid`.
- **Child list ordering (`_list_order_expr`):** Uses Silver's `_dlt_list_idx` column (`ROW_NUMBER()` over `_dlt_id` only as fallback), guaranteeing Gold row order matches the source array order.
- **Safety topic deduplication:** Merges `safety_advise` map entries (e.g. `Kidney`, `Breast feeding`) with the 6 `*Interaction` fields (`kidneyInteraction`, `lactationInteraction`) into one row per `(medicine_uuid, topic)`, preferring richer status/description and preserving alternate variants inside `additional_data` JSONB.
- **Safe completeness gate:** `sync_gold_medicines` never deletes Gold medicines unless `confirm_silver_complete=True` **and** `silver_count >= min_silver_rows`.
- **API isolation:** `ensure_api_readonly_role()` provisions `pharma_api_ro` with `SELECT` on `gold.*` and revokes access to `pharma.*` (Silver).

---

## 3. Dagster Orchestration Architecture

Dagster ties Bronze, Silver, and Gold together using **two isolated concurrency pools** (`bronze_crawl` and `pharma_postgres`) with `max_concurrent_runs: 2` (`dagster.yaml` / `dagster.docker.yaml`), so crawling 1mg.com never blocks Postgres loads and vice versa:

```mermaid
flowchart TB
    subgraph BZ["1. Bronze Stage (pool: bronze_crawl)"]
        direction LR
        SCHED["bronze_crawl_schedule\nWeekly Sun 02:00 IST"] --> MAPJOB["bronze_map_job\nbronze_mapped_urls"]
        MAPJOB --> BASENS["bronze_automation_sensor\nAutomationCondition.eager"]
        BASENS --> BJOB["bronze_job\nbronze_r2_partitions (limit=1)"]
    end

    subgraph SV["2. Silver Stage (pool: pharma_postgres, limit=1)"]
        direction LR
        RSENS["r2_shards_sensor\nETag poll / 60s (3x 15m -> 6h)"] --> SJOB["silver_job\nsilver_postgres_medicines"]
        SJOB --> GASENS["gold_automation_sensor\nAll 10 Silver parts OK"]
    end

    subgraph GD["3. Gold Stage & Quality Gates (pool: pharma_postgres, limit=1)"]
        direction LR
        GJOB["gold_job"] --> GMED["gold_medicines"]
        GMED --> GCHK1["Blocking:\ngold_quality_check"]
        GCHK1 --> GCHILD["gold_child_tables"]
        GCHILD --> GCHK2["Blocking:\ngold_child_quality_check"]
    end

    BZ -->|"part_XX.json + images in R2"| SV
    SV -->|"triggers gold_job"| GD
```

### Retry & Failure Semantics in Dagster

- **Run retries (`dagster.yaml`):** `run_retries` retries crashed worker processes (max 2), while `RUN_RETRY_ONLY_ON_CRASH_TAGS` (`dagster/retry_on_asset_or_op_failure: "false"`) prevents double-retrying ordinary step failures handled by asset `RetryPolicy`.
- **Bronze failures (`pharma_pipeline/assets/bronze.py`):** Captcha blocks raise `Failure(..., allow_retries=False)` preserving SQLite checkpoints; transient HTTP/network failures retry via `RetryPolicy` (`max_retries=2`, 120s backoff). Cycle changes (`cycle_id`) reset old SQLite checkpoints for a fresh week while same-cycle retries resume cleanly.
- **Silver failures (`pharma_pipeline/assets/silver.py`):** Missing R2 objects (`404`/`NoSuchKey`), invalid JSON (`JSONStreamError`), `SilverLoadError` (`SilverQualityGateError`, `SilverReconciliationError`), and dlt extract/normalize schema-contract errors fail fast (`allow_retries=False`). Transient R2/Postgres/lock errors (`SilverLockError`, `ClientError` non-404) retry via `RetryPolicy`.
- **R2 Sensor backoff (`pharma_pipeline/sensors.py`):** Level-triggered against the `source_etag` stored on the latest successful Silver materialization. On failure, retries up to `MAX_ATTEMPTS = 3` every 15 minutes (`COOLDOWN_SECONDS`), logs one `ERROR` via `exhausted_notified`, then switches to 6-hour recovery probes (`EXHAUSTED_COOLDOWN_SECONDS`) so extended outages recover automatically without spamming.

---

## 4. File-by-File Code Reference

### 4.1 Bronze Layer (`bronze/`)

| File | Responsibility & Key Symbols |
| :--- | :--- |
| [`bronze/__init__.py`](file:///D:/web%20scraping/Pharma/bronze/__init__.py) | Package marker exporting Bronze modules. |
| [`bronze/mapper.py`](file:///D:/web%20scraping/Pharma/bronze/mapper.py) | Discovers URLs on `1mg.com` via Crawl4AI `DomainMapper`. `is_required_url()`, `filter_mapped_urls()`, `map_required_urls()` filter to depth-2 `/drugs/*` and `/generics/*` URLs without query params. |
| [`bronze/extractor.py`](file:///D:/web%20scraping/Pharma/bronze/extractor.py) | Parses Tata 1mg HTML (`window.__INITIAL_STATE__` and `application/ld+json`) into normalized raw dicts via `extract_1mg_record()`. Supports `/drugs/` (`_extract_drug_record`), `/otc/` (`_extract_otc_record`), `/generics/` (`_extract_generic_record`), temperature/storage flags (`parse_storage_flags`), packs (`parse_pack`), salt ingredients (`parse_salt_ingredients`), placeholder image filtering (`_is_real_product_image`), country of origin, and overdose subsections. |
| [`bronze/crawler.py`](file:///D:/web%20scraping/Pharma/bronze/crawler.py) | Async resumable crawler. `init_state_db()`, `filter_pending_urls()`, `fetch_and_extract()` (handles 404/429/CAPTCHA + optional image/gzipped-HTML capture), `CombinedWriter` (append-safe streaming JSON/JSONL writer), `run_urls()`, `run_mapped_crawl()` (CRC32 URL partitioning, returns stats dict). Supports `--partition-index`/`--total-partitions` (`--shard-index`/`--total-shards` aliases), `--download-images`, `--save-html`, `--limit`, `--url`. |
| [`bronze/reparse.py`](file:///D:/web%20scraping/Pharma/bronze/reparse.py) | Offline recovery tool rebuilding JSON/JSONL records from saved `<medicine_id>.html.gz` files (`reparse_local_dir()`, `reparse_from_r2()`, `infer_source_url()`) without re-crawling 1mg.com. |
| [`bronze/r2_upload.py`](file:///D:/web%20scraping/Pharma/bronze/r2_upload.py) | Cloudflare R2 / S3 client & transfer helpers (`get_r2_endpoint_url()`, `get_s3_client()`, `list_existing_keys()`). Multipart file uploads (`upload_file_to_s3`), concurrent image/raw uploads (`upload_images_to_s3`, `upload_raw_html_to_s3`), partitioned uploads (`upload_partitions_to_s3`), and streaming single-file R2 partition splitting (`split_s3_json_to_partitions` / `--split-s3-key`). |

### 4.2 Silver Layer (`silver/` & `schema/`)

| File | Responsibility & Key Symbols |
| :--- | :--- |
| [`silver/__init__.py`](file:///D:/web%20scraping/Pharma/silver/__init__.py) | Package marker for Silver ETL modules. |
| [`silver/schema_hints.py`](file:///D:/web%20scraping/Pharma/silver/schema_hints.py) | Central DLT schema contracts (`SILVER_SCHEMA_CONTRACT`), explicit column typing (`EXPLICIT_COLUMNS`, `NESTED_HINTS`, `QUARANTINE_COLUMNS`), `DEFAULT_MAX_ERROR_RATE = 0.05`, and loader exception hierarchy (`SilverLockError`, `SilverLoadError`, `SilverQualityGateError`, `SilverReconciliationError`). |
| [`silver/normalize.py`](file:///D:/web%20scraping/Pharma/silver/normalize.py) | Streaming JSON/JSONL byte-chunk parsers (`iter_json_array_stream()`, `iter_jsonl_stream()`, `iter_json_stream()`, `iter_local_records()`, `iter_s3_records()`, `JSONStreamError`), Pydantic validation models (`NormalizedMedicine`, `NormalizedIngredient`, `NormalizedSafetyAdvice`, `NormalizedDrugInteraction`, `NormalizedFoodInteraction`), canonical `pack_unit`/casing/timestamp/strength normalization, `compute_content_hash()`, `build_image_storage_url()`, and `normalize_record()`. |
| [`silver/pg_ops.py`](file:///D:/web%20scraping/Pharma/silver/pg_ops.py) | Isolates Silver Postgres queries: `configure_dlt_postgres_env()`, `_SilverDb` (session-level `pg_try_advisory_lock` writer lock + `prune_stale_quarantine`), `fetch_chunk_hashes()` (2,000-ID hash lookup), `fetch_chunk_image_state()` (prevents overwriting verified R2 images with NULL), `_get_postgres_row_count()`, and `_get_postgres_merge_counts()`. |
| [`silver/resources.py`](file:///D:/web%20scraping/Pharma/silver/resources.py) | Builds the two `@dlt.resource` generators (`make_silver_resources()`): `medicines` (`merge` on `medicine_id`) and `quarantine_medicines` (`merge` on deterministic UUIDv5 `quarantine_id`). Handles within-run deduplication, append-only error logging, per-run staging file, 2,000-row Postgres hash skipping, and the pre-load `SilverQualityGateError` check. |
| [`silver/recovery.py`](file:///D:/web%20scraping/Pharma/silver/recovery.py) | Tracks pending DLT packages per originating `source_key` in `.silver_pending_packages.json` (`prepare_pending_packages()`, `mark_pending_failure()`, `mark_run_completed()`). Stashes unfinished packages belonging to a different source so another partition never destroys them, and provides `list_pending_sources()`, `recover_pending_source()`, and `abort_pending_source()`. |
| [`silver/dlt_loader.py`](file:///D:/web%20scraping/Pharma/silver/dlt_loader.py) | Public Silver entry point & CLI (`run_dlt_silver()`, `_open_input_source()`, `main()`). Sets `EXTRACT__NEXT_ITEM_MODE="fifo"`, orchestrates `_SilverDb`, `prepare_pending_packages`, `dlt.pipeline.run()`, unwrapped root-cause error propagation (`_find_unwrapped_cause`), DLT vs Postgres count reconciliation, and CLI recovery flags (`--list-pending`, `--recover-pending`, `--abort-pending-source`). |
| [`silver/coverage.py`](file:///D:/web%20scraping/Pharma/silver/coverage.py) | Audits Silver fill rates against [`schema/medicine_schema.yaml`](file:///D:/web%20scraping/Pharma/schema/medicine_schema.yaml) (`load_schema_fields()`, `compute_silver_coverage()`, `format_coverage_report()`). Fails only when `source=scraped` `[M]` (mandatory) fields are empty, ignoring `external`/`workflow` gaps. |
| [`schema/medicine_schema.yaml`](file:///D:/web%20scraping/Pharma/schema/medicine_schema.yaml) | Declarative field catalog specifying `[M]`/`[R]`/`[O]` importance tags, `source` (`scraped` / `external` / `workflow`), and child-table mappings. |

### 4.3 Gold Layer (`gold/`)

| File | Responsibility & Key Symbols |
| :--- | :--- |
| [`gold/__init__.py`](file:///D:/web%20scraping/Pharma/gold/__init__.py) | Package marker for Gold builder, migrations, and queries. |
| [`gold/migrate.py`](file:///D:/web%20scraping/Pharma/gold/migrate.py) | Versioned SQL runner (`apply_migrations()`, `list_migration_files()`, `render_migration_sql()`). Tracks applied files + SHA-256 checksums in `gold.schema_migrations` under a transaction advisory lock; adapts `gold.` identifiers for non-default test schemas. |
| [`gold/migrations/0001_initial_gold_schema.sql`](file:///D:/web%20scraping/Pharma/gold/migrations/0001_initial_gold_schema.sql) | Initial schema creation + `pg_trgm` extension. (Its legacy tables are replaced cleanly in `0003`). |
| [`gold/migrations/0002_add_gold_uuid.sql`](file:///D:/web%20scraping/Pharma/gold/migrations/0002_add_gold_uuid.sql) | Legacy additive UUID backfill migration (superseded by `0003` for fresh installs; retained in sequence for immutable migration history). |
| [`gold/migrations/0003_normalized_10_gold_tables.sql`](file:///D:/web%20scraping/Pharma/gold/migrations/0003_normalized_10_gold_tables.sql) | Canonical DDL for the 10 normalized Gold tables (`gold.medicines` with `medicine_uuid UUID PRIMARY KEY`, `medicine_id TEXT NOT NULL UNIQUE`, plus 9 child tables with UUID PKs, `medicine_uuid` `ON DELETE CASCADE` FKs, and `medicine_id` retained), `pg_trgm` / GIN FTS indexes, and `gold.api_medicines` + `gold.medicine_substitutes` views. |
| [`gold/migrations/0004_add_image_storage_url.sql`](file:///D:/web%20scraping/Pharma/gold/migrations/0004_add_image_storage_url.sql) | Adds `image_storage_url` to `gold.medicine_images` and appends it to `gold.api_medicines` and `gold.medicine_substitutes` views without breaking column ordinals. |
| [`gold/build_tables.py`](file:///D:/web%20scraping/Pharma/gold/build_tables.py) | Incremental bulk SQL ETL (`sync_gold_medicines()`, `sync_gold_child_tables()`, `sync_all_gold_tables()`), least-privilege role setup (`ensure_api_readonly_role()`), and two-tier integrity validation (`check_gold_integrity()` for parent/table/price/null checks, `check_gold_child_integrity()` for list counts, `_dlt_list_idx` ordering, and canonical safety topic uniqueness). |
| [`gold/queries.py`](file:///D:/web%20scraping/Pharma/gold/queries.py) | Parameterized read queries over `gold.*`: `search_medicines()` (`pg_trgm` + keyset cursor `encode_cursor`/`decode_cursor` + offset pagination), `get_medicine_by_id()`, `get_medicine_by_uuid()`, and `get_substitutes()`. |

### 4.4 Dagster Pipeline (`pharma_pipeline/`)

| File | Responsibility & Key Symbols |
| :--- | :--- |
| [`pharma_pipeline/__init__.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/__init__.py) | Exports `defs = Definitions(...)` registering all 5 assets, 2 blocking Gold checks, 2 resources, 4 jobs, 1 schedule, and 3 sensors. |
| [`pharma_pipeline/constants.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/constants.py) | Shared constants (`SHARDS_PARTITIONS` `part_01`..`part_10`, `BRONZE_POOL = "bronze_crawl"`, `POSTGRES_POOL = "pharma_postgres"`, asset keys, job names, `RUN_RETRY_ONLY_ON_CRASH_TAGS`). |
| [`pharma_pipeline/resources.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/resources.py) | `R2Resource` and `PostgresResource` using `dagster.EnvVar` for secrets (`R2_BUCKET_NAME`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `DATABASE_URL`) resolved at runtime, bounded boto3 timeouts, and prefix/key helpers. |
| [`pharma_pipeline/assets/__init__.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/__init__.py) | Package marker for Dagster asset modules. |
| [`pharma_pipeline/assets/bronze.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/bronze.py) | `bronze_mapped_urls` (discovers URLs once per `cycle_id`, writes `mapped_urls.json` to local + R2) and partitioned `bronze_r2_partitions` (crawls CRC32 slices, manages per-cycle state reset vs retry resume, uploads `part_XX.json` + images/raw HTML to R2). |
| [`pharma_pipeline/assets/silver.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/silver.py) | Partitioned `silver_postgres_medicines` (`deps=[bronze_r2_partitions]`), reads R2 or local partition JSON into per-partition `.dlt_pipelines/<shard_id>`, converts permanent errors into `Failure(allow_retries=False)`, and emits a non-blocking `WARN` `AssetCheckResult` when `error_rate > warn_error_rate`. |
| [`pharma_pipeline/assets/gold.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/gold.py) | `gold_medicines` (`AllPartitionMapping()`, `GOLD_AUTOMATION`), `gold_child_tables` (`AutomationCondition.eager() & all_deps_blocking_checks_passed()`), and blocking checks `gold_quality_check` and `gold_child_quality_check`. |
| [`pharma_pipeline/jobs.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/jobs.py) | Defines `bronze_map_job`, `bronze_job` (tagged `bronze_crawl`), `silver_job`, and `gold_job` (tagged `pharma_postgres`), all tagged `RUN_RETRY_ONLY_ON_CRASH_TAGS`. |
| [`pharma_pipeline/schedules.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/schedules.py) | `bronze_crawl_schedule`: weekly Sunday `02:00` `Asia/Kolkata` (`DefaultScheduleStatus.RUNNING`) launching `bronze_map_job`. |
| [`pharma_pipeline/sensors.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/sensors.py) | `r2_shards_sensor` (ETag level-triggered planner `plan_shard_runs` with 15-min fast retries up to 3 attempts, 1 exhaustion alert, and 6h recovery probes), `bronze_automation_sensor` (triggers 10 Bronze partitions after `bronze_mapped_urls`), and `gold_automation_sensor` (triggers Gold when all 10 Silver partitions are complete and healthy). |

### 4.5 FastAPI Read Service (`api/`)

| File | Responsibility |
| :--- | :--- |
| [`api/__init__.py`](file:///D:/web%20scraping/Pharma/api/__init__.py) | Package marker. |
| [`api/app.py`](file:///D:/web%20scraping/Pharma/api/app.py) | Pure JSON FastAPI server (`create_app()` and module-level `app`, with `/docs`, `/redoc`, and `/openapi.json` disabled for Postman/API-only use). |

**Exposed Endpoints:**

- `GET /` — Service route overview
- `GET /health` — Postgres + 10-table verification & medicine count
- `GET /stats` — Silver + 10 Gold table counts, breakdowns, image/pricing stats
- `GET /migrations` — Applied rows from `gold.schema_migrations`
- `GET /medicines` — Trigram/substring search (`q`), filters, keyset (`cursor`) or `offset` pagination
- `GET /medicines/updated-since` — Incremental sync feed ordered by `updated_at ASC`
- `GET /medicines/by-uuid/{medicine_uuid}` — Full joined detail via `gold.api_medicines` by UUID
- `GET /medicines/{medicine_id}` — Full joined detail via `gold.api_medicines` by external ID
- `GET /medicines/{medicine_id}/{child}` — Per-medicine child tables (`ingredients`, `uses`, `warnings`, `side-effects`, `drug-interactions`, `food-interactions`, `safety`, `images`, `parties`), resolved through `medicine_uuid` FK
- `GET /substitutes` — Cheapest alternatives sharing `salt_composition`
- `GET /ingredients`, `GET /ingredients/{ingredient_name}/medicines` — Ingredient catalog & lookup
- `GET /therapeutic-classes` — Therapeutic class & drug category counts
- `GET /parties`, `GET /parties/{party_name}/medicines` — Manufacturers & marketers
- `GET /interactions/drugs`, `GET /interactions/safety` — Cross-medicine drug/safety interaction search
- `GET /pipeline/silver/coverage`, `GET /pipeline/silver/quarantine`, `GET /pipeline/gold/integrity` — Pipeline diagnostics

### 4.6 Deployment, Configuration & Test Suite

| File | Responsibility |
| :--- | :--- |
| [dagster.yaml](file:///D:/web%20scraping/Pharma/dagster.yaml) | Local Dagster instance config (`QueuedRunCoordinator`, `run_retries`, `max_concurrent_runs: 2`, `tag_concurrency_limits` limit `1` for `bronze_crawl` and `pharma_postgres`, `pools: default_limit: 1, granularity: run`). |
| [dagster.docker.yaml](file:///D:/web%20scraping/Pharma/dagster.docker.yaml) | Docker Dagster instance config extending `dagster.yaml` with `storage.postgres.postgres_url` (`DAGSTER_DATABASE_URL`), isolating Dagster metadata from `pharma_db`. |
| [Dockerfile](file:///D:/web%20scraping/Pharma/Dockerfile) | Python 3.11-slim image installing `requirements.txt` and bundling `bronze/`, `silver/`, `gold/`, `pharma_pipeline/`, `schema/`. |
| [docker-compose.yml](file:///D:/web%20scraping/Pharma/docker-compose.yml) | 4-service stack: `postgres` (`pharma_db`), `dagster-postgres` (`dagster_db`), `dagster-webserver`, and `dagster-daemon` (mounting `dagster.docker.yaml` read-only and `./output:/app/output`). |
| [.env.example](file:///D:/web%20scraping/Pharma/.env.example) | Template for R2 credentials/prefix/public URL, `DATABASE_URL` (`pharma_db`), `API_DB_PASSWORD`, and `DAGSTER_DATABASE_URL` (`dagster_db`). |
| [requirements.txt](file:///D:/web%20scraping/Pharma/requirements.txt) / [requirements-dev.txt](file:///D:/web%20scraping/Pharma/requirements-dev.txt) | Pinned runtime dependencies (including `dagster-postgres`, `dlt`, `crawl4ai`, `fastapi`, `uvicorn`) and dev/test packages (`pytest`, `moto[s3]`). |
| [tests/](file:///D:/web%20scraping/Pharma/tests/) | 9 test suites (`test_crawler.py`, `test_extractor.py`, `test_reparse.py`, `test_reader.py`, `test_silver_loader.py`, `test_coverage.py`, `test_gold.py`, `test_dagster.py`, `test_api.py`) using HTML fixtures, `httpx.MockTransport`, `moto` S3 mocks, and live PostgreSQL temp schemas. |

---

## 5. Operational Runbook

### Local Setup & Dagster

```powershell
cp .env.example .env   # fill R2 + PostgreSQL credentials
pip install -r requirements-dev.txt
$env:DAGSTER_HOME = "$PWD\.dagster_home"
New-Item -ItemType Directory -Force $env:DAGSTER_HOME | Out-Null
Copy-Item dagster.yaml "$env:DAGSTER_HOME\dagster.yaml" -Force
dagster dev -m pharma_pipeline -p 3000
```

### Docker Compose Deployment

```powershell
cp .env.example .env
docker compose up --build -d
```

### One-Off CLI Commands

**Split a single already-uploaded R2 `.json` array into Dagster partitions (`part_01..10.json`):**

```powershell
python -m bronze.r2_upload --bucket 1mg-scrape-bronze --prefix 1mg --split-s3-key <r2-json-key>
```

**Ingest directly from R2 (or local sample) into Silver → Gold:**

```powershell
python -m silver.dlt_loader --s3-bucket <bucket> --s3-key <r2-key> --s3-image-prefix <prefix>/images --loader-file-format csv
python -m gold.build_tables --confirm-silver-complete
```

**Inspect Silver schema coverage or pending DLT packages:**

```powershell
python -m silver.coverage
python -m silver.dlt_loader --list-pending --pipelines-dir output/.dlt_pipelines/part_01
```

**Run FastAPI server for Postman:**

```powershell
uvicorn api.app:app --host 0.0.0.0 --port 8000
```

**Run Full Test Suite (with live PostgreSQL):**

```powershell
$env:DATABASE_URL = "postgresql://postgres:<password>@localhost:5432/pharma_db"
$env:TEST_DATABASE_URL = $env:DATABASE_URL
python -m pytest -v
```
