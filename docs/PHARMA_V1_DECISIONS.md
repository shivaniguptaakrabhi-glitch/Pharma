# Tata 1mg Pharma Data Pipeline — Engineering Decisions Log (ADRs)

This document records the concrete architectural, data-engineering, orchestration, and reliability decisions made across the repository—along with the problem each decision solved, alternatives rejected, and the exact files that implement it.

```mermaid
flowchart LR
    B["Bronze Decisions\n(ADR-01 to ADR-04)\nCRC32 10-part, JSON default,\nraw HTML recovery, R2 image check"] --> S["Silver Decisions\n(ADR-05 to ADR-14)\nStreaming parser, 5-module dlt,\nFIFO quarantine, 5% gate, lock"]
    S --> G["Gold Decisions\n(ADR-15 to ADR-18)\nFixed 10 tables, UUID PK/FK,\n_dlt_list_idx order, delete gate"]
    G --> D["Orchestration & API Decisions\n(ADR-19 to ADR-23)\nPool isolation, ETag 6h probe,\nwave-safe Gold, JSON-only FastAPI"]
```

---

## 1. Bronze Layer Decisions (Crawling, Extraction & R2 Storage)

### ADR-01: Deterministic 10-Partition Layout (`part_01..part_10.json`) & `partitions/` Naming
- **Context:** Crawling or loading 300k–400k records in one monolithic file meant a single network glitch, timeout, or schema error failed the entire batch, and downstream Dagster partitions originally used inconsistent `shards/` vs `partitions/` naming.
- **Decision:** Partition URLs deterministically into `10` static partitions (`part_01`..`part_10`) using `zlib.crc32(url.encode("utf-8")) % 10`. Standardize directory/R2 prefixes to `output/partitions/` and `<prefix>/partitions/`, while retaining CLI aliases (`--shard-index`, `--total-shards`, `--shards-dir`) and sensor fallback prefix lookup (`partitions/` then `shards/`) for backward compatibility. Provide [`split_s3_json_to_partitions`](file:///D:/web%20scraping/Pharma/bronze/r2_upload.py#L182-L238) (`--split-s3-key`) to stream-split a manually uploaded single R2 JSON file into `part_01..10.json`.
- **Consequences:** Partition assignments are stable across re-crawls, failed partitions retry independently, and both manual bulk uploads and automated Dagster crawls converge on the same R2 layout.

### ADR-02: JSON Array (`json`) as Canonical Default with Backward-Compatible `.jsonl` Reader Support
- **Context:** Early iterations supported both `.json` and `.jsonl`, creating confusion over expected file formats in R2.
- **Decision:** Standardize `.json` (JSON array) as the default output in [`bronze/crawler.py`](file:///D:/web%20scraping/Pharma/bronze/crawler.py#L397), [`bronze/reparse.py`](file:///D:/web%20scraping/Pharma/bronze/reparse.py#L121), [`pharma_pipeline/assets/bronze.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/bronze.py#L125), and [`split_s3_json_to_partitions`](file:///D:/web%20scraping/Pharma/bronze/r2_upload.py#L207-L221). Keep `.jsonl` auto-detection in [`silver/normalize.py`](file:///D:/web%20scraping/Pharma/silver/normalize.py#L834-L876) and `^(part_\d{2})\.(?:json|jsonl)$` matching in [`pharma_pipeline/sensors.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/sensors.py#L43) purely for older manual uploads.
- **Consequences:** Single canonical format (`part_XX.json`) across R2 without breaking historical `.jsonl` compatibility.

### ADR-03: Opt-In Gzipped Raw HTML Archival (`--save-html`) & Offline [`bronze/reparse.py`](file:///D:/web%20scraping/Pharma/bronze/reparse.py)
- **Context:** Adding new extracted fields (`if_miss`, `overdose_information`, `country_of_origin`) originally forced a full live re-crawl of `1mg.com`, risking rate-limiting and CAPTCHAs.
- **Decision:** Add an opt-in `--save-html` flag (off by default to preserve fast/light crawls) that saves compressed `<medicine_id>.html.gz` files locally and under `<prefix>/raw/` in R2, paired with `python -m bronze.reparse` to rebuild JSON records offline via [`extract_1mg_record()`](file:///D:/web%20scraping/Pharma/bronze/extractor.py).
- **Consequences:** New extraction selectors can be backfilled from R2 HTML archives with zero HTTP traffic to `1mg.com`.

### ADR-04: Placeholder Image Filtering & Verified-Only R2 URLs
- **Context:** Only 33/537 sample records had real `product_image_url` values because Tata 1mg serves generic placeholder URLs (`rx_default`, etc.), and [`R2_PUBLIC_BASE_URL`](file:///D:/web%20scraping/Pharma/pharma_pipeline/resources.py#L38) was previously configured but unused in Silver/Gold. Also, local test runs (`--no-verify-images`) previously risked wiping existing `image_s3_key` values to `NULL`.
- **Decision:** Keep `_is_real_product_image()` filtering in [`bronze/extractor.py`](file:///D:/web%20scraping/Pharma/bronze/extractor.py). Compute `image_storage_url = R2_PUBLIC_BASE_URL.rstrip("/") + "/" + url_encoded(image_s3_key)` in [`build_image_storage_url()`](file:///D:/web%20scraping/Pharma/silver/normalize.py#L942-L948) **only** when object existence in R2 is verified. When running without verification (`verified_image_keys is None`), [`fetch_chunk_image_state()`](file:///D:/web%20scraping/Pharma/silver/pg_ops.py) preserves previously verified Postgres `image_s3_key` and `image_storage_url` values instead of overwriting them with `NULL`.
- **Consequences:** Broken image links never enter Gold/API responses, and offline runs never regress verified image metadata.

---

## 2. Silver Normalization, Validation & Schema Decisions

### ADR-05: Strict Syntax Framing vs Permissive Field Coverage (`extra="allow"` & [`schema/medicine_schema.yaml`](file:///D:/web%20scraping/Pharma/schema/medicine_schema.yaml))
- **Context:** Source records vary widely (e.g. `lactationInteraction` as string vs dict, `use_of` as string vs list, missing optional fields), while 10 mandatory schema attributes (`schedule_classification`, `contraindications`, `approval_status`, etc.) do not exist on Tata 1mg HTML pages at all. Rejecting records for missing `[M]` fields would quarantine 100% of records, whereas silently ignoring corrupt JSON or bad timestamps corrupts downstream data.
- **Decision:** Separate **syntax errors** (truncated JSON array lacking `]`, invalid UTF-8, unclosed JSONL line) -> atomic `JSONStreamError` with exact line/column/byte offset BEFORE database writes; **record errors** (missing `medicine_id`, invalid non-empty IST/UTC/ISO timestamp, negative MRP, non-positive `pack_quantity`) -> Pydantic `ValidationError` -> quarantine; **missing unscraped fields** -> `NormalizedMedicine` (`ConfigDict(extra="allow")`) retains all 63+ source fields/extras while [`schema/medicine_schema.yaml`](file:///D:/web%20scraping/Pharma/schema/medicine_schema.yaml) tags fields as `source: scraped | external | workflow` so `python -m silver.coverage` fails only on empty `scraped` `[M]` fields.
- **Consequences:** Zero silent data loss, zero false-positive quarantine storms from unscraped workflow fields.

### ADR-06: Fixed-Scale `Decimal` Precision & Raw Strength Preservation
- **Context:** Python `float` introduced monetary/measurement drift for `mrp`, `price_per_unit`, and ingredient strength. Meanwhile, mixed values like `"100mg + 50mg"` cannot fit cleanly into a single `NUMERIC` column.
- **Decision:** Validate financial and numeric quantities with `Decimal` (mapped to `NUMERIC(12,4)` in DLT/Postgres) and split each ingredient in [`NormalizedIngredient`](file:///D:/web%20scraping/Pharma/silver/normalize.py#L166-L185) into `strength_value` (`NUMERIC`), `strength_unit` (`TEXT`), and `ingredient_strength_raw` (`TEXT` preserving the original string).
- **Consequences:** Enables accurate numeric sorting/substitute pricing queries while retaining the exact scraped label.

### ADR-07: Canonical Unit Mapping (`pack_unit`), Acronym-Safe Title Casing & Storage Negation Semantics
- **Context:** Source data had singular/plural splits (`tablets` vs `tablet`, `soft gelatin capsules` unsingularized), uppercase mismatches (`Hormones` vs `HORMONES`, `NEURO CNS` -> `Neuro Cns`), and storage flags inverted (`"Do not store above 30°C"` parsed as `min=30`).
- **Decision:** Normalize `pack_unit` variants to singular canonical labels, apply Title Case with uppercase acronym preservation (`CNS`, `OTC`, etc.) identically to both `therapeutic_class` and `drug_category`, and fix negated phrasing in `parse_storage_flags()` so `"Do not store above X"` sets `max=X` and `"Do not store below X"` sets `min=X`.
- **Consequences:** Clean GROUP BY aggregations in `/therapeutic-classes` and accurate storage temperature filtering without breaking existing `"2 - 8°C"` ranges.

### ADR-08: Content Hash Excludes Volatile Extraction Metadata
- **Context:** Including `extracted_at` and `extraction_version` in `content_hash` caused every re-crawl or crawler bump to look like 300k–400k changed medicines, triggering massive unnecessary DLT merges.
- **Decision:** [`compute_content_hash()`](file:///D:/web%20scraping/Pharma/silver/normalize.py#L930-L939) hashes sorted normalized fields while explicitly excluding `("extracted_at", "extraction_version", "content_hash")`.
- **Consequences:** Re-running unchanged partitions yields `submitted=0, unchanged=N` in constant time.

---

## 3. Silver DLT Loading, Isolation & Recovery Decisions

### ADR-09: Schema Contract (`tables="evolve"`, `columns="evolve"`, `data_type="freeze"`)
- **Context:** Letting DLT mutate or fork column data types (`data_type="evolve"`) causes conflicting source types (e.g. integer `7` then string `"abc"`) to silently spawn parallel `field__v_text` columns that split queries and break Gold SQL.
- **Decision:** Declare all known medicine/nested columns explicitly in [`SILVER_SCHEMA_CONTRACT`](file:///D:/web%20scraping/Pharma/silver/schema_hints.py#L11-L15) with `tables="evolve"`, `columns="evolve"`, and `data_type="freeze"`. New fields evolve automatically; unexpected type flips fail loudly (`PipelineStepFailed`) without creating `__v_*` split columns.
- **Consequences:** Schema evolution stays flexible for new attributes while type drift is caught immediately.

### ADR-10: Chunked 2,000-Row Postgres Hash Lookup & `csv` Staging Format Default
- **Context:** Fetching 300k+ `(medicine_id, content_hash)` pairs into Python memory or querying 1 row at a time was memory-heavy or slow; JSONL DLT staging was noticeably slower than PostgreSQL `COPY` via CSV. Also needed DuckDB-readiness without rewriting Silver now.
- **Decision:** Accumulate valid rows in bounded 2,000-row chunks inside [`silver/resources.py`](file:///D:/web%20scraping/Pharma/silver/resources.py#L41), isolate Postgres-specific SQL (`fetch_chunk_hashes`, `fetch_chunk_image_state`, `_get_postgres_row_count`) behind [`silver/pg_ops.py`](file:///D:/web%20scraping/Pharma/silver/pg_ops.py), and set `loader_file_format="csv"` as default in [`SilverRunConfig`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/silver.py#L60) (verified bit-identical to JSONL inserts by `test_csv_loader_file_format_produces_identical_rows`).
- **Consequences:** Constant ~2,000-row Python memory footprint at 400k scale, fast `COPY`-based Postgres loads, and clean abstraction for a future DuckDB migration.

### ADR-11: FIFO Extraction (`EXTRACT__NEXT_ITEM_MODE="fifo"`), UUIDv5 Quarantine & Stale Pruning
- **Context:** Two subtle DLT bugs surfaced under >2,000-row partitions: (1) DLT's default round-robin extraction ran `quarantine_medicines` concurrently while `medicines` was still writing the temp staging file, silently losing quarantined rows (e.g., 11/30 written); (2) random `uuid4` quarantine IDs duplicated rows on retries, leaving resolved records stale in `quarantine_medicines`.
- **Decision:** Enforce `os.environ["EXTRACT__NEXT_ITEM_MODE"] = "fifo"` in [`silver/dlt_loader.py`](file:///D:/web%20scraping/Pharma/silver/dlt_loader.py) so `medicines` finishes extracting before `quarantine_medicines` reads the stage file. Assign deterministic UUIDv5 IDs (`uuid5(NAMESPACE_URL, raw_digest)`) merged on `quarantine_id`, and run [`prune_stale_quarantine()`](file:///D:/web%20scraping/Pharma/silver/pg_ops.py#L75-L100) after clean loads to remove resolved errors for that `source_key`.
- **Consequences:** 100% quarantine completeness across arbitrarily large shards, zero retry duplicates, and self-cleaning quarantine tables.

### ADR-12: Pre-Commit 5% Quality Gate, Session Advisory Writer Lock & Postgres Count Reconciliation
- **Context:** Allowing corrupt partitions (e.g., 50% broken records) to commit partial writes or allowing two loaders to mutate the same Silver schema concurrently corrupts merge counts and partial state; swallowing `psycopg` errors inside helper functions masked real DB outages as "first-time load".
- **Decision:** Raise [`SilverQualityGateError`](file:///D:/web%20scraping/Pharma/silver/schema_hints.py#L30-L31) before `pipeline.run()` yields to Postgres if input has `0` records or `error_rate > 0.05` (`DEFAULT_MAX_ERROR_RATE`, overrideable to `None` for manual repair); acquire a session-level `pg_try_advisory_lock` via [`_SilverDb`](file:///D:/web%20scraping/Pharma/silver/pg_ops.py#L31-L73) raising [`SilverLockError`](file:///D:/web%20scraping/Pharma/silver/schema_hints.py#L18-L19) instead of masking DB errors; and reconcile DLT submitted counts against actual Postgres `xmax = 0` inserts/updates ([`SilverReconciliationError`](file:///D:/web%20scraping/Pharma/silver/schema_hints.py#L34-L35)).
- **Consequences:** Bad partitions fail atomically with zero Postgres writes, parallel Silver writers cannot corrupt each other, and metrics accurately report actual DB mutations.

### ADR-13: Per-Source Pending Package Ownership Tracking ([`silver/recovery.py`](file:///D:/web%20scraping/Pharma/silver/recovery.py)) & Append-Only Logs
- **Context:** Originally, calling `pipeline.drop_pending_packages()` unconditionally when Shard 2 started could discard an unfinished failed package belonging to Shard 1, while opening `errors.jsonl` with `"w"` erased prior shard error logs.
- **Decision:** Track pending DLT packages by originating `source_key` in `.silver_pending_packages.json`. If another partition owns a leftover failed package, stash it under `.silver_recovery/<slug>` rather than deleting it, expose `--list-pending`, `--recover-pending`, and `--abort-pending-source` CLI commands, and write quarantine staging to a per-run temp file while **appending** (`"a"`) to shared error logs.
- **Consequences:** Failed partitions can be inspected, recovered, or deliberately aborted without one partition ever losing another partition's in-flight work.

### ADR-14: Decomposition of 1,000-Line `dlt_loader.py` into 5 Cohesive Modules
- **Context:** Accumulating schema contracts, Postgres SQL, pending-package recovery, DLT resource generators, and CLI orchestration inside `silver/dlt_loader.py` bloated it to ~1,000 lines, hurting readability and test isolation.
- **Decision:** Split into 5 focused modules ([`schema_hints.py`](file:///D:/web%20scraping/Pharma/silver/schema_hints.py), [`pg_ops.py`](file:///D:/web%20scraping/Pharma/silver/pg_ops.py), [`recovery.py`](file:///D:/web%20scraping/Pharma/silver/recovery.py), [`resources.py`](file:///D:/web%20scraping/Pharma/silver/resources.py), [`dlt_loader.py`](file:///D:/web%20scraping/Pharma/silver/dlt_loader.py)) while re-exporting public symbols from `silver.dlt_loader` so callers and tests keep working unchanged.
- **Consequences:** Clean single-responsibility modules (~150–395 lines each) with identical runtime semantics and zero breaking imports.

---

## 4. Gold Warehouse & Relational Modeling Decisions

### ADR-15: Fixed 10 Normalized Tables with Persistent Incremental Migrations (`0001`–`0004`)
- **Context:** Recreating tables (`DROP/CREATE`) on every pipeline run breaks persistent foreign keys, indexes, API availability, and audit history. Conversely, mutating already-applied SQL files causes migration checksum mismatches.
- **Decision:** Build Gold around **exactly 10 normalized business tables** managed by versioned, checksum-verified SQL migrations in [`gold/migrate.py`](file:///D:/web%20scraping/Pharma/gold/migrate.py) under `pg_advisory_xact_lock`: existing data is preserved via incremental SQL upserts (`sync_gold_medicines`, `sync_gold_child_tables`) with `xmax = 0` accounting and a post-CTE `COUNT(*)` statement, while applied SQL files (`0001`..`0004`) stay immutable and new schema changes add new numbered `.sql` files (appending new view columns at the end to preserve ordinals).
- **Consequences:** Safe persistent storage with repeatable incremental syncs and strict schema governance.

### ADR-16: Surrogate `medicine_uuid` Primary/Foreign Keys While Retaining Human-Readable `medicine_id`
- **Context:** Natural string IDs (`medicine_id`) work for scraping deduplication, but normalized relational joins, child cascades, and public API lookups needed stable UUID keys (`medicine_uuid`)—without losing human readability (`medicine_id`) inside the tables.
- **Decision:** In [`0003_normalized_10_gold_tables.sql`](file:///D:/web%20scraping/Pharma/gold/migrations/0003_normalized_10_gold_tables.sql), make `medicine_uuid UUID PRIMARY KEY` on `gold.medicines` alongside `medicine_id TEXT NOT NULL UNIQUE`. Every child table has its own `<entity>_id UUID PRIMARY KEY`, `medicine_uuid UUID NOT NULL REFERENCES gold.medicines (medicine_uuid) ON DELETE CASCADE`, and `medicine_id TEXT NOT NULL` retained for inspection. Views (`gold.api_medicines`, `gold.medicine_substitutes`) and FastAPI child/detail joins traverse `medicine_uuid`.
- **Consequences:** Strong UUID referential integrity and performant relational joins paired with immediate human debuggability.

### ADR-17: Preserve Exact List Order via `_dlt_list_idx` & Deduplicate Safety Topics
- **Context:** Two subtle data bugs were found in early Gold builds: (1) [`gold/build_tables.py`](file:///D:/web%20scraping/Pharma/gold/build_tables.py) looked for `_dlt_list_index` while DLT actually writes `_dlt_list_idx`, falling back to random `_dlt_id` hashes and scrambling array order in 527/537 warnings and 364/537 side effects; (2) combining `safety_advise` map entries (e.g. `Kidney`) and top-level `*Interaction` fields (e.g. `kidneyInteraction`) stored every safety fact twice (`6,164` rows instead of `3,082`).
- **Decision:** Use `_dlt_list_idx` (with `_dlt_id` only as fallback) across all ordered child tables, and canonicalize safety topics to **one row per `(medicine_uuid, topic)`**, keeping the richer status/description variant while preserving any extra/alternate fields in `additional_data` JSONB.
- **Consequences:** Gold list ordering matches 1mg source arrays 100%, and safety tables are free of duplicate facts without information loss.

### ADR-18: Destructive Deletion Safety Gate & Least-Privilege API Role (`pharma_api_ro`)
- **Context:** If Gold reconciles deletions against a partial Silver run (e.g., 1 partition loaded during repair), 90% of valid medicines would be deleted. Separately, the API service should never access raw/quarantine Silver tables (`pharma.*`) or mutate Gold.
- **Decision:** Require explicit `confirm_silver_complete=True` **and** `silver_count >= min_silver_rows` before `sync_gold_medicines()` deletes missing medicines. Provision `pharma_api_ro` via [`ensure_api_readonly_role()`](file:///D:/web%20scraping/Pharma/gold/build_tables.py) with `SELECT` on `gold.*` only and `REVOKE ALL` on `pharma.*`.
- **Consequences:** Partial Silver loads can never wipe Gold data, and API credentials remain strictly read-only on Gold.

---

## 5. Dagster Orchestration, Concurrency & Fault-Tolerance Decisions

### ADR-19: Explicit Dagster Concurrency Pools (`bronze_crawl`, `pharma_postgres`) Over `op_tags`
- **Context:** Experiments verified that `dagster.yaml` `tag_concurrency_limits` inspects **run tags** (`QueuedRunCoordinator`), NOT asset `op_tags`, meaning parallel Silver runs could race on schema creation and advisory locks anyway.
- **Decision:** Attach explicit job/run concurrency tags (`BRONZE_POOL = "bronze_crawl"`, `POSTGRES_POOL = "pharma_postgres"`) in [`pharma_pipeline/jobs.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/jobs.py) AND matching Dagster `pool=` arguments on assets alongside [`dagster.yaml`](file:///D:/web%20scraping/Pharma/dagster.yaml) (`max_concurrent_runs: 2`, `pools: default_limit: 1`). Also assign each Silver partition its own `.dlt_pipelines/<shard_id>` working directory in [`pharma_pipeline/assets/silver.py`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/silver.py).
- **Consequences:** Bronze crawling and Postgres loading run in parallel across isolated pools, while Silver and Gold never collide on PostgreSQL or DLT working directories.

### ADR-20: Weekly Crawl Schedule, Level-Triggered ETag Sensor with 6h Probes & Wave-Safe Gold Automation
- **Context:** Blindly retrying a failing R2 shard forever spams runs/logs, yet stopping permanently after 3 retries leaves a transient outage stuck forever. Meanwhile, `AutomationCondition.eager()` on Gold could mix partial new partitions with failing partitions during an in-flight crawl wave.
- **Decision:** Weekly `bronze_crawl_schedule` (`02:00` Sun `Asia/Kolkata`) triggers `bronze_map_job` -> `bronze_automation_sensor` launches `part_01..10` (resetting SQLite checkpoints only on new `cycle_id`); [`r2_shards_sensor`](file:///D:/web%20scraping/Pharma/pharma_pipeline/sensors.py) performs **level-triggered ETag comparison** against the latest *successful* Silver materialization (3 fast `15m` retries, 1 exhaustion alert, then `6h` recovery probes via `EXHAUSTED_COOLDOWN_SECONDS`); and [`gold_automation_sensor`](file:///D:/web%20scraping/Pharma/pharma_pipeline/sensors.py) + [`GOLD_AUTOMATION`](file:///D:/web%20scraping/Pharma/pharma_pipeline/assets/gold.py#L36-L38) wait until all 10 partitions exist and none are queued, running, or failed.
- **Consequences:** Hands-off weekly updates, automatic self-healing after outages without spam, and wave-consistent Gold snapshots.

### ADR-21: Two-Tier Gold Blocking Checks & Crash-Only Run Retries
- **Context:** Placing child-table integrity checks inside `gold_quality_check` (on `gold_medicines`) blocked `gold_child_tables` from ever running on an empty Gold schema! Separately, Dagster's global `run_retries` would double-retry step failures already governed by asset `RetryPolicy`.
- **Decision:** Split checks cleanly: `gold_quality_check` (blocking on `gold_medicines`) gates `gold_child_tables`, and `gold_child_quality_check` (blocking on `gold_child_tables`) verifies child list counts, `_dlt_list_idx` order, and canonical safety uniqueness. Tag jobs with [`RUN_RETRY_ONLY_ON_CRASH_TAGS`](file:///D:/web%20scraping/Pharma/pharma_pipeline/constants.py#L25) and map permanent errors (`404`, `JSONStreamError`, `SilverLoadError`, extract/normalize contract violations) to `Failure(allow_retries=False)` while allowing transient errors to use exponential `RetryPolicy`.
- **Consequences:** Fresh empty-Gold builds succeed deterministically while broken list ordering/counts block promotion immediately, and permanent data errors fail fast without wasting retries.

---

## 6. API, Packaging & Verification Decisions

### ADR-22: Pure-JSON FastAPI Warehouse Service (Interactive Docs Disabled)
- **Context:** Downstreams and Postman testing needed full programmatic coverage of Gold medicines, UUID/ID lookups, child sub-resources, substitutes, ingredients, parties, and Silver/Gold pipeline diagnostics without Swagger/ReDoc UI clutter.
- **Decision:** Implement [`api/app.py`](file:///D:/web%20scraping/Pharma/api/app.py) with `docs_url=None`, `redoc_url=None`, and `openapi_url=None`, cursor keyset pagination (`pg_trgm`) on `/medicines`, incremental `/medicines/updated-since` sync feed, and UUID-joined child endpoints.
- **Consequences:** Minimal, fast JSON API surface ready for Postman and production services.

### ADR-23: Production/Dev Dependency Split, Structured Logging, & Real-Pipeline Integration Tests
- **Context:** Hand-rolled fake Silver tables in early `test_gold.py` hid real DLT bugs (like `_dlt_list_idx`), `pytest` sat inside runtime requirements, and scripts used raw `print()` calls. Plus `dagster.yaml` needed clean PostgreSQL metadata isolation when running under Docker (`dagster_db` vs `pharma_db`).
- **Decision:** Split `pytest` and `moto[s3]` into `requirements-dev.txt`, keep runtime deps in `requirements.txt`, and standardize on Python `logging` (`INFO` progress, `WARNING` quarantine); add [`dagster.docker.yaml`](file:///D:/web%20scraping/Pharma/dagster.docker.yaml) configuring `storage.postgres.postgres_url: DAGSTER_DATABASE_URL` separately from `DATABASE_URL` (`pharma_db`); and test against real HTML fixtures + `httpx.MockTransport` ([`tests/test_crawler.py`](file:///D:/web%20scraping/Pharma/tests/test_crawler.py), [`tests/test_extractor.py`](file:///D:/web%20scraping/Pharma/tests/test_extractor.py)), `moto` R2 mocks ([`tests/test_dagster.py`](file:///D:/web%20scraping/Pharma/tests/test_dagster.py), [`tests/test_silver_loader.py`](file:///D:/web%20scraping/Pharma/tests/test_silver_loader.py)), and real 20-record `run_dlt_silver` temp Postgres schemas ([`tests/test_gold.py`](file:///D:/web%20scraping/Pharma/tests/test_gold.py)).
- **Consequences:** High test fidelity mirroring actual R2, DLT, Postgres, and Dagster execution—preventing schema/column-name drift from slipping past mocks.
