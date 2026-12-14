# Tata 1mg Medicine Data Pipeline

Batch ETL pipeline ingesting medicine data from Tata 1mg through **Bronze (CLI + R2) -> Silver (`dlt` -> PostgreSQL `pharma`) -> Gold (10 normalized PostgreSQL `gold` tables)**, orchestrated by **Dagster**.

## Architecture

```text
  Bronze CLI (outside Dagster)
  bronze.crawler (--partition-index 1..10)
        │  CRC32 URL partitioning -> output/partitions/part_01..10.json
        ▼
  Cloudflare R2 (S3-compatible)
  <prefix>/partitions/part_XX.json · <prefix>/images/ · <prefix>/raw/
        │  r2_partitions_sensor (ETag polling every 60s)
        ▼
  Silver Stage — Dagster silver_job (partitions part_01..part_10, pool: silver_postgres)
  silver.dlt_loader -> PostgreSQL pharma_db.pharma (medicines, child tables, quarantine_medicines)
        │  silver_to_gold_sensor (waits for all 10 partitions)
        ▼
  Gold Stage — Dagster gold_job (pool: gold_postgres)
  gold.build_tables -> PostgreSQL pharma_db.gold (10 tables + api_medicines / medicine_substitutes views)
```

### Core Design Details
- **Batch architecture, bounded memory:** Runs finite partition files end-to-end (`extract -> normalize -> load`). Large JSON/JSONL files are read incrementally in 1 MB chunks (`silver/normalize.py`) and checked against Postgres `content_hash` in 2,000-row batches (`hash_chunk_size=2000`).
- **Deterministic partitions:** 10 static partitions (`part_01`..`part_10`) split crawl state, R2 uploads, Dagster retries, and `.dlt_pipelines/<partition>`.
- **Data quality & quarantine:** Pre-load gate (`max_error_rate=0.05`) rejects empty or >5% invalid batches before touching Postgres; failed records go to `pharma.quarantine_medicines` + append-only `normalize_errors_*.jsonl`.
- **Reliability & schema safety:** First-wins within-run deduplication, `data_type="freeze"` (new columns evolve; incompatible type flips fail loudly), PostgreSQL session advisory locking (`_SilverDb`), verified-only `image_storage_url`, and source-tracked pending package recovery (`silver/recovery.py`).
- **Gold & API readiness:** Idempotent SQL migrations (`gold/migrations/0001`–`0004`), completeness-gated deletion, strict `_dlt_list_idx` child ordering, blocking `asset_check`s, and read-only `pharma_api_ro` views.

## Module Layout

- `bronze/` — `crawler.py`, `extractor.py`, `mapper.py`, `r2_upload.py`, `reparse.py`
- `silver/` — `normalize.py` (Pydantic + streaming JSON), `dlt_loader.py` (orchestrator/CLI), `resources.py` (`dlt` resources + quality gate), `pg_ops.py` (locks/hash lookups/counts/pruning), `recovery.py` (pending-package stash & recovery), `schema_hints.py`, `coverage.py`
- `gold/` — `build_tables.py` (10-table incremental sync + integrity checks), `migrate.py`, `queries.py`, `migrations/`
- `pharma_pipeline/` — Dagster `assets/`, `jobs.py`, `resources.py`, `sensors.py`, `defs` (`__init__.py`)

## Setup

```bash
cp .env.example .env
pip install -r requirements-dev.txt
```

## Run Order (`crawl -> upload -> silver -> gold`)

1. **Crawl (Bronze CLI, outside Dagster)** — 10 deterministic partitions (`--shard-index` / `--total-shards` remain aliases):
   ```bash
   python -m bronze.crawler --partition-index 1 --total-partitions 10 --concurrency 10 --download-images
   ```
   Optional `--save-html` archives `.html.gz` in `output/raw/` for offline re-extraction (`python -m bronze.reparse --raw-dir output/raw --output output/1mg_data_reparsed.json`).

2. **Upload to Cloudflare R2** (`--shards-dir` remains an alias):
   ```bash
   python -m bronze.r2_upload --partitions-dir output/partitions
   ```

3. **Silver (`dlt` -> PostgreSQL `pharma` schema)** — run via Dagster `r2_partitions_sensor` or CLI:
   ```bash
   python -m silver.dlt_loader --input output/1mg_data.json --pg-dsn "$DATABASE_URL"
   python -m silver.coverage --pg-dsn "$DATABASE_URL" --silver-schema pharma
   ```

4. **Gold (PostgreSQL `gold` schema)** — triggered by `silver_to_gold_sensor` after all 10 partitions, or manually:
   ```bash
   python -m gold.build_tables --pg-dsn "$DATABASE_URL" --silver-schema pharma --gold-schema gold
   ```

## Docker Compose & Tests

```bash
docker compose up --build -d   # Dagster UI at http://localhost:3000
pytest -v                      # Full test suite (set TEST_DATABASE_URL/DATABASE_URL for live Postgres tests)
```
