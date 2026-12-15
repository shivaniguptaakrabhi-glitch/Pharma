# Tata 1mg Medicine Data Pipeline

Batch ETL pipeline ingesting medicine data from Tata 1mg through **Bronze (CLI + R2) -> Silver (`dlt` -> PostgreSQL `pharma`) -> Gold (10 normalized PostgreSQL `gold` tables)**, orchestrated by **Dagster**.

## Architecture

```text
  Bronze Stage — Dagster bronze_map_job (bronze_crawl_schedule) -> bronze_job (part_01..10, pool: bronze_crawl)
  bronze.mapper + bronze.crawler -> CRC32 URL partitioning -> output/partitions/part_01..10.json
        │  bronze_automation_sensor triggers partitions; uploads to R2 (or run Bronze CLI manually)
        ▼
  Cloudflare R2 (S3-compatible)
  <prefix>/mapped_urls.json · <prefix>/partitions/part_XX.json · <prefix>/images/ · <prefix>/raw/
        │  r2_shards_sensor (ETag polling every 60s)
        ▼
  Silver Stage — Dagster silver_job (partitions part_01..part_10, pool: pharma_postgres)
  silver.dlt_loader -> PostgreSQL pharma_db.pharma (medicines, child tables, quarantine_medicines)
        │  gold_automation_sensor (waits for all 10 partitions, none failed)
        ▼
  Gold Stage — Dagster gold_job (pool: pharma_postgres)
  gold.build_tables -> PostgreSQL pharma_db.gold (10 tables + api_medicines / medicine_substitutes views)
```

### Core Design Details
- **Batch execution, bounded memory:** Finite partition files run end-to-end (`extract -> normalize -> load`). Large JSON/JSONL files stream in 1 MB chunks (`silver/normalize.py`) with 2,000-row Postgres `content_hash` lookups (`hash_chunk_size=2000`).
- **Deterministic partitions:** 10 static partitions (`part_01`..`part_10`) isolate crawl state, R2 objects, Dagster retries, and `.dlt_pipelines/<partition>`.
- **Quality gate & quarantine:** Pre-load check (`max_error_rate=0.05`) aborts >5% invalid or empty runs before Postgres writes; failed records route to `pharma.quarantine_medicines` + append-only `normalize_errors_*.jsonl`.
- **Schema & concurrency safety:** First-wins within-run dedup, `data_type="freeze"` (new columns evolve; incompatible type flips fail loudly), Postgres advisory writer locks (`_SilverDb`), verified-only `image_storage_url`, and source-tracked pending package recovery (`silver/recovery.py`).
- **Gold & API readiness:** Idempotent SQL migrations (`0001`–`0004`), completeness-gated deletion, strict `_dlt_list_idx` child ordering, blocking `asset_check`s, and read-only `pharma_api_ro` views.

## Module Layout

- `bronze/` — `crawler.py`, `extractor.py`, `mapper.py`, `r2_upload.py`, `reparse.py`
- `silver/` — `normalize.py`, `dlt_loader.py`, `resources.py`, `pg_ops.py`, `recovery.py`, `schema_hints.py`, `coverage.py`
- `gold/` — `build_tables.py`, `migrate.py`, `queries.py`, `migrations/`
- `pharma_pipeline/` — Dagster `assets/`, `jobs.py`, `resources.py`, `sensors.py`, `defs` (`__init__.py`)

---

## Option A: Normal Local Setup (Python + Postgres)

1. **Create `.env` and install dependencies:**
   ```bash
   cp .env.example .env
   python -m venv .venv
   # Windows PowerShell: .venv\Scripts\Activate.ps1   |   Linux/macOS: source .venv/bin/activate
   pip install -r requirements-dev.txt
   ```
   Ensure PostgreSQL has database `pharma_db` created and `DATABASE_URL` in `.env` points to it (`postgresql://postgres:<password>@localhost:5432/pharma_db`).

2. **Run Dagster locally (optional if triggering sensors instead of CLI):**
   ```bash
   set DAGSTER_HOME=%CD%\.dagster_home   # Linux/macOS: export DAGSTER_HOME="$PWD/.dagster_home"
   dagster dev -m pharma_pipeline -p 3000
   ```

## Option B: Docker Compose Setup (Postgres + Dagster)

```bash
cp .env.example .env
docker compose up --build -d
```

- **Dagster UI:** `http://localhost:3000` (`./output` is mounted to `/app/output`).
- **Automation & sensors:** `bronze_crawl_schedule` triggers weekly URL mapping (`bronze_map_job`) -> `bronze_automation_sensor` triggers `bronze_job` across `part_01`..`part_10` -> `r2_shards_sensor` polls `<prefix>/partitions/` (with `<prefix>/shards/` fallback) -> triggers `silver_job` -> `gold_automation_sensor` triggers `gold_job` once all 10 Silver partitions materialize cleanly.
- **Stop / logs:** `docker compose logs -f dagster-daemon` · `docker compose down`
- **Run CLI scripts inside Docker:**
  ```bash
  docker compose exec dagster-webserver python -m silver.dlt_loader --input output/1mg_data.json --pg-dsn "$DATABASE_URL"
  ```

---

## Pipeline Run Order (`crawl -> upload -> silver -> gold`)

1. **Crawl (Bronze CLI, outside Dagster)** — 10 partitions (`--shard-index` / `--total-shards` remain aliases):
   ```bash
   python -m bronze.crawler --partition-index 1 --total-partitions 10 --concurrency 10 --download-images
   ```
   Optional `--save-html` archives `.html.gz` in `output/raw/` for offline re-extraction (`python -m bronze.reparse --raw-dir output/raw --output output/1mg_data_reparsed.json`).

2. **Upload to Cloudflare R2** (`--shards-dir` remains an alias):
   ```bash
   python -m bronze.r2_upload --partitions-dir output/partitions
   ```

3. **Silver (`dlt` -> `pharma_db.pharma`)** — via Dagster `r2_partitions_sensor` or CLI:
   ```bash
   python -m silver.dlt_loader --input output/1mg_data.json --pg-dsn "$DATABASE_URL"
   python -m silver.coverage --pg-dsn "$DATABASE_URL" --silver-schema pharma
   ```
   Pending recovery CLI (if needed across shared `--pipelines-dir`): `--list-pending`, `--recover-pending`, `--abort-pending-source <source_key>`.

4. **Gold (`pharma_db.gold`)** — via `silver_to_gold_sensor` or CLI:
   ```bash
   python -m gold.build_tables --pg-dsn "$DATABASE_URL" --silver-schema pharma --gold-schema gold
   ```

## Tests

```bash
pytest -v
```
