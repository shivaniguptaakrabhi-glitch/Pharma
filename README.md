# Tata 1mg Medicine Data Pipeline

End-to-end pipeline: **Crawler (Bronze) -> Cloudflare R2 -> dlt Silver (PostgreSQL `pharma`) -> Normalized 10-Table Gold (PostgreSQL `gold`) -> Dagster**.

## Setup

1. Copy `.env.example` to `.env` and fill in your Cloudflare R2 and PostgreSQL credentials:

   ```bash
   cp .env.example .env
   ```

2. Install runtime and development dependencies:

   ```bash
   pip install -r requirements-dev.txt
   ```

## Pipeline Run Order (`crawl -> upload -> silver -> gold`)

### 1. Crawl (Bronze CLI, outside Dagster)

Run partitioned crawls (10 deterministic URL partitions matching Dagster partitions `part_01`..`part_10`; legacy flags `--shard-index` / `--total-shards` remain supported aliases):

```bash
python -m bronze.crawler --partition-index 1 --total-partitions 10 --concurrency 10 --download-images
```

Optional: pass `--save-html` to also archive gzip-compressed HTML (`output/raw/<medicine_id>.html.gz`) so new fields can later be extracted without re-crawling via:

```bash
python -m bronze.reparse --raw-dir output/raw --output output/1mg_data_reparsed.json
```

### 2. Upload to Cloudflare R2

Upload crawled partition JSONs (`<prefix>/partitions/part_XX.json`; `--shards-dir` remains a supported alias), downloaded images (`<prefix>/images/`), and optional raw HTML archives (`<prefix>/raw/`):

```bash
python -m bronze.r2_upload --partitions-dir output/partitions
```

### 3. Silver (`dlt` -> PostgreSQL `pharma` schema)

Load from local JSON or R2 directly (or let Dagster's `r2_partitions_sensor` trigger `silver_job` partitions automatically):

```bash
python -m silver.dlt_loader --input output/1mg_data.json --pg-dsn "$DATABASE_URL"
python -m silver.coverage --pg-dsn "$DATABASE_URL" --silver-schema pharma
```

### 4. Gold (10 normalized tables in PostgreSQL `gold` schema)

Apply versioned SQL migrations cleanly and incrementally sync all 10 normalized business tables + read-only API role + integrity checks:

```bash
python -m gold.build_tables --pg-dsn "$DATABASE_URL" --silver-schema pharma --gold-schema gold
```

## Docker Compose (Postgres + Dagster Webserver & Daemon)

```bash
docker compose up --build -d
```

- Dagster UI: `http://localhost:3000`
- Sensors: `r2_partitions_sensor` watches `<prefix>/partitions/` (with fallback to legacy `<prefix>/shards/`) by ETag -> triggers `silver_job` partitions; `silver_to_gold_sensor` triggers `gold_job` once all 10 Silver partitions have materialized.

## Tests

```bash
pytest -v
```
