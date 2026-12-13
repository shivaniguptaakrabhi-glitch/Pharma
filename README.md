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

Run sharded crawls (10 deterministic URL shards matching Dagster partitions `part_01`..`part_10`):

```bash
python -m bronze.crawler --shard-index 1 --total-shards 10 --concurrency 10 --download-images
```

Optional: pass `--save-html` to also archive gzip-compressed HTML (`output/raw/<medicine_id>.html.gz`) so new fields can later be extracted without re-crawling via:

```bash
python -m bronze.reparse --raw-dir output/raw --output output/1mg_data_reparsed.json
```

### 2. Upload to Cloudflare R2

Upload crawled shard JSONs (`<prefix>/shards/part_XX.json`), downloaded images (`<prefix>/images/`), and optional raw HTML archives (`<prefix>/raw/`):

```bash
python -m bronze.r2_upload --shards-dir output/shards
```

### 3. Silver (`dlt` -> PostgreSQL `pharma` schema)

Load from local JSON or R2 directly (or let Dagster's `r2_shards_sensor` trigger `silver_job` partitions automatically):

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
- Sensors: `r2_shards_sensor` watches `<prefix>/shards/` by ETag -> triggers `silver_job` partitions; `silver_to_gold_sensor` triggers `gold_job` once all 10 Silver partitions have materialized.

## Tests

```bash
pytest -v
```
