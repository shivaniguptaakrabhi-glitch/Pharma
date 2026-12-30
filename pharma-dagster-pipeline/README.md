# pharma-dagster-pipeline — Unified Pharma Bronze → Silver (`dlt`) → Gold v2 Pipeline

Dagster-orchestrated data pipeline uniting **Tata 1mg** (partitioned R2 JSON), **ABDM Drug Registry** (CDCI flat files), and **Tenant-Scoped Hospital Formularies** (CSV/JSON) into a single governed **Gold v2 PostgreSQL** catalog.

---

## Documentation

- [Architecture & Diagrams](docs/ARCHITECTURE.md)
- [Engineering & Schema Decisions](docs/DECISIONS.md)
- [Replay & Rollback Runbook](docs/RUNBOOK_REPLAY_AND_ROLLBACK.md)

---

## Pipeline Overview

| Stage | Sources | Technology | Target |
| :--- | :--- | :--- | :--- |
| **Bronze** | Tata 1mg (`part_01`..`part_10`), ABDM `*Master.txt`, Hospital CSV/JSON | Cloudflare R2 (`abdm/raw/snapshots/<run_id>/`) + PostgreSQL `abdm.*` | Immutable raw snapshots + manifests |
| **Silver** | `bronze.*` | **`dlt`** (`merge` / `replace` + explicit column hints + quarantine + `max_error_rate` gate) | `pharma.*`, `silver_abdm.*`, `silver_hospital.*` |
| **Gold v2** | All 3 Silver schemas | SQL migrations (`0005`–`0015.sql`) + `gold/builders/build_tables_v2.py` | `gold.*` (canonical entities, crosswalk, RLS hospital tables, `pharma_api_ro`) |

---

## Quickstart

### 1. Apply Migrations
```powershell
cd "d:\web scraping\pharma-dagster-pipeline"
python -m gold.migrate --version all
```

### 2. Run Dagster Locally
```powershell
dagster dev
```

Available jobs:
- `bronze_cycle_job` / `bronze_job` / `silver_job` — Tata 1mg partitioned ingestion & `dlt` Silver
- `abdm_job` — ABDM R2 → `abdm.*` → `silver_abdm.*` (`dlt`)
- `hospital_job` — Tenant-scoped Hospital R2 → `silver_hospital.*` (`dlt`)
- `gold_job` / `gold_v2_job` — Gold v1 sync + unified Gold v2 sync (`gold_v2_catalog` + `gold_v2_quality_check`)

### 3. Operational Replay & Status CLI
```powershell
python -m gold.ops_replay status
python -m gold.ops_replay replay-abdm-silver
python -m gold.ops_replay replay-gold-v2
```

### 4. Run Unit & Scale Tests
```powershell
python -m pytest tests/unit/test_silver_normalize.py tests/unit/test_hospital_and_gold_v2.py tests/unit/test_scale_and_observability.py --noconftest -v
```
