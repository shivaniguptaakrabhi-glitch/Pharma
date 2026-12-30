# Pharma Gold v2 — Bronze-to-Gold Replay & Rollback Runbook

This runbook covers deterministic replay, quarantine recovery, and rollback procedures for the unified **Tata 1mg + ABDM + Hospital** pipeline (`pharma-dagster-pipeline`).

---

## 1. Check Pipeline Health, Auto-Link Rate & Alerts

```powershell
cd "d:\web scraping\pharma-dagster-pipeline"
python -m gold.ops_replay status
```

Inspect:
- `metrics.auto_link_rate` (alert triggers if `< 0.30` when 1mg items exist)
- `metrics.orphan_crosswalks` (must be `0`)
- `metrics.alerts`

In `pharma-rest-api-py`, check live search telemetry (`p50`, `p95`, `zero_result_rate`, `alerts`) via:
```text
GET /v1/metrics   (analyst/admin JWT)
```

---

## 2. Deterministic Bronze → Silver → Gold Replay

Because Bronze snapshots in R2 (`partitions/part_XX.json`, immutable `abdm/raw/snapshots/<run_id>/` + `manifest.json` alongside latest `abdm/raw/`, `hospital/raw/<tenant>/`) are preserved and Silver/Gold loads are hash-guarded and idempotent:

### A. Replay a Tata 1mg Shard
1. In Dagster UI, materialize `silver_postgres_medicines` for the affected partition (`part_01`..`part_10`).
2. `gold_automation_sensor` automatically triggers `gold_medicines` → `gold_child_tables` → `gold_v2_catalog`.
3. If a shard is stuck in pending recovery, inspect `silver/recovery.py` (`list_pending_sources`, `recover_pending_source`).

### B. Replay ABDM Silver → Gold v2
```powershell
python -m gold.ops_replay replay-abdm-silver
python -m gold.ops_replay replay-gold-v2
```

### C. Replay a Hospital Tenant Formulary
```powershell
python -m gold.ops_replay replay-hospital-silver `
  --file-path "path\to\hospital_a.csv" `
  --tenant-id "11111111-1111-1111-1111-111111111111" `
  --tenant-code "hospital-a" `
  --tenant-name "Hospital A Demo"
python -m gold.ops_replay replay-gold-v2
```

---

## 3. Quarantine Handling
When `max_error_rate` (default `0.05`) trips, **no business tables are committed** (`SilverQualityGateError` fails fast).
- Inspect rejected rows in:
  - `pharma.quarantine_medicines` (Tata 1mg)
  - `silver_abdm.abdm_quarantine` (ABDM)
  - `silver_hospital.hospital_quarantine` (Hospital)
- Fix the upstream parser/data issue and replay the step above.

---

## 4. Rollback & Cache Invalidation
1. **Database Backup Before Schema Upgrades:** Always take a `pg_dump` snapshot before applying new SQL migrations.
2. **Soft-Deactivate Bad Crosswalks (Never Hard-Delete):** Use `PATCH /v1/governance/crosswalks/{id}` (`analyst`/`admin`) or restore the pre-migration `pg_dump` if a release must be reverted.
3. **Flush Stale API Cache After Replay/Rollback:**
   ```text
   POST /v1/cache/invalidate  {"scope": "global"}   (admin JWT)
   ```

4. **ABDM Live Write-Back Isolation:** When live ABDM persistence is enabled (`ABDM_WRITEBACK_DATABASE_URL` + `ABDM_WRITEBACK_ENABLED=true`, `ABDM_LIVE_AUTO_APPROVE=false` by default), writes run through an isolated writer pool (`AbdmLivePersister`), keeping `pharma_api_ro` (`default_transaction_read_only=on`) strictly read-only.
