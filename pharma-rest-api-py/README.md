# Pharma Gold v2 REST API (`pharma-rest-api-py`)

Production FastAPI HTTP adapter backed by the standalone **`pharma-intelligence-core`** Python package (`d:\web scraping\pharma-intelligence-core`), **PostgreSQL 16 Gold v2 (`FORCE RLS`)**, **Redis caching & rate limiting**, and **Hybrid ABDM API fallback**.

## Architecture Highlights

1. **Decoupled Intelligence Core (`pharma-intelligence-core`):**
   - Pure Python domain package with zero FastAPI or MCP dependencies so REST API and future MCP Server share exact search, candidate resolution, nomenclature mapping, safety rules, Redis caching, and `FORCE RLS` logic.
   - **Query & Unit Normalization:** Extracts embedded strength (`0.5 g -> 500 mg`), dosage form hints, and SCTIDs from queries; scores exact/alias/`hospital_aliases`/`pg_trgm` fuzzy matches.
   - **Selective Database Scopes (`sources`):** Filter searches explicitly to `hospital`, `abdm`, `tata_1mg`, `abdm_live`, or any combination (e.g., `?sources=abdm,hospital`), strictly gated by tenant entitlements & `FORCE RLS`.
   - **Hybrid ABDM Fallback:** Searches local Gold v2 first; when `abdm` scope is requested and local results are empty, queries the live ABDM API via `httpx` under a single-flight Redis lock (with OAuth2 token caching and fail-safe degradation).
   - **Clinical Rules & Policy Engine:** Tiered equivalents vs. strength/form alternatives (`tenant_settings.candidate_matching_policy`), ABDM/SNOMED nomenclature mapping, and `POST /clinical/check-regimen` (duplicate salts + pairwise interactions + condition safety flags).

2. **PostgreSQL v2 `FORCE RLS` + Tenant-Isolated Redis Cache:**
   - Connects as non-superuser `pharma_api_ro` (`LOGIN NOSUPERUSER NOBYPASSRLS`, inheriting `app_reader` RLS policies with `default_transaction_read_only=on`), verified at startup. Optional live ABDM write-back (`AbdmLivePersister`) uses a separate `ABDM_WRITEBACK_DATABASE_URL` writer pool.
   - Transaction-local `app.current_tenant_id` & `app.current_user_subject`.
   - Every cached key is scoped by `tenant_id`, `tenant_epoch`, `catalog_epoch`, and `entitlement_fingerprint`, with TTL clamped to offer `fresh_until` and license/entitlement expiries, plus seamless fallback to PostgreSQL (`X-Cache: DEGRADED` or `BYPASS`).

## Local Setup

```powershell
# 1. Start local Redis
cd "d:\web scraping\pharma-rest-api-py"
docker compose -f docker-compose.redis.yml up -d

# 2. (Optional when creating a dedicated venv) Install core package + API deps
pip install -r requirements.txt

# 3. Copy .env.example -> .env and start API
python -m app.main
```

## Key Endpoints

| Method | Path | Role | Purpose |
|---|---|---|---|
| `GET` | `/health`, `/ready` | Public | Liveness & DB/Redis/ABDM readiness probe |
| `GET` | `/stats`, `/migrations`, `/metrics` | `reader` / `analyst` | Tenant-visible catalog counts, migration history & operational telemetry |
| `GET` | `/medicines`, `/medicines/search` | `reader` | Ranked exact/GTIN/alias/fuzzy search + `?sources=...` + `&include_abdm_live=true` |
| `GET` | `/medicines/autocomplete` | `reader` | Fast hospital-formulary-prioritized prescribing typeahead |
| `GET` | `/medicines/{id}/substitutes`, `POST /medicines/substitutes/batch` | `reader` | Generic equivalents & pack substitutes with stock and unit savings |
| `GET` | `/clinical-drugs`, `/clinical-drugs/{id}`, `/clinical-drugs/{id}/presentations` | `reader` | Generic drug search, full monograph, routes, safety, and commercial packs |
| `POST` | `/medicines/search-by-composition` | `reader` | Multi-ingredient + strength composition match across sources |
| `GET` | `/medicines/updated-since` | `reader` | Incremental delta feed |
| `POST` | `/medicines/batch` | `reader` | Batch lookup (`<= 100` presentation/legacy IDs) |
| `GET` | `/medicines/{id}` | `reader` | Presentation detail (`UUID`/`legacy_id`/`gtin_ean`/`merged_into_id` redirect) + routes + sources + formulary overlay |
| `GET` | `/medicines/{id}/candidates` | `reader` | Tiered exact equivalents, strength alternatives & form variants (`?policy=...`) |
| `GET` | `/medicines/{id}/sources` | `reader` | Entitled commercial offers, active crosswalks & hospital formulary links |
| `GET` | `/medicines/{id}/relationships` | `reader` | Typed directional edges (`BRAND_OF`, `PACK_VARIANT_OF`, `SAME_CLINICAL_COMPOSITION`, `STRENGTH_VARIANT_OF`, `DOSAGE_FORM_VARIANT_OF`, `BRAND_FAMILY_SIBLING`) |
| `GET` | `/medicines/{id}/nomenclature` | `reader` | Crosswalk & ABDM/SNOMED nomenclature mapping (`?include_abdm_live=true`) |
| `GET` | `/medicines/{id}/(ingredients\|uses\|warnings\|side-effects\|drug-interactions\|food-interactions\|safety\|images)` | `reader` | Child evidence rows |
| `POST` | `/clinical/check-regimen`, `/clinical/check-prescription` | `reader` | Multi-medicine duplicate salts, allergy checks, DDIs (FK + text), ingredient advisories, & stock readiness |
| `GET` | `/ingredients`, `/ingredients/{id}`, `/ingredients/{id}/safety-advice`, `/ingredients/{id}/medicines` | `reader` | Ingredient chemical/safety profiles & mg-normalized strength search (`?sources=...`) |
| `GET` | `/dose-forms`, `/routes`, `/brand-families`, `/brand-families/{id}/medicines`, `/sources` | `reader` | SNOMED-governed reference tables, brand families, and entitled sources |
| `GET` | `/terminology/snomed/{sctid}`, `/terminology/crosswalks` | `reader` / `analyst` | Unified SNOMED CT / ABDM SCTID resolver & crosswalk review queue |
| `GET` | `/interactions/(ingredients\|drugs\|safety)` | `reader` | Pairwise & safety lookups |
| `GET` | `/parties`, `/parties/{name}/medicines` | `reader` | Manufacturer / marketer search (`?sources=...`) |
| `GET` | `/hospital/formulary`, `/hospital/formulary/{id}`, `/hospital/formulary/alerts/stock`, `/hospital/aliases`, `/hospital/settings` | `reader` / `analyst` | Tenant-isolated hospital formulary, low-stock alerts, aliases & tenant policies |
| `GET` | `/audit/events`, `/audit/medicine-changes`, `/audit/crosswalks` | `analyst` | Tenant-isolated compliance & provenance audit logs |
| `POST` | `/cache/invalidate` | `admin` | O(1) epoch bump (`catalog` / `tenant` / `source`) |

All authenticated and health endpoints are also mounted under `/v1` (e.g., `/v1/medicines/search`, `/v1/medicines/{id}/sources`, `/v1/medicines/{id}/relationships`, `/v1/metrics`).

## Tests

```powershell
python -m pytest -v
```
