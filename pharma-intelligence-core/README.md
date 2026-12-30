# pharma-intelligence-core

Shared Medicine Intelligence Core powering `pharma-rest-api-py` and `pharma-mcp-server-v2-py`.

## Modules (`pharma_core/`)
- `search_engine.py` & `search_queries.py` — 3-step DB candidate search (`fn_search_candidate_presentations` → lightweight ranking → hydrated `api_medicines`) with multi-source filtering (`abdm`, `tata_1mg`, `hospital`).
- `provenance_queries.py` — Bounded (`LIMIT 10` per source, `hosp_links AS MATERIALIZED`) source provenance rollup and composition search.
- `relationship_engine.py` & `medicine_queries.py` — Substitute, typed relationship edges, and equivalent resolution (`strict_clinical_drug`, `same_ingredient_and_form`, `same_ingredients`).
- `clinical_rules.py` — Prescription and multi-drug regimen safety checks (allergies, pregnancy/lactation, renal/hepatic, duplicate salts, DDI).
- `trust_freshness.py` — Provenance (`source_ids`), `confidence_score`, `match_method`, and `freshness_status` annotation.
- `abdm_client.py`, `abdm_persistence.py` & `snowstorm_client.py` — Hybrid live ABDM Drug Registry client, isolated write-back persister (`AbdmLivePersister`), and self-hosted Snowstorm SNOMED CT client.
- `context.py`, `engine.py`, `security.py`, `cache.py`, `metrics.py` — Shared `CoreConfig`/`RequestContext`, HS256 JWT / constant-time API key auth, RBAC, PostgreSQL role/RLS verification, Redis O(1) epoch invalidation, and `p50`/`p95`/`zero_result_rate` telemetry.

## Install & Test
```powershell
pip install -e .
python -m pytest -v
```
