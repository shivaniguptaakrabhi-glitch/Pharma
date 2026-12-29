# pharma-intelligence-core

Shared Medicine Intelligence Core powering `pharma-rest-api-py` and `pharma-mcp-server-v2-py`.

## Modules (`pharma_core/`)
- `search_engine.py` — Two-stage candidate ranking (exact ID/SCTID/GTIN/alias → trigram fuzzy) with multi-source filtering (`abdm`, `tata_1mg`, `hospital`).
- `relationship_engine.py` — Substitute and equivalent resolution (`strict_clinical_drug`, `same_ingredient_and_form`, `same_ingredients`).
- `clinical_rules.py` — Prescription and multi-drug regimen safety checks (allergies, pregnancy/lactation, renal/hepatic, duplicate salts, DDI).
- `trust_freshness.py` — Provenance (`source_ids`), `confidence_score`, and `freshness_status` annotation.
- `abdm_client.py` & `snowstorm_client.py` — Hybrid live ABDM Drug Registry and self-hosted Snowstorm SNOMED CT clients.
- `security.py`, `cache.py`, `metrics.py` — HS256 JWT / constant-time API key auth, RBAC, Redis O(1) epoch invalidation, and `p50`/`p95`/`zero_result_rate` telemetry.

## Install & Test
```powershell
pip install -e .
python -m pytest -v
```
