# Healthligence Pharma — Pipeline & Intelligence Architecture

End-to-end system architecture covering the **Medicine Intelligence Core**, **REST API**, **MCP Server**, **Gemini/Claude Host**, and how they connect to the **Pharma-dagster** data pipeline.

*(For Dagster-specific Bronze → `dlt` Silver → Gold v2 pipeline details, see [Pharma-dagster Architecture](../Pharma-dagster/docs/ARCHITECTURE.md) and [Pharma-dagster Decisions](../Pharma-dagster/docs/DECISIONS.md).)*

---

## 1. End-to-End Architecture

```mermaid
flowchart TB
    subgraph Pipeline["Data Pipeline (Pharma-dagster)"]
        BR["Bronze (R2 + abdm.*)"]
        SL["Silver (dlt: pharma.*, silver_abdm.*, silver_hospital.*)"]
        GD["Gold v2 PostgreSQL (0005..0012.sql)"]
    end

    subgraph Intelligence["Medicine Intelligence Core (pharma-intelligence-core)"]
        SE["Search Engine (Exact ID -> Brand -> Generic -> Ingredient -> Alias -> Trigram)"]
        RE["Relationship Engine (Strict Clinical Drug / Same Ingredient & Form / Same Ingredients)"]
        CR["Clinical Rules Engine (Allergy, Pregnancy/Lactation, Renal/Hepatic, DDI)"]
        TF["Trust, Crosswalk & Freshness Engine (source_ids, confidence_score, freshness_status)"]
        SM["Hybrid External Clients (ABDM API + Self-Hosted Snowstorm)"]
    end

    subgraph Serving["Serving & AI Layer"]
        REST["pharma-rest-api-py (FastAPI: JWT, RBAC, Redis Cache, Rate Limit, /v1/metrics)"]
        MCP["pharma-mcp-server-v2-py (23 Tools, 4 Resources, stdio / JWT Streamable HTTP)"]
        HOST["pharma-ai-host-v2-py / Gemini / Claude (temp=0.0, UUID Redaction, Source Info + Confidence)"]
    end

    BR --> SL --> GD --> Intelligence
    SM -.->|"On-Demand Hybrid Lookup"| Intelligence
    Intelligence --> REST --> MCP --> HOST
```

---

## 2. Serving, Security & Provenance Sequence

```mermaid
sequenceDiagram
    participant User as Doctor / Client / UI
    participant Host as Gemini / Claude Host
    participant MCP as pharma-mcp-server-v2-py
    participant API as pharma-rest-api-py
    participant Core as pharma-intelligence-core
    participant DB as PostgreSQL Gold v2 + Redis

    User->>Host: Query medicine, safety, or substitutes
    Host->>MCP: Tool call (scrubbed stdio or HS256 JWT HTTP)
    MCP->>API: REST request (short-lived HS256 JWT + tenant_id)
    API->>Core: Rate-limited, validated request
    Core->>DB: Check Redis cache -> SET LOCAL app.current_tenant_id -> SQL
    DB-->>Core: Rows + source_ids (1mg_drug_..., SCTID, HOSP-...) + confidence_score
    Core-->>API: Trust-annotated JSON + p50/p95 metrics
    API-->>MCP: JSON response (Cache-Control: no-store)
    MCP-->>Host: Grounded tool output
    Host-->>User: Plain-text clinical answer + mandatory Source Information + Confidence
```

---

## 3. Medicine Intelligence Core Modules

1. **Search Engine (`search_engine.py`):** Two-stage `MATERIALIZED` candidate CTE over Gold v2 (`pg_trgm` GIN + exact ID/SCTID/GTIN/alias ranking) with dynamic multi-source filtering (`abdm`, `tata_1mg`, `hospital`, or combinations).
2. **Relationship & Substitute Engine (`relationship_engine.py`):** Resolves equivalents and cheaper/in-stock hospital substitutes under strict policies (`strict_clinical_drug`, `same_ingredient_and_form`, `same_ingredients`).
3. **Clinical Rules Engine (`clinical_rules.py`):** Checks prescription and multi-drug regimen safety against patient allergies, pregnancy/lactation/organ-impairment flags, duplicate active ingredients, and drug-drug/food interactions.
4. **Trust, Crosswalk & Freshness (`trust_freshness.py`):** Attaches `source_ids` (`tata_1mg_id`, `abdm_generic_sctid`, `abdm_brand_sctid`, `snomed_dose_form_sctid`, `hospital_local_drug_code`), `confidence_score`, and `freshness_status`.
5. **Security, Caching & Telemetry (`security.py`, `cache.py`, `metrics.py`):** HS256 JWT / constant-time API key auth, RBAC, tenant-fingerprinted Redis caching with O(1) epoch invalidation, non-superuser PostgreSQL RLS, and `p50`/`p95`/`zero_result_rate` alerts.
