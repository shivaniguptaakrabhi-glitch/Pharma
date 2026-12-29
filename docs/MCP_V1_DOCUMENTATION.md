# Pharma Gold MCP Server — Architecture, Capabilities & Operations Guide

**Package:** `pharma-mcp-server-py`  
**Protocol:** Model Context Protocol (MCP v2 via Python SDK `mcp>=2.3.0`)  
**Upstream Service:** `pharma.v1.MedicineCatalogService` (`pharma-grpc-api-py`) backed by the normalized PostgreSQL **Gold** warehouse (`gold.medicines`, 9 normalized child tables, `gold.api_medicines`, and `gold.medicine_substitutes`).

---

## 1. What the MCP Server Does (and Why It Sits in Front of gRPC)

An AI assistant (IDE agent, e-pharmacy chatbot, pharmacist copilot, or automation workflow) needs to search medicines, compare prices across brands, verify active ingredients, and check organ/drug/food safety advisories.

Instead of giving an LLM direct SQL access to PostgreSQL:

1. The **Gold PostgreSQL warehouse** stores verified, deduplicated pharmaceutical data.
2. The **gRPC API** (`pharma-grpc-api-py`) enforces authentication (`x-api-key` / HS256 JWT), 3-tier RBAC (`reader`, `analyst`, `admin`), per-caller rate limiting (`RESOURCE_EXHAUSTED`), Pydantic input validation, request deadlines (`DEADLINE_EXCEEDED`), and read-only parameterized SQL (`default_transaction_read_only=on`).
3. This **MCP server** (`pharma-mcp-server-py`) wraps those gRPC RPCs into **AI-friendly Tools, Resources, and Prompts** plus higher-level **recommendation logic** (unit-price savings percentages, out-of-stock filtering, strength-sorted ingredient discovery, and concurrent 3-way safety lookups).

```mermaid
flowchart LR
    AI["AI Client / IDE / Inspector"] <-->|"stdio JSON-RPC\nor Streamable HTTP (/mcp)"| HTTP["MCPServer v2 + HTTP Security\n(Host/Origin + Optional Bearer Token)"]
    HTTP --> TOOLS["9 Read-Only Tools\n1 Resource · 2 Prompts"]
    TOOLS --> REC["Recommendation & Scoring Layer\n(Savings %, Stock Filter, Potency Sort)"]
    REC --> GRPC["PharmaGrpcClient\n(Keepalive, TLS, Transient Retry, x-api-key / JWT)"]
    GRPC -->|"gRPC/HTTP2"| API["pharma-grpc-api-py\n(Auth · RBAC · Rate Limit · Validation)"]
    API -->|"Read-Only SQL"| DB[("PostgreSQL Gold Schema\n10 Tables + API Views")]
```

---

## 2. Transports & Endpoints

[`app/main.py`](../app/main.py) supports two runtime transports configured via `MCP_TRANSPORT` or CLI flags:

| Mode | Command | Endpoint / Channel | Intended Use |
| :--- | :--- | :--- | :--- |
| **`stdio`** *(default)* | `.venv\Scripts\python.exe -m app.main` | JSON-RPC over `stdin`/`stdout` (logs strictly to `stderr`) | Local IDE integration (Antigravity, Cursor, Claude Desktop, MCP Inspector) |
| **`streamable-http`** | `.venv\Scripts\python.exe -m app.main --http` | `POST /mcp` (`MCP_HTTP_PATH`), `GET /health` | Shared staging/production deployment, curl/PowerShell/Postman testing |

### HTTP Operational Routes
Registered in [`app/mcp_server.py`](../app/mcp_server.py):

- **`GET /health`** — Lightweight liveness/readiness response returning `200 OK`:

```json
{
  "status": "ok",
  "server": "pharma-catalog-mcp",
  "version": "2.0.0",
  "transport": "streamable-http",
  "grpc_target": "127.0.0.1:50051"
}
```

- **`GET /health?deep=true`** — Pings upstream gRPC `CheckHealth` (which executes `SELECT 1` on PostgreSQL). Returns `200 OK` with `"upstream"` payload when healthy, or **`503 Service Unavailable`** with `"status": "degraded"` and `"upstream_code"` if gRPC/DB is unreachable.

---

## 3. Everything Done Through MCP (Complete Capability Inventory)

All 9 tools are declared **read-only**, **idempotent**, **non-destructive**, and **closed-world** (`ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)`) with `structured_output=True` (returning both human-readable JSON `TextContent` and machine-parseable `structuredContent`).

### A. Tools (9 Total)

#### 1. `search_medicines` — Fuzzy Catalog Search & Pagination
- **Upstream RPC:** `SearchMedicines`
- **What it does:** Searches medicine brand names, generic names, and salt compositions using PostgreSQL `pg_trgm` trigram similarity (`%`) plus literal-escaped `ILIKE`, ordered by relevance when `q` is given, or alphabetically when browsing.
- **Parameters:**
  - `q` (`str | None`, max 200): Brand, generic, or salt search query (e.g., `"Augmentin"`, `"Paracetamol"`).
  - `medicine_type` (`str | None`, max 50): Filter e.g. `"rx"` or `"otc"`.
  - `availability_status` (`str | None`, max 50): Filter e.g. `"in_stock"` or `"sold_out"`.
  - `prescription_required` (`bool | None`): `true` for prescription-only, `false` for OTC.
  - `limit` (`int`, `1..100`, default `15`) & `offset` (`int`, `>=0`, default `0`).
  - `cursor` (`str | None`, max 512): Opaque keyset pagination cursor (used when `q` is omitted).

#### 2. `get_medicine_details` — Full Clinical Profile Lookup
- **Upstream RPCs:** `GetMedicineById` or `GetMedicineByUuid`
- **What it does:** Fetches the complete Gold record from `gold.api_medicines` for a single medicine, including composition, dosage form, mechanism of action, introduction, benefits, warnings, side effects, safety advisories, drug interactions, food interactions, manufacturer/marketer, and CDN/storage image URLs.
- **Parameters:** `medicine_id` (`str | None`, max 200) or `medicine_uuid` (`str | None`). Raises `ToolError` if neither is provided.

#### 3. `batch_get_medicines` — Multi-Product Fetch
- **Upstream RPC:** `BatchGetMedicines`
- **What it does:** Deduplicates input lists and fetches up to **100** full medicine records in one gRPC round trip, returning `items` plus `not_found_ids` for any missing IDs/UUIDs. Used when comparing multiple search hits at once without making N serial calls.
- **Parameters:** `medicine_ids` (`list[str] | None`), `medicine_uuids` (`list[str] | None`) — total combined IDs must be `1..100`.

#### 4. `recommend_substitutes` — Same-Salt Cheaper Alternative Engine
- **Upstream RPCs:** `GetMedicineById` (when `medicine_id` is passed) + `GetSubstitutes` (reads `gold.medicine_substitutes`)
- **What it does:**
  1. Resolves the reference medicine's `salt_composition` and baseline `price_per_unit`.
  2. Fetches up to `min(100, max(limit * 3, 25))` same-salt candidates.
  3. Runs [`enrich_substitute_recommendations`](../app/recommendations.py) to exclude the reference item itself, filter stock/prescription/price caps, compute unit savings (`savings_per_unit`, `savings_percent`), generate a human-readable `recommendation_reason`, and rank cheapest unit price first.
- **Parameters:**
  - `medicine_id` (`str | None`, max 200) or `salt_composition` (`str | None`, max 500)
  - `in_stock_only` (`bool`, default `true`)
  - `prescription_required` (`bool | None`)
  - `max_price_per_unit` (`float | None`, `> 0`)
  - `limit` (`int`, `1..50`, default `10`)
- **Output:** `{ reference_medicine, salt_composition, cheaper_count, recommendations }`.

#### 5. `recommend_by_ingredient` — Cross-Unit Strength & Potency Discovery
- **Upstream RPC:** `SearchMedicinesByIngredient`
- **What it does:** Queries normalized `gold.medicine_ingredients` rows by active ingredient name/slug with unit-normalized mass conversion (`kg`/`g`/`gm`/`mg`/`mcg` scaled automatically to `strength_mg` on the gRPC backend so `lt_strength="0.5", unit="g"` correctly finds `< 500mg` products), then ranks matches via [`rank_ingredient_matches`](../app/recommendations.py).
- **Parameters:**
  - `ingredient_name` (`str`, required, `1..200`)
  - `strength`, `min_strength`, `max_strength`, `lt_strength`, `gt_strength` (`str | None`)
  - `unit` (`str | None`, max 40, e.g., `"mg"`, `"g"`, `"mcg"`, `"iu"`, `"ml"`)
  - `in_stock_only` (`bool`, default `false`)
  - `sort_by`: `"cheapest_unit"` *(default)* | `"highest_strength"` | `"lowest_strength"` | `"name"`
  - `limit` (`int`, `1..100`, default `20`), `offset` (`int`, `>=0`, default `0`)

#### 6. `get_medicine_section` — Paginated Sub-Table Inspection
- **Upstream RPCs:** `GetMedicineIngredients`, `GetMedicineUses`, `GetMedicineWarnings`, `GetMedicineSideEffects`, `GetMedicineDrugInteractions`, `GetMedicineFoodInteractions`, `GetMedicineSafety`, `GetMedicineImages`, `GetMedicineParties`
- **What it does:** Fetches a single normalized child collection with pagination (`limit` `1..100`, default `50`; `offset >= 0`) instead of downloading the entire medicine blob.
- **Parameters:**
  - `medicine_id` (`str`, required, `1..200`)
  - `section`: `"ingredients"` | `"uses"` | `"warnings"` | `"side_effects"` | `"drug_interactions"` | `"food_interactions"` | `"safety"` | `"images"` | `"parties"`
  - `interaction_type` (`str | None`, max 200) — optional filter when `section="safety"` (e.g., `"Alcohol"`, `"Pregnancy"`, `"Kidney"`).

#### 7. `check_interactions_and_safety` — Concurrent Clinical Safety & Interaction Checker
- **Upstream RPCs:**
  - **Per-medicine mode** (`medicine_id` provided): Concurrently calls `GetMedicineDrugInteractions`, `GetMedicineFoodInteractions`, and `GetMedicineSafety` in parallel using `anyio.create_task_group()`, cutting round-trip wait time and returning `{ mode: "per_medicine", medicine_id, drug_interactions, food_interactions, safety_interactions }`.
  - **Catalog drug-search mode** (`interacting_drug` or `severity` provided): Calls `SearchDrugInteractions` across the catalog (`mode: "catalog_drug_search"`).
  - **Catalog organ/condition safety mode** (fallback / `safety_type` / `safety_status`): Calls `SearchSafetyInteractions` across the catalog (`mode: "catalog_safety_search"`).
- **Parameters:** `medicine_id`, `interacting_drug`, `severity`, `safety_type`, `safety_status`, `limit` (`1..100`, default `25`), `offset` (`>=0`, default `0`).

#### 8. `browse_catalog_entities` — Taxonomy & Manufacturer Explorer
- **Upstream RPCs:** `ListIngredients`, `ListTherapeuticClasses`, `ListParties`, `SearchMedicinesByParty`
- **What it does:** Lets an AI agent browse the catalog by entity groups:
  - `entity_type="ingredients"`: Top active ingredients ranked by medicine count (`q` filter supported).
  - `entity_type="therapeutic_classes"`: Therapeutic classes & drug categories with product counts.
  - `entity_type="parties"`: Manufacturers and marketers (`party_role`: `"manufacturer"` | `"marketer"`).
  - `entity_type="medicines_by_party"`: Products belonging to a company (`party_name` or `q` required).
- **Parameters:** `entity_type`, `q`, `party_name`, `party_role`, `limit` (`1..100`, default `25`), `offset` (`>=0`, default `0`).

#### 9. `check_api_health` — Upstream Connectivity & Warehouse Stats
- **Upstream RPCs:** `CheckHealth` (always) and optionally `GetStats`
- **What it does:** Checks live gRPC API & PostgreSQL connectivity. When `include_stats=True`, also fetches `GetStats` (requires upstream credentials with **`admin` role + `warehouse:stats` scope**; returns a clean `ToolError` if the MCP server only holds a `reader` key).

---

### B. MCP Resource (1 URI Template)

- **URI:** `pharma://medicine/{medicine_id}` (`name="medicine-profile"`, `mime_type="application/json"`)
- **Behavior:** Reads the complete normalized Gold JSON profile via `GetMedicineById`. Maps upstream gRPC failures to MCP `ResourceError`.

---

### C. MCP Prompts (2 Guided Workflows)

1. **`recommend-cheaper-substitute`** (`medicine_name_or_id: str`)  
   Guides the assistant to resolve a brand via `search_medicines` → find in-stock savings via `recommend_substitutes` → review safety warnings via `check_interactions_and_safety`.
2. **`safety-check`** (`medicine_id: str`)  
   Guides the assistant to pull the full clinical profile via `get_medicine_details` → concurrently gather drug/food/organ interactions via `check_interactions_and_safety` → summarize `UNSAFE`/`CAUTION` advisories and severe interactions clearly.

---

## 4. Recommendation Logic Details

Located in [`app/recommendations.py`](../app/recommendations.py):

- **Availability Check (`is_available_status`):** Treats `"sold_out"`, `"out_of_stock"`, `"unavailable"`, and `"discontinued"` (case-insensitive) as out of stock. Missing/null status defaults to available.
- **Substitute Savings (`enrich_substitute_recommendations`):**
  - Excludes the reference `medicine_id`.
  - Applies `in_stock_only`, optional `prescription_required`, and optional `max_price_per_unit` filters.
  - Compares each candidate's `price_per_unit` against the reference medicine's `price_per_unit`, computing `savings_per_unit` (2 decimals), `savings_percent` (1 decimal), and `cheaper_count`.
  - Sorts by lowest `price_per_unit`, then lowest `mrp`, then alphabetically by `medicine_name`.
- **Ingredient Ranking (`rank_ingredient_matches`):**
  - Optionally filters to in-stock items.
  - Sorts by `"cheapest_unit"` (`price_per_unit` then `mrp`), `"highest_strength"` (`strength_mg` desc), `"lowest_strength"` (`strength_mg` asc), or `"name"`.

---

## 5. Production Security & Reliability Controls

| Control | Implementation | Where |
| :--- | :--- | :--- |
| **Fail-closed tool & resource errors** | Catches `UpstreamGrpcError` and validation `ValueError`, raising MCP `ToolError` / `ResourceError` without crashing the server or leaking stack traces | [`_run_grpc` & `read_medicine_resource`](../app/mcp_server.py) |
| **Upstream gRPC auth** | Sends `x-request-id` + `Authorization: Bearer <jwt>` or `x-api-key` metadata on authenticated RPCs | [`PharmaGrpcClient._metadata`](../app/grpc_client.py) |
| **gRPC keepalive & TLS** | Configures HTTP/2 keepalive (`30s` / `10s`), `16 MiB` message cap, proxy toggle, and optional TLS + custom CA (`PHARMA_GRPC_CA_CERT_PATH`) | [`PharmaGrpcClient.__init__`](../app/grpc_client.py) |
| **Transient retry safety** | Retries only `StatusCode.UNAVAILABLE` up to `PHARMA_GRPC_RETRY_ATTEMPTS` (default `1`) with short backoff; never retries `UNAUTHENTICATED`, `NOT_FOUND`, `PERMISSION_DENIED`, or `INVALID_ARGUMENT` | [`PharmaGrpcClient._invoke`](../app/grpc_client.py) |
| **DNS rebinding protection** | Validates HTTP `Host` and `Origin` headers via `TransportSecuritySettings` when serving Streamable HTTP | [`create_http_app`](../app/mcp_server.py) |
| **Optional HTTP Bearer auth** | Constant-time `hmac.compare_digest` check on `MCP_HTTP_PATH` (`/mcp`) when `MCP_HTTP_AUTH_TOKEN` is set (keeps `/health` open for probes) | [`_BearerAuthMiddleware`](../app/mcp_server.py) |
| **Clean `stdio` / JSON audit logs** | Structured JSON tool logs (`ts`, `level`, `tool`, `status`, `duration_ms`, `grpc_code`) always write to `sys.stderr`, preserving `stdout` strictly for MCP JSON-RPC | [`mcp_audit_logger`](../app/mcp_server.py) |

---

## 6. Project Code Map

```text
pharma-mcp-server-py/
├── proto/pharma.proto                  # Shared gRPC service contract (pharma.v1)
├── app/
│   ├── main.py                         # CLI entrypoint (stdio | --http Streamable HTTP + startup checks)
│   ├── config.py                       # Validated env config (McpServerConfig, load_config)
│   ├── grpc_client.py                  # PharmaGrpcClient + UpstreamGrpcError + transient retry
│   ├── recommendations.py              # Substitute savings scoring & ingredient potency ranking
│   ├── mcp_server.py                   # MCPServer v2: 9 tools, 1 resource, 2 prompts, /health, HTTP auth
│   └── generated/                      # Protoc-generated pharma_pb2.py & pharma_pb2_grpc.py
├── docs/
│   └── MCP_DOCUMENTATION.md            # This document
├── tests/
│   ├── test_recommendations.py         # Unit tests for config, stock helpers, savings & ranking
│   ├── test_mcp_integration.py         # End-to-end live gRPC -> MCPServer tests (9 tools/resource/prompts)
│   └── test_http_and_resilience.py     # HTTP /health, DNS rebinding (421), Bearer auth (401), retry tests
├── .env.example                        # Environment variable template
├── pytest.ini                          # Strict pytest-asyncio loop scope config
└── requirements.txt                    # mcp>=2.3.0, grpcio, pydantic, python-dotenv, pytest
```

---

## 7. Environment Configuration Reference (`.env`)

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `PHARMA_GRPC_TARGET` | `127.0.0.1:50051` | Host:port of `pharma-grpc-api-py` |
| `PHARMA_GRPC_API_KEY` | *(empty)* | Upstream `x-api-key` (least-privilege `reader` key recommended for normal MCP traffic) |
| `PHARMA_GRPC_BEARER_TOKEN` | *(empty)* | Upstream HS256 JWT (alias: `PHARMA_GRPC_JWT`; overrides API key if set) |
| `PHARMA_GRPC_TIMEOUT_MS` | `10000` | Per-RPC deadline (`500..120000` ms) |
| `PHARMA_GRPC_RETRY_ATTEMPTS` | `1` | Retries on transient `UNAVAILABLE` (`0..3`) |
| `PHARMA_GRPC_TLS` | `false` | Enable TLS channel to upstream gRPC |
| `PHARMA_GRPC_CA_CERT_PATH` | *(empty)* | Optional PEM root CA file path for private TLS |
| `PHARMA_GRPC_ENABLE_PROXY` | `false` | Bypass corporate HTTP proxy for local gRPC when `false` |
| `GRPC_MAX_MESSAGE_BYTES` | `16777216` | Max gRPC send/receive payload size (16 MiB) |
| `MCP_TRANSPORT` | `stdio` | `stdio` or `streamable-http` (`http` alias accepted) |
| `MCP_HTTP_HOST` | `127.0.0.1` | Bind host for `--http` |
| `MCP_HTTP_PORT` | `3000` | Bind port for `--http` |
| `MCP_HTTP_PATH` | `/mcp` | Streamable HTTP JSON-RPC endpoint path |
| `MCP_STATELESS_HTTP` | `true` | Stateless sessionless HTTP mode for easy scaling |
| `MCP_ALLOWED_HOSTS` | `localhost,127.0.0.1,[::1],localhost:*,127.0.0.1:*,[::1]:*` | DNS rebinding allowlist for `Host` header |
| `MCP_ALLOWED_ORIGINS` | `http://localhost:*,http://127.0.0.1:*,http://[::1]:*` | Allowlist for `Origin` header |
| `MCP_HTTP_AUTH_TOKEN` | *(empty)* | Optional Bearer token required on `POST /mcp` |
| `MCP_SERVER_NAME` | `pharma-catalog-mcp` | Advertised MCP server name |
| `MCP_SERVER_VERSION` | `2.0.0` | Advertised MCP server version |

---

## 8. Running & Verifying

```powershell
# 1. Verify MCP test suite (9 tests covering tools, HTTP security, auth, and retries)
cd "d:\web scraping\pharma-mcp-server-py"
.\.venv\Scripts\pytest.exe -v

# 2. Start upstream gRPC API (requires DATABASE_URL in pharma-grpc-api-py\.env)
cd "d:\web scraping\pharma-grpc-api-py"
.\.venv\Scripts\python.exe -m app.server

# 3. Run MCP Server (choose one)
cd "d:\web scraping\pharma-mcp-server-py"
.\.venv\Scripts\python.exe -m app.main           # stdio (for IDE / desktop MCP hosts)
.\.venv\Scripts\python.exe -m app.main --http    # Streamable HTTP at http://127.0.0.1:3000/mcp
```
