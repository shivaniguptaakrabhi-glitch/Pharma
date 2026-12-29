# Healthligence Pharma Platform

Unified Medicine Intelligence Platform combining the **Dagster + `dlt` Data Pipeline (`Pharma-dagster`)**, **PostgreSQL Gold v2**, **Medicine Intelligence Core**, **FastAPI REST API**, **MCP Server**, and **Gemini/Claude AI Host**.

---

## Repository Components

| Directory | Purpose |
| :--- | :--- |
| [`Pharma-dagster/`](Pharma-dagster/README.md) | Dagster + `dlt` Bronze → Silver (`pharma.*`, `silver_abdm.*`, `silver_hospital.*`) → Gold v2 (`0005`–`0012.sql`) pipeline |
| [`pharma-intelligence-core/`](pharma-intelligence-core/README.md) | Shared search, clinical safety, relationship/substitute, trust/freshness, ABDM/Snowstorm hybrid, Redis cache, and security core |
| [`pharma-rest-api-py/`](pharma-rest-api-py/README.md) | Production FastAPI REST service (`/v1/...`, JWT/API-key auth, RBAC, rate-limiting, `/v1/metrics`) |
| [`pharma-mcp-server-v2-py/`](pharma-mcp-server-v2-py/README.md) | Hardened MCP Server (23 tools, 4 resources, `stdio` & JWT Streamable HTTP) |
| [`pharma-ai-host-v2-py/`](pharma-ai-host-v2-py/README.md) | Hardened Gemini AI Host & Chat UI (SQLite threads, `temperature=0.0`, UUID redaction, mandatory `Source Information` + `Confidence`) |

---

## Documentation (`docs/`)

- **[Pipeline & Intelligence Architecture](docs/PIPELINE_ARCHITECTURE.md)** — End-to-end architecture, sequence diagrams, and Medicine Intelligence Core modules
- **[Pharma-dagster Architecture](Pharma-dagster/docs/ARCHITECTURE.md)** & **[Decisions](Pharma-dagster/docs/DECISIONS.md)** — Dagster pipeline diagrams, `dlt` Silver schemas, Gold v2 + RLS, and engineering decisions
- **[Bronze-to-Gold Replay & Rollback Runbook](docs/RUNBOOK_REPLAY_AND_ROLLBACK.md)** — Operational replay, quarantine recovery, and rollback procedures
- **[Gemini & Claude MCP Setup Guide](docs/GEMINI_AND_CLAUDE_MCP_SETUP.md)** — Connecting external Gemini CLI and Claude MCP clients securely
- **[Pipeline Presentation](docs/PHARMA_PIPELINE_PRESENTATION.md)** — High-level overview

---

## Local Setup Order
1. Apply Gold v2 migrations: `cd Pharma-dagster; python -m gold.migrate --version all`
2. Install `pharma-intelligence-core`: `pip install -e ./pharma-intelligence-core`
3. Configure `.env` from `.env.example` in `pharma-rest-api-py/`, `pharma-mcp-server-v2-py/`, and `pharma-ai-host-v2-py/`.
4. Start Redis (`docker compose -f pharma-rest-api-py/docker-compose.redis.yml up -d`) or configure a Cloud `REDIS_URL`.
5. Start REST API (`cd pharma-rest-api-py; python -m app.main`) and AI Host (`cd pharma-ai-host-v2-py; python -m app.main`).
