# Pharma Gold v2 Gemini + MCP Host (`pharma-ai-host-v2-py`)

Hardened Host Application (Web UI, FastAPI `/v1/chat`, and interactive CLI) connecting **Google Gemini (`google-genai`)** to **`pharma-mcp-server-v2-py`** over scrubbed `stdio` or authenticated Streamable HTTP.

## Security Boundaries

1. **Subprocess Secret Isolation (`stdio`):** Uses an explicit allowlist env (`build_scrubbed_subprocess_env`) so `GEMINI_API_KEY`, `GOOGLE_API_KEY`, and `APP_API_KEYS` are **never passed** to the MCP server child process.
2. **Authenticated Streamable HTTP (`http`):** Supports short-lived HS256 JWTs (`MCP_HTTP_JWT_SECRET`) or constant-time Bearer tokens (`MCP_HTTP_AUTH_TOKEN`), disables redirects (`follow_redirects=false`), disables proxy sniffing on loopback, and supports custom CA bundles.
3. **Host API & Web UI Hardening:** Applies `nosniff`, `DENY`, `no-store`, `Referrer-Policy: no-referrer`, strict HTML `Content-Security-Policy`, fixed-window rate limiting, and `x-api-key` authentication.

## Quick Start

```powershell
# Terminal 1: Start Gold v2 REST API (pharma-rest-api-py)
cd "d:\web scraping\pharma-rest-api-py"
python -m app.main

# Terminal 2 (optional HTTP mode): Start hardened MCP v2 Server
cd "d:\web scraping\pharma-mcp-server-v2-py"
python -m app.main --http

# Terminal 3: Start Host Web UI & API (http://127.0.0.1:8081)
cd "d:\web scraping\pharma-ai-host-v2-py"
Copy-Item .env.example .env
# Edit .env with your GEMINI_API_KEY and matching PHARMA_API_* / MCP_HTTP_* credentials
python -m app.main

# Or CLI mode:
python -m app.cli --ask "Find in-stock substitutes for Dolo 650" --sources hospital --trace
```
