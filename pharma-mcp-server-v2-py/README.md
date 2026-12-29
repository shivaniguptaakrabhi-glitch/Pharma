# Pharma Gold v2 Hardened MCP Server (`pharma-mcp-server-v2-py`)

Model Context Protocol (`mcp>=1.20.0`) server connecting cleanly and securely to **`pharma-rest-api-py`** (`/v1/...`) with short-lived M2M JWTs (or API keys / mTLS), fail-closed Streamable HTTP auth, DNS-rebinding protection, secret-redacted audit logs on `stderr`, and full clinical/pharmacy/terminology/hospital Gold v2 tooling.

## Security Highlights

1. **Zero-Leak Upstream Authentication (`PharmaRestApiClient`):**

   - Defaults to **short-lived HS256 JWT minting** (`PHARMA_API_AUTH_MODE=jwt`, `PHARMA_API_JWT_TTL_SEC=60`) with strict `iss`, `aud`, `tenant_id`, `sub`, `role="reader"`, and `scopes=["pharma:read"]`.
   - Also supports static Bearer tokens, `X-API-Key` + `X-Tenant-ID`, custom CA bundles, and mutual TLS (`PHARMA_API_CLIENT_CERT_PATH` / `PHARMA_API_CLIENT_KEY_PATH`).
   - Disables HTTP proxy inheritance by default (`trust_env=false`), disables credential-leaking redirects (`follow_redirects=false`), rejects non-loopback plain `http://` unless explicitly overridden, and redacts all sensitive headers/errors.

2. **Fail-Closed Inbound MCP HTTP Auth:**

   - Streamable HTTP enforces constant-time Bearer token OR HS256 JWT verification on `/mcp`, plus `TransportSecuritySettings` DNS-rebinding/origin checks and strict HTTP security headers (`nosniff`, `DENY`, `no-store`).

3. **Least-Privilege Governance Gating:**
    - Governance/audit tools stay disabled by default (`MCP_ENABLE_GOVERNANCE_TOOLS=false`).

## Quick Start

```powershell
cd "d:\web scraping\pharma-mcp-server-v2-py"
Copy-Item .env.example .env

# Option A: Stdio (for host app auto-spawn or MCP IDE clients)
python -m app.main

# Option B: Hardened Streamable HTTP
python -m app.main --http
```
