# Connecting `pharma-mcp-server-v2-py` to Gemini & Claude (Production Guide)

This guide shows how to connect **Gemini** (Gemini CLI / Gemini MCP clients) and **Claude** (Claude Desktop / Claude Code / Anthropic MCP) directly to `pharma-mcp-server-v2-py` while enforcing zero-hallucination clinical grounding and mandatory `Source Information`.

---

## 1. Built-in Anti-Hallucination & Provenance Enforcement

`pharma-mcp-server-v2-py` embeds strict clinical norms directly in its MCP `FastMCP(..., instructions=...)` handshake ([app/mcp_server.py](app/mcp_server.py)):
- Never fabricate drug ingredients, dosages, warnings, prices, or IDs from memory.
- Always call MCP tools first; fail closed if an upstream error or empty match occurs.
- Never print internal PostgreSQL UUIDs in user-facing responses.
- Always end every clinical/medicine reply with a `Source Information` section (`1mg`, `ABDM`, `SNOMED CT`, `Hospital`).

---

## 2. Production Connection: Streamable HTTP (HTTPS + JWT)

Run the REST API (`pharma-rest-api-py`) and MCP Server (`pharma-mcp-server-v2-py` with `MCP_TRANSPORT=http`) behind TLS/HTTPS:

```powershell
# Terminal 1: REST API
cd "d:\web scraping\pharma-rest-api-py"
python -m app.main

# Terminal 2: MCP Server (Streamable HTTP + JWT)
cd "d:\web scraping\pharma-mcp-server-v2-py"
$env:MCP_TRANSPORT = "http"
$env:MCP_HTTP_HOST = "127.0.0.1"
$env:MCP_HTTP_PORT = "3001"
python -m app.main
```

### A. Gemini CLI (`~/.gemini/settings.json`)

Add `pharma-gold-v2` under `mcpServers`:

```json
{
  "mcpServers": {
    "pharma-gold-v2": {
      "httpUrl": "https://your-mcp-domain.example.com/mcp",
      "headers": {
        "Authorization": "Bearer ${PHARMA_MCP_JWT_TOKEN}"
      },
      "timeout": 30000
    }
  }
}
```

For local testing over `stdio` (without exposing an HTTP port):

```json
{
  "mcpServers": {
    "pharma-gold-v2": {
      "command": "C:\\Users\\HP\\AppData\\Local\\Programs\\Python\\Python311\\python.exe",
      "args": ["-m", "app.main"],
      "cwd": "d:\\web scraping\\pharma-mcp-server-v2-py",
      "env": {
        "MCP_TRANSPORT": "stdio",
        "PHARMA_API_BASE_URL": "http://127.0.0.1:8000/v1",
        "PHARMA_API_JWT_SECRET": "<YOUR_JWT_SECRET>",
        "PHARMA_API_TENANT_ID": "11111111-1111-1111-1111-111111111111"
      }
    }
  }
}
```

### B. Claude Desktop / Claude Code (`claude_desktop_config.json` / `.mcp.json`)

```json
{
  "mcpServers": {
    "pharma-gold-v2": {
      "type": "http",
      "url": "https://your-mcp-domain.example.com/mcp",
      "headers": {
        "Authorization": "Bearer ${PHARMA_MCP_JWT_TOKEN}"
      }
    }
  }
}
```

---

## 3. Production Checklist for Chatbot Deployments
1. **Temperature `0.0`**: Set `GEMINI_TEMPERATURE=0.0` (default in `pharma-ai-host-v2-py`) so the model never improvises clinical data.
2. **Short-Lived JWTs & TLS**: Use HTTPS + short-lived HS256 JWTs (`MCP_HTTP_JWT_SECRET`) in production; never put `JWT_SECRET` or `GEMINI_API_KEY` in browser code.
3. **Host Guardrails**: When using `pharma-ai-host-v2-py`, `_enforce_grounding_and_provenance()` automatically redacts any leaked UUIDs and appends verified `Source Information` from `call_tool()` outputs if omitted by the model.
