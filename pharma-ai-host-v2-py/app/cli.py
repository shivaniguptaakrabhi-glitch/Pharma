"""Interactive & one-shot CLI for chatting with Pharma Gold v2 via Gemini + Hardened MCP."""

from __future__ import annotations

import argparse
import asyncio
import sys

from app.agent import PharmaAssistantAgent
from app.config import load_config
from app.mcp_bridge import McpToolBridge
from app.session_store import SessionStore


async def _run_cli(ask: str | None, show_trace: bool, sources: list[str] | None) -> int:
    cfg = load_config()
    if not cfg.gemini_api_key:
        print("Error: GEMINI_API_KEY is not set in pharma-ai-host-v2-py/.env.", file=sys.stderr)
        return 1

    bridge = McpToolBridge(cfg)
    sessions = SessionStore(ttl_sec=cfg.session_ttl_sec, max_messages=cfg.session_max_messages)
    agent = PharmaAssistantAgent(config=cfg, bridge=bridge, sessions=sessions)

    await bridge.connect()
    session_id = "cli-v2-session"
    try:
        print(
            f"Connected to Gold v2 MCP ({cfg.mcp_transport}, {len(bridge.tool_catalog)} tools) with Gemini ({cfg.gemini_model}).",
            file=sys.stderr,
        )

        if ask:
            res = await agent.chat(message=ask, session_id=session_id, sources_hint=sources)
            if show_trace and res.tool_calls:
                for t in res.tool_calls:
                    print(f"[tool] {t.tool}({t.arguments}) -> {t.duration_ms}ms err={t.is_error}", file=sys.stderr)
            print(res.reply)
            return 0

        print("Type a medical/pharmacy query (commands: /tools, /reset, exit):")
        while True:
            try:
                user_msg = input("\nYou> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not user_msg:
                continue
            if user_msg.lower() in {"exit", "quit"}:
                break
            if user_msg == "/tools":
                for t in bridge.tool_catalog:
                    print(f" - {t['name']}: {t['title']}")
                continue
            if user_msg == "/reset":
                sessions.delete(session_id)
                print("Session cleared.")
                continue

            res = await agent.chat(message=user_msg, session_id=session_id, sources_hint=sources)
            if show_trace and res.tool_calls:
                for t in res.tool_calls:
                    print(f"  [tool] {t.tool}({t.arguments}) -> {t.duration_ms}ms err={t.is_error}", file=sys.stderr)
            print(f"\nAssistant>\n{res.reply}")
        return 0
    finally:
        await agent.close()
        await bridge.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Pharma Gold v2 Gemini + MCP CLI Host")
    parser.add_argument("--ask", type=str, default=None, help="Run a single query and exit")
    parser.add_argument("--trace", action="store_true", help="Print MCP tool traces to stderr")
    parser.add_argument("--sources", type=str, default="", help="Optional comma-separated sources (e.g. abdm,hospital)")
    args = parser.parse_args(argv)
    src_list = [s.strip() for s in args.sources.split(",") if s.strip()]
    raise SystemExit(asyncio.run(_run_cli(args.ask, args.trace, src_list or None)))


if __name__ == "__main__":
    main()
