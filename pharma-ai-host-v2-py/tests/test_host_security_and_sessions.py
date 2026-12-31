"""Security & session tests: stdio secret scrubbing, remote URL TLS validation, schema sanitization, and rate limits."""

from __future__ import annotations

import pytest

from app.config import load_config
from app.mcp_bridge import build_scrubbed_subprocess_env, sanitize_tool_schema
from app.session_store import FixedWindowRateLimiter, SessionStore


def test_config_blocks_insecure_remote_mcp_http() -> None:
    with pytest.raises(ValueError, match="Refusing unencrypted plain HTTP"):
        load_config({"MCP_TRANSPORT": "http", "MCP_HTTP_URL": "http://mcp.remote.org/mcp"})

    ok = load_config({"MCP_TRANSPORT": "http", "MCP_HTTP_URL": "https://mcp.remote.org/mcp"})
    assert ok.mcp_transport == "http"


def test_stdio_env_scrubbing_never_leaks_gemini_or_host_secrets() -> None:
    host_env = {
        "PATH": "C:\\Python311",
        "SYSTEMROOT": "C:\\Windows",
        "GEMINI_API_KEY": "AIza-TOP-SECRET-GEMINI-KEY",
        "GOOGLE_API_KEY": "AIza-SECOND-SECRET",
        "APP_API_KEYS": "host-admin-secret-1,host-admin-secret-2",
        "AWS_SECRET_ACCESS_KEY": "aws-secret",
        "PHARMA_API_JWT_SECRET": "mcp-m2m-secret",
        "MCP_HTTP_AUTH_TOKEN": "mcp-token",
    }
    child_env = build_scrubbed_subprocess_env(host_env)
    assert "GEMINI_API_KEY" not in child_env
    assert "GOOGLE_API_KEY" not in child_env
    assert "APP_API_KEYS" not in child_env
    assert "AWS_SECRET_ACCESS_KEY" not in child_env
    assert child_env["PATH"] == "C:\\Python311"
    assert child_env["PHARMA_API_JWT_SECRET"] == "mcp-m2m-secret"


def test_sanitize_tool_schema_flattens_anyof_null_and_strips_disallowed_keys() -> None:
    raw = {
        "$defs": {"Foo": {}},
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "q": {
                "anyOf": [{"type": "string", "maxLength": 200}, {"type": "null"}],
                "title": "Q",
                "description": "Search query",
            },
            "sources": {
                "anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "null"}],
            },
        },
    }
    cleaned = sanitize_tool_schema(raw)
    assert "$defs" not in cleaned
    assert "additionalProperties" not in cleaned
    assert cleaned["properties"]["q"] == {"type": "string", "maxLength": 200, "description": "Search query"}
    assert cleaned["properties"]["sources"] == {"type": "array", "items": {"type": "string"}}


def test_session_store_ttl_and_rate_limiter() -> None:
    now = [100.0]
    store = SessionStore(ttl_sec=60, max_messages=4, max_sessions=2, now_fn=lambda: now[0])
    store.append_turn("s1", "u1", "a1")
    store.append_turn("s2", "u2", "a2")
    store.append_turn("s3", "u3", "a3")
    assert [s["session_id"] for s in store.list_sessions()] == ["s3", "s2"]
    now[0] += 61.0
    assert store.count() == 0

    ms = [1000]
    rl = FixedWindowRateLimiter(2, 5000, now_ms_fn=lambda: ms[0])
    assert rl.allow("k")[0] is True
    assert rl.allow("k")[0] is True
    allowed, retry = rl.allow("k")
    assert allowed is False and retry == 5000
    ms[0] += 5000
    assert rl.allow("k")[0] is True


def test_session_store_persists_threads_across_restart(tmp_path) -> None:
    db_file = tmp_path / "sessions.sqlite3"
    s1 = SessionStore(ttl_sec=3600, max_messages=20, max_sessions=5, db_path=db_file)
    s1.append_turn(
        "thread-1",
        "Find Baclodap 10mg",
        "Baclodap 10mg Tablet profile",
        tool_calls=[{"tool": "search_medicines", "arguments": {"q": "Baclodap"}, "duration_ms": 12.5, "is_error": False}],
    )
    assert s1.count() == 1

    # Simulate app restart with a fresh SessionStore reading the same SQLite file
    s2 = SessionStore(ttl_sec=3600, max_messages=20, max_sessions=5, db_path=db_file)
    assert s2.count() == 1
    assert s2.list_sessions()[0]["title"] == "Find Baclodap 10mg"
    hist = s2.get_history("thread-1")
    assert len(hist) == 2
    assert hist[1]["tool_calls"][0]["tool"] == "search_medicines"

    assert s2.delete("thread-1") is True
    s3 = SessionStore(ttl_sec=3600, max_messages=20, max_sessions=5, db_path=db_file)
    assert s3.count() == 0


def test_grounding_redacts_uuids_and_appends_source_information() -> None:
    from app.agent import ToolCallTrace, _collect_verified_source_ids, _enforce_grounding_and_provenance

    payload = {
        "presentation_id": "31dc8547-3b0f-5de9-9335-7c0b0e50664f",
        "trust_summary": {"confidence_score": 0.95},
        "source_ids": {
            "tata_1mg_id": "1mg_drug_557944",
            "abdm_generic_sctid": "330116003",
            "snomed_dose_form_sctid": "421026006",
            "hospital_local_drug_code": "HOSP-A-456",
        },
    }
    acc = _collect_verified_source_ids(payload)
    traces = [ToolCallTrace(tool="get_medicine_details", arguments={"identifier": "x"}, duration_ms=10.0, is_error=False)]
    raw_reply = "**Apmol 650mg** internal ref 31dc8547-3b0f-5de9-9335-7c0b0e50664f."
    out = _enforce_grounding_and_provenance(raw_reply, acc, traces)

    assert "31dc8547-3b0f-5de9-9335-7c0b0e50664f" not in out
    assert "**" not in out
    assert "Source Information" in out
    assert "1mg: 1mg_drug_557944" in out
    assert "ABDM: 330116003" in out
    assert "SNOMED CT: 421026006" in out
    assert "Hospital: HOSP-A-456" in out
    assert "Confidence: 95% (0.95)" in out

    # When no MCP tool ran (e.g. direct read-only refusal), strip any fabricated Source Information
    ungrounded = "I cannot update stock.\n\nSource Information:\n- ABDM: Not listed in ABDM\n- Hospital: Not listed in Hospital"
    cleaned_refusal = _enforce_grounding_and_provenance(ungrounded, {"1mg": set(), "abdm": set(), "snomed": set(), "hospital": set(), "confidence": set()}, [])
    assert "Not listed in ABDM" not in cleaned_refusal
    assert cleaned_refusal == "I cannot update stock."

    # Even if LLM invents fake IDs in Source Information when tools ran, replace them with real tool-collected IDs
    hallucinated_ids = "Dolo 650 info.\n\nSource Information:\n- Tata 1mg: 55437\n- ABDM: 999999999"
    fixed = _enforce_grounding_and_provenance(hallucinated_ids, acc, traces)
    assert "55437" not in fixed
    assert "999999999" not in fixed
    assert "1mg: 1mg_drug_557944" in fixed
    assert "ABDM: 330116003" in fixed

    # Omit any source that was not found/fetched instead of printing "Not listed in ..."
    partial_acc = {"1mg": set(), "abdm": {"330116003"}, "snomed": {"387517004"}, "hospital": set(), "confidence": {"100% (1.00)"}}
    partial_out = _enforce_grounding_and_provenance("Dolo 650 summary.", partial_acc, traces)
    assert "ABDM: 330116003" in partial_out
    assert "SNOMED CT: 387517004" in partial_out
    assert "1mg:" not in partial_out
    assert "Hospital:" not in partial_out
    assert "Not listed" not in partial_out

    # Do not pull sibling brand IDs (tata_1mg_ids / abdm_brand_sctids), and preserve exact IDs for 2 queried medicines
    two_meds_payload = {
        "resolved_medicines": [
            {
                "presentation_id": "11111111-1111-1111-1111-111111111111",
                "source_ids": {
                    "tata_1mg_id": "1mg_drug_1006564",
                    "abdm_generic_sctid": "330116003",
                    "tata_1mg_ids": ["1mg_drug_1006564", "1mg_sibling_other"],
                    "abdm_brand_sctids": ["999000111222"],
                    "snomed_dose_form_sctid": "421026006",
                },
            },
            {
                "presentation_id": "22222222-2222-2222-2222-222222222222",
                "source_ids": {
                    "tata_1mg_id": "1mg_drug_1030780",
                    "abdm_generic_sctid": "1145424008",
                    "tata_1mg_ids": ["1mg_drug_1030780", "1mg_pezith_other"],
                    "abdm_brand_sctids": ["1050661000189101"],
                    "snomed_ingredient_sctids": ["387531004"],
                },
            },
        ]
    }
    two_acc = _collect_verified_source_ids(two_meds_payload)
    two_out = _enforce_grounding_and_provenance("No pairwise interaction.", two_acc, traces)
    assert "1mg_drug_1006564" in two_out
    assert "1mg_drug_1030780" in two_out
    assert "330116003" in two_out
    assert "1145424008" in two_out
    assert "1mg_sibling_other" not in two_out
    assert "1mg_pezith_other" not in two_out
    assert "999000111222" not in two_out
    assert "1050661000189101" not in two_out
