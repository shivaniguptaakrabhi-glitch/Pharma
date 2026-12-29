"""Native Google Gemini (google-genai) <-> Gold v2 MCP tool-calling clinical & pharmacy agent."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
import re
import time
from typing import Any, Protocol, Sequence
import uuid

from google import genai
from google.genai import types

from app.config import HostConfig
from app.session_store import SessionStore

SYSTEM_PROMPT = """You are a clinical-grade Pharmacy & Doctor Decision Support AI Assistant powered by the verified Pharma Gold v2 platform via MCP tools.

Strict operating rules:
1. STRICT MCP-ONLY GROUNDING (NO SELF-ANSWERING): You are strictly forbidden from answering ANY medical, medicine, drug, dosage, safety, interaction, substitute, SNOMED, ABDM, or hospital formulary question from your own training knowledge or memory. You MUST ALWAYS call the MCP tools first and base 100% of your answer ONLY on the data returned by the MCP tools and APIs. If the MCP tools return no matching data or no tool applies, state clearly that the verified catalog has no matching record rather than using outside knowledge.
2. Respect source provenance & requested database scope (`abdm`, `tata_1mg`, `hospital`, or combinations):
   - If the user asks ONLY for ABDM data, pass `sources=["abdm"]`.
   - If the user asks ONLY for Tata 1mg data, pass `sources=["tata_1mg"]`.
   - If the user asks ONLY for hospital formulary/stock, pass `sources=["hospital"]` or call `get_hospital_formulary`.
   - Combine sources like `["abdm", "hospital"]` or `["abdm", "tata_1mg"]` when requested, and report provenance (`source_code`, `trust_summary`, `abdm_generic_sctid`, `freshness_status`). The backend automatically falls back to live ABDM/SNOMED when local catalog data is missing.
3. For doctor prescribing or multi-drug screening, call `check_prescription_safety` (including `allergy_ingredients` and `patient_flags` like pregnancy, lactation, alcohol, kidney, liver) or `check_regimen_safety`, highlighting contraindications and duplicate active salts clearly.
4. For substitutes/cheaper alternatives, call `recommend_substitutes` (preferring in-stock hospital formulary equivalents with `unit_price_delta`/`unit_savings_pct`) alongside `check_interactions_and_safety`.
5. For generic clinical concepts or SCTIDs, use `search_clinical_drugs`, `get_clinical_drug_details`, or `lookup_snomed_concept`.
6. Keep guidance informational and clearly state when prescriber (`rx`) or clinical review is required.
7. If a tool returns an error or connectivity failure, report the sanitized error cleanly and NEVER fabricate results from memory.
8. Response structure & framing: Write in polished, clinical, well-framed complete sentences in plain text without any Markdown syntax (NO asterisks * or **, NO hash headings # or ###, NO backticks `). Organize your answer cleanly, including ONLY the sections necessary for what the user actually asked (do NOT include Clinical & Safety Notes or Pricing & Availability unless asked or directly relevant to a safety/substitute query):
   - Overview: 1-2 clear complete sentences directly answering the user's question.
   - Composition & Dosage Form: Active ingredient(s), exact strength, dosage form, and manufacturer (whenever relevant).
   - Clinical & Safety Notes: Include ONLY whenever necessary (when asked about uses, safety, interactions, allergies, or substitutes).
   - Pricing & Availability: Include ONLY whenever necessary (when asked about price, MRP, stock, or substitutes).
   Use short, readable sentences and simple dashes (-) for list items.
9. Source Information proof (MANDATORY when tools are called): Whenever you answer ANY medicine, composition, substitute, safety, SNOMED, or hospital formulary question, ALWAYS call the appropriate MCP read tool(s) first and end with a "Source Information" section listing ONLY real source-specific IDs from `source_ids` (or numeric `snomed_sctid` / `external_record_id` fields) and `confidence_score`. If you refuse an unsupported write/mutation request without calling any lookup tool, NEVER guess "Not listed in ABDM" or "Not listed in 1mg" — either call `search_medicines` first to verify, or omit source claims. If a tool such as `check_prescription_safety`, `check_regimen_safety`, or `search_by_composition` does not return `source_ids`, call `get_medicine_details` or `get_medicine_sources` first to retrieve the real source IDs. NEVER print ANY UUID (anything matching `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` such as `presentation_id`, `clinical_drug_id`, `dose_form_id`, or `ingredient_id`) anywhere in your answer — not in the body and not in Source Information. Include these five lines in Source Information:
   - 1mg: <source_ids.tata_1mg_id> (or "Not listed in 1mg")
   - ABDM: <source_ids.abdm_generic_sctid or source_ids.abdm_brand_sctid> (numeric SCTID only, or "Not listed in ABDM")
   - SNOMED CT: <source_ids.snomed_dose_form_sctid or ingredient snomed_sctid> (numeric SCTID only, or "Not listed in SNOMED CT")
   - Hospital: <source_ids.hospital_local_drug_code> (or "Not listed in Hospital formulary")
   - Confidence: <percentage from trust_summary.confidence_score, e.g. 95% (0.95) or "Not reported">
10. Specificity & Clarification (CRITICAL):
   - When `search_medicines` returns multiple candidates, focus ONLY on the specific medicine the user asked for (call `get_medicine_details` on the top exact match to retrieve full SNOMED CT, composition, and safety details). NEVER dump unrelated lower-ranked candidates or their IDs into your answer unless the user asked for substitutes or variants.
   - If the exact medicine the user asked for is NOT found (no results, or only partial/different-strength matches), clearly say the exact medicine was not found and ask "Did you mean one of these?" listing 2-3 closest matches by name, strength, and dosage form."""


_UUID_RE = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")


def _clean_plain_text(text: str) -> str:
    """Strip Markdown asterisks, hash headings, backticks, and any leaked internal UUIDs."""
    cleaned = re.sub(r"^\s*#{1,6}\s+", "", text, flags=re.M)
    cleaned = re.sub(r"^\s*\*\s+", "- ", cleaned, flags=re.M)
    cleaned = cleaned.replace("**", "").replace("__", "").replace("`", "")
    cleaned = _UUID_RE.sub("[internal-id-redacted]", cleaned)
    return cleaned.strip()


def _collect_verified_source_ids(payload: Any, acc: dict[str, set[str]] | None = None) -> dict[str, set[str]]:
    """Recursively collect real non-UUID source identifiers and confidence scores returned by MCP tool calls."""
    if acc is None:
        acc = {"1mg": set(), "abdm": set(), "snomed": set(), "hospital": set(), "confidence": set()}

    if isinstance(payload, dict):
        ts = payload.get("trust_summary")
        if isinstance(ts, dict) and ts.get("confidence_score") is not None:
            try:
                score = float(ts["confidence_score"])
                acc.setdefault("confidence", set()).add(f"{round(score * 100):.0f}% ({score:.2f})")
            except (TypeError, ValueError):
                pass
        if payload.get("confidence_score") is not None:
            try:
                score = float(payload["confidence_score"])
                acc.setdefault("confidence", set()).add(f"{round(score * 100):.0f}% ({score:.2f})")
            except (TypeError, ValueError):
                pass
        sids = payload.get("source_ids")
        if isinstance(sids, dict):
            for key, bucket in (
                ("tata_1mg_id", "1mg"),
                ("abdm_generic_sctid", "abdm"),
                ("abdm_brand_sctid", "abdm"),
                ("snomed_dose_form_sctid", "snomed"),
                ("hospital_local_drug_code", "hospital"),
            ):
                val = sids.get(key)
                if val and not _UUID_RE.fullmatch(str(val).strip()):
                    acc[bucket].add(str(val).strip())

        for key, bucket in (
            ("legacy_medicine_id", "1mg"),
            ("abdm_generic_sctid", "abdm"),
            ("abdm_brand_sctid", "abdm"),
            ("snomed_sctid", "snomed"),
            ("dosage_form_sctid", "snomed"),
            ("hospital_local_drug_code", "hospital"),
            ("local_drug_code", "hospital"),
        ):
            val = payload.get(key)
            if val and not _UUID_RE.fullmatch(str(val).strip()):
                acc[bucket].add(str(val).strip())

        for v in payload.values():
            _collect_verified_source_ids(v, acc)
    elif isinstance(payload, list):
        for item in payload:
            _collect_verified_source_ids(item, acc)

    return acc


def _enforce_grounding_and_provenance(
    reply: str,
    collected_ids: dict[str, set[str]],
    traces: list["ToolCallTrace"],
) -> str:
    """Guarantee clean plain text, no leaked UUIDs, and deterministically verified Source Information."""
    cleaned = _clean_plain_text(reply)
    # Strip any LLM-authored Source Information / Source Provenance block so only Python-verified IDs appear
    cleaned = re.sub(r"\n*Source (?:Information|Provenance):?\s*\n(?:\s*-\s*.*\n?)*", "", cleaned, flags=re.I).strip()
    if not traces:
        return cleaned

    def _fmt(bucket: str, fallback: str) -> str:
        vals = sorted(collected_ids.get(bucket, set()))
        return ", ".join(vals[:5]) if vals else fallback

    block = (
        "\n\nSource Information\n"
        f"- 1mg: {_fmt('1mg', 'Not listed in 1mg')}\n"
        f"- ABDM: {_fmt('abdm', 'Not listed in ABDM')}\n"
        f"- SNOMED CT: {_fmt('snomed', 'Not listed in SNOMED CT')}\n"
        f"- Hospital: {_fmt('hospital', 'Not listed in Hospital formulary')}\n"
        f"- Confidence: {_fmt('confidence', 'Not reported')}"
    )
    return (cleaned + block).strip()


class ToolBridgeProtocol(Protocol):
    @property
    def is_connected(self) -> bool: ...
    @property
    def gemini_tools(self) -> list[types.Tool]: ...
    @property
    def tool_catalog(self) -> list[dict[str, Any]]: ...
    async def connect(self) -> None: ...
    async def close(self) -> None: ...
    async def call_tool(self, name: str, arguments: dict[str, Any]) -> tuple[dict[str, Any], bool]: ...


@dataclass(frozen=True)
class ToolCallTrace:
    tool: str
    arguments: dict[str, Any]
    duration_ms: float
    is_error: bool


@dataclass
class ChatTurnResult:
    session_id: str
    reply: str
    model: str
    tool_calls: list[ToolCallTrace] = field(default_factory=list)
    usage: dict[str, int] = field(default_factory=dict)


def create_gemini_client(config: HostConfig) -> genai.Client:
    if not config.gemini_api_key:
        raise RuntimeError("GEMINI_API_KEY is required to run the Gemini assistant.")
    return genai.Client(
        api_key=config.gemini_api_key,
        http_options=types.HttpOptions(timeout=int(config.gemini_timeout_sec * 1000)),
    )


def _extract_text(response: Any) -> str:
    txt = getattr(response, "text", None)
    if isinstance(txt, str) and txt.strip():
        return txt.strip()
    candidates = getattr(response, "candidates", None) or []
    if not candidates:
        return ""
    content = getattr(candidates[0], "content", None)
    parts = getattr(content, "parts", None) or []
    chunks = [getattr(p, "text", None) for p in parts if getattr(p, "text", None)]
    return "\n".join(str(c) for c in chunks).strip()


class PharmaAssistantAgent:
    """Multi-turn Google Gemini agent orchestrated over Gold v2 MCP tools."""

    def __init__(
        self,
        *,
        config: HostConfig,
        bridge: ToolBridgeProtocol,
        sessions: SessionStore,
        gemini_client: Any | None = None,
    ) -> None:
        self._config = config
        self._bridge = bridge
        self._sessions = sessions
        self._client = gemini_client

    def _get_client(self) -> Any:
        if self._client is None:
            self._client = create_gemini_client(self._config)
        return self._client

    async def close(self) -> None:
        if self._client is not None and hasattr(self._client, "aio") and hasattr(self._client.aio, "aclose"):
            await self._client.aio.aclose()

    async def chat(
        self,
        *,
        message: str,
        session_id: str | None = None,
        sources_hint: Sequence[str] | None = None,
    ) -> ChatTurnResult:
        sid = (session_id or "").strip() or str(uuid.uuid4())
        user_text = message.strip()
        if not user_text:
            raise ValueError("message must be non-empty")

        clean_sources = [str(s).strip().lower() for s in (sources_hint or []) if str(s).strip() in {"abdm", "tata_1mg", "hospital"}]
        effective_system = SYSTEM_PROMPT
        if clean_sources:
            effective_system += (
                f"\nActive user source scope filter: {clean_sources!r}. "
                f"Pass `sources={clean_sources!r}` to medicine search/composition/ingredient tools unless calling single-ID detail endpoints."
            )

        history = self._sessions.get_history(sid)
        contents: list[types.Content] = [
            types.Content(role=turn["role"], parts=[types.Part.from_text(text=turn["text"])])
            for turn in history
        ]
        contents.append(types.Content(role="user", parts=[types.Part.from_text(text=user_text)]))

        client = self._get_client()
        tools = self._bridge.gemini_tools
        gen_cfg = types.GenerateContentConfig(
            system_instruction=effective_system,
            temperature=self._config.gemini_temperature,
            max_output_tokens=self._config.gemini_max_tokens,
            tools=tools or None,
        )

        traces: list[ToolCallTrace] = []
        collected_source_ids: dict[str, set[str]] = {"1mg": set(), "abdm": set(), "snomed": set(), "hospital": set(), "confidence": set()}
        deferred_search_payloads: list[dict[str, Any]] = []
        usage_totals = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
        final_reply = ""

        for round_idx in range(self._config.max_tool_rounds):
            round_cfg = gen_cfg
            if round_idx == 0 and tools:
                round_cfg = types.GenerateContentConfig(
                    system_instruction=effective_system,
                    temperature=self._config.gemini_temperature,
                    max_output_tokens=self._config.gemini_max_tokens,
                    tools=tools,
                    tool_config=types.ToolConfig(
                        function_calling_config=types.FunctionCallingConfig(mode="ANY")
                    ),
                )
            response = await client.aio.models.generate_content(
                model=self._config.gemini_model,
                contents=contents,
                config=round_cfg,
            )

            usage = getattr(response, "usage_metadata", None)
            if usage:
                usage_totals["prompt_tokens"] += int(getattr(usage, "prompt_token_count", 0) or 0)
                usage_totals["completion_tokens"] += int(getattr(usage, "candidates_token_count", 0) or 0)
                usage_totals["total_tokens"] += int(getattr(usage, "total_token_count", 0) or 0)

            candidates = getattr(response, "candidates", None) or []
            if candidates and getattr(candidates[0], "content", None) is not None:
                contents.append(candidates[0].content)

            fn_calls = getattr(response, "function_calls", None) or []
            if not fn_calls:
                final_reply = _extract_text(response)
                break

            async def _run_one(fc: Any):
                fn_name = str(getattr(fc, "name", "") or "")
                raw_args = getattr(fc, "args", None)
                args = dict(raw_args) if isinstance(raw_args, dict) else {}
                fc_id = getattr(fc, "id", None)
                started = time.perf_counter()
                out_payload, is_err = await self._bridge.call_tool(fn_name, args)
                dur = round((time.perf_counter() - started) * 1000.0, 2)
                return fc_id, fn_name, args, out_payload, is_err, dur

            results = await asyncio.gather(*(_run_one(fc) for fc in fn_calls))
            resp_parts: list[types.Part] = []
            for fc_id, fn_name, args, out_payload, is_err, dur in results:
                if not is_err:
                    if (
                        fn_name in {
                            "search_medicines",
                            "autocomplete_medicines",
                            "search_clinical_drugs",
                            "recommend_by_ingredient",
                            "search_by_composition",
                        }
                        and isinstance(out_payload, dict)
                        and isinstance(out_payload.get("items"), list)
                        and out_payload["items"]
                    ):
                        deferred_search_payloads.append(out_payload)
                    else:
                        _collect_verified_source_ids(out_payload, collected_source_ids)
                traces.append(
                    ToolCallTrace(
                        tool=fn_name,
                        arguments=args,
                        duration_ms=dur,
                        is_error=is_err,
                    )
                )
                resp_parts.append(
                    types.Part.from_function_response(
                        name=fn_name,
                        response=out_payload,
                    )
                )
            contents.append(types.Content(role="user", parts=resp_parts))

            if round_idx + 1 == self._config.max_tool_rounds:
                synth_cfg = types.GenerateContentConfig(
                    system_instruction=(
                        effective_system
                        + "\nTool budget reached. Summarize your best grounded answer from the gathered tool outputs."
                    ),
                    temperature=self._config.gemini_temperature,
                    max_output_tokens=self._config.gemini_max_tokens,
                )
                synth = await client.aio.models.generate_content(
                    model=self._config.gemini_model,
                    contents=contents,
                    config=synth_cfg,
                )
                final_reply = _extract_text(synth)

        reply_lower = final_reply.lower()
        chosen_pres_ids: list[str] = []
        for sp in deferred_search_payloads:
            items = sp.get("items") or []
            matched = [
                it for it in items
                if isinstance(it, dict) and any(
                    str(it.get(k) or "").strip().lower() in reply_lower
                    for k in ("presentation_name", "brand_drug_name", "abdm_brand_sctid", "legacy_medicine_id")
                    if str(it.get(k) or "").strip()
                )
            ]
            chosen = matched if matched else items[:1]
            for it in chosen:
                pid = str(it.get("presentation_id") or "").strip()
                if pid and pid not in chosen_pres_ids:
                    chosen_pres_ids.append(pid)
            _collect_verified_source_ids({**sp, "items": chosen}, collected_source_ids)

        if traces and not collected_source_ids["snomed"] and chosen_pres_ids:
            already_detailed = {
                str(t.arguments.get("identifier") or "").strip()
                for t in traces
                if t.tool == "get_medicine_details" and not t.is_error
            }
            to_fetch = [pid for pid in chosen_pres_ids[:3] if pid not in already_detailed]
            if to_fetch:
                det_results = await asyncio.gather(
                    *(self._bridge.call_tool("get_medicine_details", {"identifier": pid}) for pid in to_fetch),
                    return_exceptions=True,
                )
                for res in det_results:
                    if isinstance(res, tuple) and len(res) == 2:
                        det_payload, det_err = res
                        if not det_err and isinstance(det_payload, dict):
                            _collect_verified_source_ids(det_payload, collected_source_ids)

        final_reply = _enforce_grounding_and_provenance(final_reply, collected_source_ids, traces)
        self._sessions.append_turn(
            sid,
            user_text,
            final_reply,
            tool_calls=[asdict(t) for t in traces],
        )
        return ChatTurnResult(
            session_id=sid,
            reply=final_reply,
            model=self._config.gemini_model,
            tool_calls=traces,
            usage=usage_totals,
        )
