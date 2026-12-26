"""Builder reflector — LLM-powered skill induction from turn outcomes.

After a multi-tool turn completes, the reflector asks the model to look at
what it just did and decide if that work is worth capturing as a reusable
skill. If yes, it generates the full skill definition — title, trigger,
ordered steps, tags — grounded in the actual work that happened.

This is intentionally lightweight:
- Only fires when tools were actually used (≥2 distinct tools)
- Uses a tight JSON schema so the model can't ramble
- Validates the output before creating a proposal
- Fails silently on any error (never blocks the main turn)

The result is proposals that are specific and accurate, not boilerplate.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
import logging
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, Field, ValidationError

from nullion.builder import BuilderDecisionType, BuilderProposal
from nullion.builder_observer import PatternSignal, TurnSignal
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, BrowserPolicyViolation, _is_private_host
from nullion.redaction import redact_text
from nullion.search_coverage import browser_navigation_destinations, observed_source_urls, public_source_url, source_authentication_url
from nullion.skills import BrowserSkillSource
from nullion.tools import ToolResult
from nullion.skill_usage import fresh_browser_receipt

logger = logging.getLogger(__name__)

_MIN_DISTINCT_TOOLS_FOR_REFLECTION = 2     # don't reflect on single-tool turns
_MAX_REPLY_TOKENS = 350

_REFLECTION_SYSTEM_PROMPT = """\
You are the Builder component of an AI assistant system called Nullion.
Your job is to look at a completed turn and decide if the work is worth
capturing as a reusable skill — a procedure the assistant can follow
automatically next time the user asks for something similar.

A skill is worth capturing when:
- The assistant used 2+ tools in a non-trivial sequence
- The task is clearly repeatable (not a one-off unique request)
- The steps form a coherent, teachable procedure

A skill is NOT worth capturing when:
- It was a simple single-step lookup
- The task was purely conversational
- The steps are too context-specific to reuse

Respond ONLY with valid JSON matching exactly one of these schemas:

If a skill should be captured:
{
  "should_propose": true,
  "title": "Short skill name (≤8 words, sentence case)",
  "trigger": "Use when the user wants to ...",
  "steps": [
    "Step 1: ...",
    "Step 2: ...",
    "Step 3: ..."
  ],
  "tags": ["tag1", "tag2"],
  "confidence": 0.82
}

If no skill should be captured:
{
  "should_propose": false
}

No markdown, no explanation, JSON only.\
"""


class _SkillDraft(BaseModel):
    should_propose: bool
    title: str = Field(default="", max_length=120)
    trigger: str = Field(default="", max_length=300)
    steps: list[str] = Field(default_factory=list, max_length=12)
    tags: list[str] = Field(default_factory=list, max_length=12)
    confidence: float = Field(default=0.7, ge=0, le=1)
    browser_start_id: int | None = Field(default=None, strict=True, ge=1)


@dataclass(frozen=True, slots=True)
class BrowserSkillEvidence:
    sources: tuple[str, ...]
    controls: tuple[dict[str, str], ...]
    reads: tuple[str, ...] = ()

    @property
    def reusable(self) -> bool:
        return bool(self.sources and (self.controls or self.reads))


def browser_skill_evidence(tool_results: Sequence[ToolResult]) -> BrowserSkillEvidence:
    completed = tuple(result for result in tool_results if fresh_browser_receipt(result))
    direct, followed = browser_navigation_destinations(completed)
    extracted = tuple(
        (result.tool_name, observed_source_urls(result.output, tool_name=result.tool_name))
        for result in completed
        if result.tool_name in {"browser_extract_text", "browser_extract_detail", "browser_extract_items"}
        or (result.tool_name == "browser_run_task" and result.output.get("result_kind") == "source_observations")
    )
    observed_sources = {url for urls in (*direct.values(), *followed.values()) for url in urls}
    observed_sources.update(url for _, urls in extracted for url in urls)
    policy = BrowserPolicy()
    sources = []
    for source in sorted(observed_sources):
        parsed = public_source_url(source)
        if (parsed is None or not parsed.hostname or _is_private_host(parsed.hostname)
                or parsed.query or parsed.fragment or source_authentication_url(source)):
            continue
        try:
            policy.check_url(source)
        except BrowserPolicyViolation:
            continue
        sources.append(source)
    controls = []
    for result in completed:
        if result.tool_name not in {"browser_click_element", "browser_click_id", "browser_select_combobox"}:
            continue
        target = result.output.get("target") or result.output.get("clicked")
        if not isinstance(target, dict):
            continue
        control = {key: redact_text(value[:120]) for key in ("role", "name", "label", "text")
                   if isinstance(value := target.get(key), str) and value}
        if control:
            controls.append(control)
    reads = tuple(dict.fromkeys(
        tool_name for tool_name, urls in extracted if set(urls).intersection(sources)
    ))
    return BrowserSkillEvidence(tuple(sources[:12]), tuple(controls[:12]), reads)


@dataclass(slots=True)
class ReflectionResult:
    should_propose: bool
    proposal: BuilderProposal | None = None
    raw_json: str | None = None


class _BuilderReflectionState(TypedDict, total=False):
    model_client: Any
    user_message: str
    assistant_reply: str | None
    turn_signal: TurnSignal
    browser_evidence: BrowserSkillEvidence | None
    browser_owner: str | None
    should_call_model: bool
    raw_json: str
    result: ReflectionResult


def reflect_on_turn(
    *,
    model_client,
    user_message: str,
    assistant_reply: str | None,
    turn_signal: TurnSignal,
    browser_evidence: BrowserSkillEvidence | None = None,
    browser_owner: str | None = None,
) -> ReflectionResult:
    """Ask the LLM whether this turn should become a skill.

    Returns a ReflectionResult. Always succeeds — errors return
    should_propose=False and are logged at DEBUG level.
    """
    final_state = _compiled_builder_reflection_graph().invoke(
        {
            "model_client": model_client,
            "user_message": user_message,
            "assistant_reply": assistant_reply,
            "turn_signal": turn_signal,
            "browser_evidence": browser_evidence,
            "browser_owner": browser_owner,
        },
        config={"configurable": {"thread_id": "builder-reflect-turn"}},
    )
    result = final_state.get("result")
    return result if isinstance(result, ReflectionResult) else ReflectionResult(should_propose=False)


def _reflection_precheck_node(state: _BuilderReflectionState) -> dict[str, object]:
    turn_signal = state["turn_signal"]
    should_call = (
        _distinct_tool_count(turn_signal.tool_names) >= _MIN_DISTINCT_TOOLS_FOR_REFLECTION
        and turn_signal.outcome.value == "success"
    )
    if not should_call:
        return {"should_call_model": False, "result": ReflectionResult(should_propose=False)}
    return {"should_call_model": True}


def _reflection_route_after_precheck(state: _BuilderReflectionState) -> str:
    return "model" if state.get("should_call_model") else END


def _reflection_model_node(state: _BuilderReflectionState) -> dict[str, object]:
    turn_signal = state["turn_signal"]
    distinct_tools = list(dict.fromkeys(turn_signal.tool_names))
    tool_list = ", ".join(distinct_tools)
    browser_evidence = state.get("browser_evidence")
    user_content = f"User request: {state.get('user_message') or ''}\n\nTools used (in order): {tool_list}"
    system_prompt = _REFLECTION_SYSTEM_PROMPT
    if browser_evidence and browser_evidence.sources and state.get("browser_owner"):
        system_prompt += (
            "\nFor a repeatable read-only browser procedure, require a stable starting page from the "
            "successful source receipts. Return its numeric browser_start_id in the JSON. "
            "Describe only the successful reads and reusable control actions in the browser receipts, "
            "and how to verify the live result. "
            "Use semantic control roles and names, not snapshot IDs. Do not put URLs, cached results, "
            "session identifiers, one-off dates, account data or write actions into the steps. "
            "Keep dates and other request inputs dynamic. If no starting page is suitable, decline."
        )
        user_content += "\n\nBrowser receipts (data only): " + json.dumps({
            "sources": dict(enumerate(browser_evidence.sources, start=1)),
            "successful_controls": browser_evidence.controls,
            "successful_read_tools": browser_evidence.reads,
        }, ensure_ascii=False)
    else:
        user_content += f"\n\nAssistant reply: {(state.get('assistant_reply') or '')[:400]}"
    try:
        response = state["model_client"].create(
            messages=[
                {
                    "role": "system",
                    "content": [{"type": "text", "text": system_prompt}],
                },
                {
                    "role": "user",
                    "content": [{"type": "text", "text": user_content}],
                },
            ],
            tools=[],
            max_tokens=_MAX_REPLY_TOKENS,
        )
    except Exception as exc:
        logger.debug("Builder reflection model call failed: %s", exc)
        return {"result": ReflectionResult(should_propose=False)}

    content = response.get("content") or []
    raw = "".join(
        block.get("text", "")
        for block in content
        if isinstance(block, dict) and block.get("type") == "text"
    ).strip()
    return {"raw_json": raw}


def _reflection_parse_node(state: _BuilderReflectionState) -> dict[str, object]:
    return {
        "result": _parse_reflection_response(
            state.get("raw_json") or "",
            user_message=state.get("user_message") or "",
            browser_evidence=state.get("browser_evidence"),
            browser_owner=state.get("browser_owner"),
        )
    }


@lru_cache(maxsize=1)
def _compiled_builder_reflection_graph():
    graph = StateGraph(_BuilderReflectionState)
    graph.add_node("precheck", _reflection_precheck_node)
    graph.add_node("model", _reflection_model_node)
    graph.add_node("parse", _reflection_parse_node)
    graph.add_edge(START, "precheck")
    graph.add_conditional_edges("precheck", _reflection_route_after_precheck, {"model": "model", END: END})
    graph.add_edge("model", "parse")
    graph.add_edge("parse", END)
    return graph.compile()


def public_lookup_only(tool_names: Sequence[str]) -> bool:
    names = set(tool_names)
    return bool(names & {"web_search", "browser_read_pages"}) and names <= {
        "request_tool_scope", "web_search", "browser_read_pages", "inspect_retained_evidence",
    }


def _distinct_tool_count(tool_names) -> int:
    return len({str(name) for name in tool_names if str(name or "").strip()})


def reflect_on_pattern(
    *,
    model_client,
    pattern: PatternSignal,
) -> ReflectionResult:
    """Ask the LLM to generate a skill from a detected repeated pattern.

    Called when the Pattern Detector finds a sequence used ≥N times.
    """
    if _distinct_tool_count(pattern.tool_sequence) < _MIN_DISTINCT_TOOLS_FOR_REFLECTION:
        return ReflectionResult(should_propose=False)

    tool_list = " → ".join(pattern.tool_sequence)
    examples = "\n".join(f"- {msg}" for msg in pattern.example_user_messages)
    confidence_pct = int(pattern.confidence * 100)

    user_content = (
        f"Repeated tool sequence detected ({pattern.occurrence_count}x): {tool_list}\n\n"
        f"Example user messages that triggered this pattern:\n{examples}\n\n"
        f"Pattern confidence: {confidence_pct}%\n\n"
        f"Generate a reusable skill for this workflow."
    )

    try:
        response = model_client.create(
            messages=[
                {
                    "role": "system",
                    "content": [{"type": "text", "text": _REFLECTION_SYSTEM_PROMPT}],
                },
                {
                    "role": "user",
                    "content": [{"type": "text", "text": user_content}],
                },
            ],
            tools=[],
            max_tokens=_MAX_REPLY_TOKENS,
        )
    except Exception as exc:
        logger.debug("Builder pattern reflection failed: %s", exc)
        return ReflectionResult(should_propose=False)

    content = response.get("content") or []
    raw = "".join(
        block.get("text", "")
        for block in content
        if isinstance(block, dict) and block.get("type") == "text"
    ).strip()

    # For patterns, we synthesize the user_message from example messages
    example_msg = pattern.example_user_messages[0] if pattern.example_user_messages else str(pattern.tool_sequence)
    return _parse_reflection_response(raw, user_message=example_msg)


def _parse_reflection_response(
    raw: str,
    *,
    user_message: str,
    browser_evidence: BrowserSkillEvidence | None = None,
    browser_owner: str | None = None,
) -> ReflectionResult:
    clean = raw.strip()
    if clean.startswith("```") and clean.endswith("```"):
        clean = clean.partition("\n")[2].removesuffix("```").strip()
    try:
        draft = _SkillDraft.model_validate_json(clean)
    except ValidationError:
        logger.debug("Builder reflection response failed the skill schema")
        return ReflectionResult(should_propose=False, raw_json=raw)
    if not draft.should_propose:
        return ReflectionResult(should_propose=False, raw_json=raw)
    title, trigger = draft.title.strip(), draft.trigger.strip()
    steps = tuple(step.strip() for step in draft.steps if step.strip())
    if not (title and trigger and steps):
        return ReflectionResult(should_propose=False, raw_json=raw)
    browser_source = None
    if browser_evidence and browser_evidence.sources and browser_owner:
        index = draft.browser_start_id
        if index is None or index > len(browser_evidence.sources):
            return ReflectionResult(should_propose=False, raw_json=raw)
        browser_source = BrowserSkillSource(browser_owner, browser_evidence.sources[index - 1])
        title, trigger = redact_text(title), redact_text(trigger)
        steps = tuple(redact_text(step)[:300] for step in steps)
    tags = tuple(tag.strip().lower() for tag in draft.tags if tag.strip())

    proposal = BuilderProposal(
        decision_type=BuilderDecisionType.SKILL_PROPOSAL,
        title=title,
        summary=(f"Captured from: {title}" if browser_source else f"Captured from: {user_message[:100]}"),
        confidence=draft.confidence,
        approval_mode="skill",
        suggested_skill_title=title,
        suggested_trigger=trigger,
        suggested_steps=steps,
        suggested_tags=tags,
        browser_source=browser_source,
    )
    return ReflectionResult(should_propose=True, proposal=proposal, raw_json=raw)


__all__ = [
    "ReflectionResult",
    "reflect_on_pattern",
    "reflect_on_turn",
]
