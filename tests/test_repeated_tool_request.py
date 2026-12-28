"""A step that only asked for tools must not come again and again, because the next step can't see it."""
import json
from datetime import UTC, datetime

import pytest
from hypothesis import given, settings, strategies as st
from nullion.agent_turn.writer import _TOOLS_ANSWERED, _tools_just_answered
from nullion.agent_turn.policy import tool_request_brought_nothing
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

PAGES = ["https://halle.test/", "https://halle.test/zeiten"]


def _turn(tmp_path, monkeypatch, steps, *, job=False):
    """Run a request whose model follows ``steps``. Returns what each model call could see and use, and the result."""
    from nullion import chat_store, crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.research_budget import research_scope
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

    for name in ("NULLION_HOME", "NULLION_DATA_DIR", "NULLION_WORKSPACE_STORAGE_ROOT"):
        monkeypatch.setenv(name, str(tmp_path / name))
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    monkeypatch.setattr(chat_store, "_store", None)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "read", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    read = []

    def pages(call, spec=None):
        read.append(call.invocation_id)
        urls = [page["url"] for page in call.arguments["pages"]]
        return ToolResult(call.invocation_id, call.tool_name, "completed", {
            "status": "completed", "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"} for url in urls],
            "documents": [{"url": url, "text": "Die Halle ist montags von 9 bis 17 Uhr offen.", "links": [{"text": "Preise", "url": "https://halle.test/preise"}]} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Read", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("web",), independent_batch=("pages", "independent_pages"),
                               input_schema=page_read_batch_schema()), pages)
    calls = {
        "tools": lambda: ("request_tool_scope", {
            "capabilities": ["web"], "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
            "evidence_policy": "fresh", "required_outcomes": [{"id": "zeit", "kind": "fact", "description": "Öffnungszeit am Montag"}]}),
        "more": lambda: ("request_tool_scope", {
            "capabilities": ["web"], "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
            "evidence_policy": "fresh", "required_outcomes": [
                {"id": "zeit", "kind": "fact", "description": "Öffnungszeit am Montag"},
                {"id": "preis", "kind": "fact", "description": "Eintrittspreis"}]}),
        "pages": lambda: ("browser_read_pages", {"pages": [{"url": url} for url in PAGES]}),
        "look": lambda: ("inspect_retained_evidence", {"requests": [
            {"invocation_id": read[-1], "json_pointer": "/documents/0/text"}]})}
    seen = []

    class Model:
        def create(self, **request):
            seen.append(({tool["name"] for tool in request.get("tools") or ()}, json.dumps(request["messages"], ensure_ascii=False),
                         next((set(tool["input_schema"]["properties"]) for tool in request.get("tools") or ()
                               if tool["name"] == "present_research_answer"), set())))
            if len(seen) > len(steps):
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Montags von 9 bis 17 Uhr."}]}
            name, arguments = calls[steps[len(seen) - 1]]()
            return {"stop_reason": "tool_use", "content": [
                {"type": "tool_use", "id": f"m{len(seen)}", "name": name, "input": arguments}]}

    ask = "Wann hat die Halle am Montag offen?"
    scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(current_user_message=ask),
                                    tool_scope_decision=TurnToolScopeDecision(valid=True))
    result = research_scope(lambda: AgentOrchestrator(model_client=Model()).run_turn(
        conversation_id="web:x", principal_id="web:x", user_message=ask, conversation_history=[], tool_registry=scoped,
        policy_store=runtime.store, approval_store=runtime.store,
        **({"tool_flow_context": {"scheduled_task_run": True}} if job else {})))()
    return seen, result


def test_a_tool_request_that_brings_nothing_leads_to_the_answer(tmp_path, monkeypatch):
    seen, _ = _turn(tmp_path, monkeypatch, ["tools", "pages", "tools"])

    assert "request_tool_scope" in seen[2][0]  # The pages were read just now, and everything is on offer.
    assert seen[3][0] == {"present_research_answer"} and "Die Halle ist montags" in seen[3][1]
    assert "open_first" in seen[3][2]  # It can still have a page opened for what is missing.


def test_a_request_for_something_new_keeps_every_tool(tmp_path, monkeypatch):
    seen, _ = _turn(tmp_path, monkeypatch, ["tools", "pages", "more"])

    assert "browser_read_pages" in seen[3][0] and _TOOLS_ANSWERED in seen[3][1]


def test_a_job_that_goes_round_twice_still_gets_to_its_answer(tmp_path, monkeypatch):
    round_ = ["tools", "tools", "look"]
    seen, result = _turn(tmp_path, monkeypatch, ["tools", "pages", *round_, *round_], job=True)

    # Without an answer it would stop at the second correction, after seven steps.
    assert len(seen) > 8 and "Montags von 9 bis 17 Uhr." in result.final_text


_ROW = st.builds(lambda name, status, error, output: ToolResult("r", name, status, output, error),
                 st.sampled_from(["request_tool_scope", "browser_read_pages", "email_search"]),
                 st.sampled_from(["completed", "failed"]), st.sampled_from([None, "kaputt"]),
                 st.sampled_from([{}, {"outcome_validation_error": "x"}, {"outcome_validation_errors": ["x"]}]))


@given(rows=st.lists(_ROW, max_size=6))
@settings(max_examples=100, deadline=None)
def test_only_a_tool_request_that_was_accepted_last_counts(rows):
    last = rows[-1] if rows else None
    assert _tools_just_answered(rows) == bool(
        last and last.tool_name == "request_tool_scope" and last.status == "completed" and not last.error and not last.output)


@pytest.mark.parametrize("new", [{"connector_app_ids": ["kalender-b"]}, {"initial_public_search": ["Halle Feiertag"]},
                                 {"initial_public_pages": ["https://halle.test/feiertag"]}])
def test_another_app_search_or_page_is_something_new(new):
    plan = {"selected_tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"], "capabilities": ["web"],
            "connector_app_ids": ["kalender-a"], "initial_public_search": ["Halle Montag"]}
    first, ran = ToolResult("s", "request_tool_scope", "completed", plan), ToolResult("r", "browser_read_pages", "completed", {})

    assert tool_request_brought_nothing([first, ran, first])
    assert not tool_request_brought_nothing([first, ran, ToolResult("t", "request_tool_scope", "completed", {**plan, **new})])


def test_a_planned_search_can_be_an_object():
    def scope(*searches):
        return ToolResult("s", "request_tool_scope", "completed", {
            "selected_tool_names": ["browser_read_pages"], "initial_public_search": list(searches)})
    ran = ToolResult("r", "browser_read_pages", "completed", {})
    monday = {"query": "Halle Montag", "outcome": "zeiten", "fields": ["von", "bis"]}
    same = {"fields": ["von", "bis"], "outcome": "zeiten", "query": "Halle Montag"}

    assert tool_request_brought_nothing([scope(monday), ran, scope(same)])
    assert not tool_request_brought_nothing([scope(monday), ran, scope({**monday, "query": "Halle Feiertag"})])


_NAMES = st.sets(st.sampled_from(["browser_read_pages", "browser_run_task", "web_search"]), min_size=1)


@given(first=_NAMES, again=_NAMES, ran=_NAMES, goal=st.sampled_from(["pending", "verified"]))
@settings(max_examples=100, deadline=None)
def test_only_known_tools_that_ran_bring_nothing(first, again, ran, goal):
    def scope(names, status="pending"):
        return ToolResult("s", "request_tool_scope", "completed", {
            "selected_tool_names": sorted(names), "required_tool_names": sorted(names), "capabilities": ["web"],
            "request_outcomes": {"outcomes": [{"id": "zeit", "kind": "fact", "status": status}]}})

    rows = [scope(first), *(ToolResult("r", name, "completed", {}) for name in sorted(ran)), scope(again, goal)]
    assert tool_request_brought_nothing(rows) == (again <= first and again <= ran and goal == "pending")
    assert not tool_request_brought_nothing(rows[:-1])
