import copy

from hypothesis import given, settings, strategies as st

from nullion.agent_turn.writer import _answered_capture
from nullion.code_mode import _project_browser_snapshot
from nullion.tools import ToolResult


def capture():
    return ToolResult("id-1", "browser_run_task", "completed", {
        "result_kind": "source_observations", "goal_status": "answered", "report_status": "completed",
        "observations": [{"value": "山 42", "quote": "山 42", "source_url": "https://example.test/1",
                          "semantic_role": "entity", "captured_at": 1}],
    })


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["answered", "partial", "blocked", None]))
def test_latest_capture_only(wrapped, matched, stale, later, status):
    row = capture()
    row.output["goal_status"] = status
    row.response_requirements = {"_retained_observation": stale}
    rows = [row]
    if wrapped:
        rows.append(ToolResult("b", "code_mode", "completed", {
            "operations": [{"invocation_id": row.invocation_id if matched else "other"}]}))
    if later:
        rows.append(ToolResult("c", "request_tool_scope", "completed", {}))
    expected = status == "answered" and not stale and not later and (not wrapped or matched)
    assert (_answered_capture(rows) is row) == expected


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
@settings(deadline=None)
def test_draft_only_for_current_completed_evidence(continuation, failed, actual, artifact):
    row = capture()
    row.output.update(continuation={"tool_names": ["next"]} if continuation else None,
                      executed=actual, terminal_user_action_required=artifact)
    if failed:
        row.status = "failed"
    assert bool(_answered_capture([row])) == (not continuation and not failed and actual and not artifact)


@given(st.integers(81, 160), st.integers(1200, 2200))
@settings(deadline=None, max_examples=12)
def test_large_snapshot_preserves_current_control_id(count, budget):
    links = [{"element_id": str(i), "role": "link", "text": "頁", "visible": True, "disabled": False}
             for i in range(count)]
    control = {"element_id": "target", "role": "combobox", "label": "場所", "editable": True,
               "visible": True, "disabled": False}
    result = {"session_id": "回", "snapshot": {"page_text_excerpt": "x" * 4000, "elements": [*links, control]}}
    view = _project_browser_snapshot(result, budget=budget)
    assert view["snapshot"]["elements"][0]["element_id"] == "target"
    assert len(result["snapshot"]["elements"]) == count + 1


@given(st.sampled_from(["calendar_list", "email_search", "browser_run_task", "weather_forecast", "資料"]),
       st.sampled_from(["current", "stale", "missing", "action", "incomplete", "issue", "failed", "artifact"]),
       st.booleans(), st.booleans(), st.booleans())
def test_writer_stops_only_for_current_verified_reads(name, mode, pending, offered, requested):
    from types import SimpleNamespace
    from nullion.agent_turn.prepare import _verified_read_answer
    from nullion.request_outcomes import _receipt

    row = ToolResult("a", name, "failed" if mode == "failed" else "completed", {"value": "南"})
    ref = {"invocation_id": "a", "json_pointer": "/value", "value": "南", "receipt": _receipt(row)}
    if mode == "stale":
        row.output["value"] = "北"
    outcomes = {"r": {"required": True, "status": "pending" if mode == "incomplete" else "verified",
                      "kind": "fact", "evidence": [ref]}}
    if mode in {"action", "artifact"}:
        outcomes["other"] = {"kind": mode, "required": True, "status": "pending"}
    checkpoint = SimpleNamespace(outcomes=outcomes, open_issues={"a": {}} if mode == "issue" else {})
    from nullion.agent_turn.request import _ModelRequest
    state = {"completion_recovery_pending": pending, "tool_results": [] if mode == "missing" else [row],
             "itemized_lookup_requested": requested,
             "itemized_search_plan": ({"gap_id": "G1"},) if offered else ()}
    turn = _ModelRequest(state, SimpleNamespace(source_completed=lambda _: True), None, None, set(), 2, 8)
    assert not turn.state["completion_recovery_pending"] and state["completion_recovery_pending"] == pending
    # Only an explicit discovery request consumes an offered plan.
    assert bool(turn.lookup_plan) == (requested and offered)
    assert _verified_read_answer(turn, checkpoint) == (mode == "current" and not (requested and offered))


@settings(deadline=None, max_examples=36)
@given(st.integers(81, 200), st.sampled_from(["発表", "سجّل", "éventail"]),
       st.sampled_from(["aria_controls", "aria_haspopup"]), st.booleans(), st.booleans())
def test_popup_trigger_precedes_passive_grid_in_both_views(count, label, attribute, active, disabled):
    from types import SimpleNamespace
    from nullion.request_outcomes import _live_browser_continuations

    specs = {name: SimpleNamespace(name=name) for name in ("browser_snapshot", "browser_click_id")}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    cells = [{"element_id": f"cell-{i}", "role": "gridcell", "visible": True, "text": label}
             for i in range(count)]
    trigger = {"element_id": "launch", "role": "button", "text": label,
               "visible": True, "disabled": disabled, attribute: "dialog"}
    current = [{"element_id": "current", "role": "option", "text": label, "visible": True,
                "in_interaction_group": True}] if active else []
    capture = {"session_id": "tab", "snapshot": {"url": "https://example.test/p",
                                                  "elements": cells + [trigger] + current}}
    original = copy.deepcopy(capture)
    view = _project_browser_snapshot(capture, budget=1400)["snapshot"]["elements"]
    live, = _live_browser_continuations([ToolResult("r", "browser_snapshot", "completed", capture)], registry)
    for rows in (view, live["controls"]):
        ids = [row["element_id"] for row in rows]
        assert ids[0] == ("current" if active else "cell-0" if disabled else "launch")
        assert ("launch" in ids) != disabled
    assert capture == original


@given(wrapped=st.booleans(), compact=st.booleans(), stalled=st.booleans(), existing=st.booleans())
def test_mixed_scope_waits_for_item_index_and_dispatches_only_offered_inspection(wrapped, compact, stalled, existing):
    from nullion.agent_turn.context import _offered_tool_names
    from nullion.agent_turn.request import (
        _ModelAttempt, _ModelPrompt, _ModelProvider, _ModelRequest, _PreparedModel, _SourceContext, _WriterPlan,
    )
    from nullion.agent_turn.research_workflow import _route_research
    from nullion.retained_work_context import INSPECT_DEFINITION, INSPECT_TOOL

    account = {"name": "email_read"}
    if wrapped:
        account = {"name": "code_mode", "input_schema": {"properties": {
            "tool_names": {"items": {"enum": ["email_read"]}}}}}
    submit = {"name": "present_research_answer", "input_schema": {"properties": {"items": {}}}}
    from nullion.agent_turn.prepare import _limit_unproductive_inspections
    from nullion.tools import ToolResult

    source = _SourceContext(inspection_available=existing)
    plan = _PreparedModel(_ModelRequest({}, None, None, None, None, 1, None), source,
                          _ModelPrompt(), _WriterPlan(tool=submit), _ModelProvider())
    plan.turn.results = [
        ToolResult(str(i), INSPECT_TOOL, "completed", {"windows": [{"invocation_id": "資料"}], "new_window_chars": 0})
        for i in range(2 if stalled else 1)
    ]
    _limit_unproductive_inspections(plan.turn, source)
    tools = [account] + ([INSPECT_DEFINITION] if existing else [])
    attempt = _ModelAttempt(phase="research", options={"tools": tools, "system": ""})
    attempt.evidence.compact = attempt.evidence.inspectable = compact
    _route_research(plan, attempt, 1)
    offered = _offered_tool_names(attempt.options["tools"])
    assert "email_read" in offered and submit["name"] not in offered
    assert source.inspection_available == (INSPECT_TOOL in offered) == ((existing or compact) and not stalled)


@given(read=st.booleans(), recovering=st.booleans(), shown=st.booleans(), stalled=st.booleans(),
       untried=st.booleans(), visiting=st.booleans())
def test_the_writer_follows_at_once_when_every_named_page_is_read(read, recovering, shown, stalled, untried, visiting):
    from nullion.agent_turn.request import (
        _ControlHandoff, _ModelAttempt, _ModelPrompt, _ModelProvider, _ModelRequest, _PreparedModel, _SourceContext,
        _WriterPlan,
    )
    from nullion.agent_turn.research_workflow import _research_tools
    from nullion.page_answer import PageEvidence
    from nullion.retained_work_context import INSPECT_DEFINITION

    submit = {"name": "present_research_answer", "input_schema": {"properties": {"answer": {}}}}
    source = _SourceContext(repeated_without_new_evidence=stalled, supplied_pages_read=read, public_read_ready=True,
                            recovery_pending=recovering, untried_source=untried,
                            control_handoff=_ControlHandoff("controls", "besuch") if visiting else None, inspection_available=not stalled)
    plan = _PreparedModel(_ModelRequest({}, None, None, None, None, 1, None), source,
                          _ModelPrompt(), _WriterPlan(tool=submit, prose_pages=True), _ModelProvider())
    reader = {"name": "browser_read_pages"}
    attempt = _ModelAttempt(phase="research", options={"tools": [reader, INSPECT_DEFINITION], "system": ""})
    attempt.evidence.pages = PageEvidence(()) if shown else None
    tools = _research_tools(plan, attempt)
    assert submit in tools and (reader not in tools) == (read and shown and not (recovering or untried or visiting))
    assert (INSPECT_DEFINITION in tools) == source.can_inspect
