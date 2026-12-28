"""Proof is submitted once, with the answer that uses it."""
from types import SimpleNamespace

import pytest

from nullion.tools import ToolResult

SCOPE = {"name": "request_tool_scope", "input_schema": {"type": "object", "properties": {
    "capabilities": {"type": "array"}, "outcome_updates": {"type": "array"}}}}
ANSWER = {"name": "present_research_answer", "input_schema": {"properties": {"answer": {}, "outcome_updates": {}}}}


def offered(*rows, results=("completed",), recovery_rounds=0, more_tools=(), **state):
    from nullion.agent_turn.request import (
        _ModelAttempt, _ModelPrompt, _ModelProvider, _ModelRequest, _PreparedModel, _SourceContext,
        _WriterEvidence, _WriterPlan)
    from nullion.agent_turn.research_workflow import _research_tools

    checkpoint = SimpleNamespace(recovery_rounds=recovery_rounds, outcomes={str(n): {"kind": kind, "required": required, "status": status}
                                           for n, (kind, required, status) in enumerate(rows)})
    turn = _ModelRequest(state, None, None, None, None, 3, None)
    turn.results = [ToolResult(str(n), "calendar_list", row, {}) if isinstance(row, str) else row
                    for n, row in enumerate(results)]
    turn.checkpoint = checkpoint
    plan = _PreparedModel(turn, _SourceContext(), _ModelPrompt(), _WriterPlan(tool=ANSWER), _ModelProvider())
    attempt = _ModelAttempt(evidence=_WriterEvidence(), phase="research",
                            options={"tools": [SCOPE, {"name": "calendar_list"}, *more_tools], "system": ""})
    return {tool["name"]: tool for tool in _research_tools(plan, attempt)}


@pytest.mark.parametrize("kind", ["fact", "computation", "source_link"])
def test_only_the_answer_takes_proof_when_it_can_prove_everything(kind):
    tools = offered((kind, True, "pending"), ("artifact", True, "verified"), ("action", False, "pending"))
    assert set(tools) == {"request_tool_scope", "calendar_list", "present_research_answer"}
    # More sources can still be requested.
    assert set(tools["request_tool_scope"]["input_schema"]["properties"]) == {"capabilities"}
    assert "outcome_updates" in tools["present_research_answer"]["input_schema"]["properties"]
    assert "outcome_updates" in SCOPE["input_schema"]["properties"]


def test_a_job_keeps_the_same_form_in_every_step():
    tools = offered(("fact", True, "pending"), tool_flow_context={"scheduled_task_run": True})
    assert tools["request_tool_scope"] == SCOPE and "present_research_answer" in tools


@pytest.mark.parametrize("kind", ["artifact", "source_checks", "action"])
def test_proof_the_answer_cannot_carry_keeps_its_own_place(kind):
    tools = offered(("fact", True, "pending"), (kind, True, "pending"))
    assert "outcome_updates" in tools["request_tool_scope"]["input_schema"]["properties"]


@pytest.mark.parametrize("status", ["denied", "failed", "approval_required"])
def test_a_source_that_did_not_complete_can_still_be_recorded_as_blocked(status):
    tools = offered(("fact", True, "pending"), ("fact", True, "pending"), results=("completed", status))
    assert "outcome_updates" in tools["request_tool_scope"]["input_schema"]["properties"]


@pytest.mark.parametrize("state", [{"is_request_recovery": True}, {"recovery_rounds": 1}])
def test_a_recovery_round_keeps_its_interim_updates(state):
    """A retry by the user sets the flag. The turn's own recovery only counts a round."""
    tools = offered(("fact", True, "pending"), **state)
    assert "outcome_updates" in tools["request_tool_scope"]["input_schema"]["properties"]


@pytest.mark.parametrize("blocked", [True, False])
def test_a_finished_browser_report_that_hit_a_blocker_can_be_recorded(blocked):
    report = ToolResult("b", "browser_run_task", "completed", {
        "result_kind": "source_observations", "report_status": "blocked" if blocked else "completed",
        "goal_status": "blocked" if blocked else "answered", "executed": True, "next_action": "report", "blocker": "sign-in",
        "current_source_id": 4, "page_url": "https://example.test", "observations": [
            {"source_id": 4, "source_url": "https://example.test", "captured_at": 1.0, "value": "選択してください",
             "quote": "選択してください", "semantic_role": "context", "evidence_kind": "source_blocker"}]})
    tools = offered(("fact", True, "pending"), results=("completed", report))
    assert ("outcome_updates" in tools["request_tool_scope"]["input_schema"]["properties"]) is blocked


def _row(name, output=None):
    return ToolResult(name, name, "completed", output or {})


READ = _row("browser_read_pages", {"result_kind": "browser_page_collection", "pages": []})
WORKER = {"name": "browser_run_task"}


def _plan(*names):
    return _row("request_tool_scope", {"required_tool_names": list(names)})


@pytest.mark.parametrize("results", [
    (_plan("browser_read_pages"), READ, _plan("browser_read_pages", "browser_run_task")),
    (_plan("browser_read_pages", "browser_run_task"),),
    (_plan("browser_read_pages", "browser_run_task"), READ),
    (READ, _plan("browser_read_pages")),
    (READ, _row("browser_run_task"), _plan("browser_run_task")),
])
def test_a_planned_site_visit_stays_beside_the_answer(results):
    """The menu forces no visit. If the answer leaves something open, code starts the planned one (`_operate_named_site`)."""
    tools = offered(("fact", True, "pending"), results=results, more_tools=(WORKER,))
    assert {"browser_run_task", "present_research_answer"} <= set(tools)
    assert "browser_run_task" not in offered(("fact", True, "pending"), results=results)
