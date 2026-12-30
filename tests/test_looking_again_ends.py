"""Reading saved text again and again ends, and a job's token limit also counts after its reading ended."""
from types import SimpleNamespace

import pytest
from hypothesis import given, strategies as st

from nullion.agent_turn.prepare import _LOOKS_IN_A_ROW, _limit_unproductive_inspections
from nullion.agent_turn.request import _SourceContext
from nullion.research_budget import JOB_TOKEN_LIMIT, prepare_model_request, research_context
from nullion.retained_work_context import INSPECT_TOOL, looks_in_a_row
from nullion.tools import ToolResult


def _look(number):
    return ToolResult(f"look{number}", INSPECT_TOOL, "completed", {"new_window_chars": 9, "windows": [
        {"invocation_id": "page", "json_pointer": "/text", "offset": number * 9, "shown_chars": 9}]})


def _program(number, *names):
    return ToolResult(f"program{number}", "code_mode", "completed", {"value": {"n": number}, "operations": [
        {"tool_name": name, "invocation_id": f"look{number}"} for name in names]})


def _source(rows, metadata=None):
    source = _SourceContext(inspection_available=True, metadata=metadata or {})
    _limit_unproductive_inspections(SimpleNamespace(results=rows, checkpoint=None), source)
    return source


PAGE = ToolResult("page", "pages_read", "completed", {"text": "Музей открыт"})


@pytest.mark.parametrize("count", [0, 1, _LOOKS_IN_A_ROW - 1, _LOOKS_IN_A_ROW, 12])
def test_opening_saved_text_ends_after_some_steps_in_a_row(count):
    source = _source([PAGE, *map(_look, range(count))])
    assert source.inspection_available is (count < _LOOKS_IN_A_ROW)


@given(st.lists(st.sampled_from(["look", "read", "scope"]), max_size=30))
def test_only_the_latest_series_counts(kinds):
    rows = [_look(n) if kind == "look" else ToolResult(
        f"other{n}", "pages_read" if kind == "read" else "request_tool_scope", "completed", {"n": n})
        for n, kind in enumerate(kinds)]
    after = kinds[len(kinds) - kinds[::-1].index("read"):] if "read" in kinds else kinds
    assert looks_in_a_row(rows, {}) == after.count("look")


@pytest.mark.parametrize("other", [
    ToolResult("next", "pages_read", "completed", {"text": "開館時間"}),
    ToolResult("next", "calendar_create", "completed", {"event_id": "1"}),
    _program(99, INSPECT_TOOL, "pages_read")])
def test_any_other_step_allows_it_again(other):
    rows = [PAGE, *map(_look, range(_LOOKS_IN_A_ROW)), other]
    assert looks_in_a_row(rows, {}) == 0 and _source(rows).inspection_available
    assert looks_in_a_row([*rows, _look(50)], {}) == 1


@pytest.mark.parametrize("nothing", [
    [ToolResult("p", "code_mode", "failed", {
        "executed": False, "executed_calls": 0, "reason": "invalid_tool_arguments",
        "validation_errors": [{"reason": "outside_current_scope"}]})],
    [ToolResult("p", "code_mode", "failed", {"reason": "code_mode_error"})],
    [ToolResult("r", "pages_read", "failed", {"executed": False})],
    [ToolResult("r", "pages_read", "completed", {}, response_requirements={"_native_reused_observation": {"same_request": True}})],
    [ToolResult("r", "pages_read", "failed", {"executed": False}),
     ToolResult("p", "code_mode", "completed", {"operations": [{"tool_name": "pages_read", "invocation_id": "r"}]})]])
def test_a_step_that_brought_nothing_does_not_allow_it_again(nothing):
    rows = [PAGE, *map(_look, range(_LOOKS_IN_A_ROW)), *nothing]
    assert looks_in_a_row(rows, {}) == _LOOKS_IN_A_ROW and not _source(rows).inspection_available


def test_a_program_that_only_works_on_saved_results_counts_too():
    rows = [PAGE, *map(_look, range(_LOOKS_IN_A_ROW - 1)), _program(99)]
    assert looks_in_a_row(rows, {}) == _LOOKS_IN_A_ROW and not _source(rows).inspection_available


def test_programs_alone_never_take_the_look_away():
    rows = [PAGE, *map(_program, range(_LOOKS_IN_A_ROW + 2))]
    assert looks_in_a_row(rows, {}) == 0 and _source(rows).inspection_available
    assert looks_in_a_row([*rows, _look(50), _program(60)], {}) == 2


def test_the_first_note_on_a_source_is_progress_but_a_second_one_is_not():
    def noted(n, identity):
        return ToolResult(f"noted{n}", INSPECT_TOOL, "completed", {
            "result_kind": "retained_evidence_inspection", "windows": [], "notes": [{"id": identity, "text": "締切は金曜"}]})

    rows = [PAGE, *map(_look, range(_LOOKS_IN_A_ROW)), noted(1, "a")]
    assert looks_in_a_row(rows, {}) == 0
    assert looks_in_a_row([*rows, noted(2, "a")], {}) == 1
    assert looks_in_a_row([*rows, noted(2, "a"), noted(3, "b")], {}) == 0


def test_choosing_tools_is_no_other_step():
    scope = ToolResult("scope", "request_tool_scope", "completed", {})
    rows = [PAGE, *map(_look, range(_LOOKS_IN_A_ROW)), scope]
    assert not _source(rows).inspection_available


def test_looks_of_one_step_and_those_inside_a_program_count_once():
    rows = [PAGE, *map(_look, range(20))]
    assert looks_in_a_row(rows, {f"look{n}": {"model_iteration": 3} for n in range(20)}) == 1
    assert looks_in_a_row([PAGE, _look(1), _program(1, INSPECT_TOOL)], {}) == 1


@pytest.mark.parametrize("scheduled", [True, False])
def test_a_jobs_tokens_count_after_reading_ended(monkeypatch, scheduled):
    monkeypatch.setenv("NULLION_JOB_TOKENS", "1000")
    with research_context() as budget:
        budget.activate()
        budget.scheduled = scheduled
        budget.finish_research("no_new_evidence")
        tools = {"tools": [{"name": "code_mode"}]}
        assert prepare_model_request(dict(tools), budget, protect_answer=True).phase == "writing"
        budget.record_stage("writing", 0, 1000)
        attempt = prepare_model_request(dict(tools), budget, protect_answer=True)
        assert attempt.phase == ("final_answer" if scheduled else "writing")
        assert budget.reason == (JOB_TOKEN_LIMIT if scheduled else "no_new_evidence")


@pytest.mark.parametrize("owed", [{"required_action": True}, {"production": True}])
def test_a_file_or_action_still_owed_keeps_its_tools_at_the_token_limit(monkeypatch, owed):
    monkeypatch.setenv("NULLION_JOB_TOKENS", "1000")
    with research_context() as budget:
        budget.activate()
        budget.scheduled = True
        budget.finish_research("no_new_evidence")
        budget.record_stage("writing", 0, 1000)
        request = {"tools": [{"name": "calendar_create"}]}
        assert prepare_model_request(request, budget, protect_answer=True, **owed).phase == "writing"
        assert request["tools"]


@pytest.mark.parametrize("reason", ["native_call_limit", "verified_public_outcomes"])
def test_a_reason_that_already_ends_in_the_answer_stays(monkeypatch, reason):
    monkeypatch.setenv("NULLION_JOB_TOKENS", "1000")
    with research_context() as budget:
        budget.activate()
        budget.scheduled = True
        budget.finish_research(reason)
        budget.record_stage("writing", 0, 1000)
        assert budget.writing() and budget.reason == reason
