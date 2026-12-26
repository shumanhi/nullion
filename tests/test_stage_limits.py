"""Each run records its time and tokens by stage and reports a stage that goes over."""

import pytest

from nullion import research_budget
from nullion.research_budget import STAGE_LIMITS, ResearchBudget


def _run(monkeypatch, spans, *, finished, effort="standard"):
    budget = ResearchBudget(effort=effort)
    for stage, start, end, tokens in spans:
        monkeypatch.setattr(research_budget.time, "monotonic", lambda end=end: end)
        budget.record_stage(stage, end - start, tokens)
    monkeypatch.setattr(research_budget.time, "monotonic", lambda: finished)
    return budget.stage_usage()


def test_a_quick_run_is_recorded_without_a_report(monkeypatch):
    stages = _run(monkeypatch, [("planning", 100, 104, 11_000), ("reading", 105, 125, 0),
                                ("writing", 127, 157, 19_000)], finished=158)
    assert {name: row["ms"] for name, row in stages.items()} == {
        "planning": 4000, "reading": 20_000, "writing": 30_000, "between_stages": 4000}
    assert not any(row["over"] for row in stages.values())


def test_reads_at_the_same_time_count_once(monkeypatch):
    stages = _run(monkeypatch, [("reading", 100, 130, 0), ("reading", 101, 129, 0)], finished=130)
    assert stages["reading"]["ms"] == 30_000 and stages["reading"]["calls"] == 2
    assert stages["between_stages"]["ms"] == 0


def test_time_nobody_owns_is_reported(monkeypatch):
    stages = _run(monkeypatch, [("planning", 100, 104, 11_000), ("reading", 118, 125, 0)], finished=126)
    assert stages["between_stages"]["ms"] == 15_000
    assert stages["between_stages"]["over"] == ["ms"]


@pytest.mark.parametrize("effort, over", [("focused", ["tokens"]), ("standard", ["tokens"]), ("extended", [])])
def test_a_request_for_more_research_gets_a_larger_limit(monkeypatch, effort, over):
    tokens = STAGE_LIMITS["writing"][1] + 1
    stages = _run(monkeypatch, [("writing", 100, 110, tokens)], finished=110, effort=effort)
    assert stages["writing"]["over"] == over


def test_going_over_never_ends_the_research(monkeypatch):
    budget = ResearchBudget()
    budget.activate()
    budget.record_stage("reading", 10_000)
    assert budget.stage_usage()["reading"]["over"] == ["ms"]
    assert not budget.writing() and budget.writing_started is None and budget.reason is None


def test_the_real_timing_recorders_fill_the_stages():
    from types import SimpleNamespace

    from nullion.agent_turn.telemetry import _record_agent_tool_timing, _record_model_timing
    from nullion.request_outcomes import RESEARCH_ANSWER_TOOL
    from nullion.tools import ToolInvocation, ToolResult

    events = []
    store = SimpleNamespace(add_conversation_event=events.append)
    turn = SimpleNamespace(state={"conversation_id": "c", "runtime_store": store}, iterations=1, scheduled_recovery=None)
    prepared = SimpleNamespace(
        turn=turn, source=SimpleNamespace(evidence_budget=None, messages=[]), prompt=SimpleNamespace(options={}),
        writer=SimpleNamespace(tool={"name": RESEARCH_ANSWER_TOOL}),
        provider=SimpleNamespace(calls=1, workflow=None, client=None, promoted=False))

    def model(phase, content=()):
        attempt = SimpleNamespace(
            evidence=SimpleNamespace(compact=False, skip=None, metrics={}), started=research_budget.time.perf_counter(),
            tools=[], options={"messages": []}, profile=None, phase=phase)
        _record_model_timing(prepared, attempt, {
            "content": list(content), "stop_reason": "tool_use", "usage": {"input_tokens": 100, "output_tokens": 20}})

    with research_budget.research_context() as budget:
        budget.source_names.add("page_reader")
        model(None)
        for tool in ("page_reader", "clock"):
            _record_agent_tool_timing(
                store, conversation_id="c", iteration=1, invocation=ToolInvocation(tool, tool, "p", {}),
                result=ToolResult(tool, tool, "completed", {}), duration_ms=5, artifact_count=0)
        model("research")
        model("research", [{"type": "tool_use", "name": RESEARCH_ANSWER_TOOL, "input": {"answer": "回答"}}])
        model("final_answer")
        # A reply in the writing window that publishes nothing is still writing.
        model("writing")
        stages = budget.stage_usage()
    assert {name: (row["calls"], row["tokens"]) for name, row in stages.items()} == {
        "planning": (1, 120), "reading": (1, 0), "other_tools": (1, 0), "review": (1, 120),
        "writing": (3, 360), "between_stages": (0, 0)}
    assert len(events) == 7
