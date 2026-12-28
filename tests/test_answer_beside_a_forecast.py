"""Pages and the weather in one plan: the writer gets whole pages and the forecast, and a written answer is kept."""
from types import SimpleNamespace

from nullion.agent_turn import discovery, model_step
from nullion.agent_turn.writer import _pages_beside_a_forecast
from nullion.page_answer import PageEvidence, _bound_update
from nullion.tools import ToolResult


def _scope(**extra):
    return ToolResult("s", "request_tool_scope", "completed", {
        "capabilities": ["weather", "web"], "evidence_policy": "fresh",
        "selected_tool_names": ["browser_read_pages", "weather_forecast"],
        "required_tool_names": ["browser_read_pages"], **extra}, None)


def _row(kind="fact", **extra):
    return {"kind": kind, "required": True, "status": "pending", "description": "Ein Teil", **extra}


READ = ToolResult("r", "browser_read_pages", "completed", {"documents": []}, None)
WEATHER = ToolResult("w", "weather_forecast", "completed", {"daily": [{"date": "2026-12-30"}]}, None)
REGISTRY = SimpleNamespace(list_specs=lambda: [])


def _done(results, rows, **turn):
    return discovery._companion_lookups_done(
        {"public_reads_stay_open": True, "tool_results": results, "tool_registry": REGISTRY, **turn},
        SimpleNamespace(outcomes=rows))


def test_the_answer_is_written_once_pages_and_forecast_are_in():
    assert _done([_scope(), READ, WEATHER], {"a": _row()})
    assert not _done([_scope(), READ], {"a": _row()})
    assert not _done([_scope(), WEATHER], {"a": _row()})
    # A change is still open, or an account can need more than one read.
    assert not _done([_scope(), READ, WEATHER], {"a": _row(), "b": _row("action")})
    assert not _done([_scope(capabilities=["weather", "web", "email"]), READ, WEATHER], {"a": _row()})


def test_whole_pages_are_offered_only_beside_a_completed_forecast():
    scope = _scope().output
    assert _pages_beside_a_forecast(scope, {"a": _row()}, [_scope(), READ, WEATHER])
    assert not _pages_beside_a_forecast(scope, {"a": _row()}, [_scope(), READ])
    assert not _pages_beside_a_forecast(scope, {"a": _row(), "b": _row("artifact")}, [_scope(), READ, WEATHER])


def test_a_forecast_proves_a_fact_by_its_reference_only():
    evidence = PageEvidence()
    evidence.forecast_references = {"E1": "w"}
    proof = {"id": "a", "evidence": [{"page": "E1", "quote": None}, {"page": "E2", "quote": "x"}]}
    assert _bound_update(proof, evidence, {})["evidence"] == [{"evidence_ref": "E1"}]


def _state(*later, outcomes=None, **extra):
    return {"user_message": "Zeig mir die Züge", "workflow_checkpoint": SimpleNamespace(outcomes=outcomes or {}),
            "messages": [{"role": "assistant", "content": "Alte Antwort"},
                         {"role": "user", "content": [{"type": "text", "text": "Zeig mir die Züge"}]}, *later], **extra}


WRITTEN = {"role": "assistant", "content": [{"type": "text", "text": "Der Zug fährt um 9:35."}]}
CALL = {"role": "assistant", "content": [{"type": "text", "text": "Moment"}, {"type": "tool_use", "name": "x"}]}
NUDGE = {"role": "user", "content": [{"type": "text", "text": "Request completion state"}]}


def test_an_answer_that_a_check_sent_back_is_kept():
    assert model_step._answer_sent_back(_state(WRITTEN, NUDGE, CALL)) == "Der Zug fährt um 9:35."
    # Never an answer of an earlier turn, and never text beside a call.
    assert model_step._answer_sent_back(_state(CALL, NUDGE)) is None


def test_an_open_change_is_named_below_the_kept_answer():
    reply = model_step._answer_sent_back(_state(WRITTEN, NUDGE, outcomes={
        "a": _row(), "b": _row("action", description="Wetter täglich melden")}))
    assert reply.endswith("**Not done yet**\n- Wetter täglich melden") and "Ein Teil" not in reply
