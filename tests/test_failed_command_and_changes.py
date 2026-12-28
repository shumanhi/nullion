"""A command that ran to its end may have changed something. It is not repeated, and changes nobody can judge stay held back."""
import pytest

from nullion import code_mode
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from tests.test_code_mode import execute

ENDED = {"command_executed": True, "execution_outcome": "nonzero_exit", "exit_code": 1}


def _row(name, output, status="failed"):
    spec = ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5)
    row = ToolResult(f"{name}-1", name, status, output)
    assert code_mode.remember_unconfirmed_write(row, spec, {"to": "ana"})
    return row


@pytest.mark.parametrize("output, still_open", [
    (ENDED, False),
    ({"command_executed": True, "execution_outcome": "timeout"}, True),
    ({"reason": "timeout"}, True),   # a sent mail, a booking or a payment without an answer
    ({}, True),
])
def test_only_a_command_that_ran_to_its_end_is_settled(output, still_open):
    row = _row("change", output)
    assert code_mode.write_outcome_open(row) is still_open
    signature = code_mode._write_signature("change", {"to": "ana"})
    assert code_mode._open_writes([signature], [row]) == ([signature] if still_open else [])
    # An interrupted change without any receipt stays open as well.
    assert code_mode._open_writes(["[\"other\", {}]"], [row]) == ["[\"other\", {}]"]


def test_a_failed_command_is_never_run_again_by_itself(monkeypatch):
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    ran, registry = [], ToolRegistry()

    def command(invocation):
        ran.append(invocation)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", dict(ENDED), "Command failed with exit code 1")

    registry.register(ToolSpec("run", "run", ToolRiskLevel.LOW, ToolSideEffectClass.DANGEROUS_EXEC, False, 5,
                               input_schema={"type": "object"}), command)
    state = {"tool_registry": registry, "messages": []}
    code_mode.offer_code_mode(registry.list_tool_definitions(), registry, state=state)
    for step in ("first", "second"):
        state = {**state, **code_mode.execute_if_selected(state, [{"type": "tool_use", "id": step, "name": code_mode.TOOL_NAME,
            "input": {"tool_names": ["run"], "code": "call_tool('run', {'command': 'send'})"}}], execute=execute)}
    assert len(ran) == 1
    assert state["tool_results"][-1].output["reason"] == "code_mode_unknown_write_outcome"
