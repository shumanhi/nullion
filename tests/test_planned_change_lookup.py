"""The saved items that a planned change needs an ID from arrive with the plan. The model still picks the item."""
import json
import re

import pytest

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolInvocation, ToolRegistry, register_reminder_tools
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence

CHAT = "web:fixture"


def _turn(tmp_path, monkeypatch, texts, plan, act, *, list_fails=False):
    """Run one turn against real reminders. `act` gets each list the model can see and returns its next content."""
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = ToolRegistry()
    register_reminder_tools(registry, runtime, default_chat_id=CHAT)
    for hour, text in enumerate(texts):
        assert registry.invoke(ToolInvocation(text, "set_reminder", CHAT, {
            "text": text, "due_at": f"2031-03-04T{hour + 10}:00:00+00:00"})).status == "completed"
    if list_fails:
        monkeypatch.setattr(type(runtime.store), "list_reminders", lambda _store: 1 / 0)
    calls = []

    class Client:
        def create(self, **kwargs):
            shown = json.dumps(kwargs["messages"], ensure_ascii=False)
            calls.append(set(re.findall(r'task_id\W+(task-\w+)', shown)))
            content = [{"type": "tool_use", "id": "plan", "name": "request_tool_scope", "input": plan}] if len(calls) == 1 \
                else act(len(calls), sorted(calls[-1]))
            return {"stop_reason": "tool_use" if content[0]["type"] == "tool_use" else "end_turn", "content": content}

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id=CHAT, principal_id=CHAT, user_message="Cambia ese recordatorio.", conversation_history=[],
        tool_registry=ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence()),
        policy_store=None, approval_store=None, max_iterations=6)
    return result, calls, [row.text for row in runtime.store.reminders.values()]


def _say(text):
    return [{"type": "text", "text": text}]


def _plan(*tools, required=()):
    return {"capabilities": ["scheduler_mutate", "scheduler_read"], "tool_names": list(tools), "required_tool_names": list(required),
            "required_outcomes": [{"id": "goal", "kind": "action", "description": "変更"}]}


@pytest.mark.parametrize("tool, change", [("update_reminder", {"text": "Revisar"}), ("delete_reminder", {})])
def test_the_model_can_change_the_item_right_after_its_plan(tmp_path, monkeypatch, tool, change):
    def act(call, ids):
        return [{"type": "tool_use", "id": "change", "name": tool, "input": {"task_id": ids[0], **change}}] if call == 2 else _say("Listo.")

    result, calls, left = _turn(tmp_path, monkeypatch, ["確認する"], _plan(tool, "list_reminders", required=[tool]), act)
    assert [row.tool_name for row in result.tool_results] == ["request_tool_scope", "list_reminders", tool]
    # No further call: the receipt proves the goal although the answer brings no update for it.
    assert len(calls) == 3 and len(calls[1]) == 1 and result.final_text == "Listo."
    assert [row["status"] for row in result.workflow_checkpoint["outcomes"].values()] == ["verified"]
    assert left == (["Revisar"] if tool == "update_reminder" else [])


@pytest.mark.parametrize("texts", [["Lampe prüfen", "Lampe im Keller prüfen"], ["Etwas anderes"], []])
def test_with_several_items_another_one_or_none_the_model_can_ask_and_nothing_changes(tmp_path, monkeypatch, texts):
    result, calls, left = _turn(tmp_path, monkeypatch, texts, _plan("delete_reminder", "list_reminders", required=["delete_reminder"]),
                                lambda call, ids: _say("Welche meinst du?"))
    assert [row.tool_name for row in result.tool_results][:2] == ["request_tool_scope", "list_reminders"]
    assert "delete_reminder" not in [row.tool_name for row in result.tool_results]
    assert len(calls[1]) == len(texts) and left == texts


@pytest.mark.parametrize("plan", [
    _plan("list_reminders", "set_reminder", required=["set_reminder"]),
    _plan("list_reminders", required=["list_reminders"])])
def test_a_plan_that_changes_no_saved_item_reads_nothing_by_itself(tmp_path, monkeypatch, plan):
    result, calls, _ = _turn(tmp_path, monkeypatch, ["確認する"], plan, lambda call, ids: _say("Hola."))
    assert not calls[1] and [row.tool_name for row in result.tool_results][:1] == ["request_tool_scope"]


def test_the_turn_goes_on_if_the_list_cannot_be_read(tmp_path, monkeypatch):
    result, calls, left = _turn(tmp_path, monkeypatch, ["確認する"], _plan("delete_reminder", "list_reminders", required=["delete_reminder"]),
                                lambda call, ids: _say("Ahora no puedo ver los recordatorios."), list_fails=True)
    assert [(row.tool_name, row.status) for row in result.tool_results][1] == ("list_reminders", "failed")
    assert len(calls) >= 2 and left == ["確認する"]
