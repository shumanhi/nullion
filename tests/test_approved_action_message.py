"""After a yes there is one message, and every deletion asks once."""
from types import SimpleNamespace

import pytest

from nullion.approval_display import approved_action_failure, approved_action_message, deletion_card_guidance
from nullion.operator_commands import ApprovalCommandSuccess
from nullion.tools import ToolResult


def _done(tool, output, status="completed", error=None):
    return ToolResult("call", tool, status, output, error)


@pytest.mark.parametrize(("tool", "output", "title", "line"), [
    ("delete_live_tracker", {"action_receipt": {"object_name": "Concert *VIP*"}}, "TRACKER DELETED: Concert VIP", "check or alert"),
    ("delete_live_tracker", {"name": "Concert", "already_deleted": True}, "TRACKER ALREADY DELETED: Concert", "nothing left"),
    ("delete_cron", {"action_receipt": {"object_name": "日次"}}, "SCHEDULED TASK DELETED: 日次", "run anymore"),
    ("memory_forget", {"action_receipt": {"objects": ["cat", "tea"]}}, "MEMORY DELETED: cat, tea", "Earlier chats"),
    ("calendar_delete", {"summary": "Dinner"}, "EVENT DELETED: Dinner", "calendar"),
    ("email_send", {"to": ["a@example.test"], "subject": "Hi"}, "EMAIL SENT: Hi", "To a@example.test."),
])
def test_one_title_and_one_line(tool, output, title, line):
    text = approved_action_message(_done(tool, output))
    head, rest = text.split("\n\n")
    assert title in head and line in rest and "\n" not in rest


def test_nothing_is_called_done_that_failed():
    failed = _done("delete_live_tracker", {}, "failed", "busy")
    assert approved_action_message(failed) is None
    assert approved_action_message(_done("terminal_exec", {})) is None
    assert approved_action_failure(failed) == "I couldn’t delete this live tracker: busy"


def test_a_task_deleted_elsewhere_is_named(monkeypatch):
    from nullion import crons

    approval = SimpleNamespace(context={"scheduler_target": {"id": "j1", "name": "Morning"}})
    failed = _done("delete_cron", {"id": "j1"}, "failed", "No cron found")
    monkeypatch.setattr(crons, "get_cron", lambda *_args, **_kwargs: None)
    assert "ALREADY DELETED: Morning" in approved_action_message(failed, approval)
    monkeypatch.setattr(crons, "get_cron", lambda *_args, **_kwargs: object())
    assert approved_action_message(failed, approval) is None


def test_only_a_lasting_yes_is_named_below_the_result():
    assert ApprovalCommandSuccess("Allowed once: x.", "a", once=True).with_result("Result") == "Result"
    assert ApprovalCommandSuccess("Always allowed: x.", "a").with_result("Result") == "Result\n\nAlways allowed: x."


def test_guidance_follows_the_permission_that_is_in_force(tmp_path):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.approvals import create_approval_request
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    asked = deletion_card_guidance(runtime.store, "telegram_chat")
    assert "a live tracker or a scheduled task or a calendar event" in asked and "no card" not in asked
    approval = create_approval_request(requested_by="telegram_chat", action="use_tool", resource="delete_cron",
                                       context={"tool_name": "delete_cron", "tool_arguments": {"id": "j1"}})
    runtime.store.add_approval_request(approval)
    approve_request_with_mode(runtime, approval.approval_id, mode="always", source="test")
    lasting = deletion_card_guidance(runtime.store, "telegram_chat")
    assert "a live tracker or a calendar event" in lasting and "Deleting a scheduled task shows no card" in lasting
