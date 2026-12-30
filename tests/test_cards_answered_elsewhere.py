"""A card that was answered in another channel goes away in the web app."""
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from nullion.approvals import create_approval_request
from nullion.runtime import bootstrap_persistent_runtime
from nullion.task_frames import (
    TaskFrame, TaskFrameExecutionContract, TaskFrameFinishCriteria, TaskFrameOperation, TaskFrameOutputContract,
    TaskFrameStatus,
)
from nullion.tools import ToolRegistry
from nullion.web_app import create_app


class Orchestrator:
    """Only says whether a task still runs in the web process."""

    def __init__(self, status):
        self.status = status

    def get_status(self):
        return [SimpleNamespace(status=self.status)]


def _card(runtime, resource="https://example.com"):
    card = create_approval_request(requested_by="telegram_chat", action="allow_boundary", resource=resource,
                                   request_kind="boundary_policy", context={})
    runtime.store.add_approval_request(card)
    runtime.checkpoint()
    return card.approval_id


def _notice(action_id="act-1"):
    return {"action_id": action_id, "owner": "doctor", "status": "pending", "action_type": "review",
            "recommendation_code": "review_example", "summary": "Example", "source_reason": "source=test", "reason": None,
            "error": None, "severity": "low"}


@pytest.fixture
def channels(tmp_path, monkeypatch, request):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    web = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    answered, waiting = _card(web), _card(web, "https://example.org")
    web.store.add_doctor_action(_notice())
    web.checkpoint()
    app = create_app(web, orchestrator=Orchestrator(getattr(request, "param", "complete")),
                     registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]))
    # Telegram runs as its own process on the same database.
    telegram = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    with TestClient(app) as client:
        yield SimpleNamespace(web=web, telegram=telegram, client=client, answered=answered, waiting=waiting)


def _cards(client):
    data = client.get("/api/status?full=1").json()
    return {card["approval_id"]: card["status"] for card in data["approvals"]}, data["health"], data


@pytest.mark.parametrize("channels", ["complete", "running"], indirect=True)
@pytest.mark.parametrize("answer", ["approve", "deny"])
def test_a_card_answered_in_telegram_is_answered_in_the_web_app(channels, answer):
    before, health, _ = _cards(channels.client)
    assert set(before.values()) == {"pending"}
    version = channels.client.get("/api/status/cards").json()["version"]
    assert channels.client.get("/api/status/cards").json()["version"] == version

    if answer == "approve":
        channels.telegram.approve_approval_request(channels.answered, principal_id="telegram_chat", permissions=(), actor="operator")
    else:
        channels.telegram.deny_approval_request(channels.answered, actor="operator")

    assert channels.client.get("/api/status/cards").json()["version"] != version
    after, health_after, data = _cards(channels.client)
    assert after == {channels.answered: "approved" if answer == "approve" else "denied", channels.waiting: "pending"}
    assert health_after["attention_needed"] == health["attention_needed"] - 1
    assert next(card for card in data["approvals"] if card["approval_id"] == channels.answered)["decided_at"]


@pytest.mark.parametrize("channels", ["complete", "running"], indirect=True)
def test_a_doctor_notice_closed_elsewhere_is_closed_in_the_web_app(channels):
    _, health, _ = _cards(channels.client)
    channels.telegram.store.update_doctor_action({**_notice(), "status": "completed"})
    channels.telegram.checkpoint()
    _, after, data = _cards(channels.client)
    assert [a["status"] for a in data["doctor_actions"] if a["action_id"] == "act-1"] in ([], ["completed"])
    assert after["attention_needed"] == health["attention_needed"] - 1


def test_a_card_answered_in_the_web_app_cannot_be_answered_again_in_telegram(channels):
    from nullion.approvals import ApprovalDecisionConflict

    channels.web.deny_approval_request(channels.answered, actor="operator")
    with pytest.raises(ApprovalDecisionConflict):
        channels.telegram.approve_approval_request(channels.answered, principal_id="telegram_chat", permissions=(), actor="operator")
    saved = bootstrap_persistent_runtime(channels.web.checkpoint_path)
    assert saved.store.get_approval_request(channels.answered).status.value == "denied"


@pytest.mark.parametrize("refreshed", [False, True])
@pytest.mark.parametrize(("web_answer", "press", "says"), [
    ("deny", "allow_once", "This request was already denied."), ("approve", "deny", "This request was already approved."),
])
def test_an_old_telegram_button_says_the_card_was_answered(channels, refreshed, web_answer, press, says):
    from nullion.approvals import ApprovalDecisionConflict
    from nullion.telegram_app import _execute_decision_action, _refresh_runtime_from_checkpoint

    if web_answer == "deny":
        channels.web.deny_approval_request(channels.answered, actor="operator")
    else:
        channels.web.approve_approval_request(channels.answered, principal_id="telegram_chat", permissions=(), actor="operator")
    if refreshed:
        assert _refresh_runtime_from_checkpoint(channels.telegram, force=True)
    service = SimpleNamespace(runtime=channels.telegram, agent_orchestrator=None, model_client=None, settings=None)
    with pytest.raises(ApprovalDecisionConflict, match=says):
        _execute_decision_action(service, kind="approval", action=press, record_id=channels.answered, chat_id="1")


@pytest.mark.parametrize(("card_turn", "current", "waits"), [
    ("turn-1", True, True),  # A second question of the same request, or the same card asked again, long after the wait began.
    ("turn-1", False, True),
    ("turn-2", True, False),  # A card of another request in the same chat.
    (None, True, True),
    (None, False, False),  # The card names no request, and the chat went on to another task.
])
def test_a_task_waits_only_for_a_card_of_its_own_request(channels, card_turn, current, waits):
    from dataclasses import replace

    from nullion.suspended_turns import SuspendedTurn
    from nullion.web_app import _cleanup_dead_task_frames

    store, since = channels.web.store, datetime.now(UTC) - timedelta(minutes=11)
    channels.web.deny_approval_request(channels.answered, actor="operator")
    asked = since + timedelta(minutes=10)
    store.add_approval_request(replace(store.get_approval_request(channels.waiting), created_at=asked))
    store.add_suspended_turn(SuspendedTurn(
        approval_id=channels.waiting, conversation_id="telegram_chat", chat_id="1", message="/chat example", request_id=None,
        message_id=None, created_at=asked, messages_snapshot=[],
        resume_token={"conversation_turn_id": card_turn} if card_turn else None,
    ))
    store.add_task_frame(TaskFrame(
        frame_id="frame-1", conversation_id="telegram_chat", branch_id="b", source_turn_id="turn-1", parent_frame_id=None,
        status=TaskFrameStatus.WAITING_APPROVAL, operation=TaskFrameOperation.ANSWER_WITH_CONTEXT, target=None,
        execution=TaskFrameExecutionContract(), output=TaskFrameOutputContract(), finish=TaskFrameFinishCriteria(),
        summary="Example task", created_at=since, updated_at=since,
    ))
    store.set_active_task_frame_id("telegram_chat", "frame-1" if current else None)
    channels.web.checkpoint()
    _, _, data = _cards(channels.client)
    assert ("frame-1" in {frame["frame_id"] for frame in data["task_frames"] if frame["status"] == "waiting_approval"}) is waits
    _cleanup_dead_task_frames(channels.web)
    assert channels.web.store.get_task_frame("frame-1").status is (
        TaskFrameStatus.WAITING_APPROVAL if waits else TaskFrameStatus.CANCELLED)
