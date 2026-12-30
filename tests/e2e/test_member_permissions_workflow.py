"""A member asks, only the admin decides, and the member gets the result."""

import asyncio
import json
import os
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")

ADMIN, ANA, BEN = "100", "201", "202"
REQUEST = "資料を見せて"
RESULT = "結果はこちらです"


@pytest.fixture
def lane(tmp_path, monkeypatch):
    from nullion import telegram_app, telegram_entrypoint, users
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_store import SuspendedTurn
    from nullion.tools import ToolExecutor, ToolInvocation, create_core_tool_registry

    home = tmp_path / "home"
    home.mkdir()
    target = home / "shared.txt"
    target.write_text("contents")
    people = tmp_path / "users.json"
    people.write_text(json.dumps({"multi_user_enabled": True, "users": [
        {"user_id": f"member_{name}", "display_name": name.title(), "role": "member",
         "workspace_id": f"workspace_{name}", "telegram_chat_id": chat} for name, chat in (("ana", ANA), ("ben", BEN))]}))
    monkeypatch.setattr(users, "_USERS_PATH", people)
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", ADMIN)
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "123456:synthetic")
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    sent = []

    async def deliver(bot_token, chat_id, text, *, reply_markup=None, **kwargs):
        sent.append((str(chat_id), text, reply_markup))
        return True

    monkeypatch.setattr(telegram_entrypoint, "_send_operator_telegram_delivery", deliver)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = create_core_tool_registry(workspace_root=home, allowed_roots=[home])
    runtime.active_tool_registry = registry
    executor = ToolExecutor(store=runtime.store, registry=registry)
    read = lambda principal: executor.invoke(  # noqa: E731
        ToolInvocation("read-1", "file_read", principal, {"path": str(target)}))

    class Orchestrator:
        resumed = 0

        def resume_turn(self, **kwargs):
            self.resumed += 1
            assert read("user:member_ana").status == "completed"
            return SimpleNamespace(suspended_for_approval=False, final_text=RESULT, artifacts=[], tool_results=[],
                                   reached_iteration_limit=False)

    settings = NullionSettings(telegram=TelegramSettings(
        bot_token="123456:synthetic", operator_chat_id=ADMIN, chat_enabled=True))
    orchestrator = Orchestrator()

    def ask():
        approval_id = read("user:member_ana").output["approval_id"]
        runtime.store.add_suspended_turn(SuspendedTurn(
            approval_id=approval_id, conversation_id=f"telegram:{ANA}", chat_id=ANA, message=f"/chat {REQUEST}",
            request_id=None, message_id=None, created_at=datetime.now(UTC),
            resume_token={"conversation_turn_id": "turn-ana"},
            messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": REQUEST}]}]))
        runtime.checkpoint()
        return approval_id

    service = telegram_app.ChatOperatorService(
        runtime, "123456:synthetic", ADMIN, settings, agent_orchestrator=orchestrator)
    return SimpleNamespace(runtime=runtime, registry=registry, settings=settings, orchestrator=orchestrator,
                           service=service, sent=sent, ask=ask, read=read)


def tap(lane, approval_id, person, action="allow_once"):
    from nullion import telegram_app

    shown, notices = [], []

    async def record(text, **kwargs):
        shown.append(text)
        return SimpleNamespace(edit_text=record, delete=lambda: asyncio.sleep(0))

    async def answer(text, **kwargs):
        notices.append(text)

    message = SimpleNamespace(chat=SimpleNamespace(id=int(person), send_action=lambda **_: asyncio.sleep(0)),
                              message_id=7, edit_text=record, reply_text=record, document=None, caption=None)
    query = SimpleNamespace(message=message, from_user=SimpleNamespace(id=int(person)), answer=answer,
                            data=telegram_app._build_callback_data(
                                kind="approval", action=action, record_id=approval_id))
    asyncio.run(lane.service.on_callback_query(SimpleNamespace(callback_query=query), None))
    return shown, notices


def status(lane, approval_id):
    return lane.runtime.store.get_approval_request(approval_id).status.value


def test_the_admin_gets_the_buttons_and_the_member_only_waits(lane):
    from nullion import telegram_app
    from nullion.workspace_notifications import broadcast_pending_approval

    approval_id = lane.ask()
    broadcast_pending_approval(lane.runtime, approval_id, settings=lane.settings)
    (chat, text, markup), = lane.sent
    assert chat == ADMIN and text.startswith("Ana ") and "1. " in text and markup is not None
    card = telegram_app._existing_pending_approval_card(lane.runtime, f"Tool approval requested: {approval_id}")
    assert card.reply_markup is None and approval_id not in card.text


@pytest.mark.parametrize("person", [ANA, BEN])
def test_members_cannot_decide_by_button_or_text(lane, person):
    from nullion.chat_operator import _auto_approval_command_for_message, handle_chat_operator_message
    from nullion.operator_commands import ADMIN_ONLY_COMMAND_REPLY

    approval_id = lane.ask()
    own = lane.read("telegram_chat")
    assert own.status == "completed"
    tap(lane, approval_id, person)
    for command in (f"/approve {approval_id}", f"/deny {approval_id}", "/approve 1", "/grants", "/restart",
                    "/restore latest", "/revoke-grant 1"):
        assert handle_chat_operator_message(
            lane.runtime, command, chat_id=person, settings=lane.settings, service=lane.service,
        ) == ADMIN_ONLY_COMMAND_REPLY
    assert status(lane, approval_id) == "pending" and lane.orchestrator.resumed == 0
    assert _auto_approval_command_for_message(lane.runtime, "yes", chat_id=ADMIN) is None


def test_the_admins_tap_sends_the_result_only_to_the_member(lane):
    approval_id = lane.ask()
    shown, _ = tap(lane, approval_id, ADMIN)
    assert status(lane, approval_id) == "approved" and lane.orchestrator.resumed == 1
    assert [chat for chat, text, _ in lane.sent if RESULT in text] == [ANA]
    assert not any(RESULT in text for text in shown)
    assert lane.read("user:member_ben").output["requires_approval"] is True


def test_the_admins_typed_approval_sends_the_result_only_to_the_member(lane):
    from nullion.chat_operator import handle_chat_operator_message

    approval_id = lane.ask()
    reply = handle_chat_operator_message(
        lane.runtime, f"/approve {approval_id}", chat_id=ADMIN, settings=lane.settings, service=lane.service,
        agent_orchestrator=lane.orchestrator)
    assert "Ana" in reply and RESULT not in reply
    assert [chat for chat, text, _ in lane.sent if RESULT in text] == [ANA]


def test_a_denied_member_is_told_and_nothing_runs(lane):
    approval_id = lane.ask()
    tap(lane, approval_id, ADMIN, "deny")
    assert status(lane, approval_id) == "denied" and lane.orchestrator.resumed == 0
    assert [chat for chat, *_ in lane.sent] == [ANA]


def test_the_web_app_names_the_person_and_can_decide(lane):
    from nullion.web_app import create_app

    approval_id = lane.ask()
    with TestClient(create_app(lane.runtime, lane.orchestrator, registry=lane.registry)) as client:
        row, = [row for row in client.get("/api/status?full=1").json()["approvals"] if row["approval_id"] == approval_id]
        assert row["requester_name"] == "Ana"
        reply = client.post(f"/api/approve/{approval_id}", json={"mode": "always"}).json()
        assert reply["ok"] is True and RESULT not in str(reply) and "Ana" in reply["confirmation_text"]
        assert [chat for chat, text, _ in lane.sent if RESULT in text] == [ANA]
        data = client.get("/api/status?full=1").json()
        assert {item["owner_name"] for item in data["boundary_rules"] if item["active"]} == {"Ana"}
    assert lane.read("user:member_ana").status == "completed"
    assert lane.read("user:member_ben").output["requires_approval"] is True


def test_a_paused_job_tells_the_member_and_asks_the_admin(lane):
    from nullion.workspace_notifications import broadcast_pending_approval

    approval_id = lane.ask()
    broadcast_pending_approval(lane.runtime, approval_id, settings=lane.settings, include_origin=True)
    assert [(chat, markup is not None) for chat, _, markup in lane.sent] == [(ANA, False), (ADMIN, True)]


@pytest.mark.parametrize("connected", [True, False])
def test_a_slack_member_gets_the_result_or_is_asked_to_repeat(lane, monkeypatch, connected):
    """Requests from other chat apps return through that app."""
    import nullion.workspace_notifications as notifications
    from nullion import users
    from nullion.member_approvals import resume_member_request
    from nullion.runtime_store import SuspendedTurn

    people = json.loads(users._USERS_PATH.read_text())
    people["users"][0].update(telegram_chat_id=None, messaging_channel="slack", messaging_user_id="U7")
    users._USERS_PATH.write_text(json.dumps(people))
    told = []
    monkeypatch.setattr(notifications, "deliver_text_to_target",
                        lambda target, text, **_: told.append((target.channel, target.target_id, text)) or True)
    approval_id = lane.read("user:member_ana").output["approval_id"]
    if connected:
        lane.runtime.store.add_suspended_turn(SuspendedTurn(
            approval_id=approval_id, conversation_id="slack:U7", chat_id="slack:U7", message=f"/chat {REQUEST}",
            request_id=None, message_id=None, created_at=datetime.now(UTC),
            resume_token={"conversation_turn_id": "turn-ana"},
            messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": REQUEST}]}]))
    from nullion.approval_decisions import approve_request_with_mode

    decision = approve_request_with_mode(lane.runtime, approval_id, mode="once", source="test")
    asyncio.run(resume_member_request(lane.runtime, decision.approval, orchestrator=lane.orchestrator,
                                      settings=lane.settings))
    (channel, target, text), = told
    assert (channel, target) == ("slack", "U7")
    assert (RESULT in text) is connected and ("again" in text) is not connected


@pytest.mark.parametrize("owner,channel,target", [
    ("workspace_ana", "web", "web:operator"), ("workspace_ana", "telegram", ADMIN),
    ("workspace_left", "telegram", ""), ("workspace_admin", "telegram", ADMIN)])
def test_a_scheduled_job_reads_with_its_owners_permissions(lane, tmp_path, monkeypatch, owner, channel, target):
    """Jobs saved before this rule may still name the admin's chat."""
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import (
        CronRunDeliveryCallbacks, cron_delivery_block_reason, cron_delivery_target, effective_cron_delivery_channel,
        run_cron_delivery_workflow, run_single_agent_cron_turn)
    from tests.e2e.test_scheduled_report_completion import text_response, tool_response
    from tests.workflow_provider_protocol import workflow_provider_reply

    private = tmp_path / "home/shared.txt"
    private.write_text("金庫の番号")
    monkeypatch.setattr(crons, "_runtime_db_path", lambda: lane.runtime.checkpoint_path)
    job = crons.CronJob(id="job-1", name="確認", schedule="0 9 * * *", task="ファイルの内容を報告してください。",
                        workspace_id=owner, delivery_channel=channel, delivery_target=target)
    assert crons._save_crons_db([job])
    asked = []

    class Model:
        def create(self, **kwargs):
            system = str(kwargs.get("system") or "")
            if "available_connector_providers" in system and "response_schema" in system:
                return text_response(json.dumps({
                    "requires_account_connector": False, "provider_ids": [], "confidence": 1, "write_tool_names": [],
                    "delivery_mode": "report_each_run", "chat_delivery_mode": "report"}))
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            asked.append(str(kwargs.get("messages")))
            if len(asked) == 1:
                return tool_response("file_read", {"path": str(private)})
            return text_response("確認しました: 金庫の番号" if "金庫の番号" in asked[-1] else "確認できませんでした。")

    told = []
    result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda saved: effective_cron_delivery_channel(saved, settings=lane.settings),
        delivery_target=lambda saved, where: cron_delivery_target(saved, where, settings=lane.settings),
        run_agent_turn=lambda saved, conversation, delivery_conversation_id=None: run_single_agent_cron_turn(
            saved, conversation, label="Scheduled task", orchestrator=AgentOrchestrator(model_client=Model()),
            runtime=lane.runtime, tool_registry=lane.registry, settings=lane.settings,
            delivery_conversation_id=delivery_conversation_id),
        record_event=lambda *args, **kwargs: None, block_reason=cron_delivery_block_reason,
        save_web_delivery=lambda *args: told.append("web") or None,
        send_platform_delivery=lambda saved, where, chat, text, **kwargs: told.append((chat, text)) or True,
        health_store_path=lane.runtime.checkpoint_path))
    pending = [row for row in lane.runtime.store.list_approval_requests() if row.status.value == "pending"]
    if owner == "workspace_admin":
        assert not pending and any(chat == ADMIN and "金庫の番号" in text for chat, text in told), (result, told)
        return
    assert not any("金庫の番号" in text for text in asked) and "金庫の番号" not in str(told), (asked, told)
    assert not any(row[0] == ADMIN for row in told if isinstance(row, tuple)), told
    if owner == "workspace_ana":
        assert [row.requested_by for row in pending] == ["user:member_ana"], result
        lane.service.agent_orchestrator = AgentOrchestrator(model_client=Model())
        lane.sent.clear()
        tap(lane, pending[0].approval_id, ADMIN)
        assert any("金庫の番号" in text for chat, text, _ in lane.sent if chat == ANA), (asked[-1], lane.sent)
        assert not any("金庫の番号" in text for chat, text, _ in lane.sent if chat == ADMIN), lane.sent
    else:
        assert not asked and not pending and result.get("reason") == "cron_owner_without_access", result


@pytest.mark.parametrize("person,arrives", [
    ("user:member_ana", ("telegram", ANA)), ("user:member_cid", ("web", "")), ("telegram_chat", ("telegram", ADMIN))])
def test_a_job_started_by_hand_from_telegram_reports_to_the_person_who_started_it(
        lane, tmp_path, monkeypatch, person, arrives):
    """Cid has no chat, so the result has nowhere to go and must not reach the admin."""
    from nullion import cron_delivery, crons, telegram_entrypoint, users
    from nullion.tools import ToolInvocation

    saved = users.load_user_registry()
    saved.users.append(users.NullionUser("member_cid", "Cid", workspace_id="workspace_cid"))
    users.save_user_registry(saved)
    started = []

    def capture(job, *, callbacks, **kwargs):
        channel = callbacks.effective_channel(job)
        started.append((channel, callbacks.delivery_target(job, channel)))
        return {"cron_delivery_status": "deferred"}

    monkeypatch.setattr(cron_delivery, "start_manual_cron_background_delivery", capture)
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "service.db")
    service = telegram_entrypoint._build_runtime_service_from_settings(
        checkpoint_path=tmp_path / "service.db",
        service_factory=lambda runtime, **kwargs: SimpleNamespace(runtime=runtime))
    workspace = "workspace_admin" if person == "telegram_chat" else person.replace("user:member", "workspace")
    crons.save_crons([crons.CronJob(id="job-1", name="確認", schedule="0 9 * * *", task="報告",
                                    workspace_id=workspace, delivery_channel="telegram", delivery_target=ADMIN)])
    result = service.runtime.active_tool_registry.invoke(ToolInvocation("i", "run_cron", person, {"id": "job-1"}))
    assert started == [arrives], result


@pytest.mark.parametrize("conversation", ["web:operator", f"telegram:{ADMIN}", "cron:job-1", f"telegram:{ANA}"])
def test_a_failed_continuation_never_starts_over(lane, monkeypatch, conversation):
    """A job started by the admin can be paused in the admin's own chat. The member still gets the answer, as themselves."""
    import nullion.workspace_notifications as notifications
    from nullion import chat_operator
    from nullion.approval_continuation import ASK_AGAIN
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.member_approvals import resume_member_request
    from nullion.runtime_store import SuspendedTurn

    replayed, resumed, told = [], [], []

    class Orchestrator:
        def resume_turn(self, **kwargs):
            resumed.append(kwargs["principal_id"])
            raise RuntimeError("model unavailable")

    def replay(runtime, *, chat_id, **kwargs):
        replayed.append(chat_operator._principal_id_for_chat(chat_id, lane.settings))
        return RESULT

    monkeypatch.setattr(chat_operator, "_render_chat_turn", replay)
    monkeypatch.setattr(notifications, "deliver_text_to_target",
                        lambda target, text, **_: told.append((target.target_id, text)) or True)
    approval_id = lane.read("user:member_ana").output["approval_id"]
    lane.runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=approval_id, conversation_id=conversation, chat_id=conversation.removeprefix("telegram:"),
        message=f"/chat {REQUEST}", request_id=None, message_id=None, created_at=datetime.now(UTC),
        resume_token={"conversation_turn_id": "turn-ana"},
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": REQUEST}]}]))
    decision = approve_request_with_mode(lane.runtime, approval_id, mode="once", source="test")
    asyncio.run(resume_member_request(
        lane.runtime, decision.approval, orchestrator=Orchestrator(), settings=lane.settings))
    assert replayed == [] and resumed == ["user:member_ana"]
    if conversation == f"telegram:{ANA}":
        assert told == [] and [chat for chat, *_ in lane.sent] == [ANA] and "Please ask again" in lane.sent[0][1]
        return
    assert lane.sent == [] and told == [(ANA, ASK_AGAIN)]


def ask_from(lane, monkeypatch, conversation, *, web=False):
    """Pause Ana's request in a conversation and record what the model is asked to continue."""
    import nullion.workspace_notifications as notifications
    from nullion.approvals import create_approval_request
    from nullion.runtime_store import SuspendedTurn

    lane.resumed, lane.told = [], []

    class Orchestrator:
        def resume_turn(self, **kwargs):
            lane.resumed.append(kwargs["principal_id"])
            return SimpleNamespace(suspended_for_approval=False, final_text=RESULT, artifacts=[], tool_results=[],
                                   reached_iteration_limit=False)

    monkeypatch.setattr(notifications, "deliver_text_to_target",
                        lambda target, text, **_: lane.told.append((target.target_id, text)) or True)
    if web:
        request = create_approval_request(
            requested_by="user:member_ana", action="allow_boundary", resource="https://example.test/",
            request_kind="boundary_policy", context={"boundary_kind": "outbound_network",
                                                     "target": "https://example.test/", "tool_name": "web_fetch"})
        lane.runtime.store.add_approval_request(request)
        approval_id = request.approval_id
    else:
        approval_id = lane.read("user:member_ana").output["approval_id"]
    lane.runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=approval_id, conversation_id=conversation, chat_id=conversation,
        message=f"/chat {REQUEST}", request_id=None, message_id=None, created_at=datetime.now(UTC),
        resume_token={"conversation_turn_id": "turn-ana"},
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": REQUEST}]}]))
    return approval_id, Orchestrator()


def test_an_already_allowed_request_continues_as_the_member_in_the_web_app(lane, monkeypatch):
    """Nullion can stop after the yes is saved. The next click must not use the admin's permissions."""
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.web_app import _resume_web_turn_from_snapshot, create_app

    approval_id, orchestrator = ask_from(lane, monkeypatch, "web:operator")
    approve_request_with_mode(lane.runtime, approval_id, mode="once", source="test")
    guarded = _resume_web_turn_from_snapshot(
        lane.runtime, approval_id=approval_id, orchestrator=orchestrator, registry=lane.registry)
    assert lane.resumed == [] and RESULT not in str(guarded)
    with TestClient(create_app(lane.runtime, orchestrator, registry=lane.registry)) as client:
        for _ in range(2):
            reply = client.post(f"/api/approve/{approval_id}", json={"mode": "once"}).json()
            assert reply["ok"] is True and reply["already_handled"] is True and RESULT not in str(reply)
    assert lane.resumed == ["user:member_ana"]
    assert [chat for chat, _ in lane.told] == [ANA] and RESULT in lane.told[0][1]


@pytest.mark.parametrize("surface", ["web", "telegram"])
def test_a_member_continues_when_the_admin_allows_all_web_access(lane, monkeypatch, surface):
    import time

    from nullion.approvals import create_approval_request
    from nullion.web_app import create_app

    approval_id, orchestrator = ask_from(lane, monkeypatch, "slack:U9", web=True)
    own = create_approval_request(
        requested_by="web:operator", action="allow_boundary", resource="https://other.test/",
        request_kind="boundary_policy", context={"boundary_kind": "outbound_network",
                                                 "target": "https://other.test/", "tool_name": "web_fetch"})
    lane.runtime.store.add_approval_request(own)
    if surface == "web":
        with TestClient(create_app(lane.runtime, orchestrator, registry=lane.registry)) as client:
            reply = client.post(f"/api/approve/{own.approval_id}", json={"mode": "run"}).json()
        assert reply["auto_approved_ids"] == [approval_id] and RESULT not in str(reply)
    else:
        lane.service.agent_orchestrator = orchestrator
        tap(lane, own.approval_id, ADMIN, "allow_session")
    deadline = time.monotonic() + 10
    while not lane.told and time.monotonic() < deadline:
        time.sleep(0.02)
    assert status(lane, approval_id) == "approved" and lane.resumed == ["user:member_ana"]
    assert [chat for chat, _ in lane.told] == [ANA] and RESULT in lane.told[0][1]
