"""Calendar approvals through the real tool, policy, chat and scheduler boundaries. The calendar is a fake."""
import asyncio
from datetime import UTC, datetime, timedelta
import json
import os
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")

TOOLS = ("calendar_create", "calendar_update", "calendar_respond", "calendar_delete")
ARGUMENTS = {
    "calendar_create": {"summary": "定例会議", "start": "2027-01-05T09:00:00-05:00", "end": "2027-01-05T10:00:00-05:00"},
    "calendar_update": {"event_id": "evt-1", "start": "2027-01-06T09:00:00-05:00", "end": "2027-01-06T10:00:00-05:00"},
    "calendar_respond": {"event_id": "evt-1", "response_status": "declined"},
    "calendar_delete": {"event_id": "evt-1"},
}


class Calendar:
    """The provider's HTTP boundary."""
    def __init__(self):
        self.reads, self.writes, self.broken, self.write_error = [], [], False, False

    def request(self, invocation, *, provider_id, url, params=None, method="GET", json_payload=None):
        event = {
            "id": url.rsplit("/", 1)[-1], "status": "confirmed", "summary": "Réunion trimestrielle",
            "start": {"dateTime": "2027-01-05T09:00:00-05:00", "timeZone": "America/New_York"},
            "end": {"dateTime": "2027-01-05T10:00:00-05:00", "timeZone": "America/New_York"},
            "organizer": {"email": "organizer@example.test", "displayName": "Dana Example"},
            "attendees": [{"email": "me@example.test", "self": True, "responseStatus": "needsAction"},
                          {"email": "guest@example.test", "responseStatus": "accepted"}],
        }
        if method == "GET":
            self.reads.append(url)
            if self.broken:
                raise RuntimeError("synthetic calendar outage")
            return event
        self.writes.append((method, url, json_payload))
        if self.write_error:
            raise RuntimeError("synthetic calendar write failure")
        return {} if method == "DELETE" else {**event, **(json_payload or {}), "id": event["id"]}


def fixture(tmp_path, monkeypatch, *, connector_rule=True):
    from nullion import tools
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    calendar = Calendar()
    monkeypatch.setattr(tools, "_default_calendar_connector_provider_id",
                        lambda principal_id, require_write=False: "custom_connector_provider")
    monkeypatch.setattr(tools, "_connector_connection_for_invocation", lambda invocation, provider_id:
                        SimpleNamespace(provider_profile="https://calendar.example.test", permission_mode="write"))
    monkeypatch.setattr(tools, "_connector_json_request", calendar.request)
    if connector_rule:
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            "saved-connector", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW,
            "custom_connector_provider:*", "fixture", datetime.now(UTC)))
    registry = tools.ToolRegistry(plugin_registration_allowed=True)
    tools.register_connector_plugin(registry)
    runtime.active_tool_registry = registry
    return runtime, registry, calendar


def call(runtime, registry, tool, principal="web:calendar", arguments=None, **extra):
    from nullion.tools import ToolExecutor, ToolInvocation

    return ToolExecutor(store=runtime.store, registry=registry).invoke(ToolInvocation(
        f"call-{tool}-{len(runtime.store.list_approval_requests())}", tool, principal,
        arguments or ARGUMENTS[tool], **extra))


def restart(runtime, registry):
    from nullion.runtime import bootstrap_persistent_runtime

    runtime.checkpoint(force=True)
    restored = bootstrap_persistent_runtime(runtime.checkpoint_path)
    restored.active_tool_registry = registry
    return restored


def grants(runtime, tool):
    """Standing permissions. An Allow once decision also leaves a record, bound to its exact action."""
    return [row for row in runtime.store.list_permission_grants() if row.permission == f"tool:{tool}"
            and (runtime.store.get_approval_request(row.approval_id).context or {}).get("decision_mode") == "always"]


@pytest.mark.parametrize("tool", TOOLS)
def test_web_choices_name_the_event_and_always_allow_has_no_expiry(tmp_path, monkeypatch, tool):
    from nullion.approval_display import approval_display_from_request
    from nullion.web_app import create_app

    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    first = call(runtime, registry, tool)
    approval_id = first.output["approval_id"]
    display = approval_display_from_request(runtime.store.get_approval_request(approval_id))
    assert display.choices == ("Allow once", "Always allow", "Deny")
    assert "Always allow covers" in display.copy and "until you revoke it" in display.copy
    assert "Action:" in display.detail and "Organizer:" in display.detail and "When: Jan 5, 2027" in display.detail
    if tool == "calendar_create":
        assert "定例会議" in display.detail and not calendar.reads
    else:
        assert "Réunion trimestrielle" in display.detail and "Dana Example" in display.detail
        assert len(calendar.reads) == 1
    if tool == "calendar_update":
        assert "Start: Jan 6, 2027" in display.detail
    if tool == "calendar_respond":
        assert "Decline this invitation" in display.detail
    assert not calendar.writes

    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
        body = client.post(f"/api/approve/{approval_id}", json={"mode": "always", "expires": None}).json()
        assert body["ok"], body
    saved, = grants(runtime, tool)
    assert saved.expires_at is None
    assert not any(grants(runtime, other) for other in TOOLS if other != tool)

    restored = restart(runtime, registry)
    reads, writes = len(calendar.reads), len(calendar.writes)
    calendar.broken = tool != "calendar_respond"
    from nullion import approvals

    class Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(days=8)

    monkeypatch.setattr(approvals, "datetime", Later)
    assert call(restored, registry, tool, principal="telegram:123").status == "completed"
    assert len(calendar.writes) == writes + 1
    # Replying always needs the guest list. Nothing else gained a read.
    assert len(calendar.reads) == reads + (tool == "calendar_respond")
    calendar.broken = False
    for other in TOOLS:
        if other != tool:
            assert call(restored, registry, other).output["reason"] == "approval_required"


def test_allow_once_covers_one_exact_action(tmp_path, monkeypatch):
    from nullion.web_app import create_app

    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    approval_id = call(runtime, registry, "calendar_delete").output["approval_id"]
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
        assert client.post(f"/api/approve/{approval_id}", json={"mode": "once"}).json()["ok"]
        assert client.post(f"/api/approve/{approval_id}", json={"mode": "once"}).json()["already_handled"]
    other = call(runtime, registry, "calendar_delete", arguments={"event_id": "evt-2"})
    assert other.output["reason"] == "approval_required"
    assert [row[1].rsplit("/", 1)[-1] for row in calendar.writes] == ["evt-1"]
    assert not grants(runtime, "calendar_delete")


@pytest.mark.parametrize("tool", TOOLS[1:])
def test_failed_event_lookup_shows_no_card(tmp_path, monkeypatch, tool):
    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    calendar.broken = True
    result = call(runtime, registry, tool)
    assert result.status == "failed" and result.output["reason"] == "calendar_event_unavailable"
    assert not runtime.store.list_approval_requests() and not calendar.writes


def test_reply_changes_only_the_owners_response(tmp_path, monkeypatch):
    from nullion.approval_decisions import approve_request_with_mode

    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    approval_id = call(runtime, registry, "calendar_respond").output["approval_id"]
    approve_request_with_mode(runtime, approval_id, mode="always", source="fixture")
    assert call(runtime, registry, "calendar_respond").status == "completed"
    (_, _, payload), = calendar.writes
    assert payload == {"attendeesOmitted": True, "attendees": [
        {"email": "me@example.test", "self": True, "responseStatus": "declined"}]}


@pytest.mark.parametrize("channel", ["slack", "discord"])
@pytest.mark.parametrize("choice", ["1", "2", "3"])
def test_numbered_reply_decides_the_displayed_card(tmp_path, monkeypatch, channel, choice):
    from nullion.chat_operator import _calendar_choice_command
    from nullion.messaging_adapters import _approval_text_fallback_for_marker
    from nullion.operator_commands import handle_operator_command

    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    chat = f"{channel}:123"
    result = call(runtime, registry, "calendar_delete", principal=chat)
    approval_id = result.output["approval_id"]
    from nullion.workspace_notifications import approval_notification_text
    text = approval_notification_text(runtime.store.get_approval_request(approval_id))
    assert "1. Allow once\n2. Always allow\n3. Deny" in text and f"/approve {approval_id} 1" in text
    from nullion.chat_operator import _conversation_id_for_chat
    from nullion.events import make_event  # noqa: F401
    conversation = _conversation_id_for_chat(chat)
    runtime.store.add_conversation_event({
        "conversation_id": conversation, "event_type": "conversation.chat_turn", "turn_id": "calendar-turn",
        "created_at": datetime.now(UTC).isoformat(), "user_message": "予定", "assistant_reply": "確認",
        "tool_results": [{"tool_name": "calendar_delete", "status": "denied", "output": {"approval_id": approval_id}}]})
    command = _calendar_choice_command(runtime, choice, chat_id=chat)
    assert command == f"/approve {approval_id} {choice}"
    assert _calendar_choice_command(runtime, "4", chat_id=chat) is None
    assert _calendar_choice_command(runtime, choice, chat_id=f"{channel}:456") is None
    assert _calendar_choice_command(runtime, choice, chat_id=chat, reply_context={
        "reply_to_message_id": "unrelated", "reply_to_from_bot": True}) is None
    handle_operator_command(runtime, command)
    status = runtime.store.get_approval_request(approval_id).status.value
    assert status == ("denied" if choice == "3" else "approved")
    assert len(grants(runtime, "calendar_delete")) == (choice == "2")
    if choice == "2":
        assert grants(runtime, "calendar_delete")[0].expires_at is None
    assert _calendar_choice_command(runtime, choice, chat_id=chat) is None


def scheduled(tmp_path, monkeypatch, tool, *, connector_rule=True, setup=None, channel="telegram", steps=None,
              code_mode=False):
    from nullion import cron_execution_tools, crons
    from nullion.crons import CronJob
    from tests.e2e.test_scheduled_report_completion import run_scheduled, telegram_boundary, text_response, tool_response
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime, registry, calendar = fixture(tmp_path, monkeypatch, connector_rule=connector_rule)
    monkeypatch.setattr(cron_execution_tools, "_connected_connector_provider_summaries", lambda principal_id: [{
        "provider_id": "custom_connector_provider", "permission_mode": "write", "active_app_ids": ["google-calendar"]}])
    if setup:
        setup(runtime)
    job = CronJob(id="calendar-job", name="予定の整理", schedule="0 * * * *",
                  task="カレンダーの予定を整理し、結果をこのチャットに報告してください。",
                  delivery_channel=channel, delivery_target="web:calendar" if channel == "web" else "123")
    job.last_run, job.last_result = "2026-12-15T18:00:00+00:00", "running"
    monkeypatch.setattr(crons, "_runtime_db_path", lambda: runtime.checkpoint_path)
    assert crons._save_crons_db([job])

    class Model:
        foreground = 0

        def create(self, **kwargs):
            system = str(kwargs.get("system") or "")
            if "available_connector_providers" in system and "response_schema" in system:
                return text_response(json.dumps({"requires_account_connector": True,
                    "provider_ids": ["custom_connector_provider"], "confidence": 1,
                    "write_tool_names": list(dict.fromkeys(name for name, _ in plan)),
                    "delivery_mode": "report_each_run", "chat_delivery_mode": "report"}))
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            self.foreground += 1
            if len(calendar.writes) < len(plan):
                name, arguments = plan[len(calendar.writes)]
                if code_mode:
                    return tool_response("code_mode", {"tool_names": [name], "code": f"call_tool({name!r}, {arguments!r})"})
                response = tool_response(name, arguments)
                response["content"][0]["id"] += f"-{len(calendar.writes)}"
                return response
            return text_response("予定を整理しました。")

    plan = steps or [(tool, ARGUMENTS[tool])]
    model = Model()
    deliveries, send = telegram_boundary(monkeypatch)
    outcome = run_scheduled(job, model, runtime, registry, send,
                            agent_conversation_id="web:calendar" if channel == "web" else f"{channel}:123")
    return SimpleNamespace(runtime=runtime, registry=registry, calendar=calendar, job=job, model=model,
                           deliveries=deliveries, outcome=outcome)


def health(run, runtime):
    from nullion.cron_scheduler_state import load_jobs
    from nullion.tracker_status import tracker_statuses

    current, = load_jobs(runtime.checkpoint_path)
    return current.last_result, tracker_statuses(runtime.checkpoint_path, (current,), reconcile=False)[current.id]


@pytest.mark.parametrize("tool", ["calendar_create", "calendar_update"])
def test_existing_saved_permission_keeps_a_job_card_free(tmp_path, monkeypatch, tool):
    from nullion.approvals import create_permission_grant

    def saved(runtime):
        runtime.store.add_permission_grant(create_permission_grant(
            approval_id="legacy-approval", principal_id="global:operator", permission=f"tool:{tool}",
            granted_by="operator", expires_at=None))

    run = scheduled(tmp_path, monkeypatch, tool, setup=saved)
    assert not run.outcome.get("suspended_for_approval"), run.outcome
    assert len(run.calendar.writes) == 1 and not run.calendar.reads
    assert not run.runtime.store.list_approval_requests()
    assert any("予定を整理しました" in str(row.get("text")) for row in run.deliveries)


@pytest.mark.parametrize("mode", ["once", "always", "deny", "write_failure", "model_failure"])
def test_paused_job_ends_exactly_once(tmp_path, monkeypatch, mode):
    from nullion import telegram_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings, TelegramSettings

    run = scheduled(tmp_path, monkeypatch, "calendar_delete")
    assert run.outcome.get("suspended_for_approval"), run.outcome
    approval_id = run.outcome["approval_id"]
    runtime = restart(run.runtime, run.registry)
    assert health(run, runtime)[0] == "waiting_for_approval" and not run.calendar.writes
    run.calendar.write_error = mode == "write_failure"
    model = run.model
    if mode == "model_failure":
        class Broken:
            def create(self, **kwargs):
                raise RuntimeError("synthetic model failure")
        model = Broken()
    deliveries = []

    class Message:
        chat = SimpleNamespace(id=123, send_action=lambda **_: asyncio.sleep(0))
        message_id = 7

        async def edit_text(self, text, **kwargs):
            pass

        async def reply_text(self, text, **kwargs):
            deliveries.append(text)
            return self

        async def delete(self):
            pass

    async def answer(*args, **kwargs):
        pass

    approval = runtime.store.get_approval_request(approval_id)
    assert [label for label, _ in telegram_app._approval_card_actions(approval)] == ["Allow once", "Always allow", "Deny"]
    action = {"always": "always_allow", "deny": "deny"}.get(mode, "allow_once")
    query = SimpleNamespace(message=Message(), from_user=SimpleNamespace(id=123), answer=answer,
        data=telegram_app._build_callback_data(kind="approval", action=action, record_id=approval_id))
    service = telegram_app.ChatOperatorService(runtime, "123456:synthetic", "123", NullionSettings(
        telegram=TelegramSettings(bot_token="123456:synthetic", operator_chat_id="123", chat_enabled=True)),
        agent_orchestrator=AgentOrchestrator(model_client=model))
    for _ in range(2):
        asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=query), None))

    assert len(run.calendar.writes) == (mode != "deny")
    if mode != "deny":
        assert runtime.store.get_suspended_turn(approval_id) is None
    last_result, state = health(run, runtime)
    assert state["last_outcome"] != "waiting_for_approval", (last_result, state)
    if mode in {"once", "always"}:
        assert last_result == "ok", (last_result, state, deliveries)
        assert sum("予定を整理しました" in text for text in deliveries) == 1, deliveries
    else:
        assert last_result != "ok" and not state["last_delivery_succeeded"], (last_result, state, deliveries)
    assert len(grants(runtime, "calendar_delete")) == (mode == "always")


@pytest.mark.parametrize("mode", ["once", "always", "deny", "write_failure"])
def test_web_paused_job_ends_exactly_once(tmp_path, monkeypatch, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    run = scheduled(tmp_path, monkeypatch, "calendar_delete", channel="web")
    assert run.outcome.get("suspended_for_approval"), run.outcome
    approval_id = run.outcome["approval_id"]
    runtime = restart(run.runtime, run.registry)
    run.calendar.write_error = mode == "write_failure"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=run.model), run.registry)) as client:
        if mode == "deny":
            assert client.post(f"/api/reject/{approval_id}").json()["ok"]
        else:
            body = {"mode": "always" if mode == "always" else "once", "expires": None}
            result = client.post(f"/api/approve/{approval_id}", json=body).json()
            assert result["ok"], result
            assert client.post(f"/api/approve/{approval_id}", json=body).json()["already_handled"]
            if mode != "write_failure":
                assert "予定を整理しました" in result["resumed_text"], result
    assert len(run.calendar.writes) == (mode != "deny")
    last_result, state = health(run, runtime)
    assert state["last_outcome"] != "waiting_for_approval"
    assert (last_result == "ok") is (mode in {"once", "always"}), (last_result, state)


@pytest.mark.parametrize("mode", ["once", "always"])
def test_saved_program_finishes_its_calendar_change_once(tmp_path, monkeypatch, mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    run = scheduled(tmp_path, monkeypatch, "calendar_delete", channel="web", code_mode=True)
    assert run.outcome.get("suspended_for_approval"), run.outcome
    approval_id = run.outcome["approval_id"]
    runtime = restart(run.runtime, run.registry)
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=run.model), run.registry)) as client:
        result = client.post(f"/api/approve/{approval_id}", json={"mode": mode}).json()
        assert "予定を整理しました" in result["resumed_text"], result
    assert len(run.calendar.writes) == 1
    assert health(run, runtime)[0] == "ok"


@pytest.mark.parametrize("channel", ["slack", "discord"])
@pytest.mark.parametrize("choice", ["1", "2", "3"])
def test_scheduled_chat_card_is_answered_by_command_and_number(tmp_path, monkeypatch, channel, choice):
    from nullion import messaging_turn_graph as graph
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approval_resume import ScheduledReportPublication
    from nullion.config import load_settings
    from nullion.messaging_adapters import MessagingIngress, execute_platform_reply_delivery
    from nullion.telegram_app import ChatOperatorService

    run = scheduled(tmp_path, monkeypatch, "calendar_delete", channel=channel)
    approval_id = run.outcome["approval_id"]
    runtime = restart(run.runtime, run.registry)
    monkeypatch.setenv(f"NULLION_{channel.upper()}_OPERATOR_USER_ID", "123")
    settings = load_settings()
    getattr(settings, channel).enabled = True
    service = ChatOperatorService(runtime, "", None, settings, chat_channels=(channel,),
                                  agent_orchestrator=AgentOrchestrator(model_client=run.model))
    delivered = []

    async def respond(text):
        delivered.append(text)
        return True

    async def answer():
        turn = MessagingIngress(channel=channel, user_id="123", delivery_target_id="123",
                                text=f"/approve {approval_id} {choice}", request_id=f"{channel}-{len(delivered)}")
        reports = ScheduledReportPublication(channel, "123")
        result = await asyncio.to_thread(reports.run, graph.run_messaging_turn_graph, service, turn)
        shown = await execute_platform_reply_delivery(result.reply, channel=channel, target_id="123",
            principal_id=f"{channel}:123", send_text=respond, delivered_message_id=lambda: str(len(delivered)))
        await reports.finish(shown.receipt)

    asyncio.run(answer())
    asyncio.run(answer())
    assert len(run.calendar.writes) == (choice != "3"), delivered
    assert len(grants(runtime, "calendar_delete")) == (choice == "2")
    last_result, state = health(run, runtime)
    assert state["last_outcome"] != "waiting_for_approval", (last_result, delivered)
    assert (last_result == "ok") is (choice != "3"), (last_result, delivered)
    assert sum("予定を整理しました" in text for text in delivered) == (choice != "3"), delivered


def test_job_with_two_changes_asks_for_each_and_repeats_neither(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    run = scheduled(tmp_path, monkeypatch, "calendar_delete", channel="web", steps=[
        ("calendar_delete", {"event_id": "evt-1"}), ("calendar_delete", {"event_id": "evt-2"})])
    first = run.outcome["approval_id"]
    runtime = restart(run.runtime, run.registry)
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=run.model), run.registry)) as client:
        assert client.post(f"/api/approve/{first}", json={"mode": "once"}).json()["ok"]
        assert health(run, runtime)[0] == "waiting_for_approval"
        second, = [row.approval_id for row in runtime.store.list_approval_requests() if row.status.value == "pending"]
        result = client.post(f"/api/approve/{second}", json={"mode": "once"}).json()
        assert "予定を整理しました" in result["resumed_text"], result
    assert [row[1].rsplit("/", 1)[-1] for row in run.calendar.writes] == ["evt-1", "evt-2"]
    assert health(run, runtime)[0] == "ok"


def test_browser_card_shows_three_choices_and_saves_always_allow(tmp_path, monkeypatch):
    from nullion.web_app import create_app
    from playwright.sync_api import expect
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    approval_id = call(runtime, registry, "calendar_delete").output["approval_id"]
    runtime.checkpoint(force=True)
    with _UvicornThread(create_app(runtime, orchestrator=None, registry=registry), _free_port()) as server:
        pw, browser, page, _ = _open_page(server.base_url)
        try:
            page.locator("#attention-chip").click()
            card = page.locator(f'#attention-body .approval-panel-card[data-approval-id="{approval_id}"]')
            expect(card).to_be_visible(timeout=10000)
            expect(card).to_contain_text("Réunion trimestrielle")
            expect(card.locator("[data-approval-choice]")).to_have_text(
                ["1. Allow once", "2. Always allow", "3. Deny"])
            card.locator('[data-approval-choice="2"]').click()
            expect(card).to_have_count(0, timeout=10000)
        finally:
            browser.close()
            pw.stop()
    saved, = grants(runtime, "calendar_delete")
    assert saved.expires_at is None and len(calendar.writes) == 1


@pytest.mark.parametrize("channel", ["slack", "discord"])
@pytest.mark.parametrize("choice", ["1", "2", "3"])
def test_chat_card_is_answered_by_a_bare_number(tmp_path, monkeypatch, channel, choice):
    from nullion import messaging_turn_graph as graph, turn_context_policy
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approval_resume import ScheduledReportPublication
    from nullion.config import load_settings
    from nullion.messaging_adapters import MessagingIngress, execute_platform_reply_delivery
    from nullion.telegram_app import ChatOperatorService
    from tests.e2e.test_scheduled_report_completion import text_response, tool_response
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    monkeypatch.setenv(f"NULLION_{channel.upper()}_OPERATOR_USER_ID", "123")
    monkeypatch.setattr(turn_context_policy, "_active_connector_provider_context", lambda: ({
        "provider_id": "custom_connector_provider", "permission_mode": "write",
        "active_app_ids": ["google-calendar"], "structured_tools": ["calendar_list", *TOOLS]},))

    request = "evt-1 の予定を削除してください"

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if calendar.writes:
                return text_response("予定を削除しました。")
            names = {row.get("name") for row in kwargs.get("tools") or ()}
            if "calendar_delete" not in names and "request_tool_scope" in names:
                return tool_response("request_tool_scope", {"capabilities": ["connector"],
                    "tool_names": ["calendar_delete"], "required_tool_names": ["calendar_delete"],
                    "source_user_requested": True, "source_evidence": request})
            return tool_response("calendar_delete", {"event_id": "evt-1"})

    settings = load_settings()
    getattr(settings, channel).enabled = True
    service = ChatOperatorService(runtime, "", None, settings, chat_channels=(channel,),
                                  agent_orchestrator=AgentOrchestrator(model_client=Model()))
    delivered = []

    async def respond(text):
        delivered.append(text)
        return True

    async def run(text):
        turn = MessagingIngress(channel=channel, user_id="123", delivery_target_id="ABC", text=text,
                                request_id=f"{channel}-{len(delivered)}")
        reports = ScheduledReportPublication(channel, "ABC")
        result = await asyncio.to_thread(reports.run, graph.run_messaging_turn_graph, service, turn)
        shown = await execute_platform_reply_delivery(result.reply, channel=channel, target_id="ABC",
            principal_id=f"{channel}:123", send_text=respond, delivered_message_id=lambda: str(len(delivered)))
        assert shown.ok
        graph.publish_approval_review(service, turn, result, shown.receipt)
        await reports.finish(shown.receipt)

    asyncio.run(run(request))
    card = "\n".join(delivered)
    assert "Réunion trimestrielle" in card and "Dana Example" in card, card
    assert all(card.count(label) == 1 for label in ("1. Allow once", "2. Always allow", "3. Deny")), card
    assert not calendar.writes
    asyncio.run(run(choice))
    assert len(calendar.writes) == (choice != "3"), delivered
    assert len(grants(runtime, "calendar_delete")) == (choice == "2")
    asyncio.run(run(f"/approve {runtime.store.list_approval_requests()[0].approval_id} 1"))
    assert len(calendar.writes) == (choice != "3"), delivered


def test_chat_job_with_two_changes_stays_paused_between_them(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.approval_resume import ScheduledReportPublication
    from nullion.chat_operator import resume_approved_telegram_request
    from nullion.messaging_adapters import execute_platform_reply_delivery

    async def respond(text):
        return True

    run = scheduled(tmp_path, monkeypatch, "calendar_delete", steps=[
        ("calendar_delete", {"event_id": "evt-1"}), ("calendar_delete", {"event_id": "evt-2"})])
    runtime = restart(run.runtime, run.registry)
    runner = AgentOrchestrator(model_client=run.model)
    for expected in ("waiting_for_approval", "ok"):
        pending, = [row.approval_id for row in runtime.store.list_approval_requests() if row.status.value == "pending"]
        approve_request_with_mode(runtime, pending, mode="once", source="fixture")
        reports = ScheduledReportPublication("telegram", "123")
        reply = reports.run(resume_approved_telegram_request, runtime, approval_id=pending, chat_id="123",
                            agent_orchestrator=runner)
        shown = asyncio.run(execute_platform_reply_delivery(reply, channel="telegram", target_id="123",
            principal_id="telegram:123", send_text=respond, delivered_message_id=lambda: "7"))
        asyncio.run(reports.finish(shown.receipt))
        assert health(run, runtime)[0] == expected, reply
    assert "予定を整理しました" in reply
    assert [row[1].rsplit("/", 1)[-1] for row in run.calendar.writes] == ["evt-1", "evt-2"]
