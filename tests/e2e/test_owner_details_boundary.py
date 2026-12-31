"""The owner's personal details reach the model only in the owner's own chats."""
import json
from types import SimpleNamespace

import pytest

from tests.e2e.test_memory_and_document_recall_contract import ScriptedProvider, pytestmark, response, setup, tool

PROFILE = {"name": "Owner Fixture", "email": "owner@fixture.example", "phone": "555-0142",
           "address": "77 Fixture Lane, Exampleton"}
FACT = "kestrel-blue notebook"
MEMBER_FACT = "amber lantern"
OLD_CHAT = "marigold harbour"
CONNECTION = "Owner Private Link"
PERSONAL = (*PROFILE.values(), FACT, OLD_CHAT, CONNECTION, "Other Member")


@pytest.fixture
def world(tmp_path, monkeypatch):
    from nullion import connections, preferences, users
    from nullion.config import DiscordSettings, NullionSettings, SlackSettings, TelegramSettings
    from nullion.memory import UserMemoryKind, remember_text_fact

    runtime, registry = setup(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "1")
    monkeypatch.setenv("NULLION_MEMORY_NO_TOOL_CAPTURE_ENABLED", "0")
    monkeypatch.setattr(preferences, "_PROFILE_PATH", tmp_path / "profile.json")
    (tmp_path / "profile.json").write_text(json.dumps(PROFILE))
    monkeypatch.setattr(users, "_USERS_PATH", tmp_path / "users.json")
    (tmp_path / "users.json").write_text(json.dumps({"multi_user_enabled": True, "users": [
        {"user_id": "m1", "display_name": "Guest", "role": "member", "workspace_id": "workspace_guest",
         "telegram_chat_id": "3333", "active": True},
        {"user_id": "m2", "display_name": "Other Member", "role": "member", "workspace_id": "workspace_other",
         "telegram_chat_id": "4444", "active": True},
        {"user_id": "m3", "display_name": "Former", "role": "member", "workspace_id": "workspace_former",
         "telegram_chat_id": "5555", "active": False},
        {"user_id": "m4", "display_name": "Slack Guest", "role": "member", "workspace_id": "workspace_slack",
         "messaging_channel": "slack", "messaging_user_id": "UGUEST", "active": True}]}))
    links = connections.ConnectionRegistry(connections=[connections.ProviderConnection(
        connection_id="c1", workspace_id="workspace_admin", provider_id="custom_api_provider",
        display_name=CONNECTION, active=True)])
    monkeypatch.setattr(connections, "load_connection_registry", lambda **_: links)
    settings = NullionSettings(
        telegram=TelegramSettings(bot_token="123456:abcdefghijklmnopqrstuv", operator_chat_id="2222", chat_enabled=True),
        slack=SlackSettings(enabled=True, operator_user_id="UOWNER"),
        discord=DiscordSettings(enabled=True, operator_user_id="9999"))
    for owner, value in (("workspace:workspace_admin", FACT), ("workspace:workspace_guest", MEMBER_FACT)):
        remember_text_fact(runtime.store, owner=owner, key="favourite_item", value=value, source="fixture",
                           kind=UserMemoryKind.PREFERENCE)

    class Provider(ScriptedProvider):
        def __init__(self):
            self.seen = []

        def create(self, **kwargs):
            self.seen.append(json.dumps(
                [kwargs.get("system"), kwargs.get("messages"), kwargs.get("tools")], default=str, ensure_ascii=False))
            return self.auxiliary(kwargs) or response("Done.")

    def ask(channel, person, is_private=None, target=None, prompt="お気に入りは？"):
        from nullion.agent_orchestrator import AgentOrchestrator
        from nullion.messaging_adapters import MessagingIngress, handle_messaging_ingress_result
        from nullion.telegram_app import ChatOperatorService

        model = Provider()
        service = ChatOperatorService(runtime=runtime, bot_token="123456:abcdefghijklmnopqrstuv",
                                      operator_chat_id="2222", settings=settings, model_client=model,
                                      agent_orchestrator=AgentOrchestrator(model_client=model))
        request_id = f"r-{channel}-{person}-{target}-{len(prompt)}"
        if channel == "telegram":
            service.handle_text_message(text=prompt, chat_id=person, request_id=request_id)
        else:
            handle_messaging_ingress_result(service, MessagingIngress(
                channel=channel, user_id=person, text=prompt, delivery_target_id=target,
                request_id=request_id, is_private=is_private))
        assert model.seen, "The turn must reach the model."
        return "\n".join(model.seen)

    return SimpleNamespace(runtime=runtime, registry=registry, settings=settings, ask=ask, tmp_path=tmp_path)


@pytest.mark.parametrize("channel,person,is_private,target", [
    ("telegram", "2222", None, None), ("slack", "UOWNER", True, "D1"), ("discord", "9999", True, "71")])
def test_owner_chat_keeps_profile_facts_and_history(world, channel, person, is_private, target):
    world.ask(channel, person, is_private, target, prompt=OLD_CHAT)
    seen = world.ask(channel, person, is_private, target)
    for detail in (*PROFILE.values(), FACT, OLD_CHAT):
        assert detail in seen, detail


@pytest.mark.parametrize("channel,person,is_private,target", [
    ("telegram", "3333", None, None), ("telegram", "5555", None, None), ("telegram", "8888", None, None),
    ("telegram", "-1002222", None, None), ("slack", "UGUEST", True, "D2"), ("slack", "UOWNER", False, "C1"),
    ("slack", "UOWNER", None, "C1"), ("slack", "USTRANGER", True, "D3"),
    ("discord", "9999", False, "72"), ("discord", "1234", True, "73")])
def test_every_other_chat_gets_no_owner_details(world, monkeypatch, channel, person, is_private, target):
    world.ask("telegram", "2222", prompt=OLD_CHAT)
    if person in {"UOWNER", "9999"}:
        world.ask(channel, person, True, "D1", prompt=OLD_CHAT)
    # Strangers are refused at the door. Open it, to prove the second barrier.
    monkeypatch.setattr("nullion.chat_operator.is_authorized_telegram_chat", lambda *_, **__: True)
    monkeypatch.setattr("nullion.chat_operator.is_authorized_messaging_identity", lambda *_, **__: True)
    seen = world.ask(channel, person, is_private, target)
    leaked = [detail for detail in PERSONAL if detail in seen]
    assert not leaked, [(d, seen[max(0, seen.index(d) - 700):seen.index(d) + 200]) for d in leaked]
    assert (MEMBER_FACT in seen) is (person == "3333")


def test_web_chat_keeps_owner_details(world):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    seen = []

    class Provider(ScriptedProvider):
        def create(self, **kwargs):
            seen.append(json.dumps(kwargs.get("messages"), default=str, ensure_ascii=False))
            return self.auxiliary(kwargs) or response("Done.")

    model = Provider()
    with TestClient(create_app(world.runtime, AgentOrchestrator(model_client=model), world.registry)) as client:
        assert client.post("/api/chat", json={"text": "お気に入りは？", "conversation_id": "web:one"}).status_code == 200
    assert PROFILE["address"] in "\n".join(seen) and FACT in "\n".join(seen)


@pytest.mark.parametrize("workspace,delivery,allowed", [
    ("workspace_admin", "telegram:2222", True), ("workspace_admin", "web:operator", True),
    ("workspace_admin", "telegram:3333", False), ("workspace_guest", "telegram:3333", False),
    ("workspace_guest", "telegram:2222", False)])
@pytest.mark.parametrize("background", [False, True])
def test_scheduled_jobs_follow_owner_and_destination(world, workspace, delivery, allowed, background):
    from nullion.crons import CronJob
    from nullion.cron_delivery import run_single_agent_cron_turn
    from nullion.tools import ToolRegistry

    captured = {}

    class Orchestrator:
        model_client = None

        def run_turn(self, **kwargs):
            captured.update(kwargs)
            return SimpleNamespace(final_text="Done.", tool_results=[], artifacts=[], suspended_for_approval=False,
                                   approval_id=None, reached_iteration_limit=False, raw_tool_payload_blocked=False)

    run_single_agent_cron_turn(
        CronJob(id="j", name="Job", schedule="0 9 * * *", task="お気に入り", workspace_id=workspace),
        delivery + (":background:g1" if background else ""), label="Scheduled task", orchestrator=Orchestrator(),
        runtime=world.runtime, tool_registry=ToolRegistry(), settings=world.settings)
    flow = captured["tool_flow_context"]
    assert flow["owner_details_allowed"] is allowed
    assert (FACT in str(flow.get("known_user_context"))) is allowed
    assert (MEMBER_FACT in str(flow.get("known_user_context"))) is (workspace == "workspace_guest")


@pytest.mark.parametrize("principal,decision,allowed", [
    ("telegram_chat", True, True), ("telegram_chat", False, False), ("telegram_chat", None, True),
    ("web:one", None, True), ("user:m1", None, False), ("telegram:3333", None, False), ("", None, False)])
def test_weather_uses_saved_address_only_for_owner(world, principal, decision, allowed):
    from nullion.tools import ToolInvocation, ToolRegistry, register_weather_forecast_tool

    requested = []

    def network(url, timeout):
        requested.append(url)
        raise OSError("offline")

    registry = ToolRegistry()
    register_weather_forecast_tool(registry, json_get=network)
    result = registry.invoke(ToolInvocation("w", "weather_forecast", principal, {},
        flow_context=None if decision is None else {"owner_details_allowed": decision}))
    assert bool(requested) is allowed
    if not allowed:
        assert result.output["validation"]["code"] == "missing_location"


@pytest.mark.parametrize("chat,allowed", [("2222", True), ("3333", False), ("8888", False), ("slack:UOWNER", False)])
def test_resumed_approval_follows_the_same_rule(world, monkeypatch, chat, allowed):
    """Going on after an approval opens the owner's history and memory only in the owner's own chat."""
    from datetime import UTC, datetime
    from nullion import chat_operator
    from nullion.agent_orchestrator import TurnResult
    from nullion.approvals import create_approval_request
    from nullion.suspended_turns import SuspendedTurn
    from nullion.tools import ToolInvocation

    captured = {}

    class Orchestrator:
        model_client = None

        def resume_turn(self, **kwargs):
            captured.update(kwargs)
            return TurnResult("turn", "Done.", response_fulfilled=True)

    # The tools find the owner's chat in the saved settings, as in every other request.
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "2222")
    world.runtime.active_tool_registry = world.registry
    world.runtime.checkpoint()
    approval = create_approval_request("telegram_chat", "use_tool", "file_read", context={"tool_name": "file_read"})
    turn = SuspendedTurn(approval_id=approval.approval_id, conversation_id=f"telegram:{chat}", chat_id=chat, message="hi",
                         request_id=None, message_id=None, created_at=datetime.now(UTC),
                         messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "hi"}]}])
    monkeypatch.setattr(chat_operator, "_resume_principal_for_suspended_turn", lambda *_: "telegram_chat")
    chat_operator._resume_turn_from_snapshot(
        world.runtime, suspended_turn=turn, approval=approval, agent_orchestrator=Orchestrator(), settings=world.settings)
    assert captured
    registry = captured["tool_registry"]
    names = {spec.name for spec in registry.list_specs()}
    if "memory_search" in names:
        found = registry.invoke(ToolInvocation("t", "memory_search", "telegram_chat", {"query": "favourite_item"}))
        assert (FACT in str(found.output)) is allowed
    else:
        assert not allowed
    if not allowed:
        # The store holds everyone's facts, but the model only gets the messages and the tools.
        given = {name: value for name, value in captured.items() if name not in {"policy_store", "approval_store"}}
        assert not any(detail in json.dumps(given, default=str) for detail in PERSONAL)


def test_platform_reports_whether_other_people_can_read():
    from nullion.slack_app import _slack_chat_is_private

    assert _slack_chat_is_private("D1", "im") and _slack_chat_is_private("D1")
    assert not any(_slack_chat_is_private(*args) for args in (("C1", "channel"), ("G1", "mpim"), ("D1", "mpim"), (None,)))


def test_personal_tools_are_refused_but_other_tools_still_run(world):
    from nullion.conversation_history_tools import with_conversation_history_tool
    from nullion.tools import ToolInvocation

    def run(name, arguments, allowed):
        registry = with_conversation_history_tool(world.registry, runtime=world.runtime, conversation_id="slack:UOWNER",
                                                  personal_data_allowed=allowed)
        return registry.invoke(ToolInvocation("t", name, "telegram_chat", arguments))

    for name in ("chat_history_search", "memory_search"):
        assert run(name, {"query": "favourite_item"}, True).status == "completed"
        refused = run(name, {"query": "favourite_item"}, False)
        assert refused.status == "failed" and FACT not in str(refused.output)
    assert run("file_read", {"path": str(world.tmp_path / "profile.json")}, False).output.get(
        "reason") != "personal_data_not_available_in_this_chat"


@pytest.mark.parametrize("channel,person,is_private,target,told", [
    ("telegram", "2222", None, None, True), ("slack", "UOWNER", True, "D1", True), ("discord", "9999", True, "71", True),
    ("slack", "UOWNER", False, "C1", False), ("slack", "UOWNER", None, "C1", False), ("discord", "9999", False, "72", False),
    ("telegram", "3333", None, None, False)])
def test_only_a_private_chat_hears_which_services_its_person_connected(
        world, monkeypatch, channel, person, is_private, target, told):
    from nullion import connections, connector_prompt_context, tools

    # Whose connections a chat may use is looked up in the saved settings, not in those handed to the service.
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "2222")
    monkeypatch.setenv("NULLION_SLACK_OPERATOR_USER_ID", "UOWNER")
    monkeypatch.setenv("NULLION_DISCORD_OPERATOR_USER_ID", "9999")
    monkeypatch.setenv("NULLION_CONNECTOR_ACCESS_ENABLED", "true")
    monkeypatch.setenv("TIDE_TOKEN", "made-up-key")
    for name in ("_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE", "_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE"):
        monkeypatch.setattr(connector_prompt_context, name, None)
    connections.load_connection_registry().connections.append(connections.ProviderConnection(
        connection_id="tide", workspace_id="workspace_admin", provider_id="custom_tide_connector_provider",
        display_name="Harbour Tides", provider_profile="https://tides.example.org/mcp", credential_ref="TIDE_TOKEN",
        permission_mode="write", active=True))
    if "connector_request" not in {spec.name for spec in world.registry.list_specs()}:
        tools.register_connector_plugin(world.registry)
    connector_prompt_context.active_connector_provider_context_snapshot()
    assert ("Harbour Tides" in world.ask(channel, person, is_private, target)) is told
