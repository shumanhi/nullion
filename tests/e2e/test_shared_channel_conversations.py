"""A Slack or Discord channel other people can read never mixes with the person's private chat."""
import asyncio
import inspect
import json
import threading
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from tests.e2e.test_memory_and_document_recall_contract import ScriptedProvider, pytestmark, response  # noqa: F401
from tests.e2e.test_owner_details_boundary import world  # noqa: F401

SECRET = "zinnia clinic invoice"
ANSWER = "The heron pond opens at nine and closes at five."
OWNER = {"slack": "UOWNER", "discord": "9999"}
PRIVATE = {"slack": "D1", "discord": "71"}
SHARED = {"slack": "C1", "discord": "72"}


@pytest.fixture(autouse=True)
def known_owner(world, monkeypatch):  # noqa: F811
    for name, value in (("TELEGRAM_OPERATOR_CHAT_ID", "2222"), ("SLACK_OPERATOR_USER_ID", "UOWNER"),
                        ("DISCORD_OPERATOR_USER_ID", "9999")):
        monkeypatch.setenv(f"NULLION_{name}", value)


@pytest.fixture(params=["slack", "discord"])
def chat(world, monkeypatch, request):  # noqa: F811
    from nullion import discord_app, slack_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.telegram_app import ChatOperatorService
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker

    platform = request.param
    app = slack_app if platform == "slack" else discord_app
    monkeypatch.setattr(app, "GLOBAL_TURN_DISPATCH_TRACKER", AsyncTurnDispatchTracker())
    state = SimpleNamespace(platform=platform, runtime=world.runtime, settings=world.settings, wire=[], seen=[],
                            during=lambda text: None, shared=f"{platform}:{SHARED[platform]}:user:{OWNER[platform]}",
                            private=f"{platform}:{OWNER[platform]}")

    class Provider(ScriptedProvider):
        def create(self, **kwargs):
            text = json.dumps([kwargs.get("system"), kwargs.get("messages"), kwargs.get("tools")],
                              default=str, ensure_ascii=False)
            state.seen.append(text)
            helper = self.auxiliary(kwargs)
            if helper is not None:
                return helper
            state.during(text)
            return response(ANSWER)

    model = Provider()
    state.service = ChatOperatorService(
        runtime=world.runtime, bot_token="123456:abcdefghijklmnopqrstuv", operator_chat_id="2222",
        settings=world.settings, model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))
    count = iter(range(500, 900))

    async def send(text, place, person=None, reference=None):
        person, number = person or OWNER[platform], next(count)
        if platform == "slack":
            async def say(reply, **_):
                state.wire.append((place, str(reply)))
                return {"ok": True, "ts": f"{number}.9"}

            async def post(**kwargs):
                state.wire.append((place, json.dumps(kwargs, default=str, ensure_ascii=False)))
                return {"ok": True, "ts": f"{number}.8"}

            async def ok(**_):
                return {"ok": True}

            await slack_app.handle_slack_message(
                state.service, world.settings, say=say,
                client=SimpleNamespace(chat_postMessage=post, chat_update=post, chat_delete=ok),
                event={"user": person, "channel": place, "text": text, "ts": f"{number}.1"})
            return
        direct = place == PRIVATE["discord"]

        async def post(content=None, **_):
            state.wire.append((place, str(content)))

            async def delete():
                return None

            async def edit(content=None, **_):
                state.wire.append((place, str(content)))
            return SimpleNamespace(id=number + 1000, content=content, delete=delete, edit=edit)

        await discord_app.handle_discord_message(
            state.service, world.settings, bot_user_id=888,
            message=SimpleNamespace(
                id=number, author=SimpleNamespace(id=int(person), bot=False), content=text, attachments=(),
                reference=reference, guild=None if direct else SimpleNamespace(id=5),
                channel=SimpleNamespace(id=int(place), type="private" if direct else "text", send=post)))

    state.send = send
    state.shown = lambda place: "\n".join(text for where, text in state.wire if where == place)
    return state


def approval(runtime, conversation_id, resource="email_send"):
    from nullion.approvals import create_approval_request
    from nullion.suspended_turns import SuspendedTurn

    made = create_approval_request(requested_by="telegram_chat", action="use_tool", resource=resource)
    runtime.store.add_approval_request(made)
    runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=made.approval_id, conversation_id=conversation_id, chat_id=conversation_id, message="x",
        request_id=None, message_id=None, created_at=datetime.now(UTC), messages_snapshot=[]))
    return made


def research_pause(runtime, conversation_id, question, answer):
    from nullion.agent_orchestrator import TurnResult
    from nullion.agent_turn_limits import store_research_budget_approval

    result = TurnResult("t1", None, messages_snapshot=[{"role": "user", "content": question}], research_budget_pause={
        "reason": "question", "limits": {"model_calls": 5, "native_calls": 5}, "remaining": [], "findings": [],
        "answer": answer})
    approval_id = store_research_budget_approval(
        runtime, result=result, conversation_id=conversation_id, principal_id="telegram_chat",
        message=f"/chat {question}", chat_id=conversation_id, request_id="r", message_id="m",
        conversation_turn_id="t1", current_max_iterations=2)
    assert approval_id
    return approval_id


def test_channel_message_during_a_private_request_shares_nothing(chat):
    started, release = threading.Event(), threading.Event()

    def during(text):
        if SECRET in text and not started.is_set():
            started.set()
            assert release.wait(60)
    chat.during = during

    async def run():
        private = asyncio.create_task(chat.send(f"{SECRET} を調べて", PRIVATE[chat.platform]))
        assert await asyncio.to_thread(started.wait, 60)
        before = len(chat.seen)
        # A bare follow-up is what used to be matched with the running private request.
        for text in ("それを短くして", "1"):
            await asyncio.wait_for(chat.send(text, SHARED[chat.platform]), 60)
        during_channel = chat.seen[before:]
        release.set()
        await private
        return during_channel

    seen = asyncio.run(run())
    assert seen, "The channel request must run without waiting for the private one."
    assert not any(SECRET in text for text in seen)
    assert SECRET not in chat.shown(SHARED[chat.platform])
    assert ANSWER in chat.shown(SHARED[chat.platform]) and ANSWER in chat.shown(PRIVATE[chat.platform])
    turns = {conversation: str(chat.runtime.store.list_recent_conversation_events(
        conversation, event_type="conversation.chat_turn", limit=9)) for conversation in (chat.shared, chat.private)}
    assert SECRET in turns[chat.private] and SECRET not in turns[chat.shared]


def test_channel_follow_up_keeps_its_own_context_and_not_the_private_one(chat):
    async def run():
        await chat.send(f"{SECRET} を調べて", PRIVATE[chat.platform])
        await chat.send("heron garden について", SHARED[chat.platform])
        chat.seen.clear()
        await chat.send("もう一度", SHARED[chat.platform])
    asyncio.run(run())
    seen = "\n".join(chat.seen)
    assert "heron garden" in seen and SECRET not in seen


@pytest.mark.parametrize("command", ["/memory", "/approvals", "/reminder list", "/health", "/doctor", "/restart", "/models"])
def test_private_commands_stay_out_of_a_channel(chat, command):
    from nullion.operator_commands import PRIVATE_CHAT_COMMAND_REPLY

    made = approval(chat.runtime, chat.private)
    asyncio.run(chat.send(command, SHARED[chat.platform]))
    shown = chat.shown(SHARED[chat.platform])
    assert PRIVATE_CHAT_COMMAND_REPLY.split(".")[0] in shown and made.approval_id not in shown


def test_a_channel_decides_only_its_own_requests(chat):
    from nullion.approvals import ApprovalStatus

    mine, other = approval(chat.runtime, chat.shared), approval(chat.runtime, chat.private)
    status = lambda made: chat.runtime.store.get_approval_request(made.approval_id).status  # noqa: E731

    async def run():
        for command in (f"/approve {other.approval_id}", f"/deny {other.approval_id}", "/approve 1", "/deny 1"):
            await chat.send(command, SHARED[chat.platform])
        assert status(other) is ApprovalStatus.PENDING and status(mine) is ApprovalStatus.PENDING
        assert "email_send" not in chat.shown(SHARED[chat.platform])
        await chat.send(f"/deny {mine.approval_id}", SHARED[chat.platform])
    asyncio.run(run())
    assert status(mine) is ApprovalStatus.DENIED and status(other) is ApprovalStatus.PENDING


@pytest.mark.parametrize("kind", ["tool", "research pause"])
def test_notices_from_other_work_appear_only_in_the_private_chat(chat, kind):
    made = []

    def other_work(text):
        made.append(approval(chat.runtime, "telegram:2222", f"tool_{len(made)}") if kind == "tool"
                    else research_pause(chat.runtime, "telegram:2222", SECRET, SECRET))
    chat.during = other_work
    asyncio.run(chat.send("こんにちは", SHARED[chat.platform]))
    assert made and "Approval pending" not in chat.shown(SHARED[chat.platform])
    asyncio.run(chat.send("こんにちは", PRIVATE[chat.platform]))
    assert "Approval pending" in chat.shown(PRIVATE[chat.platform])
    assert SECRET not in chat.shown(SHARED[chat.platform])


@pytest.mark.parametrize("place", ["shared", "private"])
def test_a_plain_number_answers_the_continue_or_stop_card(chat, monkeypatch, place):
    from nullion.approval_markers import TOOL_APPROVAL_REQUESTED_MARKER
    from nullion.approvals import ApprovalStatus
    from nullion.messaging_turn_graph import PlatformChatResponse

    target = (SHARED if place == "shared" else PRIVATE)[chat.platform]
    conversation, made, real = getattr(chat, place), [], chat.service.handle_text_request

    def pause_first(text, **kwargs):
        if made:
            return real(text=text, **kwargs)
        assert kwargs["chat_id"] == conversation
        made.append(research_pause(chat.runtime, conversation, text, "heron garden is open"))
        chat.runtime.store.add_conversation_event({
            "conversation_id": conversation, "event_type": "conversation.chat_turn", "turn_id": "t1",
            "user_message": text, "created_at": datetime.now(UTC).isoformat()})
        return PlatformChatResponse(f"{TOOL_APPROVAL_REQUESTED_MARKER}: {made[0]}", suspended_for_approval=True,
                                    approval_id=made[0])

    names = "platform turn_dispatch_decision text_delta_callback activity_callback reply_context table_delivery_scope"

    def handler(self, text, **kwargs):
        return pause_first(text, **kwargs)
    accepted = inspect.signature(real).parameters
    assert set(names.split()) <= set(accepted), "The stand-in must take what the real one takes."
    handler.__signature__ = inspect.Signature([inspect.Parameter("self", inspect.Parameter.POSITIONAL_OR_KEYWORD),
                                               *accepted.values()])
    monkeypatch.setattr(type(chat.service), "handle_text_request", handler)
    status = lambda: chat.runtime.store.get_approval_request(made[0]).status  # noqa: E731

    async def run():
        await chat.send("heron garden", target)
        shown = chat.shown(target)
        assert "1. Continue" in shown and "2. Stop" in shown and "Reply with a number here" in shown
        assert shown.count("heron garden is open") == 1 and "Approval pending" not in shown
        # The same person's number in another chat is not an answer to this card.
        await chat.send("2", (PRIVATE if place == "shared" else SHARED)[chat.platform])
        assert status() is ApprovalStatus.PENDING
        await chat.send("2", target)
    asyncio.run(run())
    assert status() is ApprovalStatus.DENIED and "Stopped." in chat.shown(target)


def test_background_results_return_to_the_place_that_asked():
    from nullion.agent_turn.state import _messaging_target_from_conversation_id
    from nullion.connections import principal_has_admin_access, workspace_id_for_principal
    from nullion.users import messaging_target, parse_messaging_chat

    assert messaging_target("slack:C1:user:U1") == ("slack", "C1")
    assert messaging_target("slack:C1:user:U1:background:g1") == ("slack", "C1")
    assert messaging_target("discord:9999") == ("discord", "9999")
    assert messaging_target("web:C1:user:U1") == ("", "")
    assert parse_messaging_chat("slack::user:U1") is None and parse_messaging_chat("slack:C1:user:") is None
    assert _messaging_target_from_conversation_id("slack:C1:user:U1") == "slack:C1:user:U1"
    assert workspace_id_for_principal("slack:C1:user:U1") == workspace_id_for_principal("slack:U1")
    assert principal_has_admin_access("slack:C1:user:U1") is principal_has_admin_access("slack:U1")


def test_member_keeps_their_own_rights_in_a_channel(world):  # noqa: F811
    from nullion.connections import principal_has_admin_access, workspace_id_for_principal
    from nullion.users import member_principal

    for chat_id in ("slack:UGUEST", "slack:C1:user:UGUEST"):
        assert member_principal(chat_id) == "user:m4"
        assert workspace_id_for_principal(chat_id) == "workspace_slack"
        assert not principal_has_admin_access(chat_id)


def test_discord_server_that_is_not_loaded_is_not_private():
    import discord
    from nullion.discord_app import _discord_chat_is_private

    state = SimpleNamespace()
    unloaded = discord.PartialMessageable(state=state, id=72, guild_id=5, type=None)
    direct = SimpleNamespace(type=discord.ChannelType.private)
    group = SimpleNamespace(type=discord.ChannelType.group)
    assert _discord_chat_is_private(SimpleNamespace(guild=None, channel=direct))
    for channel in (unloaded, group, SimpleNamespace(type=discord.ChannelType.text), None):
        assert not _discord_chat_is_private(SimpleNamespace(guild=None, channel=channel))
    assert not _discord_chat_is_private(SimpleNamespace(channel=direct))


def test_admin_sees_that_a_member_is_waiting_but_not_the_text(world):  # noqa: F811
    from nullion.operator_commands import handle_operator_command

    def pause(conversation_id):
        return research_pause(world.runtime, conversation_id, SECRET, SECRET)

    guest, own = pause("telegram:3333"), pause("telegram:2222")
    assert SECRET in handle_operator_command(world.runtime, f"/approval {own}")
    shown = handle_operator_command(world.runtime, f"/approval {guest}")
    assert "Guest" in shown and "waits for them" in shown and SECRET not in shown
    line = next(row for row in handle_operator_command(world.runtime, "/approvals").splitlines() if guest in row)
    assert "Guest" in line and SECRET not in line


def test_slack_command_adds_nothing_to_the_channel_that_others_cannot_see(world, monkeypatch):  # noqa: F811
    """Slack shows a command and its answer only to the person who typed it."""
    from nullion import slack_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.operator_commands import SLACK_COMMAND_CHAT_REPLY
    from nullion.telegram_app import ChatOperatorService
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker

    monkeypatch.setattr(slack_app, "GLOBAL_TURN_DISPATCH_TRACKER", AsyncTurnDispatchTracker())
    seen, answers, channel = [], [], []

    class Provider(ScriptedProvider):
        def create(self, **kwargs):
            seen.append(json.dumps(kwargs.get("messages"), default=str, ensure_ascii=False))
            return self.auxiliary(kwargs) or response(ANSWER)

    model = Provider()
    service = ChatOperatorService(
        runtime=world.runtime, bot_token="123456:abcdefghijklmnopqrstuv", operator_chat_id="2222",
        settings=world.settings, model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))
    mine = approval(world.runtime, "slack:C1:user:UOWNER")

    async def respond(text, **options):
        answers.append((text, options))
        return {"ok": True}

    async def say(text, **_):
        channel.append(text)
        return {"ok": True, "ts": "9.9"}

    async def command(text, place, number):
        await slack_app.handle_slack_command(service, world.settings, respond=respond, command={
            "user_id": "UOWNER", "channel_id": place, "text": text, "trigger_id": number})

    async def run():
        for number, head in enumerate(("chat", "planner")):
            await command(f"{head} {SECRET}", "C1", f"c{number}")
        assert not seen and answers == [(SLACK_COMMAND_CHAT_REPLY, {})] * 2
        await slack_app.handle_slack_message(service, world.settings, say=say, event={
            "user": "UOWNER", "channel": "C1", "text": "もう一度", "ts": "9.1"})
        assert channel and seen and not any(SECRET in text for text in (*seen, *channel))
        answers.clear()
        await command(f"deny {mine.approval_id}", "C1", "c5")
        assert answers and all(options == {"response_type": "in_channel"} for _, options in answers)
        answers.clear()
        await command(f"chat {SECRET}", "D1", "c6")
        assert any(ANSWER in text for text, _ in answers) and all(not options for _, options in answers)
    asyncio.run(run())


@pytest.mark.parametrize("posted", [True, False])
@pytest.mark.parametrize("person", ["UGUEST", "UOWNER"])
@pytest.mark.parametrize("route", ["command", "button", "web"])
def test_a_result_approved_elsewhere_is_shown_in_the_channel_that_asked(world, monkeypatch, person, route, posted):  # noqa: F811
    from fastapi.testclient import TestClient
    import nullion.workspace_notifications as notifications
    from nullion.approvals import create_approval_request
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.suspended_turns import SuspendedTurn
    from nullion.telegram_app import ChatOperatorService
    from nullion.web_app import create_app
    from tests.e2e.test_member_permissions_workflow import tap

    sent, runtime, conversation = [], world.runtime, f"slack:C1:user:{person}"
    monkeypatch.setattr(notifications, "deliver_text_to_target",
                        lambda target, text, **_: sent.append((target.target_id, target.principal_id, text)) or posted)

    class Orchestrator:
        def resume_turn(self, **_):
            return SimpleNamespace(suspended_for_approval=False, final_text=ANSWER, artifacts=[], tool_results=[],
                                   reached_iteration_limit=False)

    made = create_approval_request(
        requested_by="user:m4" if person == "UGUEST" else "telegram_chat", action="allow_boundary",
        resource="https://example.test/", request_kind="boundary_policy",
        context={"boundary_kind": "outbound_network", "target": "https://example.test/", "tool_name": "web_fetch"})
    runtime.store.add_approval_request(made)
    runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=made.approval_id, conversation_id=conversation, chat_id=conversation, message="/chat 資料を見せて",
        request_id=None, message_id=None, created_at=datetime.now(UTC), resume_token={"conversation_turn_id": "t1"},
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "資料を見せて"}]}]))
    runtime.checkpoint()
    if route == "web":
        with TestClient(create_app(runtime, Orchestrator(), runtime.active_tool_registry)) as client:
            reply = client.post(f"/api/approve/{made.approval_id}", json={"mode": "once"})
            assert reply.status_code == 200, reply.text
            shown = reply.text
    elif route == "button":
        service = ChatOperatorService(runtime, "123456:synthetic", "2222", world.settings,
                                      agent_orchestrator=Orchestrator())
        shown = "\n".join(tap(SimpleNamespace(service=service), made.approval_id, "2222")[0])
    else:
        shown = handle_chat_operator_message(runtime, f"/approve {made.approval_id}", chat_id="2222",
                                             settings=world.settings, agent_orchestrator=Orchestrator())
    assert [row[:2] for row in sent if ANSWER in row[2]] == [("C1", conversation)], (sent, shown)
    assert ANSWER not in shown and "'s chat." not in shown
    assert ("is in the channel" in shown) is posted and ("couldn't post" in shown) is not posted, shown
    turns = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn", limit=5)
    assert ANSWER in str(turns)


def test_a_scheduled_job_is_decided_only_in_the_channel_it_reports_to(chat):
    from dataclasses import replace
    from nullion.approvals import ApprovalStatus

    def job_card(place):
        made = replace(approval(chat.runtime, f"{chat.platform}:{place}"), context={"trigger_flow": {
            "scheduled_task_run": True, "scheduled_delivery_conversation_id": f"{chat.platform}:{place}"}})
        chat.runtime.store.add_approval_request(made)
        return made.approval_id

    here, elsewhere = job_card(SHARED[chat.platform]), job_card("99")
    for approval_id in (here, elsewhere):
        asyncio.run(chat.send(f"/deny {approval_id}", SHARED[chat.platform]))
    status = lambda approval_id: chat.runtime.store.get_approval_request(approval_id).status  # noqa: E731
    assert status(here) is ApprovalStatus.DENIED and status(elsewhere) is ApprovalStatus.PENDING


def test_a_background_run_is_never_continued_as_the_channels_own_request(world):  # noqa: F811
    from nullion.shared_chat_results import asking_channel

    own, background = (approval(world.runtime, f"slack:C1:user:UOWNER{suffix}") for suffix in ("", ":background:g1"))
    assert asking_channel(world.runtime, own.approval_id)[0] == "slack:C1:user:UOWNER"
    assert asking_channel(world.runtime, background.approval_id) is None
