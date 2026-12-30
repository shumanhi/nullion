"""At its limit a request asks once. Continue adds one portion and repeats no finished action."""
import asyncio
import os
import re
import sqlite3
import time
from types import SimpleNamespace

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply


@pytest.fixture
def _one_allowance(monkeypatch):
    """These cases are about what happens at the end. Going on before it has its own file, test_going_on_at_a_limit.py."""
    monkeypatch.setattr("nullion.research_budget.MOST_ALLOWANCE", 1)

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")
PARTIAL = "Le rappel Météo est créé. Le deuxième point reste à vérifier."
FINAL = "Le rappel Météo est créé et tout est vérifié."
MESSAGE = "Crée le rappel Météo et vérifie le reste"


SCOPES = {
    "set_reminder": {"capabilities": ["scheduler_mutate"], "scheduler_action": "mutate"},
    "personal_task_save": {"capabilities": ["personal_tasks"]},
}


class Model:
    """Does the action, keeps checking, and tries the same action again after every Continue."""

    def __init__(self, action="set_reminder"):
        self.action = action
        self.read = "list_crons" if action == "set_reminder" else "personal_tasks_list"
        self.calls = self.portion = self.creates = self.reads = 0
        self.finish = self.scoped = self.tried = False
        self.silent = True  # Without an answer there is something to ask.

    def create(self, **request):
        from tests.e2e.test_quoted_reply_review_and_cleanup import call, text

        protocol = workflow_provider_reply(request, completion=True)
        if protocol is not None:
            return protocol
        self.calls += 1

        def tool(name, args):
            reply = call(name, args)
            reply["content"][0]["id"] = f"{name}-{self.calls}"
            return reply

        names = {tool["name"] for tool in request.get("tools") or ()}
        if not self.scoped:
            self.scoped = True
            return tool("request_tool_scope", {
                **SCOPES[self.action], "tool_names": [self.action, self.read], "required_tool_names": [self.action],
                "required_outcomes": [{"id": "job", "kind": "action", "description": "Météo"},
                                      {"id": "rest", "kind": "fact", "description": "Le reste"}]})
        if self.action in names and not self.tried:
            self.tried = True
            self.creates += 1
            return tool(self.action, {"text": "Météo", "due_at": "2030-06-10T09:00:00+00:00"}
                        if self.action == "set_reminder" else {"operation": "create", "title": "Météo"})
        if self.finish:
            return text(FINAL)
        if self.read in names:
            self.reads += 1
            return tool(self.read, {"limit": self.reads} if self.read == "list_crons"
                        else {"status": ("pending", "completed", "archived", "all")[self.reads % 4]})
        return text("" if self.silent else PARTIAL)


pytestmark = [pytestmark, pytest.mark.usefixtures("_one_allowance")]


def _app(tmp_path, monkeypatch, action="set_reminder"):
    from nullion import research_budget, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import create_core_tool_registry, register_cron_tools, register_reminder_tools
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setitem(research_budget.QUESTION_LIMITS, "calls", 6)
    registry = create_core_tool_registry()
    register_cron_tools(registry)
    register_reminder_tools(registry, runtime, default_chat_id="77")
    runtime.active_tool_registry = registry
    model = Model(action)
    orchestrator = AgentOrchestrator(model_client=model)
    return runtime, model, orchestrator, web_app.create_app(runtime, orchestrator=orchestrator, registry=registry)


def _effects(runtime, model):
    if model.action == "set_reminder":
        return [row for row in runtime.store.list_reminders() if row.text == "Météo"]
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        return connection.execute("SELECT payload FROM conversation_events WHERE json_extract(payload, '$.event_type') = "
                                  "'workspace.personal_task'").fetchall()


@pytest.mark.parametrize("action", ["set_reminder", "personal_task_save"])
def test_web_continue_adds_one_portion_each_time_and_never_repeats_the_action(tmp_path, monkeypatch, action):
    from fastapi.testclient import TestClient

    runtime, model, _, app = _app(tmp_path, monkeypatch, action)
    with TestClient(app) as client:
        first = client.post("/api/chat", json={"text": MESSAGE, "conversation_id": "web:limit"}).json()
        assert first["type"] == "approval_required", first
        assert first["display_choices"] == ["Continue", "Stop"]
        assert len(_effects(runtime, model)) == 1
        used, seen = model.calls, set()
        for portion in (1, 2):
            card = first["approval_id"]
            assert card not in seen
            seen.add(card)
            assert model.calls == used, "Nothing runs before the tap"
            model.tried, model.finish = False, portion == 2
            result = client.post(f"/api/approve/{card}", json={"mode": "limit_1x"}).json()
            assert result["ok"] and len(_effects(runtime, model)) == 1 and model.creates == portion + 1
            again = client.post(f"/api/approve/{card}", json={"mode": "limit_1x"}).json()
            assert again.get("already_handled") or not again.get("ok") or not again.get("resume")
            if portion == 1:
                first = result["resume"]
                assert first["type"] == "approval_required"
                saved = runtime.store.get_suspended_turn(first["approval_id"])
                usage = saved.resume_token["research_execution"]["result"]["work_usage"]
                assert usage["research_continued_from_calls"] == used
                assert 6 <= model.calls - used <= 6 + 8 + 2
                used = model.calls
            else:
                assert FINAL in result["resume"]["text"]
        assert len(_effects(runtime, model)) == 1


@pytest.mark.parametrize("old_mode", ["limit_2x", "limit_10x"])
def test_an_older_button_also_allows_just_one_portion(tmp_path, monkeypatch, old_mode):
    from fastapi.testclient import TestClient

    runtime, model, _, app = _app(tmp_path, monkeypatch)
    with TestClient(app) as client:
        card = client.post("/api/chat", json={"text": MESSAGE, "conversation_id": "web:old"}).json()["approval_id"]
        assert client.post(f"/api/approve/{card}", json={"mode": old_mode}).json()["ok"]
    assert runtime.store.get_approval_request(card).context["approved_multiplier"] == 1


@pytest.mark.parametrize("member", [False, True])
def test_web_stop_keeps_what_was_done_and_runs_nothing(tmp_path, monkeypatch, member):
    from fastapi.testclient import TestClient

    from nullion import source_observation_contract as sources, users

    monkeypatch.setattr(sources, "failed_sites", lambda results: [("a.test", sources.POSSIBLY_SUBMITTED)])
    warning = "Please check there before you try again."
    runtime, model, _, app = _app(tmp_path, monkeypatch)
    with TestClient(app) as client:
        paused = client.post("/api/chat", json={"text": MESSAGE, "conversation_id": "web:stop"}).json()
        card, used = paused["approval_id"], model.calls
        assert paused["type"] == "approval_required", paused
        assert paused["tool_detail"].count(warning) == 1

        with monkeypatch.context() as patch:
            if member:
                patch.setattr(users, "member_principal", lambda who, **_: "user:ana")
            listed = [row["approval_id"] for row in client.get("/api/status?full=1").json()["approvals"]]
        assert (card in listed) is not member, "A member's answer stays out of the admin's list"
        stopped = client.post(f"/api/reject/{card}").json()
        assert stopped["confirmation_text"].count(warning) == 1
        client.post(f"/api/approve/{card}", json={"mode": "limit_1x"})
    assert model.calls == used and len(_effects(runtime, model)) == 1
    assert runtime.store.get_suspended_turn(card) is None


@pytest.mark.parametrize("command", ["/deny {}", "/approve {} 2"])
def test_slack_stop_shows_the_full_text(tmp_path, monkeypatch, command):
    from nullion.agent_turn_limits import AGENT_TURN_LIMIT_EXTENSION_ACTION, AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
    from nullion.approvals import create_approval_request
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.config import load_settings

    runtime, _, _, _ = _app(tmp_path, monkeypatch)
    answer = "\n".join(f"Ligne {n}" for n in range(600))
    card = create_approval_request(requested_by="slack:U1", action=AGENT_TURN_LIMIT_EXTENSION_ACTION, resource="slack:U1",
        request_kind=AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND, context={"research_budget": {
            "reason": "question_limit", "limits": {"model_calls": 16, "native_calls": 48}, "remaining": ["Reste"],
            "answer": answer}})
    runtime.store.add_approval_request(card)
    runtime.checkpoint(force=True)
    settings = load_settings(env={"NULLION_SLACK_OPERATOR_USER_ID": "U1", "NULLION_SLACK_ENABLED": "true"})
    reply = handle_chat_operator_message(runtime, command.format(card.approval_id), chat_id="slack:U1", settings=settings)
    assert reply == f"Stopped.\n\n{answer}"
    assert runtime.store.get_approval_request(card.approval_id).status.value == "denied"


@pytest.mark.parametrize("choice", ["Continue", "Stop"])
def test_telegram_buttons_continue_once_or_stop(tmp_path, monkeypatch, choice):
    from nullion import telegram_app
    from nullion.config import load_settings

    runtime, model, orchestrator, _ = _app(tmp_path, monkeypatch)
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "77", "NULLION_TELEGRAM_CHAT_ENABLED": "true",
                                  "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz"})
    service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token="888:fixture",
        operator_chat_id="77", model_client=model, agent_orchestrator=orchestrator)
    sent, markup = [], []

    class Message:
        chat_id, message_id, caption, document = 77, 701, None, None
        from_user = SimpleNamespace(id=77)
        reply_to_message = None
        text = MESSAGE
        chat = SimpleNamespace(id=77, send_action=lambda **kw: asyncio.sleep(0))

        async def reply_text(self, value, **kwargs):
            sent.append(value)
            if kwargs.get("reply_markup"):
                markup.append(kwargs["reply_markup"])
            return SimpleNamespace(message_id=800 + len(sent), text=value, chat=self.chat,
                                   from_user=SimpleNamespace(id=888, is_bot=True))

        async def edit_text(self, value, **kwargs):
            sent.append(value)

    context = SimpleNamespace(bot=SimpleNamespace(id=888))

    async def tap(button, update_id):
        async def answer(*args, **kwargs):
            return None

        query = SimpleNamespace(data=button.callback_data, from_user=SimpleNamespace(id=77), message=Message(),
                                answer=answer, id=str(update_id))
        await service.on_callback_query(SimpleNamespace(callback_query=query, update_id=update_id), context)

    asyncio.run(service.on_message(SimpleNamespace(message=Message(), update_id=701), context))
    buttons = [button for card in markup for row in card.inline_keyboard for button in row
               if button.text in {"Continue", "Stop"}]
    assert [button.text for button in buttons] == ["Continue", "Stop"]
    assert any("1. Continue" in text and "2. Stop" in text for text in sent)
    used = model.calls
    model.tried, model.finish = False, True
    button = next(row for row in buttons if row.text == choice)
    asyncio.run(tap(button, 702))
    asyncio.run(tap(button, 703))
    assert len(_effects(runtime, model)) == 1
    if choice == "Stop":
        assert model.calls == used and any("Stopped" in text for text in sent)
    else:
        assert model.creates == 2 and sum(FINAL in text for text in sent) == 1


@pytest.mark.parametrize("ending", ["handed_in", "text", "broken_form", "text_beside_tools", "cut_off", "long_answer", "too_long_answer"])
def test_an_answer_written_at_a_call_limit_is_delivered(tmp_path, monkeypatch, ending):
    """The reads ran out, the answer did not. Only without one is there a question."""
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.request_outcomes import register_field_reference
    from nullion.research_budget import ResearchBudget
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "2")
    beside_tools = ending in ("text_beside_tools", "long_answer", "too_long_answer")
    if ending.endswith("long_answer"):
        # This step gets 2 seconds if nothing arrives, 6 while it writes, and the rest is for a shorter answer.
        monkeypatch.setenv("NULLION_RESEARCH_WRITING_SECONDS", "8")
    if not beside_tools:  # No time for more tools: the next call may only answer.
        monkeypatch.setattr(ResearchBudget, "discretionary_writing_seconds", lambda self, *args, **options: None)
    refs, calls, phases, slow = [], [], [], []
    written = "Reçu 1 : 41 €\nReçu 2 : 42 €\nLe reçu 3 n’a pas pu être ouvert."

    def read(invocation):
        number = len(refs) + 1
        quote = f"Reçu {number} : 4{number} €"
        result = ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                            {"text": f"{quote}, payé."})
        refs.append((register_field_reference(result, "/text", quote), quote))
        return result

    registry = ToolRegistry()
    registry.register(ToolSpec("letters_read", "Read one letter", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
                               capability_tags=("web",)), read)

    class Reader:
        ends_when_silent = ending.endswith("long_answer")

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=False):
                return reply
            calls.append(1)
            assert len(calls) < 12, "The request never ended"
            names = {tool["name"] for tool in request.get("tools") or ()}
            if len(calls) == 1:
                reply = call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["letters_read"],
                    "required_tool_names": ["letters_read"], "required_outcomes": [
                        {"id": "one", "description": "Reçu 1"}, {"id": "all", "description": "Tous les reçus " + "du mois " * 30}]})
            elif len(calls) < 5 and "letters_read" in names:
                reply = call("letters_read", {"number": len(calls)})
                reply["content"].append({"type": "text", "text": "J’ouvre la suite."})
            elif ending == "handed_in" or ending.endswith("long_answer"):
                if ending != "handed_in":
                    slow.append("much shorter" in request["system"])
                    if len(slow) == 1:
                        time.sleep(3.5 if ending == "long_answer" else 7)
                reply = call("present_research_answer", {
                    "answer": written,
                    "findings": [{"text": refs[0][1], "evidence": [{"evidence_ref": refs[0][0]}]}],
                    "outcome_updates": [{"id": "one", "status": "verified", "evidence": [{"evidence_ref": refs[0][0]}]}]})
            else:
                phases.append(names == {"present_research_answer"})
                ended = text('{"answer": "' + written if ending == "broken_form" else written)
                if ending == "cut_off":
                    ended["completion"] = {"status": "incomplete", "reason": "max_output_tokens"}
                return ended
            reply["content"][0]["id"] += str(len(calls))
            return reply

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Reader()), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Fais un tableau des reçus", "conversation_id": "web:letters"}).json()
    assert len(refs) == 2
    if ending in ("broken_form", "cut_off"):
        assert reply["type"] == "approval_required" and '"answer"' not in reply["tool_detail"], reply
        assert "Tous les reçus" in reply["tool_detail"] and "mois…" in reply["tool_detail"], "It says what is still missing"
        return
    shown = reply["text"]
    assert reply["type"] == "message" and not runtime.store.list_approval_requests(), reply
    assert all(line in shown for line in ("Reçu 1 : 41 €", "Reçu 2 : 42 €", "Le reçu 3")), shown
    assert "ouvre la suite" not in shown, "A note beside another step is not the answer"
    assert ("not confirmed" in shown) is ending.startswith("text") and '"answer"' not in shown, shown
    assert shown.count("Tous les reçus") == 1, shown
    assert all(only_answer is not beside_tools for only_answer in phases)
    assert slow == {"long_answer": [False], "too_long_answer": [False, True]}.get(ending, [])


def test_a_finished_action_is_never_called_undone(tmp_path, monkeypatch):
    """The reminder was set, but the model never closed its goal."""
    from fastapi.testclient import TestClient

    runtime, model, _, app = _app(tmp_path, monkeypatch)
    model.silent = False
    with TestClient(app) as client:
        reply = client.post("/api/chat", json={"text": MESSAGE, "conversation_id": "web:done"}).json()
    assert reply["type"] == "message" and PARTIAL in reply["text"] and "Not done" not in reply["text"], reply
    assert len(_effects(runtime, model)) == 1 and not runtime.store.list_approval_requests()


# Reading a file is no web lookup, so there the number of model calls is what ends it.
# The steps kept for the answer can still open files, eight in both cases, so only the difference counts there.
@pytest.mark.parametrize("new, reads, kind, limit", [
    (True, 4, "web", ("NULLION_RESEARCH_TOOL_CALLS", "2")), (False, 3, "web", ("NULLION_RESEARCH_TOOL_CALLS", "2")),
    (True, 14, "local_files", ("NULLION_RESEARCH_MODEL_CALLS", "4")), (False, 12, "local_files", ("NULLION_RESEARCH_MODEL_CALLS", "4"))])
def test_a_request_goes_on_by_itself_and_never_asks(tmp_path, monkeypatch, new, reads, kind, limit):
    from fastapi.testclient import TestClient

    from nullion import research_budget
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text

    runtime, opened, calls = isolate(tmp_path, monkeypatch), [], []
    monkeypatch.setattr(research_budget, "MOST_ALLOWANCE", 2)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv(*limit)

    def read(invocation):
        opened.append(invocation.arguments)
        number = len(opened) if new else 0
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                          {"text": " ".join(f"lettre{number}mot{word}" for word in range(30)), "time": len(opened)})

    registry = ToolRegistry()
    registry.register(ToolSpec("letters_read", "Read one letter", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
                               capability_tags=(kind,)), read)

    class Reader:
        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=False):
                return reply
            calls.append(1)
            assert len(calls) < 20, "The request never ended"
            names = {tool["name"] for tool in request.get("tools") or ()}
            if len(calls) == 1:
                reply = call("request_tool_scope", {"capabilities": [kind], "tool_names": ["letters_read"],
                    "required_tool_names": ["letters_read"], "required_outcomes": [{"id": "all", "description": "Tous les reçus"}]})
            elif "letters_read" in names:
                reply = call("letters_read", {"number": len(calls)})
            else:
                return text("Voici les lettres lues.")
            reply["content"][0]["id"] += str(len(calls))
            return reply

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Reader()), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Lis mes lettres", "conversation_id": "web:letters"}).json()
    assert len(opened) == reads and reply["type"] == "message" and "Voici les lettres lues." in reply["text"], reply
    assert not runtime.store.list_approval_requests()


@pytest.mark.parametrize("done, asks, pick", [(False, False, "1"), (False, True, "2"), (True, True, None)])
def test_a_limit_passed_after_the_reading_ended_still_names_the_open_action(tmp_path, monkeypatch, done, asks, pick):
    """The model never says that the task is missing, so the reply itself has to. Then the person picks Continue or Stop."""
    from concurrent.futures import ThreadPoolExecutor

    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.tools import ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, text

    runtime, model, _, _ = _app(tmp_path, monkeypatch, "personal_task_save")
    registry, asked = runtime.active_tool_registry, []
    monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "1")

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"text": f"Lettre {len(asked)}"})

    registry.register(ToolSpec("letters_read", "Read one letter", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
                               capability_tags=("web",)), read)

    class Reader:
        created = confirmed = False
        continued = 0
        second = None

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=False):
                return reply
            if self.continued:
                self.continued += 1
                names = {tool["name"] for tool in request.get("tools") or ()}
                assert self.continued < 12, "The continued request never ended"
                if self.continued == 2:
                    # The same pick again while this one is at work.
                    pool = ThreadPoolExecutor(1)
                    waiting = pool.submit(client.post, "/api/chat", json={"text": "1", "conversation_id": "web:late"})
                    pool.shutdown(wait=False)
                    self.second = waiting.result(timeout=20).json()
                if not self.created and "personal_task_save" in names:
                    self.created = True
                    reply = call("personal_task_save", {"operation": "create", "title": "Météo"})
                elif not self.created:
                    reply = call("request_tool_scope", {
                        "capabilities": ["personal_tasks"], "tool_names": ["personal_task_save"],
                        "required_tool_names": ["personal_task_save"],
                        "required_outcomes": [{"id": "job", "kind": "action", "description": "Météo"}]})
                elif not self.confirmed and "request_tool_scope" in names:
                    self.confirmed = True
                    saved = re.findall(r'"invocation_id": "([^"]+)", "output": \{"action_receipt"', str(request["messages"]))[-1]
                    reply = call("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                        "id": "job", "status": "verified", "evidence": [
                            {"invocation_id": saved, "json_pointer": "/persisted", "value": True}]}]})
                else:
                    return text("La tâche est notée.")
                reply["content"][0]["id"] += f"c{self.continued}"
                return reply
            asked.append(request)
            assert len(asked) < 30, "The request never ended"
            names = {tool["name"] for tool in request.get("tools") or ()}
            if len(asked) == 1:
                reply = call("request_tool_scope", {
                    "capabilities": ["web", "personal_tasks"],
                    "tool_names": ["letters_read", "personal_task_save", "personal_tasks_list"],
                    "required_tool_names": ["letters_read", "personal_task_save"],
                    "required_outcomes": [{"id": "job", "kind": "action", "description": "Météo"},
                                          *([{"id": "rest", "kind": "fact", "description": "Les lettres"}] if asks else [])]})
            elif "letters_read" in names:
                reply = call("letters_read", {"number": len(asked)})
            elif done and not self.created and "personal_task_save" in names:
                self.created = True
                reply = call("personal_task_save", {"operation": "create", "title": "Météo"})
            elif not done and "personal_task_save" in names:
                # It keeps looking things up, although the action is all that is left.
                reply = call("memory_search", {"query": f"Météo {len(asked)}"})
            elif "personal_tasks_list" in names:
                reply = call("personal_tasks_list", {"status": ("pending", "completed", "archived", "all")[len(asked) % 4]})
            else:
                return text("Voici les lettres lues.")
            reply["content"][0]["id"] += str(len(asked))
            return reply

    reader = Reader()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=reader), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Lis mes lettres et note la tâche Météo",
                                               "conversation_id": "web:late"}).json()
        before = len(_effects(runtime, model))
        if pick:
            reader.continued = int(pick == "1")
            picked = client.post("/api/chat", json={"text": pick, "conversation_id": "web:late"}).json()
            assert picked["type"] == "message", picked
            assert len(_effects(runtime, model)) == (pick == "1"), picked
            assert ("I’ll stop here" in picked["text"]) is (pick == "2"), picked
        if pick == "1":
            # The same pick counts once: during the work, afterwards, and as a reply to the old message.
            assert "already continuing" in reader.second["text"], reader.second
            asked_before = reader.continued
            again = client.post("/api/chat", json={"text": "1", "conversation_id": "web:late"}).json()["text"]
            old = next(row for row in runtime.store.list_recent_conversation_events("web:late", event_type="conversation.chat_turn")
                       if (row.get("pending_request") or {}).get("research_stop_option"))
            quoted = handle_chat_operator_message(
                runtime, "1", chat_id="web:late", agent_orchestrator=AgentOrchestrator(model_client=reader), turn_id="web:late:quoted",
                reply_context={"platform": "web", "reply_to_turn_id": old["turn_id"], "reply_to_text": old["assistant_reply"],
                               "reply_to_from_bot": True})
            assert len(_effects(runtime, model)) == 1 and reader.continued == asked_before, (again, quoted)
            assert "already continued" in again and "La tâche est notée." in again and "already continued" in quoted, (again, quoted)
    # Going on would start the request again, so there is no choice once something was done.
    assert ("1. Continue with the same requirements\n2. Stop here" in reply["text"]) is not done, reply
    assert before == done and reply["type"] == "message" and "Voici les lettres lues." in reply["text"], reply
    assert ("Not done: Météo" in reply["text"]) is not done, reply
    assert ("not confirmed against the sources" in reply["text"]) is asks, reply
    if not done:
        assert "what was not done and why" in asked[-1]["system"]
        ended = [row for row in runtime.store.list_recent_conversation_events(
            "web:late", event_type="conversation.research_budget")]
        assert ended[0]["reason"] == "question_limit", ended  # Of the first request. A continued one has its own.
    assert not runtime.store.list_approval_requests()
