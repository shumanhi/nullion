"""A typed "continue" never starts a paused request a second time, and a real answer still reaches its request."""
import asyncio
import json
import os
from types import SimpleNamespace

import pytest

from tests.e2e.test_limit_continue_boundary import FINAL, MESSAGE, _app, _effects
from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


def _relate(model, **choice):
    """The same model, which also says how a new message relates to the last request."""
    produce, related = model.create, []

    def create(**request):
        reply = turn_relationship_reply(request, "follow_up", **choice)
        if reply is None:
            return produce(**request)
        related.append(request)
        return reply

    model.create = create
    return related


def _ask_about_it(monkeypatch, model, message):
    """The model says this is a question about the paused request, and answers it."""
    answer, produced = "Voici où j’en suis.", []

    def create(**request):
        reply = turn_relationship_reply(request, "follow_up", effect="background_follow_up", background_reference=message)
        reply = reply or workflow_provider_reply(request)
        if reply is None:
            produced.append(request)
            reply = text(answer)
        return reply

    monkeypatch.setattr(model, "create", create)
    return answer, produced


def _pending(runtime):
    return [row.approval_id for row in runtime.store.list_approval_requests() if row.status.value == "pending"]


@pytest.mark.parametrize("named", [False, True])
def test_web_continue_shows_the_limit_card_again_and_the_card_still_works(tmp_path, monkeypatch, named):
    from fastapi.testclient import TestClient

    runtime, model, _, app = _app(tmp_path, monkeypatch)
    related = _relate(model, target_is_explicit=named)
    with TestClient(app) as client:
        def say(message):
            return client.post("/api/chat", json={"text": message, "conversation_id": "web:open"}).json()

        paused = say(MESSAGE)
        card, used = paused["approval_id"], model.calls
        for message in ("Continue", "続けて"):
            again = say(message)
            assert again["type"] == "approval_required" and again["approval_id"] == card
            assert again["display_choices"] == ["Continue", "Stop"]
        assert len(related) == 2 and model.calls == used and len(_effects(runtime, model)) == 1
        assert [row.approval_id for row in runtime.store.list_approval_requests()] == [card]
        question = "Qu’as-tu trouvé jusqu’ici ?"
        with monkeypatch.context() as patch:
            answer, produced = _ask_about_it(patch, model, question)
            reply = say(question)
        assert reply["type"] == "message" and answer in reply["text"] and produced
        assert _pending(runtime) == [card] and len(_effects(runtime, model)) == 1
        assert say("Continue")["approval_id"] == card and model.calls == used
        model.tried, model.finish = False, True
        result = client.post(f"/api/approve/{card}", json={"mode": "limit_1x"}).json()
        assert FINAL in result["resume"]["text"] and len(_effects(runtime, model)) == 1


def test_telegram_continue_shows_the_limit_buttons_again(tmp_path, monkeypatch):
    from nullion import telegram_app
    from nullion.config import load_settings

    runtime, model, orchestrator, _ = _app(tmp_path, monkeypatch)
    _relate(model, target_is_explicit=False)
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "77", "NULLION_TELEGRAM_CHAT_ENABLED": "true",
                                  "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz"})
    service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token="888:fixture",
        operator_chat_id="77", model_client=model, agent_orchestrator=orchestrator)
    shown = []

    def message(value, number):
        async def reply_text(body, **kwargs):
            if kwargs.get("reply_markup"):
                shown.append([button.callback_data for row in kwargs["reply_markup"].inline_keyboard for button in row])
            return SimpleNamespace(message_id=800 + number, text=body, chat=chat,
                                   from_user=SimpleNamespace(id=888, is_bot=True))

        chat = SimpleNamespace(id=77, send_action=lambda **kw: asyncio.sleep(0))
        return SimpleNamespace(chat_id=77, message_id=number, caption=None, document=None, text=value, chat=chat,
            from_user=SimpleNamespace(id=77), reply_to_message=None, reply_text=reply_text)

    context = SimpleNamespace(bot=SimpleNamespace(id=888))
    asyncio.run(service.on_message(SimpleNamespace(message=message(MESSAGE, 701), update_id=701), context))
    used, first = model.calls, list(shown)
    asyncio.run(service.on_message(SimpleNamespace(message=message("Continue", 702), update_id=702), context))
    assert first and shown[len(first):] == [first[0]], shown
    assert model.calls == used and len(_effects(runtime, model)) == 1
    assert len(runtime.store.list_approval_requests()) == 1


def _mail(tmp_path, monkeypatch, during_send=None):
    """A chat whose request sends one real, approved email through a fixture mailbox."""
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion import connections
    from nullion.tools import ToolRegistry, register_email_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    connections.save_connection_registry(connections.ConnectionRegistry(connections=[connections.ProviderConnection(
        connection_id="fixture-mail", workspace_id="workspace_admin", provider_id="fixture_connector_provider",
        display_name="Fixture mailbox", provider_profile="https://mail.example.test", permission_mode="write")]))
    registry, sent, runs = ToolRegistry(filesystem_allowed_roots=[tmp_path]), [], []

    def send(message, paths):
        sent.append(message)
        if during_send is not None:
            during_send()
        return {"message_id": "m1", "status": "sent"}

    register_email_plugin(registry, email_searcher=lambda *args: [], email_sender=send)
    runtime.active_tool_registry = registry

    class Model:
        body, refuses, meanwhile = "À huit heures.", False, None

        def create(self, **request):
            protocol = workflow_provider_reply(request)
            if protocol is not None:
                return protocol
            runs.append(request)
            if self.meanwhile is not None:
                pressed, self.meanwhile = self.meanwhile, None
                pressed()
            if self.refuses:
                return text("Je n’ai pas pu changer l’heure.")
            if "tool_result" in json.dumps(request["messages"][-1], default=str) and sent:
                return text("L’e-mail est parti.")
            if "email_send" not in {tool["name"] for tool in request.get("tools") or ()}:
                return call("request_tool_scope", {"capabilities": ["connector"], "tool_names": ["email_send"],
                                                   "required_tool_names": ["email_send"]})
            return call("email_send", {"to": ["guest@example.test"], "subject": "Dîner", "body": self.body})

    model = Model()
    app = create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)
    return SimpleNamespace(runtime=runtime, model=model, app=app, sent=sent, runs=runs)


@pytest.mark.parametrize("named", [False, True])
def test_continue_never_asks_twice_to_send_the_same_email(tmp_path, monkeypatch, named):
    from fastapi.testclient import TestClient

    mail = _mail(tmp_path, monkeypatch)
    runtime, model, sent, runs = mail.runtime, mail.model, mail.sent, mail.runs
    _relate(model, target_is_explicit=named)
    with TestClient(mail.app) as client:
        def say(message):
            return client.post("/api/chat", json={"text": message, "conversation_id": "web:mail"}).json()

        first = say("Envoie l’invitation à guest@example.test")
        assert first["type"] == "approval_required", first
        used = len(runs)
        again = say("Continue")
        assert again["type"] == "approval_required" and again["approval_id"] == first["approval_id"]
        assert len(runs) == used and not sent
        assert len(runtime.store.list_approval_requests()) == 1
        question = "À qui part cet e-mail ?"
        with monkeypatch.context() as patch:
            answer, produced = _ask_about_it(patch, model, question)
            reply = say(question)
        assert reply["type"] == "message" and answer in reply["text"] and produced
        assert _pending(runtime) == [first["approval_id"]] and not sent
        assert say("Continue")["approval_id"] == first["approval_id"] and len(runs) == used
        assert len(runtime.store.list_approval_requests()) == 1
        assert client.post(f"/api/approve/{first['approval_id']}", json={"mode": "once"}).json()["ok"]
    assert len(sent) == 1


@pytest.mark.parametrize("message", ["Continue", "続けて"])
def test_a_named_continue_does_not_repeat_a_request_that_was_just_allowed(tmp_path, monkeypatch, message):
    import threading
    from fastapi.testclient import TestClient

    started, finish = threading.Event(), threading.Event()

    def during_send():
        started.set()
        finish.wait(20)

    mail = _mail(tmp_path, monkeypatch, during_send)
    _relate(mail.model, target_is_explicit=True)
    with TestClient(mail.app) as client:
        def say(value):
            return client.post("/api/chat", json={"text": value, "conversation_id": "web:mail"}).json()

        card = say("Envoie l’invitation à guest@example.test")["approval_id"]
        used, allowed = len(mail.runs), []
        worker = threading.Thread(target=lambda: allowed.append(
            client.post(f"/api/approve/{card}", json={"mode": "once"}).json()))
        worker.start()
        try:
            assert started.wait(20)
            reply = say(message)
            repeated = len(mail.runs) - used
            cards = len(mail.runtime.store.list_approval_requests())
        finally:
            finish.set()
            worker.join(20)
        assert (repeated, cards, len(mail.sent)) == (0, 1, 1), reply
        assert reply["type"] == "message" and "still running" in reply["text"] and not _pending(mail.runtime)
        assert allowed[0]["ok"] and mail.runtime.store.get_suspended_turn(card) is None
        # Once it is finished, a new message about it is answered normally again.
        assert say(message)["type"] and len(mail.runs) > used


def _quoting(mail, message, *, relationship="follow_up", attachments=(), **choice):
    """A Telegram reply that quotes the request with the open card, or the same message with a file."""
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.config import load_settings

    related, produce = [], mail.model.create

    def create(**request):
        reply = turn_relationship_reply(request, relationship, **choice)
        if reply is None:
            return produce(**request)
        related.append(request)
        return reply

    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    model = SimpleNamespace(create=create)

    def say(value, turn_id, quote=None, files=()):
        return handle_chat_operator_message(mail.runtime, value, chat_id="123", settings=settings, turn_id=turn_id,
            model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model), attachments=list(files) or None,
            reply_context=quote and {"platform": "telegram", "reply_to_from_bot": True, "reply_to_own_bot": True,
                                     "reply_to_turn_id": quote, "reply_to_text": "Review email before sending"})

    first = say("Envoie l’invitation à guest@example.test", "first")
    card, = _pending(mail.runtime)
    assert not related
    used = len(mail.runs)
    reply = say(message, "next", None if attachments else "first", attachments)
    return SimpleNamespace(first=first, card=card, reply=reply, related=related, ran=len(mail.runs) - used, say=say,
                           turn=mail.runtime.store.get_conversation_turn("next"))


@pytest.mark.parametrize("message", ["Continue", "続けて"])
@pytest.mark.parametrize("relationship", ["follow_up", "ambiguous"])
def test_a_quoted_continue_shows_the_open_card(tmp_path, monkeypatch, message, relationship):
    mail = _mail(tmp_path, monkeypatch)
    chat = _quoting(mail, message, relationship=relationship)
    assert chat.card in str(chat.reply) and chat.ran == 0 and len(chat.related) == 1
    assert _pending(mail.runtime) == [chat.card] and not mail.sent


@pytest.mark.parametrize("relationship,choice,disposition", [
    ("follow_up", {"effect": "background_follow_up", "background_reference": "cet e-mail"}, "background_follow_up"),
    ("follow_up", {"effect": "revise"}, "revise"), ("separate", {}, "independent")])
def test_a_quoted_question_or_change_is_not_answered_with_the_card(tmp_path, monkeypatch, relationship, choice, disposition):
    mail = _mail(tmp_path, monkeypatch)
    chat = _quoting(mail, "À qui part cet e-mail ?", relationship=relationship, **choice)
    assert chat.turn.disposition.value == disposition and chat.ran and len(chat.related) == 1
    assert not mail.sent


def test_continue_with_a_file_runs_the_waiting_request_again_with_that_file(tmp_path, monkeypatch):
    mail = _mail(tmp_path, monkeypatch)
    note = tmp_path / "menu.txt"
    note.write_text("Menu du soir")
    chat = _quoting(mail, "Continue", attachments=[{"name": "menu.txt", "path": str(note), "media_type": "text/plain"}])
    assert chat.turn.disposition.value == "revise" and chat.turn.parent_turn_id == "first" and chat.ran
    assert "menu.txt" in json.dumps(chat.related[0]["messages"]) and not mail.sent
    assert len(_pending(mail.runtime)) == 1 and chat.card not in _pending(mail.runtime)


def test_a_quote_without_a_card_asks_the_model_nothing_extra(tmp_path, monkeypatch):
    mail = _mail(tmp_path, monkeypatch)
    chat = _quoting(mail, "Continue")
    mail.runtime.deny_approval_request(chat.card)
    asked = len(chat.related)
    chat.say("続けて", "later", "first")
    assert len(chat.related) == asked


@pytest.mark.parametrize("message", ["Plutôt à neuf heures", "9時にして"])
def test_a_changed_request_closes_the_old_card_and_only_the_new_version_can_run(tmp_path, monkeypatch, message):
    from fastapi.testclient import TestClient

    mail = _mail(tmp_path, monkeypatch)
    _relate(mail.model, effect="revise")
    with TestClient(mail.app) as client:
        def say(value):
            return client.post("/api/chat", json={"text": value, "conversation_id": "web:mail"}).json()

        old = say("Envoie l’invitation à guest@example.test")["approval_id"]
        mail.model.body = "À neuf heures."
        changed = say(message)
        assert changed["type"] == "approval_required", changed
        assert _pending(mail.runtime) == [changed["approval_id"]] and changed["approval_id"] != old
        for route, mode in ((f"/api/approve/{old}", "once"), (f"/api/approve/{old}", "always")):
            pressed = client.post(route, json={"mode": mode})
            assert pressed.status_code == 409 and "Replaced" in pressed.json()["error"]
        reopened = client.post(f"/api/decisions/{old}/allow", json={"mode": "once"})
        assert reopened.status_code == 409 and not mail.sent
        shown = {row["approval_id"]: row for row in client.get("/api/status?full=1").json()["approvals"]}
        assert shown[old]["replaced"] is True and "changed request" in shown[old]["reason"]
        assert shown[changed["approval_id"]]["replaced"] is False
        assert client.post(f"/api/approve/{changed['approval_id']}", json={"mode": "once"}).json()["ok"]
    assert [message.get_content().strip() for message in mail.sent] == ["À neuf heures."]


def test_a_change_that_fails_keeps_the_old_card(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    mail = _mail(tmp_path, monkeypatch)
    _relate(mail.model, effect="revise")
    with TestClient(mail.app) as client:
        def say(value):
            return client.post("/api/chat", json={"text": value, "conversation_id": "web:mail"}).json()

        old = say("Envoie l’invitation à guest@example.test")["approval_id"]
        mail.model.refuses = True
        assert say("Plutôt à neuf heures")["type"] == "message" and _pending(mail.runtime) == [old]
        # The first version is still there and can still be allowed.
        assert client.post(f"/api/approve/{old}", json={"mode": "once"}).json()["ok"]
    assert [message.get_content().strip() for message in mail.sent] == ["À huit heures."]


@pytest.mark.parametrize("fails", [False, True])
def test_the_old_card_waits_while_the_change_runs(tmp_path, monkeypatch, fails):
    from fastapi.testclient import TestClient
    from nullion import telegram_app
    from nullion.approvals import ApprovalDecisionConflict

    mail = _mail(tmp_path, monkeypatch)
    _relate(mail.model, effect="revise")
    with TestClient(mail.app) as client:
        def say(value):
            return client.post("/api/chat", json={"text": value, "conversation_id": "web:mail"}).json()

        old, pressed = say("Envoie l’invitation à guest@example.test")["approval_id"], []

        def press():
            answer = client.post(f"/api/approve/{old}", json={"mode": "once"})
            pressed.append((answer.status_code, answer.json()))
            try:
                telegram_app._execute_decision_action(SimpleNamespace(runtime=mail.runtime), kind="approval",
                    action="allow_once", record_id=old, chat_id="123")
            except ApprovalDecisionConflict as refused:
                pressed.append((409, {"error": str(refused)}))

        mail.model.body, mail.model.refuses, mail.model.meanwhile = "À neuf heures.", fails, press
        changed = say("Plutôt à neuf heures")
        assert [status for status, _ in pressed] == [409, 409], pressed
        assert pressed[0][1]["retryable"] is True and all("being changed" in answer["error"] for _, answer in pressed)
        assert not mail.sent and not mail.runtime.store.approvals_being_changed
        card = old if fails else changed["approval_id"]
        assert _pending(mail.runtime) == [card]
        assert client.post(f"/api/approve/{card}", json={"mode": "once"}).json()["ok"]
    assert [message.get_content().strip() for message in mail.sent] == ["À huit heures." if fails else "À neuf heures."]


def test_a_change_that_breaks_releases_the_old_card(tmp_path, monkeypatch):
    from nullion.approval_decisions import approval_is_being_changed, hold_changed_cards, holds_changed_cards

    runtime = isolate(tmp_path, monkeypatch)

    @holds_changed_cards
    def change(runtime):
        hold_changed_cards(runtime.store, ["card"])
        assert approval_is_being_changed(runtime.store, "card")
        raise RuntimeError("the change broke")

    with pytest.raises(RuntimeError):
        change(runtime)
    assert not approval_is_being_changed(runtime.store, "card")


@pytest.mark.parametrize("action", ["allow_once", "deny"])
def test_a_replaced_telegram_card_says_so_and_runs_nothing(tmp_path, monkeypatch, action):
    from nullion import telegram_app

    mail = _mail(tmp_path, monkeypatch)
    chat = _quoting(mail, "Plutôt à neuf heures", effect="revise")
    assert chat.card not in _pending(mail.runtime) and len(_pending(mail.runtime)) == 1
    title, body = telegram_app._execute_decision_action(SimpleNamespace(runtime=mail.runtime), kind="approval",
        action=action, record_id=chat.card, chat_id="123")
    assert title == "Replaced" and "changed request" in body and not mail.sent


def _stopped_request(tmp_path, monkeypatch, reply, tool_results=()):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import _remember_chat_turn
    from nullion.config import load_settings
    from nullion.conversation_runtime import ConversationTurnDisposition
    from nullion.tools import ToolRegistry

    runtime = isolate(tmp_path, monkeypatch)
    runtime.active_tool_registry = ToolRegistry()
    turn = runtime.process_conversation_message(conversation_id="telegram:123", chat_id="123", turn_id="stopped",
        user_message="Compare les deux hôtels", dispatch_disposition=ConversationTurnDisposition.INDEPENDENT,
        checkpoint=False).turn
    _remember_chat_turn(runtime, chat_id="123", conversation_turn_id=turn.turn_id, user_message=turn.user_message,
        assistant_reply=reply, response_fulfilled=False, tool_results=list(tool_results))
    produced = []

    class Model:
        def create(self, **request):
            protocol = workflow_provider_reply(request)
            if protocol is not None:
                return protocol
            produced.append(request)
            return text("Voilà.")

    model = Model()
    related = _relate(model, target_is_explicit=False, effect="continue")
    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})

    def say(message):
        from nullion.chat_operator import handle_chat_operator_message

        reply = handle_chat_operator_message(runtime, message, chat_id="123", settings=settings, turn_id="next",
            model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))
        return reply, runtime.store.get_conversation_turn("next")

    return say, related, produced


@pytest.mark.parametrize("message", ["Non, plutôt celui près de la gare", "駅に近い方です"])
def test_an_answer_in_words_reaches_the_numbered_question(tmp_path, monkeypatch, message):
    say, related, produced = _stopped_request(tmp_path, monkeypatch, "Quel hôtel ?\n1. Hôtel du Lac\n2. Hôtel du Parc")
    reply, turn = say(message)
    assert turn.parent_turn_id == "stopped" and produced, reply
    assert len(related) == 1 and '"target_context_selected": true' in json.dumps(related[0]["messages"]).replace('\\"', '"')


def test_a_bare_continue_keeps_the_goal_that_was_still_open(tmp_path, monkeypatch):
    from nullion.tools import ToolResult

    goals = [{"id": "price", "kind": "fact", "description": "Prix des deux hôtels", "required": True, "status": "pending"},
             {"id": "address", "kind": "fact", "description": "Adresse", "required": True, "status": "verified"}]
    say, related, produced = _stopped_request(tmp_path, monkeypatch, "Le prix manque encore.", [
        ToolResult("plan", "request_tool_scope", "completed", {"request_outcomes": {"version": 1, "outcomes": goals}})])
    _, turn = say("Continue")
    assert turn.parent_turn_id == "stopped" and len(related) == 1
    sent = json.dumps(produced[0], ensure_ascii=False, default=str).replace('\\"', '"')
    assert "Compare les deux hôtels" in sent
    opened = sent.split('"required_outcomes": ', 1)[1][:400]
    assert '"id": "price"' in opened and '"id": "address"' not in opened
