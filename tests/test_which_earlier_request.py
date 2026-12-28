"""A message can belong to any recent request in the chat, and an unclear one gets an answer instead of a menu."""
import json

import pytest

MENU = "\n\n1. A\n2. B"


@pytest.fixture
def chat(tmp_path, monkeypatch):
    """A web chat whose stand-in model decides which request a message belongs to, by the words of that request."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRiskLevel, ToolSideEffectClass, ToolSpec, build_default_tool_registry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    registry = build_default_tool_registry(workspace_root=tmp_path, allowed_roots=[tmp_path])
    for name, effect in [("browser_read_pages", ToolSideEffectClass.READ), ("email_send", ToolSideEffectClass.ACCOUNT_WRITE)]:
        try:
            registry.get_spec(name)
        except KeyError:
            registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2), lambda _: None)

    class Chat:
        answer, choose, checks, seen, rules = "ok", None, 0, (), ""

        def create(self, **options):
            system = options.get("system") or ""
            if "SelectTurnRelationship" in str(system):
                self.checks += 1
                self.rules = str(system)
                payload = json.loads(options["messages"][-1]["content"][0]["text"])
                self.seen = payload["active_requests"]
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": json.dumps(self.choose(self.seen))}]}
            return workflow_provider_reply(options, completion=True) or text(self.answer)

        def say(self, words, answer="ok", choose=lambda rows: separate(), **more):
            self.answer, self.choose, self.checks, self.seen = answer, choose, 0, ()
            return client.post("/api/chat", json={"conversation_id": "web:operator:c", "text": words, **more}).json()["text"]

        def read_pages(self, *more):
            """The last answer came from the web."""
            row = next(row for row in reversed(events()) if row["event_type"] == "conversation.chat_turn")
            row["tool_results"] = [{"tool_name": name, "status": "completed", "output": {}} for name in ("browser_read_pages", *more)]

        def parent(self):
            """The words of the request that the last message was linked to."""
            identity = [row for row in events() if row["event_type"] == "conversation.message_received"][-1]["turn_id"]
            turn = runtime.store.get_conversation_turn(identity)
            return turn.parent_turn_id and runtime.store.get_conversation_turn(turn.parent_turn_id).user_message

    def events():
        return runtime.store._conversation_events_by_conversation["web:operator:c"]

    model = Chat()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        yield model


def separate():
    return {"relationship": "separate", "confidence": 0.95}


def unclear(rows):
    return {"relationship": "ambiguous", "confidence": 0.88, "plausible_target_indexes": [0]}


def belongs_to(words, effect="revise", reference=None):
    def choose(rows):
        index = next(row["index"] for row in rows if words in row["user_request"])
        return {"relationship": "follow_up", "effect": effect, "confidence": 0.95, "target_index": index, "target_is_explicit": True,
                **({"background_reference": reference} if reference else {})}
    return choose


@pytest.mark.parametrize("web", [True, False])
@pytest.mark.parametrize(("first", "second", "later"), [
    ("was kostet die fähre mit auto", "welcher markt ist samstag offen", "und ohne auto"),
    ("車でフェリーはいくら", "土曜に開いてる市場は", "車なしだと？")])
def test_a_message_can_belong_to_a_request_before_the_last_one(chat, web, first, second, later):
    chat.say(first)
    chat.say(second, "Markt A" if web else "Markt A" + MENU)
    if web:
        chat.read_pages()
    chat.say(later, choose=belongs_to(first))
    assert chat.parent() == first and chat.checks == 1
    assert [row["user_request"] for row in chat.seen] == [second, first]
    assert [bool(row.get("earlier_in_chat")) for row in chat.seen] == [False, True]


@pytest.mark.parametrize("web", [True, False])
@pytest.mark.parametrize("later", ["zeig das als kuchen", "円グラフにして"])
def test_an_unclear_message_gets_an_answer_and_no_menu(chat, web, later):
    chat.say("wo ist mein geld hin")
    chat.say("wie lange dauert die fahrt", "1 h" if web else "1 h" + MENU)
    if web:
        chat.read_pages()
    assert chat.say(later, "hier", choose=unclear) == "hier"
    assert chat.parent() is None and chat.checks == 1


@pytest.mark.parametrize("fitting", [("a",), ("a", "b")])
def test_a_new_result_is_linked_only_if_one_finished_request_fits(fitting):
    from nullion.turn_dispatch_choices import settled_without_asking
    from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    unclear = TurnDispatchDecision(TurnDispatchPolicy.PARALLEL, reason="ambiguous_dispatch_target", model_confidence=0.8,
        model_effect="background_follow_up", clarification_targets=tuple((each, each) for each in fitting))
    settled = settled_without_asking(None, "chat:1", unclear, "prüf das nach", active_ids=("running",), files_by_id={},
                                     files={}, question=None, edited=False)
    assert settled.dependency_turn_ids == (fitting if len(fitting) == 1 else ()) and not settled.clarification_targets


def test_the_last_request_is_marked_as_the_one_that_asked(chat):
    chat.say("340 kronen in euro")
    chat.say("sag bei schnee bescheid", "Wie lange?" + MENU)
    chat.say("und 1200", choose=belongs_to("340 kronen", "background_follow_up", "1200"))
    assert chat.parent() == "340 kronen in euro"
    assert "Wie lange?" in chat.seen[0]["last_reply"] and "only if it is an answer to that" in chat.rules


def test_an_answer_still_belongs_to_the_question(chat):
    chat.say("340 kronen in euro")
    chat.say("sag bei schnee bescheid", "Wie lange?" + MENU)
    chat.say("bis ende februar", choose=belongs_to("schnee", "continue"))
    assert chat.parent() == "sag bei schnee bescheid"


def test_a_wish_to_stop_something_unclear_still_asks(chat):
    chat.say("wo ist mein geld hin")
    chat.say("wie lange dauert die fahrt", "1 h")
    chat.read_pages()
    asked = chat.say("lass das", choose=lambda rows: {**unclear(rows), "effect": "interrupt"})
    assert "1. wie lange dauert die fahrt" in asked and "2. " in asked


@pytest.mark.parametrize("words", ["7 mal 8", "7かける8"])
def test_an_ordinary_message_costs_no_check(chat, words):
    chat.say("wo ist mein geld hin")
    chat.say("wie lange dauert die fahrt")
    chat.say(words)
    assert chat.checks == 0


@pytest.mark.parametrize("words", ["erst nächste woche", "来週から"])
def test_an_open_question_does_not_pull_an_unrelated_message_to_a_finished_request(words):
    from nullion.runtime_store import RuntimeStore
    from nullion.turn_dispatch_choices import open_dispatch_question, settled_without_asking
    from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy
    from tests.test_turn_dispatch_choices import add_target, pending

    store = RuntimeStore()
    add_target(store, "a", "資料")
    add_target(store, "b", "会議")
    add_target(store, "question", "als kuchen")
    pending(store)
    store.add_conversation_event({"event_type": "conversation.message_received", "conversation_id": "chat:1", "turn_id": "question"})
    question = open_dispatch_question(store, "chat:1")
    unclear = TurnDispatchDecision(TurnDispatchPolicy.PARALLEL, reason="ambiguous_dispatch_target",
                                   clarification_targets=(("a", "資料"),))
    settle = lambda active: settled_without_asking(store, "chat:1", unclear, words, active_ids=active, files_by_id={},
                                                   files={}, question=question, edited=False)
    assert question is not None
    assert not settle(()).dependency_turn_ids and settle(()).resolved_message is None
    assert settle(("a",)).dependency_turn_ids == ("a",)


@pytest.mark.parametrize("effect", ["revise", "interrupt", "continue", "background_follow_up"])
@pytest.mark.parametrize("named", [True, False])
def test_an_older_request_is_only_linked_when_the_message_names_it(effect, named):
    from types import SimpleNamespace
    from nullion.turn_dispatch_graph import route_turn_dispatch_with_context

    def linked(index):
        answer = {"relationship": "follow_up", "effect": effect, "confidence": 0.7, "target_index": index,
                  "target_is_explicit": named, "background_reference": "今度"}
        create = lambda **_: {"stop_reason": "end_turn", "content": [{"type": "text", "text": json.dumps(answer)}]}
        return route_turn_dispatch_with_context("今度は", active_turn_ids=("asked", "older"), active_turn_texts=("天気", "資料"),
            model_client=SimpleNamespace(create=create), target_context_selected=True,
            candidate_contexts=({}, {"earlier_in_chat": True})).dependency_turn_ids

    assert linked(0) == ("asked",)
    assert linked(1) == (("older",) if named else ())


@pytest.mark.parametrize("words", ["mach weiter", "続けて"])
def test_a_menu_never_comes_without_a_request(chat, words):
    chat.say("wo ist mein geld hin")
    chat.say("wie lange dauert die fahrt", "1 h")
    chat.read_pages()
    older = lambda rows: {**unclear(rows), "effect": "continue", "plausible_target_indexes": [1]}
    assert chat.say(words, "hier", choose=older) == "hier"


@pytest.mark.parametrize("words", ["mach weiter", "続けて"])
@pytest.mark.parametrize("before", ["read", "acted", "acted earlier", "waits"])
def test_a_bare_continue_only_asks_when_something_could_be_done_twice(chat, monkeypatch, words, before):
    from nullion import turn_dispatch_choices

    chat.say("ein gedicht über katzen", "Miau")
    chat.say("40 meilen in km", "64")
    chat.read_pages(*(["email_send"] if before.startswith("acted") else []))
    if before == "acted earlier":
        chat.say("und 100", "161", choose=belongs_to("40 meilen", "continue"))
        chat.read_pages()
    if before == "waits":
        monkeypatch.setattr(turn_dispatch_choices, "request_card", lambda *_, **__: ("ap-1", False))
    reply = chat.say(words, "hier", choose=lambda rows: {**unclear(rows), "effect": "continue",
                                                         "plausible_target_indexes": [0, 1]})
    assert (reply == "hier") is (before == "read") and chat.checks == 1


@pytest.mark.parametrize("acted", [True, False])
def test_a_failed_check_asks_only_when_something_was_done(chat, acted):
    def broken(rows):
        raise TimeoutError

    chat.say("wo ist mein geld hin")
    chat.say("wie lange dauert die fahrt", "1 h")
    chat.read_pages(*(["email_send"] if acted else []))
    reply = chat.say("mach weiter", "hier", choose=broken)
    assert reply.endswith("1. wie lange dauert die fahrt\n2. A separate request.") if acted else reply == "hier"


@pytest.mark.parametrize("state", ["waits", "runs", "done"])
def test_a_request_with_a_card_is_not_called_finished(chat, monkeypatch, state):
    from nullion import turn_dispatch_choices

    card = {"waits": ("ap-1", False), "runs": ("ap-1", True), "done": (None, False)}[state]
    chat.say("schick die liste")
    chat.say("wie lange dauert die fahrt", "1 h")
    chat.read_pages()
    monkeypatch.setattr(turn_dispatch_choices, "request_card", lambda *_, **__: card)
    reply = chat.say("doch anders", "hier", choose=lambda rows: {**unclear(rows), "plausible_target_indexes": [1]})
    assert (reply == "hier") is (state != "runs")
    older = chat.seen[1]
    assert older["is_running"] is (state == "runs") and bool(older.get("waits_for_approval")) is (state == "waits")
    assert older["minutes_ago"] == 0


@pytest.mark.parametrize("before", [(), ("wo ist mein geld hin",)])
def test_a_short_message_is_always_checked_in_the_same_place(chat, monkeypatch, before):
    from nullion import chat_operator

    make, later = chat_operator._chat_ambiguity_classifier, []

    def watched(*args, **options):
        check, reason = make(*args, **options)

        def decided(*rest):
            answer = check(*rest)
            later.extend([answer] if answer is not None else [])
            return answer

        return check and decided, reason

    monkeypatch.setattr(chat_operator, "_chat_ambiguity_classifier", watched)
    for words in before:
        chat.say(words)
    chat.say("sag bei schnee bescheid", "Wie lange?" + MENU)
    chat.say("bis ende februar", choose=belongs_to("schnee", "continue"))
    assert chat.parent() == "sag bei schnee bescheid" and chat.checks == 1 and not later


def test_a_photo_is_named_and_a_long_chat_is_not_searched_to_its_start():
    from nullion.connections import workspace_id_for_principal
    from nullion.runtime_store import RuntimeStore
    from nullion.turn_dispatch_choices import other_recent_requests
    from tests.test_turn_dispatch_choices import add_target

    class Counted(dict):
        read = 0

        def get(self, *args):
            Counted.read += args[0] == "event_type"
            return super().get(*args)

    store, workspace = RuntimeStore(), workspace_id_for_principal("chat:1")
    for number in range(400):
        add_target(store, f"t{number}", f"資料 {number}")
        store.latest_conversation_event_after_reset("chat:1", "conversation.chat_turn")
        store._conversation_events_by_conversation["chat:1"][-1]["workspace_id"] = workspace
        for _ in range(20):
            store.add_conversation_event({"event_type": "conversation.model_timing", "conversation_id": "chat:1"})
    store.add_conversation_event({"event_type": "conversation.source_attachments", "conversation_id": "chat:1",
                                  "turn_id": "t398", "attachments": [{"path": "/x/rose.jpg"}]})
    events = store._conversation_events_by_conversation["chat:1"]
    events[:] = [Counted(row) for row in events]
    ids, texts, contexts = other_recent_requests(store, "chat:1", ("t399",))
    assert ids == tuple(f"t{number}" for number in range(398, 390, -1)) and texts[0] == "資料 398"
    assert contexts[0]["attachments"] == ["rose.jpg"] and "attachments" not in contexts[1]
    assert Counted.read < len(events) / 2
