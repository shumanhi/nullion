"""A number picks from the newest list the person really got, whichever request began first."""
import asyncio
from datetime import UTC, datetime
import itertools
from types import SimpleNamespace

import pytest

from nullion.messaging_adapters import PlatformDelivery, build_platform_delivery_receipt
from nullion.runtime import bootstrap_persistent_runtime
from nullion.table_delivery import (TableDeliveryScope, claim_table_delivery, is_table_choice, propose_table_delivery,
    replace_answer_with_offer, settle_table_delivery)
from nullion.turn_dispatch_choices import conversation_choice_event, record_dispatch_choice, selected_conversation_option
from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker, TurnDispatchDecision, TurnDispatchPolicy
from tests.test_turn_dispatch_choices import add_target

CHAT = "telegram:42"
SCOPE = TableDeliveryScope("telegram", "42", "42")
PROMPT = "表 28\n\n1. Show the rows in chat\n2. HTML file\n3. CSV file\n4. Excel file\n5. PDF"
HIDDEN = ["帰りの列車を表示", "切符の買い方を説明"]


@pytest.fixture
def chat(tmp_path):
    runtime, messages = bootstrap_persistent_runtime(tmp_path / "runtime.db"), itertools.count(100)

    def begins(turn):
        add_target(runtime.store, turn, "依頼 " + turn, CHAT)
        runtime.store.conversation_events.pop()
        runtime.store._rebuild_conversation_event_index()
        runtime.store.set_conversation_head(CHAT, active_branch_id=turn, active_turn_id=turn)

    def answers(turn, reply, choices=None):
        runtime.store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": CHAT,
            "turn_id": turn, "assistant_reply": reply, "created_at": datetime.now(UTC).isoformat(),
            **({"numbered_choices": choices} if choices else {})})

    def offers(turn, *, sent=True):
        markdown = f"| 列車 | 発 |\n|---|---|\n| {turn} | 9:47 |"
        answers(turn, markdown + "\n\n1. " + HIDDEN[0] + "\n2. " + HIDDEN[1], HIDDEN)
        state = propose_table_delivery(scope=SCOPE, conversation_id=CHAT, source_turn_id=turn, markdown=markdown,
                                       request_id=turn)
        replace_answer_with_offer(runtime.store, state, PROMPT)
        if sent:
            message = str(next(messages))
            settle_table_delivery(runtime, state, receipt(turn, message))
            return message

    def receipt(request, message="1", **delivered):
        return build_platform_delivery_receipt(channel="telegram", target_id="42",
            delivery=PlatformDelivery(text="テキスト", attachments=()), transport_ok=True, request_id=request, message_id=message)

    def picks(text, quoted=None):
        return claim_table_delivery(runtime, scope=SCOPE, conversation_id=CHAT, text=text,
            request_id=f"pick-{next(messages)}",
            reply_context={"reply_to_own_bot": True, "reply_to_message_id": quoted} if quoted else None)

    return SimpleNamespace(runtime=runtime, begins=begins, answers=answers, offers=offers, picks=picks, receipt=receipt)


@pytest.mark.parametrize("text,extension", [("1", "chat"), ("2", "html"), (".csv", "csv")])
@pytest.mark.parametrize("later_reply", [None, "短い返事"])
def test_request_that_began_later_does_not_take_the_choice_away(chat, text, extension, later_reply):
    chat.begins("trains")
    chat.begins("tomorrow")
    chat.offers("trains")
    if later_reply:
        chat.answers("tomorrow", later_reply)
    choice = chat.picks(text)
    assert (choice.source_turn_id, choice.extension) == ("trains", extension)
    assert "trains" in choice.markdown


@pytest.mark.parametrize("order", [("trains", "tomorrow"), ("tomorrow", "trains")])
def test_newest_of_two_table_questions_wins_and_a_quote_reaches_the_other(chat, order):
    chat.begins("trains")
    chat.begins("tomorrow")
    older = chat.offers(order[0])
    chat.offers(order[1])
    assert chat.picks("2").source_turn_id == order[1]
    assert chat.picks("2", quoted=older).source_turn_id == order[0]
    # Each question keeps its own state on disk.
    states = bootstrap_persistent_runtime(chat.runtime.checkpoint_path).store.list_conversation_events(
        CHAT, event_types=(SCOPE.event_type(),))
    assert [row["source_turn_id"] for row in states if row["status"] == "sending"] == [order[1], order[0]]


@pytest.mark.parametrize("reply", ["Für wie viele Personen soll ich suchen?", "何名様ですか？"])
def test_number_answers_the_question_of_a_request_that_began_after_the_offer(chat, reply):
    chat.begins("trains")
    message = chat.offers("trains")
    chat.begins("dinner")
    # Nothing has answered yet, so the number can only mean the table.
    assert is_table_choice(chat.runtime.store, CHAT, "2")
    chat.answers("dinner", reply)
    assert not is_table_choice(chat.runtime.store, CHAT, "2")
    assert chat.picks("2") is None
    # A quote and a file format still name the table.
    assert chat.picks("2", quoted=message).source_turn_id == "trains"


def test_newest_list_wins_between_a_table_question_and_another_menu(chat):
    menu = "1. 寿司\n2. ラーメン"
    chat.begins("trains")
    chat.begins("dinner")
    chat.offers("trains")
    chat.answers("dinner", menu, ["寿司", "ラーメン"])
    assert chat.picks("2") is None
    assert selected_conversation_option(chat.runtime.store, CHAT, "2").dependency_turn_ids == ("dinner",)
    # The menu has no fifth entry and no file formats, so those can only mean the table.
    assert chat.picks(".pdf").source_turn_id == "trains"
    # The other way round: the table question came last.
    chat.offers("trains")
    assert chat.picks("2").source_turn_id == "trains"


@pytest.mark.parametrize("sent", [True, False])
def test_list_at_the_end_of_an_answer_nobody_saw_never_takes_a_number(chat, sent):
    chat.begins("trains")
    chat.offers("trains", sent=sent)
    question, number = conversation_choice_event(chat.runtime.store, CHAT, "2")
    assert number == 2 and "numbered_choices" not in question
    assert question["assistant_reply"] == PROMPT and question["shown_instead"]


def test_after_the_rows_were_shown_in_the_chat_their_own_list_counts(chat):
    chat.begins("trains")
    chat.offers("trains")
    choice = chat.picks("1")
    settle_table_delivery(chat.runtime, choice, chat.receipt(choice.request_id))
    question, _ = conversation_choice_event(chat.runtime.store, CHAT, "2")
    assert question["numbered_choices"] == HIDDEN
    assert chat.picks("2") is None


def test_format_choice_needs_no_model_and_no_question_while_another_request_runs(chat):
    class Model:
        def create(self, **kwargs):
            pytest.fail("A shown choice needs no relationship decision")

    async def replay():
        tracker, store = AsyncTurnDispatchTracker(), chat.runtime.store
        chat.begins("trains")
        # The question "Which request?" came first and is still open. The table question came after it.
        chat.begins("tomorrow")
        record_dispatch_choice(store, CHAT, "tomorrow", "明日", TurnDispatchDecision(TurnDispatchPolicy.PARALLEL,
            clarification_targets=(("trains", "列車"),)))
        chat.answers("tomorrow", "1. 列車\n2. 新しい依頼")
        running = await tracker.register(CHAT, "天気", turn_id="weather")
        chat.offers("trains")
        pick = await tracker.register(CHAT, "2", turn_id="pick", runtime_store=store, model_client=Model())
        assert pick.decision.reason == "table_format_choice" and not pick.decision.clarification_targets
        assert not running.is_cancelled()
        assert chat.picks("2").source_turn_id == "trains"
        await pick.finish()
        await running.finish()

    asyncio.run(replay())


def test_question_that_could_not_be_saved_still_takes_its_number(chat, monkeypatch):
    import nullion.runtime_persistence as persistence

    save = persistence.checkpoint_runtime_conversation_events
    monkeypatch.setattr(persistence, "checkpoint_runtime_conversation_events",
                        lambda *args, **kwargs: (_ for _ in ()).throw(OSError("disk")))
    chat.begins("trains")
    chat.offers("trains")
    monkeypatch.setattr(persistence, "checkpoint_runtime_conversation_events", save)
    assert chat.picks("2").extension == "html"


def _reply(markdown, turn="trains", results=(), platform="telegram"):
    from nullion.messaging_turn_graph import project_table_reply

    return project_table_reply(markdown, results, platform=platform, conversation_id=CHAT, turn_id=turn, request_id=turn,
                               scope=TableDeliveryScope(platform, "42", "42"))


SMALL = "| 列車 | 注記 |\n|---|---|\n" + "\n".join(f"| 号{n} | {'長い説明 ' * 60}|" for n in range(3))
LARGE = "| 列車 | 注記 |\n|---|---|\n" + "\n".join(f"| 号{n} | 短い |" for n in range(30))


@pytest.mark.parametrize("menu", [[], HIDDEN])
def test_a_small_table_is_shown_whole_and_each_number_means_one_thing(chat, menu):
    chat.begins("trains")
    answer = "\n\n".join(filter(None, (SMALL, "\n".join(f"{n}. {label}" for n, label in enumerate(menu, 1)))))
    chat.answers("trains", answer, menu or None)
    reply = _reply(answer)
    first = len(menu) + 1
    assert all(f"号{n}" in reply.text for n in range(3)) and "Show the rows" not in reply.text
    assert f"{first}. HTML file" in reply.text and f"{first + 3}. PDF" in reply.text
    state = reply.table_delivery_state
    replace_answer_with_offer(chat.runtime.store, state, reply.text)
    settle_table_delivery(chat.runtime, state, chat.receipt("trains", "77"))
    # The answer was not replaced, so its own menu still counts.
    question, _ = conversation_choice_event(chat.runtime.store, CHAT, "1")
    assert question.get("numbered_choices") == (menu or None) and "shown_instead" not in question
    for number in range(1, first):
        assert not is_table_choice(chat.runtime.store, CHAT, str(number)) and chat.picks(str(number)) is None
    assert not is_table_choice(chat.runtime.store, CHAT, str(first + 4))
    assert is_table_choice(chat.runtime.store, CHAT, str(first + 1)) and chat.picks(str(first + 1)).extension == "csv"


def test_no_file_choices_where_the_chat_alone_was_asked_for():
    from nullion.tools import ToolResult

    plan = ToolResult("p", "request_tool_scope", "completed", {"table_delivery": "inline"})
    assert _reply(SMALL, results=[plan]).table_delivery_state is None


def test_no_file_choices_if_their_numbers_could_not_be_picked():
    reply = _reply(SMALL + "\n\n2026. Das war ein gutes Jahr.")
    assert reply.table_delivery_state is None and "HTML file" not in reply.text and "号2" in reply.text


@pytest.mark.parametrize("shown", [
    "| 列車 | 注記 |\n|---|---|\n| 号0 | veraltet |",
    LARGE + "\n\n1. " + HIDDEN[0],
])
def test_finished_answer_takes_the_place_of_a_shown_large_table(chat, shown):
    from nullion.table_delivery import answer_for_screen

    chat.begins("trains")
    answer = LARGE + "\n\nHinweis: ohne Gewähr\n\n1. " + HIDDEN[0] + "\n2. " + HIDDEN[1]
    chat.answers("trains", answer, HIDDEN)
    reply = _reply(answer)
    replace_answer_with_offer(chat.runtime.store, reply.table_delivery_state, reply.text)
    text, state = answer_for_screen(reply.text, reply.table_delivery_state, shown)
    assert all(f"号{n}" in text for n in range(30)) and "Hinweis: ohne Gewähr" in text
    assert "How would you like" not in text and "veraltet" not in text and "3. HTML file" in text
    settle_table_delivery(chat.runtime, state, chat.receipt("trains", "88"))
    question, _ = conversation_choice_event(chat.runtime.store, CHAT, "1")
    assert question["numbered_choices"] == HIDDEN and "shown_instead" not in question
    assert chat.picks("1") is None and chat.picks("3").extension == "html"


@pytest.mark.parametrize("shown", ["", "Nur die Einleitung."])
def test_a_large_table_that_nobody_saw_yet_still_gets_the_question(shown):
    from nullion.table_delivery import answer_for_screen

    reply = _reply(LARGE)
    assert "1. Show the rows in chat" in reply.text
    assert answer_for_screen(reply.text, reply.table_delivery_state, shown) == (reply.text, reply.table_delivery_state)


@pytest.mark.parametrize("quoted, found", [("501", True), ("503", True), ("999", False)])
def test_every_part_of_a_long_answer_can_be_quoted(chat, quoted, found):
    from dataclasses import replace

    chat.begins("trains")
    chat.answers("trains", SMALL)
    state = _reply(SMALL).table_delivery_state
    receipt = replace(chat.receipt("trains", "501"), delivery_progress={"message_ids": ["501", "502", "503"]})
    settle_table_delivery(chat.runtime, state, receipt)
    choice = chat.picks("2", quoted=quoted)
    assert (choice.extension if choice else None) == ("csv" if found else None)


def test_a_stopped_preview_tells_what_is_on_the_screen_and_shows_nothing_more():
    from nullion.answer_preview import AnswerPreview

    async def run():
        screen = []

        async def send(text):
            await asyncio.sleep(.05)  # The first message is still on its way.
            screen.append(text)
            return "handle"

        async def edit(handle, text):
            screen.append(text)

        async def remove(handle):
            screen.clear()

        preview = AnswerPreview(loop=asyncio.get_running_loop(), send=send, edit=edit, remove=remove,
                                fits=lambda text: True, interval=.1)
        preview.show("Einleitung")
        await asyncio.sleep(.01)
        preview.show(LARGE)  # Waits for the interval.
        shown = await preview.stop()
        assert shown == screen[-1]
        await asyncio.sleep(.2)
        assert shown == screen[-1]
        await preview.discard()
        assert not screen

    asyncio.run(run())


@pytest.mark.parametrize("menu", [HIDDEN, None])
def test_a_question_that_the_app_adds_takes_the_numbers_of_the_answer(chat, menu):
    from nullion.phone_chat import _numbered_choices
    from nullion.turn_dispatch_choices import last_answer, record_shown_reply

    store, question = chat.runtime.store, "答え\n- 帰り\n\n1. 圧縮する\n2. 分ける\n3. 保存先"
    chat.begins("files")
    chat.answers("files", "答え\n\n1. " + HIDDEN[0] + "\n2. " + HIDDEN[1], menu)
    assert _numbered_choices(chat.runtime, CHAT, "files") == (menu or [])
    record_shown_reply(store, CHAT, "files", question)
    shown, _ = conversation_choice_event(store, CHAT, "2")
    assert shown["assistant_reply"] == question == last_answer(store, CHAT)["assistant_reply"]
    assert "numbered_choices" not in shown and _numbered_choices(chat.runtime, CHAT, "files") == []
    # The answer has no third option, the question does.
    assert selected_conversation_option(store, CHAT, "3").dependency_turn_ids == ("files",)
    # The next answer has its own list again.
    chat.begins("next")
    chat.answers("next", "1. 東京\n2. 大阪", ["東京", "大阪"])
    assert conversation_choice_event(store, CHAT, "2")[0]["numbered_choices"] == ["東京", "大阪"]
