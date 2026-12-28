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
