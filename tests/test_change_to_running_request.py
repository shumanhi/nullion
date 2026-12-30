"""A change to a running request stops it at once, its notice says so, and an action is never cut off."""
import asyncio
import json
import threading
from dataclasses import replace
from datetime import timedelta

import pytest

from nullion.conversation_runtime import ConversationTurnDisposition as Disposition
from nullion.request_progress import RequestProgressDelivery, replaced_request_status
from nullion.runtime_store import RuntimeStore
from nullion.tools import (ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
    tool_execution_cancellation_scope)
from nullion.turn_dispatch_choices import dispatch_choice_question, record_dispatch_choice
from nullion.turn_dispatch_graph import (REQUEST_ALREADY_ACTS, AsyncTurnDispatchTracker, RunningWork, TurnDispatchDecision,
    TurnDispatchPolicy)
from tests.test_turn_dispatch_choices import add_target


class Relationship:
    """The model's answer about how the message belongs to earlier work."""

    def __init__(self, **answer):
        self.answer = {"confidence": .94, **answer}

    def create(self, **kwargs):
        return {"content": [{"type": "text", "text": json.dumps(self.answer)}]}


class Notice:
    """The one progress message of a request, as a chat app shows it."""

    def __init__(self, registration):
        self.shown = []
        self.delivery = RequestProgressDelivery(loop=asyncio.get_running_loop(), send=self.send, edit=self.edit,
            remove=self.remove, delay=0, interval=.01, publication_gate=registration.publication_gate)

    async def send(self, text):
        self.shown.append(text)
        return "notice"

    async def edit(self, handle, text):
        self.shown.append(text)
        return True

    async def remove(self, handle):
        self.shown.append(None)

    async def searching(self):
        self.delivery.emit({"status_kind": "request_progress", "text": "3 pages read"})
        await asyncio.sleep(.03)


async def running_and_message(store, model, message, *, acting=False):
    tracker, work = AsyncTurnDispatchTracker(), asyncio.Event()
    started = asyncio.get_running_loop().create_future()

    async def request():
        registration = await tracker.register("chat:1", "列車 今日", turn_id="trains", runtime_store=store)
        started.set_result(registration)
        await work.wait()
        await registration.finish()

    task = asyncio.create_task(request())
    trains = await started
    if acting:
        assert trains.is_cancelled.begin_action()
    notice = Notice(trains)
    await notice.searching()
    later = await tracker.register("chat:1", message, turn_id="later", runtime_store=store, model_client=model)

    async def end():
        work.set()
        await task
        await notice.delivery.finish()

    return tracker, trains, later, notice, end


@pytest.mark.asyncio
@pytest.mark.parametrize("message", ["For tomorw", "Für morgen", "明日"])
async def test_direct_change_stops_the_running_request_and_its_notice_says_so(message):
    model = Relationship(relationship="follow_up", effect="revise", target_index=0, target_is_explicit=True)
    _, trains, later, notice, end = await running_and_message(RuntimeStore(), model, message)
    assert trains.is_cancelled()
    await asyncio.sleep(.03)
    # Said at once, while the stopped request is still winding down, and it stays there afterwards.
    assert notice.shown == ["3 pages read", replaced_request_status(message)]
    assert message in notice.shown[-1]
    await end()
    assert notice.shown[-1] == replaced_request_status(message)
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", [False, True])
async def test_stopped_notice_goes_after_a_moment_and_stays_if_it_cannot_be_removed(monkeypatch, fails):
    import nullion.request_progress as progress

    monkeypatch.setattr(progress, "STOPPED_STATUS_SECONDS", .1)
    model = Relationship(relationship="follow_up", effect="revise", target_index=0, target_is_explicit=True)
    _, _, later, notice, end = await running_and_message(RuntimeStore(), model, "明日")
    if fails:
        async def refuse(handle):
            raise OSError("offline")
        notice.delivery.remove = refuse
    await asyncio.sleep(.03)
    assert notice.shown[-1] == replaced_request_status("明日")
    await asyncio.sleep(.15)
    assert (notice.shown[-1] is None) is not fails
    await end()
    assert notice.shown.count(None) == (not fails)
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("effect,stopped", [("revise", True), ("background_follow_up", False), (None, False)])
async def test_pick_changes_or_adds_as_the_message_said(effect, stopped):
    store = RuntimeStore()
    add_target(store, "trains", "列車 今日")
    add_target(store, "mail", "メール")
    tracker, trains, later, notice, end = await running_and_message(store, Relationship(relationship="separate"), "明日")
    await later.finish()
    # The question alone changes nothing.
    record_dispatch_choice(store, "chat:1", "later", "明日", TurnDispatchDecision(TurnDispatchPolicy.PARALLEL,
        reason="ambiguous_dispatch_target", clarification_targets=(("trains", "列車 今日"), ("mail", "メール")),
        clarification_effect=Disposition(effect or "continue"), model_effect=effect))
    assert not trains.is_cancelled()
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1", "turn_id": "later"})
    pick = await tracker.register("chat:1", "1", turn_id="pick", runtime_store=store)
    assert pick.decision.dependency_turn_ids == ("trains",) and pick.decision.resolved_message == "明日"
    assert trains.is_cancelled() is stopped
    assert (pick.decision.disposition is Disposition.REVISE) is stopped
    await asyncio.sleep(.03)
    assert (notice.shown[-1] == replaced_request_status("明日")) is stopped
    await end()
    if not stopped:
        assert notice.shown[-1] is None
    await pick.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("message", ["And teigger it too", "Y ejecútalo", "それも実行して"])
@pytest.mark.parametrize("answer,disposition", [
    ({"relationship": "follow_up", "effect": "background_follow_up", "target_index": 0}, Disposition.BACKGROUND_FOLLOW_UP),
    ({"relationship": "follow_up", "effect": "revise", "target_index": 0}, Disposition.REVISE),
    ({"relationship": "ambiguous", "effect": "revise", "plausible_target_indexes": [0]}, Disposition.REVISE),
    # A finished request could be meant as well, so the running one goes on and both answers come.
    ({"relationship": "ambiguous", "effect": "revise", "plausible_target_indexes": [0, 1]}, Disposition.BACKGROUND_FOLLOW_UP),
    ({"relationship": "ambiguous", "effect": "revise"}, Disposition.BACKGROUND_FOLLOW_UP),
    # Too unsure to stop anything: it gets its own result afterwards.
    ({"relationship": "ambiguous", "effect": "revise", "confidence": .3}, Disposition.BACKGROUND_FOLLOW_UP),
])
async def test_message_beside_one_running_request_goes_to_it_without_a_question(message, answer, disposition):
    store = RuntimeStore()
    add_target(store, "mail", "メール")
    add_target(store, "trains", "列車 今日")
    model = Relationship(**{"target_is_explicit": False, **answer})
    _, trains, later, _, end = await running_and_message(store, model, message)
    assert dispatch_choice_question(later.decision) is None
    assert later.decision.dependency_turn_ids == ("trains",) and later.decision.disposition is disposition
    assert trains.is_cancelled() is (disposition is Disposition.REVISE)
    await end()
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("message", ["Can u check my latest emails?", "Mira mis correos nuevos", "新着メールを確認して"])
@pytest.mark.parametrize("targets", [None, [0], [0, 1]])
async def test_message_that_does_nothing_to_another_request_starts_at_once(message, targets):
    store = RuntimeStore()
    add_target(store, "done", "昔の質問")
    add_target(store, "trains", "列車 今日")
    model = Relationship(relationship="ambiguous", effect=None, plausible_target_indexes=targets)
    _, trains, later, _, end = await running_and_message(store, model, message)
    assert dispatch_choice_question(later.decision) is None and later.decision.dependency_turn_ids == ()
    await asyncio.wait_for(later.wait_for_dependencies(), 1)
    assert not trains.is_cancelled()
    await end()
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    {"relationship": "ambiguous", "confidence": .9, "plausible_target_indexes": [0]},
    {"relationship": "follow_up", "confidence": .9, "target_index": 0, "target_is_explicit": False}])
@pytest.mark.parametrize("photo", [True, False])
@pytest.mark.parametrize("acting", [True, False])
async def test_an_unclear_stop_ends_the_only_running_request_and_never_becomes_the_wish_for_a_photo(answer, photo, acting):
    store, tracker = RuntimeStore(), AsyncTurnDispatchTracker()
    add_target(store, "running", "写真" if photo else "列車 今日")
    reading = asyncio.create_task(asyncio.sleep(60))
    running = await tracker.register("chat:1", "写真", turn_id="running", runtime_store=store, task=reading,
        **({"attachments": [{"name": "a.jpg", "media_type": "image/jpeg"}], "sent_without_words": True} if photo else {}))
    assert not acting or running.is_cancelled.begin_action()
    later = await tracker.register("chat:1", "それを止めて", turn_id="later", runtime_store=store,
                                   model_client=Relationship(effect="interrupt", **answer))
    assert dispatch_choice_question(later.decision) is None and running.is_cancelled()
    assert later.decision.disposition is Disposition.INTERRUPT and later.decision.dependency_turn_ids == ("running",)
    reading.cancel()
    await later.finish()
    await running.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer,disposition", [
    # The check named only a finished request, or named none, or gave no answer at all.
    ({"relationship": "ambiguous", "effect": "continue", "plausible_target_indexes": [1]}, Disposition.CONTINUE),
    ({"relationship": "follow_up", "effect": "continue", "target_index": 1, "target_is_explicit": False}, Disposition.CONTINUE),
    ({"relationship": "ambiguous", "effect": "interrupt"}, Disposition.INTERRUPT),
    ({"relationship": "ambiguous", "effect": "interrupt", "plausible_target_indexes": [0, 1]}, Disposition.INTERRUPT),
    ({"relationship": "?"}, Disposition.BACKGROUND_FOLLOW_UP),
])
@pytest.mark.parametrize("message", ["por favor", "für mich", "お願い"])
async def test_an_unclear_message_belongs_to_the_only_running_request(answer, disposition, message):
    store = RuntimeStore()
    add_target(store, "done", "昔の質問")
    _, trains, later, _, end = await running_and_message(store, Relationship(**answer), message)
    assert dispatch_choice_question(later.decision) is None and later.decision.dependency_turn_ids == ("trains",)
    assert later.decision.disposition is disposition
    assert trains.is_cancelled() is (disposition is Disposition.INTERRUPT)
    await end()
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    {"relationship": "ambiguous", "effect": "interrupt", "plausible_target_indexes": [2]},
    {"relationship": "ambiguous", "effect": "continue", "plausible_target_indexes": [2]},
    {"relationship": "ambiguous", "effect": "interrupt", "plausible_target_indexes": [1]},
    {"relationship": "?"}])
async def test_a_question_that_is_still_needed_names_every_running_request(answer):
    store, tracker = RuntimeStore(), AsyncTurnDispatchTracker()
    add_target(store, "done", "昔の質問")
    first = await tracker.register("chat:1", "列車 今日", turn_id="trains", runtime_store=store)
    second = await tracker.register("chat:1", "メール", turn_id="mail")
    later = await tracker.register("chat:1", "それ", turn_id="later", runtime_store=store, model_client=Relationship(**answer))
    asked = dispatch_choice_question(later.decision)
    assert "列車 今日" in asked and "メール" in asked
    assert len({identity for identity, _ in later.decision.clarification_targets}) == len(later.decision.clarification_targets)
    assert not first.is_cancelled() and not second.is_cancelled()
    for each in (later, second, first):
        await each.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    {"relationship": "ambiguous", "effect": "continue", "plausible_target_indexes": [1]}, {"relationship": "?"}])
@pytest.mark.parametrize("state,asks", [({"needs_input": True}, True), ({"pending_request": {"kind": "detail"}}, True),
    ({"response_fulfilled": False}, True), ({"response_fulfilled": True}, False)])
@pytest.mark.parametrize("message", ["ja bitte", "はい"])
async def test_an_answer_to_a_finished_request_is_not_given_to_the_running_one(answer, state, asks, message):
    store = RuntimeStore()
    add_target(store, "mail", "メールを書いて")
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1", "turn_id": "mail",
        "assistant_reply": "アンナに送りますか。", **state})
    _, trains, later, _, end = await running_and_message(store, Relationship(**answer), message)
    asked = dispatch_choice_question(later.decision)
    assert (asked is not None and "列車 今日" in asked and "メールを書いて" in asked) if asks else (
        asked is None and later.decision.dependency_turn_ids == ("trains",))
    assert not trains.is_cancelled()
    await end()
    await later.finish()


@pytest.mark.asyncio
async def test_a_photo_without_words_that_changed_a_request_can_be_stopped():
    """It has no text of its own, so its name in the list is empty."""
    store = RuntimeStore()
    change = Relationship(relationship="follow_up", effect="revise", target_index=0, target_is_explicit=True)
    tracker, trains, photo, _, end = await running_and_message(store, change, "")
    assert trains.is_cancelled()
    stop = await asyncio.create_task(tracker.register("chat:1", "止めて", turn_id="stop", runtime_store=store,
        model_client=Relationship(relationship="ambiguous", effect="interrupt", plausible_target_indexes=[1])))
    assert stop.decision.dependency_turn_ids == ("later",) and photo.is_cancelled()
    await end()
    await photo.finish()
    await stop.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("beside", [True, False])
async def test_a_number_still_answers_the_question_after_a_request_that_ran_beside_it(beside):
    from nullion.turn_dispatch_choices import selected_dispatch_choice

    store = RuntimeStore()
    for identity, text in (("trains", "列車 今日"), ("mail", "メール"), ("question", "それ"), ("late", "天気")):
        add_target(store, identity, text)
    asked = TurnDispatchDecision(TurnDispatchPolicy.PARALLEL, reason="ambiguous_dispatch_target",
        clarification_targets=(("trains", "列車 今日"), ("mail", "メール")))
    record_dispatch_choice(store, "chat:1", "question", "それ", asked, beside=("late",) if beside else ())
    now = store.get_conversation_turn("question").created_at
    store.add_conversation_turn(replace(store.get_conversation_turn("late"), created_at=now + timedelta(seconds=5)))
    for identity in ("question", "late"):
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1", "turn_id": identity})
    again = selected_dispatch_choice(store, "chat:1", "3")
    assert (again is not None and "3. " in dispatch_choice_question(again)) if beside else again is None


@pytest.mark.asyncio
async def test_a_stop_that_fits_only_a_finished_request_ends_nothing_by_itself():
    """The finished request can have set up a job or a tracker, so the person picks. The running one is in the list too."""
    store = RuntimeStore()
    add_target(store, "tracker", "チケットを見張って")
    model = Relationship(relationship="ambiguous", effect="interrupt", plausible_target_indexes=[1])
    _, trains, later, _, end = await running_and_message(store, model, "止めて")
    asked = dispatch_choice_question(later.decision)
    assert "1. 列車 今日" in asked and "2. チケットを見張って" in asked and not trains.is_cancelled()
    await end()
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("targets", [None, [0], [1], [0, 1]])
async def test_a_stopped_request_and_the_one_that_took_over_count_as_one(targets):
    store = RuntimeStore()
    change = Relationship(relationship="follow_up", effect="revise", target_index=0, target_is_explicit=True)
    tracker, trains, later, _, end = await running_and_message(store, change, "明日")
    assert trains.is_cancelled() and not later.is_cancelled()
    stop = await asyncio.create_task(tracker.register("chat:1", "止めて", turn_id="stop", runtime_store=store,
        model_client=Relationship(relationship="ambiguous", effect="interrupt", plausible_target_indexes=targets)))
    assert dispatch_choice_question(stop.decision) is None and stop.decision.dependency_turn_ids == ("later",)
    assert later.is_cancelled()
    await end()
    await later.finish()
    await stop.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("effect", ["interrupt", "revise"])
@pytest.mark.parametrize("others", [True, False])
async def test_a_guessed_target_is_changed_only_if_no_other_one_could_be_meant(effect, others):
    store = RuntimeStore()
    add_target(store, "tracker", "チケットを見張って")
    model = Relationship(relationship="follow_up", effect=effect, target_index=0, target_is_explicit=False,
                         plausible_target_indexes=[0, 1] if others else [0])
    _, trains, later, _, end = await running_and_message(store, model, "それを変えて")
    # A stop means what runs. A change could also be meant for the finished request, so it cuts nothing off.
    assert trains.is_cancelled() is (effect == "interrupt" or not others)
    assert dispatch_choice_question(later.decision) is None and later.decision.dependency_turn_ids == ("trains",)
    await end()
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("effect,linked", [("background_follow_up", True), ("revise", False)])
async def test_a_new_result_keeps_the_link_to_the_only_finished_request_that_fits(effect, linked):
    store = RuntimeStore()
    add_target(store, "news", "ニュース")
    model = Relationship(relationship="follow_up", effect=effect, target_index=1, target_is_explicit=False,
                         background_reference="これ")
    _, trains, later, _, end = await running_and_message(store, model, "これを確認して")
    assert bool(later.decision.dependency_turn_ids) is linked and not trains.is_cancelled()
    assert not later.dependency_tasks
    await end()
    await later.finish()


@pytest.mark.asyncio
async def test_with_two_running_requests_an_unclear_change_stops_neither():
    store, tracker = RuntimeStore(), AsyncTurnDispatchTracker()
    add_target(store, "trains", "列車 今日")
    add_target(store, "mail", "メール")
    first = await tracker.register("chat:1", "列車 今日", turn_id="trains", runtime_store=store)
    second = await tracker.register("chat:1", "メール", turn_id="mail")
    later = await tracker.register("chat:1", "明日", turn_id="later", runtime_store=store, model_client=Relationship(
        relationship="ambiguous", effect="revise", plausible_target_indexes=[0, 1]))
    assert dispatch_choice_question(later.decision) is None and later.decision.dependency_turn_ids == ("mail",)
    assert later.decision.disposition is Disposition.BACKGROUND_FOLLOW_UP
    assert not first.is_cancelled() and not second.is_cancelled()


@pytest.mark.asyncio
async def test_check_and_question_see_what_the_picked_number_stands_for():
    store, tracker, seen = RuntimeStore(), AsyncTurnDispatchTracker(), []
    add_target(store, "asked", "Enciende el informe")
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1", "turn_id": "asked",
        "user_message": "Enciende el informe", "assistant_reply": "¿Cuál?\n1. Lima\n2. Cusco"})
    store.add_conversation_turn(replace(store.get_conversation_turn("asked"), turn_id="pick", parent_turn_id="asked",
        user_message="2"))

    class Stop(Relationship):
        def create(self, **kwargs):
            seen.append(json.loads(kwargs["messages"][0]["content"][0]["text"]))
            return super().create(**kwargs)

    await tracker.register("chat:1", "2", turn_id="pick")
    await tracker.register("chat:1", "otra cosa", turn_id="other")
    later = await tracker.register("chat:1", "déjalo", turn_id="later", runtime_store=store,
        model_client=Stop(relationship="ambiguous", effect="interrupt"))
    running = seen[0]["active_requests"][0]
    assert running["latest_message"] == "2" and "Cusco" in running["reply_before_it"]
    # With several running, an unclear wish to stop is asked about, and the question names the request instead of repeating the number.
    assert "1. Enciende el informe" in dispatch_choice_question(later.decision)


@pytest.mark.asyncio
async def test_a_request_that_already_acts_ends_first_and_the_change_follows():
    model = Relationship(relationship="follow_up", effect="revise", target_index=0, target_is_explicit=True)
    _, trains, later, notice, end = await running_and_message(RuntimeStore(), model, "16時に", acting=True)
    assert not trains.is_cancelled() and trains.publication_gate.can_publish()
    assert later.decision.disposition is Disposition.CONTINUE and later.decision.reason == REQUEST_ALREADY_ACTS
    waiting = asyncio.create_task(later.wait_for_dependencies())
    await asyncio.sleep(.02)
    assert not waiting.done() and notice.shown == ["3 pages read"]
    await end()
    await asyncio.wait_for(waiting, 1)
    await later.finish()


@pytest.mark.asyncio
async def test_a_plain_stop_ends_even_an_acting_request_and_removes_the_notice():
    tracker = AsyncTurnDispatchTracker()
    started = asyncio.get_running_loop().create_future()

    async def request():
        started.set_result(await tracker.register("chat:1", "列車", turn_id="trains"))
        await asyncio.sleep(30)

    task = asyncio.create_task(request())
    trains = await started
    trains.is_cancelled.begin_action()
    notice = Notice(trains)
    await notice.searching()
    await tracker.cancel_conversation("chat:1")
    assert trains.is_cancelled()
    await notice.delivery.finish()
    assert notice.shown == ["3 pages read", None]
    with pytest.raises(asyncio.CancelledError):
        await task


READ, WRITE, ACCOUNT = ToolSideEffectClass.READ, ToolSideEffectClass.WRITE, ToolSideEffectClass.ACCOUNT_WRITE


@pytest.mark.parametrize("name,effect,extra,acts", [
    ("web_search", READ, {}, False), ("pdf_create", WRITE, {"produced_artifact_extensions": (".pdf",)}, False),
    ("browser_run_task", WRITE, {}, False), ("set_reminder", WRITE, {}, True), ("send_it", ACCOUNT, {}, True),
    ("run_it", ToolSideEffectClass.DANGEROUS_EXEC, {}, True),
])
def test_only_a_step_that_sends_books_or_changes_counts_as_acting(name, effect, extra, acts):
    registry, ran = ToolRegistry(), []
    registry.register(ToolSpec(name=name, description=name, risk_level=ToolRiskLevel.LOW, side_effect_class=effect,
        requires_approval=False, timeout_seconds=1, **extra),
        lambda call: ran.append(name) or ToolResult(call.invocation_id, name, "completed", {}))
    work = RunningWork()
    with tool_execution_cancellation_scope(work):
        registry.invoke(ToolInvocation("one", name, "chat:1", {}))
    assert ran == [name]
    assert work.stop(unless_acting=True) is not acts


def test_stopping_and_beginning_an_action_exclude_each_other():
    for _ in range(200):
        work, barrier, seen = RunningWork(), threading.Barrier(2), {}

        def begin():
            barrier.wait()
            seen["began"] = work.begin_action()

        thread = threading.Thread(target=begin)
        thread.start()
        barrier.wait()
        stopped = work.stop(unless_acting=True)
        thread.join()
        assert stopped is not seen["began"]


def test_status_quotes_a_long_change_briefly_and_works_without_words():
    assert len(replaced_request_status("日 " * 300)) < 160
    assert "“" not in replaced_request_status("")
