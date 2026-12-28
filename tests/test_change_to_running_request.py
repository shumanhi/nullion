"""A change to a running request stops it at once, its notice says so, and an action is never cut off."""
import asyncio
import json
import threading

import pytest

from nullion.conversation_runtime import ConversationTurnDisposition as Disposition
from nullion.request_progress import RequestProgressDelivery, replaced_request_status
from nullion.runtime_store import RuntimeStore
from nullion.tools import (ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
    tool_execution_cancellation_scope)
from nullion.turn_dispatch_graph import REQUEST_ALREADY_ACTS, AsyncTurnDispatchTracker, RunningWork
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
    model = Relationship(relationship="ambiguous", effect=effect, plausible_target_indexes=[0, 1])
    tracker, trains, question, notice, end = await running_and_message(store, model, "明日")
    # The question alone changes nothing.
    assert question.decision.clarification_targets and not trains.is_cancelled()
    await question.finish()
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
