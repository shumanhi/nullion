"""A message that goes on with a request which has only just begun joins it. Later it waits, and runs once."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from nullion.chat_operator import _reports_its_work, _words_for_memory
from nullion.conversation_history_tools import with_conversation_history_tool
from nullion.conversation_runtime import (ConversationBranch, ConversationBranchStatus, ConversationTurn,
    ConversationTurnDisposition as Disposition)
from nullion.request_progress import joined_request_status
from nullion.runtime import bootstrap_persistent_runtime, invoke_tool
from nullion.runtime_store import RuntimeStore
from nullion.tools import (ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
    begin_request_work, tool_execution_cancellation_scope)
from nullion.turn_dispatch_graph import (JOINS_RUNNING_REQUEST, REQUEST_ALREADY_ACTS, RunningWork,
    TurnDispatchDecision, TurnDispatchPolicy)
from tests.test_change_to_running_request import Relationship, running_and_message
from tests.test_turn_dispatch_choices import add_target

PAIRS = [("Licht an", "für mich"), ("それを開いて", "お願い"), ("Busca un regalo", "para mi hermana")]
GOES_ON = [{"target_is_explicit": True}, {}]  # Named, and only guessed.


def going_on(**extra):
    return Relationship(relationship="follow_up", effect="continue", target_index=0, **extra)


def saved(request):
    store = RuntimeStore()
    add_target(store, "trains", request)
    return store


async def second_message(store, model, message, *, before=None):
    """`running_and_message`, with something that happened to the first request before the second message."""
    from nullion import turn_dispatch_graph

    class Work(RunningWork):
        def __init__(self):
            super().__init__()
            if before is not None:
                before(self)

    original, turn_dispatch_graph.RunningWork = turn_dispatch_graph.RunningWork, Work
    try:
        return await running_and_message(store, model, message)
    finally:
        turn_dispatch_graph.RunningWork = original


@pytest.mark.asyncio
@pytest.mark.parametrize("request_text,message", PAIRS)
@pytest.mark.parametrize("extra", GOES_ON)
async def test_a_message_right_after_the_request_joins_it(request_text, message, extra):
    _, first, later, notice, end = await running_and_message(saved(request_text), going_on(**extra), message)
    assert first.is_cancelled() and first.publication_gate.revoked
    assert later.decision.disposition is Disposition.REVISE and later.decision.reason == JOINS_RUNNING_REQUEST
    assert later.decision.dependency_turn_ids == ("trains",) and not later.decision.written_before_the_answer
    await asyncio.sleep(.03)
    assert notice.shown[-1] == joined_request_status(message)
    await end()
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("before", [RunningWork.begin_work, RunningWork.begin_action])
async def test_after_the_first_tool_it_waits_and_knows_that_it_came_before_the_answer(before):
    _, first, later, notice, end = await second_message(saved("Licht an"), going_on(), "für mich", before=before)
    assert not first.is_cancelled() and later.decision.disposition is Disposition.CONTINUE
    assert later.decision.should_wait and later.decision.written_before_the_answer
    await end()
    await asyncio.wait_for(later.wait_for_dependencies(), 1)
    await later.finish()


@pytest.mark.asyncio
async def test_a_request_that_is_not_saved_yet_is_never_replaced():
    """Its words would be lost, because the message that joins finds them through the saved request."""
    model = going_on(target_is_explicit=True)
    _, first, later, _, end = await running_and_message(RuntimeStore(), model, "für mich")
    assert not first.is_cancelled() and later.decision.disposition is Disposition.CONTINUE
    await end()
    await later.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer,disposition,stopped", [
    ({"relationship": "separate"}, Disposition.INDEPENDENT, False),
    ({"relationship": "follow_up", "effect": "background_follow_up", "target_index": 0}, Disposition.BACKGROUND_FOLLOW_UP, False),
    ({"relationship": "follow_up", "effect": "revise", "target_index": 0, "target_is_explicit": True}, Disposition.REVISE, True),
    ({"relationship": "follow_up", "effect": "interrupt", "target_index": 0, "target_is_explicit": True}, Disposition.INTERRUPT, True),
])
async def test_other_messages_are_handled_as_before(answer, disposition, stopped):
    _, first, later, _, end = await running_and_message(saved("Licht an"), Relationship(**answer), "それも")
    assert later.decision.disposition is disposition and first.is_cancelled() is stopped
    assert later.decision.reason != JOINS_RUNNING_REQUEST and not later.decision.written_before_the_answer
    await end()
    await later.finish()


def one_tool(tags=(), effect=ToolSideEffectClass.READ):
    registry = ToolRegistry()
    registry.register(ToolSpec("one", "one", ToolRiskLevel.LOW, effect, False, 1, capability_tags=tags),
                      lambda call: ToolResult(call.invocation_id, "one", "completed", {}))
    return registry


def test_a_finished_answer_counts_as_begun():
    """It may already be on its way to any chat app, so the next message must not take it back."""
    work, seen = RunningWork(), []

    @_reports_its_work
    def handle(text, *, cancellation_checker=None):
        seen.append(work.stop(unless_working=True) if text == "stopped" else None)
        return "OLD_ANSWER"

    assert handle("Licht an", cancellation_checker=work) == "OLD_ANSWER"
    assert not work.stop(unless_working=True)
    work = RunningWork()
    handle("stopped", cancellation_checker=work)
    assert seen == [None, True] and work()
    assert handle("without a chat") == "OLD_ANSWER"


@pytest.mark.parametrize("effect,acts", [(ToolSideEffectClass.READ, False), (ToolSideEffectClass.DANGEROUS_EXEC, True)])
def test_a_tool_that_the_handler_starts_itself_counts_too(effect, acts):
    """A picked number can start a job before the model is asked."""
    work, seen = RunningWork(), []

    @_reports_its_work
    def handle(*, cancellation_checker=None):
        one_tool(effect=effect).invoke(ToolInvocation("a", "one", "chat:1", {}))
        seen.append((work.stop(unless_working=True), work.stop(unless_acting=True)))

    handle(cancellation_checker=work)
    assert seen == [(False, not acts)]


@pytest.mark.parametrize("text,stops", [("1", False), ("2.", False), ("Licht an", True)])
def test_a_number_that_answers_a_question_is_never_cut_off(tmp_path, monkeypatch, text, stops):
    """It can allow something at once, so a message right behind it waits for its confirmation."""
    from nullion import live_tracking_choices
    from nullion.chat_operator import handle_chat_operator_message

    runtime, work, seen = bootstrap_persistent_runtime(tmp_path / "runtime.db"), RunningWork(), []

    def choice(*_args, **_kwargs):
        seen.append(work.stop(unless_working=True))
        return "Confirmed.", ToolResult("c", "update_live_tracker", "completed", {"message": "Confirmed."})

    monkeypatch.setattr(live_tracking_choices, "expiry_choice_reply", choice)
    handle_chat_operator_message(runtime, text, chat_id="web:1", cancellation_checker=work)
    assert seen == [stops]
    seen.clear()
    work = RunningWork()
    work.stop()
    if not stops:  # Stopped before it began, so the question stays open.
        handle_chat_operator_message(runtime, text, chat_id="web:1", cancellation_checker=work)
        assert seen == []


@pytest.mark.asyncio
async def test_a_third_message_waits_for_the_request_that_took_over():
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker

    store, tracker = saved("Licht an"), AsyncTurnDispatchTracker()
    first = await tracker.register("chat:1", "Licht an", turn_id="trains", runtime_store=store)

    async def message(text, identity):
        return await tracker.register("chat:1", text, turn_id=identity, runtime_store=store, model_client=going_on())

    started, done = asyncio.get_running_loop().create_future(), asyncio.Event()

    async def second_request():
        started.set_result(await message("für mich", "second"))
        await done.wait()

    running = asyncio.create_task(second_request())
    second = await started
    assert second.decision.reason == JOINS_RUNNING_REQUEST and first.is_cancelled()
    second.is_cancelled.begin_work()
    third = await asyncio.create_task(message("und leiser", "third"))  # The model still names the first request.
    assert third.decision.dependency_turn_ids == ("second",) and not second.is_cancelled()
    waiting = asyncio.create_task(third.wait_for_dependencies())
    await first.finish()
    await asyncio.sleep(.02)
    assert not waiting.done()
    await second.finish()
    await asyncio.wait_for(waiting, 1)
    await third.finish()
    done.set()
    await running
    assert not tracker._successor_by_conversation


def test_an_early_answer_on_the_screen_counts_as_begun():
    from nullion.agent_turn.early_answer import _display

    work, shown, budget = RunningWork(), [], SimpleNamespace(answer_shown=False)
    show = _display(SimpleNamespace(state={"cancellation_checker": work}, results=[]), SimpleNamespace(progress=shown.append), budget)["show"]
    assert show("Hallo") is True and len(shown) == 1 and not work.stop(unless_working=True)
    work.stop()
    assert show("Hallo du") is False and len(shown) == 1


SAVED = {"personal_task_save": {"title": "Paket zurückgeben"}, "personal_tasks_list": {}, "chat_history_search": {"query": "Licht"},
         "memory_search": {}, "memory_save": {"key": "Licht", "value": "Licht um acht", "kind": "preference", "source_quote": "Licht um acht"}}


@pytest.mark.parametrize("name", SAVED)
@pytest.mark.parametrize("stopped", [False, True])
def test_saved_tasks_facts_and_chats_count_as_work(tmp_path, monkeypatch, name, stopped):
    """They are answered beside the ordinary tools, and a stopped request saves nothing any more."""
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "1")
    runtime, work = bootstrap_persistent_runtime(tmp_path / "runtime.db"), RunningWork()
    registry = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id="telegram:1",
        workspace_id="workspace_a", user_message="Licht um acht")
    if stopped:
        work.stop()
    with tool_execution_cancellation_scope(work):
        result = invoke_tool(runtime.store, ToolInvocation("a", name, "telegram:1", SAVED[name]), registry=registry)
    if stopped:
        assert result.status == "failed" and result.output["reason"] == "request_cancelled"
        return
    assert result.status == "completed"
    assert not work.stop(unless_working=True)
    assert work.stop(unless_acting=True) is not name.endswith("_save")


def test_the_search_before_the_model_does_not_count(tmp_path):
    """It calls the registry itself. Otherwise hardly any addition could join."""
    runtime, work = bootstrap_persistent_runtime(tmp_path / "runtime.db"), RunningWork()
    registry = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id="telegram:1", workspace_id="workspace_a")
    with tool_execution_cancellation_scope(work):
        registry.invoke(ToolInvocation("a", "chat_history_search", "telegram:1", {"query": "Licht"}))
    assert work.stop(unless_working=True)


@pytest.mark.parametrize("disposition,answered,expected", [
    (Disposition.REVISE, False, "Licht um acht\n\nfür mich"), (Disposition.REVISE, True, "für mich"), (Disposition.CONTINUE, False, "für mich")])
def test_the_words_of_a_stopped_request_still_reach_the_memory(disposition, answered, expected):
    store = RuntimeStore()
    store.add_conversation_branch(ConversationBranch("b", "chat:1", ConversationBranchStatus.ACTIVE, "one"))
    now = datetime.now(timezone.utc)
    store.add_conversation_turn(ConversationTurn("one", "chat:1", "b", None, Disposition.INDEPENDENT, "Licht um acht", "completed", now))
    turn = ConversationTurn("two", "chat:1", "b", "one", disposition, "für mich", "completed", now)
    store.add_conversation_turn(turn)
    if answered:
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1", "turn_id": "one"})
    decision = TurnDispatchDecision(TurnDispatchPolicy.WAIT_FOR_ACTIVE, ("one",), disposition)
    assert _words_for_memory(SimpleNamespace(store=store), SimpleNamespace(turn=turn), decision, "für mich") == expected


@pytest.mark.parametrize("reason,before", [("newest_running_request", True), ("model_structured_follow_up", True),
    (REQUEST_ALREADY_ACTS, True), ("numbered_conversation_choice", False), ("numbered_dispatch_choice", False),
    ("request_with_card", False), ("only_recent_request", False)])
def test_who_picks_a_number_has_seen_the_question(reason, before):
    decision = TurnDispatchDecision(TurnDispatchPolicy.WAIT_FOR_ACTIVE, ("trains",), Disposition.CONTINUE, reason=reason)
    assert decision.written_before_the_answer is before


@pytest.mark.parametrize("tags,working", [((), True), (("scope_request",), False)])
def test_every_tool_counts_except_the_choice_of_tools(tags, working):
    registry, work = one_tool(tags), RunningWork()
    with tool_execution_cancellation_scope(work):
        assert registry.invoke(ToolInvocation("a", "one", "chat:1", {})).status == "completed"
    assert work.stop(unless_working=True) is not working


def test_a_stopped_request_starts_no_tool_and_no_helper():
    work = RunningWork()
    assert work.stop(unless_working=True) and not begin_request_work(work)
    helper = RunningWork()
    assert begin_request_work(helper) and not helper.stop(unless_working=True) and helper.stop()


@pytest.mark.asyncio
async def test_a_change_beside_an_action_still_waits():
    model = Relationship(relationship="follow_up", effect="revise", target_index=0, target_is_explicit=True)
    _, first, later, _, end = await running_and_message(saved("Licht an"), model, "16時に", acting=True)
    assert not first.is_cancelled() and later.decision.reason == REQUEST_ALREADY_ACTS
    assert later.decision.written_before_the_answer
    await end()
    await later.finish()
