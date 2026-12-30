import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json

import pytest

from nullion.conversation_runtime import ConversationBranch, ConversationBranchStatus, ConversationTurn, ConversationTurnDisposition
from nullion.runtime_store import RuntimeStore
from nullion.turn_dispatch_choices import dispatch_choice_question, record_dispatch_choice, selected_dispatch_choice
from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker, TurnDispatchDecision, TurnDispatchPolicy, route_turn_dispatch_with_context


@pytest.mark.parametrize('options', ['1. 現在の注文\n2. 変更を追跡', '1. Pedidos actuales\n2. Vigilar cambios'])
def test_numbered_question_binds_without_concurrent_classifier(options):
    store = RuntimeStore()
    add_target(store, 'question', '注文')
    store.add_conversation_event({'event_type':'conversation.chat_turn', 'conversation_id':'chat:1',
        'turn_id':'question', 'assistant_reply':options})
    class Model:
        def create(self, **kwargs): pytest.fail('Numeric UI selection reached relationship inference')
    async def replay():
        tracker = AsyncTurnDispatchTracker()
        other = await tracker.register('chat:1', '別の作業', turn_id='other')
        selected = await tracker.register('chat:1', '1', turn_id='selected', model_client=Model(), runtime_store=store)
        assert selected.decision.dependency_turn_ids == ('question',)
        assert selected.decision.reason == 'numbered_conversation_choice'
        assert selected.decision.policy is TurnDispatchPolicy.PARALLEL
        await selected.finish(); await other.finish()
    asyncio.run(replay())


def test_completed_publication_releases_waiter_before_transport_cleanup():
    async def replay():
        tracker = AsyncTurnDispatchTracker()
        ready, finish, cleanup = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def first():
            reg = await tracker.register('chat:1', '原稿', turn_id='first', finish_after_processing=False)
            ready.set(); await finish.wait(); await reg.finish(); await cleanup.wait()
        task = asyncio.create_task(first()); await ready.wait()
        class Model:
            def create(self, **kwargs):
                return {'content':[{'type':'text','text':json.dumps({'relationship':'follow_up','effect':'continue',
                    'confidence':1,'target_index':0,'target_is_explicit':True})}]}
        follow = await tracker.register('chat:1', 'その原稿を保存', turn_id='follow', model_client=Model())
        waiter = asyncio.create_task(follow.wait_for_dependencies())
        await asyncio.sleep(0); assert not waiter.done()
        finish.set(); await asyncio.wait_for(waiter, .5)
        assert not task.done(), 'The test must retain slow post-delivery cleanup'
        assert await tracker.active_turn_ids('chat:1') == ('follow',)
        await follow.finish(); cleanup.set(); await task
        assert not tracker._completion_by_conversation and not tracker._done_callbacks
    asyncio.run(replay())


def test_waiter_cancellation_cannot_cancel_predecessor():
    async def replay():
        tracker = AsyncTurnDispatchTracker()
        ready, release = asyncio.Event(), asyncio.Event()
        async def first():
            reg = await tracker.register('chat:1', '保存', turn_id='first')
            ready.set(); await release.wait(); await reg.finish()
        task = asyncio.create_task(first()); await ready.wait()
        model = type('Model', (), {'create':lambda self, **kw: {'content':[{'type':'text','text':json.dumps({
            'relationship':'follow_up','confidence':1,'effect':'continue','target_index':0,'target_is_explicit':True})}]}})()
        follow = await tracker.register('chat:1', '続ける', turn_id='follow', model_client=model)
        waiter = asyncio.create_task(follow.wait_for_dependencies()); await asyncio.sleep(0); waiter.cancel()
        with pytest.raises(asyncio.CancelledError): await waiter
        assert not task.cancelled() and not follow.dependency_tasks[0].cancelled()
        await follow.finish(); release.set(); await task
    asyncio.run(replay())


def test_finished_task_cannot_leave_orphan_active_registration():
    async def replay():
        tracker = AsyncTurnDispatchTracker()
        async def abandoned():
            await tracker.register('chat:1', 'bonjour', turn_id='greeting', finish_after_processing=False)
            # An adapter fails before entering its normal cleanup block.
        await asyncio.create_task(abandoned())
        for _ in range(3): await asyncio.sleep(0)
        assert await tracker.active_turn_ids('chat:1') == ()
        class Model:
            def create(self, **kw):pytest.fail('A completed task triggered relationship inference')
        follow = await tracker.register('chat:1', 'その画面', turn_id='follow', model_client=Model())
        assert follow.decision.reason == 'no_active_turn'
        await follow.finish()
        assert not tracker._done_callbacks
    asyncio.run(replay())


def test_ambiguity_lists_running_and_model_validated_targets_and_exposes_result_context():
    store = RuntimeStore()
    add_target(store, 'weather', 'Météo')
    add_target(store, 'breakfast', '朝食')
    add_target(store, 'tickets', 'Entradas')
    store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':'chat:1',
        'turn_id':'tickets','assistant_reply':'Seat map at 6:00 PM',
        'tool_results':[{'tool_name':'browser_navigate','status':'completed'}]})
    class Model:
        def create(self, **kw):
            packet = json.loads(kw['messages'][0]['content'][0]['text'])
            assert len(packet['active_requests']) == 3, packet
            current = packet['active_requests'][2]
            assert current['last_reply'] == 'Seat map at 6:00 PM'
            assert current['completed_tools'] == ['browser_navigate']
            assert current['is_running'] is False
            return {'content':[{'type':'text','text':json.dumps({'relationship':'ambiguous','confidence':1,
                'effect':'continue','plausible_target_indexes':[2]})}]}
    async def replay():
        tracker = AsyncTurnDispatchTracker()
        greeting = await tracker.register('chat:1', 'Hi', turn_id='greeting')
        news = await tracker.register('chat:1', 'Noticias', turn_id='news')
        reg = await tracker.register('chat:1', 'Capture ceci', turn_id='new', runtime_store=store, model_client=Model())
        assert reg.decision.clarification_targets == (
            ('greeting', 'Hi'), ('news', 'Noticias'), ('tickets', 'Entradas'))
        menu = dispatch_choice_question(reg.decision)
        assert 'Météo' not in menu and '朝食' not in menu
        await reg.finish(); await news.finish(); await greeting.finish()
    asyncio.run(replay())


def add_target(store, identity, message, conversation="chat:1"):
    branch = ConversationBranch(identity, conversation, ConversationBranchStatus.ACTIVE, identity)
    store.add_conversation_branch(branch)
    store.add_conversation_turn(ConversationTurn(identity, conversation, identity, None,
        ConversationTurnDisposition.INDEPENDENT, message, "completed", datetime.now(timezone.utc)))
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": conversation,
        "turn_id": identity, "user_message": message, "assistant_reply": "Result"})


def pending(store):
    decision = TurnDispatchDecision(TurnDispatchPolicy.PARALLEL, reason="ambiguous_dispatch_target",
        clarification_targets=(("a", "Source inspection"), ("b", "Invitation")),
        clarification_effect=ConversationTurnDisposition.REVISE)
    record_dispatch_choice(store, "chat:1", "question", "修正して", decision)
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1",
        "turn_id": "question", "assistant_reply": dispatch_choice_question(decision)})
    return decision


@pytest.mark.parametrize("message", ["Fix it", "Corrígelo", "修正して", "ठीक करो"])
@pytest.mark.parametrize("structured_evidence", [False, True])
def test_vague_reference_never_cancels_a_task_even_with_a_url_or_artifact(message, structured_evidence):
    class Model:
        def create(self, **kwargs):
            return {"content": [{"type": "text", "text": json.dumps({"relationship": "follow_up",
                "effect": "revise", "confidence": .99, "target_index": 0, "target_is_explicit": False})}]}
    decision = route_turn_dispatch_with_context(message, active_turn_ids=("a",),
        active_turn_texts=("Inspect https://example.test/board",),
        active_turn_followup_evidence=structured_evidence, model_client=Model())
    assert not decision.dependency_turn_ids
    assert not decision.should_wait
    assert "1." in dispatch_choice_question(decision)


def test_numeric_choice_is_bound_to_original_message_and_only_selected_task():
    store = RuntimeStore()
    add_target(store, "a", "Source inspection")
    add_target(store, "b", "Invitation")
    pending(store)
    decision = selected_dispatch_choice(store, "chat:1", "2")
    assert decision.dependency_turn_ids == ("b",)
    assert decision.resolved_message == "修正して"
    assert decision.disposition is ConversationTurnDisposition.REVISE
    assert selected_dispatch_choice(store, "chat:1", "2") is None


def test_invalid_number_repeats_menu_without_consuming_or_changing_targets():
    store = RuntimeStore()
    add_target(store, "a", "Source inspection")
    add_target(store, "b", "Invitation")
    pending(store)
    decision = selected_dispatch_choice(store, "chat:1", "9")
    assert not decision.dependency_turn_ids
    assert decision.resolved_message == "修正して"
    assert "1." in dispatch_choice_question(decision)
    assert selected_dispatch_choice(store, "chat:1", "2").dependency_turn_ids == ("b",)


def test_late_concurrent_result_cannot_steal_a_numeric_target_choice():
    store = RuntimeStore()
    add_target(store, "a", "Source inspection")
    add_target(store, "b", "Invitation")
    pending(store)
    store.add_conversation_turn(ConversationTurn("question", "chat:1", "menu", None,
        ConversationTurnDisposition.INDEPENDENT, "Fix it", "completed", datetime.now(timezone.utc)))
    store.add_conversation_event({"event_type":"conversation.chat_turn", "conversation_id":"chat:1",
        "turn_id":"a", "assistant_reply":"Older work has finished"})
    decision = selected_dispatch_choice(store, "chat:1", "2")
    assert not decision.dependency_turn_ids
    assert dispatch_choice_question(decision)
    assert decision.resolved_message == "修正して"


def test_no_pending_choice_uses_index_without_scanning_history(monkeypatch):
    store = RuntimeStore()
    store.add_conversation_event({"event_type":"conversation.chat_turn", "conversation_id":"chat:1"})
    monkeypatch.setattr(RuntimeStore, "list_recent_conversation_events_after_reset",
        lambda *a, **kw: pytest.fail("Plain ingress scanned history for an absent menu"))
    assert selected_dispatch_choice(store, "chat:1", "1") is None


def test_choice_index_survives_rebuild_and_honors_reset():
    store = RuntimeStore()
    add_target(store, "a", "Source inspection")
    add_target(store, "b", "Invitation")
    pending(store)
    restored = RuntimeStore(conversation_events=list(store.conversation_events),
        conversation_turns=dict(store.conversation_turns), conversation_branches=dict(store.conversation_branches))
    assert selected_dispatch_choice(restored, "chat:1", "2").dependency_turn_ids == ("b",)
    store.add_conversation_event({"event_type":"conversation.session_reset", "conversation_id":"chat:1"})
    assert store.latest_conversation_event_after_reset("chat:1", "conversation.dispatch_choice") is None


@pytest.mark.parametrize("mode", ["timeout", "malformed", "bad_effect", "nan_confidence"])
def test_unavailable_or_malformed_classifier_asks_without_guessing(mode):
    class Model:
        def create(self, **kwargs):
            if mode == "timeout": raise TimeoutError("external provider")
            packet = {"relationship":"follow_up", "target_is_explicit":False,
                "effect":{} if mode == "bad_effect" else "revise", "confidence":"NaN" if mode == "nan_confidence" else 1}
            return {"content":[{"type":"text", "text":"[" if mode == "malformed" else json.dumps(packet)}]}
    decision = route_turn_dispatch_with_context("修正して", active_turn_ids=("a",),
        active_turn_texts=("a request",), model_client=Model())
    assert not decision.dependency_turn_ids
    assert dispatch_choice_question(decision)


@pytest.mark.parametrize("invalidator", ["other_conversation", "other_reply", "newer_message", "reset", "cancelled"])
def test_choices_cannot_cross_conversations_replies_resets_or_cancellations(invalidator):
    store = RuntimeStore()
    add_target(store, "a", "Source inspection")
    add_target(store, "b", "Invitation")
    pending(store)
    context = None
    conversation = "chat:1"
    if invalidator == "other_conversation": conversation = "chat:2"
    if invalidator == "other_reply": context = {"reply_to_turn_id": "a"}
    if invalidator == "newer_message":
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": conversation,
            "turn_id": "newer", "assistant_reply": "1. A different question"})
    if invalidator == "reset":
        store.add_conversation_event({"event_type": "conversation.session_reset", "conversation_id": conversation})
    if invalidator == "cancelled":
        store.add_conversation_branch(replace(store.get_conversation_branch("b"), status=ConversationBranchStatus.CANCELLED))
    result = selected_dispatch_choice(store, conversation, "2", context)
    assert result is None or (not result.dependency_turn_ids and dispatch_choice_question(result))


@pytest.mark.asyncio
async def test_unclear_wish_to_stop_with_two_running_preserves_both_and_includes_recent_request():
    store = RuntimeStore()
    add_target(store, "a", "Inspect aviation source")
    add_target(store, "b", "Generate invitation")
    class Model:
        def create(self, **kwargs):
            return {"content": [{"type": "text", "text":
                '{"relationship":"ambiguous","effect":"interrupt","confidence":1}'}]}
    tracker = AsyncTurnDispatchTracker()
    parent = await tracker.register("chat:1", "Inspect aviation source", turn_id="a", runtime_store=store)
    other = await tracker.register("chat:1", "Summarize the news", turn_id="c")
    question = await tracker.register("chat:1", "Fix it", turn_id="question", runtime_store=store, model_client=Model())
    assert {identity for identity, _ in question.decision.clarification_targets} == {"a", "b", "c"}
    assert not other.is_cancelled()
    assert not parent.is_cancelled()
    assert not await parent.is_superseded()
    await question.finish()
    await parent.finish()


@pytest.mark.parametrize("relationship", ["follow_up", "ambiguous"])
@pytest.mark.parametrize("message", ["Continue", "続けて", "تابع"])
@pytest.mark.parametrize("case,linked", [
    ("read", True), ("not_executed", True), ("not_submitted", True), ("awaiting_approval", False), ("denied", True),
    ("sent", False), ("uncertain_send", False), ("unknown_tool", False), ("earlier_send", False),
    # It asked for a detail and kept its page open. That page was clicked and typed in, but the last press is held.
    ("open_page", True), ("open_card", True), ("two_open_pages", False), ("open_page_done", False),
    ("open_page_not_asked", False), ("open_page_not_newest", False),
    ("two_requests", False), ("cancelled", False), ("revise", False), ("cancel_effect", False), ("no_effect", False),
])
def test_unnamed_continue_links_only_one_request_that_did_nothing(case, linked, message, relationship):
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_dispatch_choices import continue_only_candidate

    registry = ToolRegistry()
    for name, effect in [("browser_read_pages", ToolSideEffectClass.READ), ("email_send", ToolSideEffectClass.ACCOUNT_WRITE)]:
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2), lambda _: None)
    send = {"tool_name": "email_send", "status": "completed", "output": {}}
    rows = {"not_executed": {**send, "status": "failed", "output": {"executed": False}},
            "not_submitted": {**send, "output": {"submitted": False}},
            "awaiting_approval": {**send, "status": "approval_required"},
            "denied": {**send, "status": "denied"},
            "sent": send, "uncertain_send": {**send, "status": "failed"},
            "unknown_tool": {**send, "tool_name": "unregistered"}}
    store = RuntimeStore()
    add_target(store, "a", "Earlier request")
    add_target(store, "b", "Last request")
    if case == "earlier_send":
        store.add_conversation_turn(replace(store.get_conversation_turn("b"), parent_turn_id="a"))
    for identity, results in [("a", [send]), ("b", [rows.get(
            case, {"tool_name": "browser_read_pages", "status": "completed", "output": {}})])]:
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1",
            "turn_id": identity, "assistant_reply": "Done.", "tool_results": results})
    if "open_" in case:
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1",
            "turn_id": "b", "assistant_reply": "Which name?", "tool_results": [send],
            "response_fulfilled": case == "open_page_done", "needs_input": case != "open_page_not_asked",
            "pending_request": {"browser_confirmation" if case == "open_card" else "browser_page": {"lease_id": "x"}}})
    if case == "open_page_not_newest":
        add_target(store, "c", "Newer request")
    if case == "cancelled":
        store.add_conversation_branch(replace(store.get_conversation_branch(store.get_conversation_turn("b").branch_id),
                                              status=ConversationBranchStatus.CANCELLED))
    effect = {"revise": "revise", "cancel_effect": "interrupt", "no_effect": None}.get(case, "continue")
    class Model:
        def create(self, **kwargs):
            return {"content": [{"type": "text", "text": json.dumps({"relationship": relationship, "effect": effect,
                "confidence": .9, "target_index": 0 if relationship == "follow_up" else None,
                "target_is_explicit": False})}]}
    ids = ("a", "b") if case in {"two_requests", "two_open_pages"} else ("b",)
    asked = route_turn_dispatch_with_context(message, active_turn_ids=ids, active_turn_texts=ids, model_client=Model())
    assert dispatch_choice_question(asked), "A running request must still ask"
    decision = continue_only_candidate(asked, store, "chat:1", registry)
    assert decision.dependency_turn_ids == (("b",) if linked else ())
    assert bool(dispatch_choice_question(decision)) is not linked


@pytest.mark.parametrize("case,linked", [
    ("finished", True), ("first_sent", True), ("last_sent", False), ("continued_after_send", False),
    ("first_unfinished", False), ("last_unfinished", False), ("first_suspended", False), ("unrelated", False),
    ("later_step_beside_it", False), ("cancelled", False), ("revise", False), ("interrupt", False),
    ("no_effect", True), ("new_result", True), ("no_effect_unrelated", False), ("unsure", False), ("unsure_no_effect", False),
])
def test_unclear_followup_takes_the_newest_step_of_one_finished_chain(case, linked):
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_dispatch_choices import continue_only_candidate

    registry = ToolRegistry()
    for name, effect in [("browser_read_pages", ToolSideEffectClass.READ), ("email_send", ToolSideEffectClass.ACCOUNT_WRITE)]:
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2), lambda _: None)
    read, send = ({"tool_name": name, "status": "completed", "output": {}} for name in ("browser_read_pages", "email_send"))
    store = RuntimeStore()
    add_target(store, "first", "Read a page")
    add_target(store, "last", "Ask about it")
    parent = {"unrelated": None, "no_effect_unrelated": None, "later_step_beside_it": "earlier"}.get(case, "first")
    if parent == "earlier":
        # The first request went on after the question about its earlier step.
        store.add_conversation_turn(replace(store.get_conversation_turn("first"), turn_id="earlier"))
        store.add_conversation_turn(replace(store.get_conversation_turn("first"), parent_turn_id="earlier",
                                            disposition=ConversationTurnDisposition.CONTINUE))
    store.add_conversation_turn(replace(store.get_conversation_turn("last"), parent_turn_id=parent, disposition=(
        ConversationTurnDisposition.INDEPENDENT if parent is None else ConversationTurnDisposition.CONTINUE
        if case == "continued_after_send" else ConversationTurnDisposition.BACKGROUND_FOLLOW_UP)))
    for identity in ("first", "last"):
        sent = case == identity + "_sent" or (identity == "first" and case == "continued_after_send")
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1",
            "turn_id": identity, "assistant_reply": "Done.", "tool_results": [send if sent else read],
            "response_fulfilled": case != identity + "_unfinished",
            **({"history_state": "suspended"} if case == identity + "_suspended" else {})})
    if case == "cancelled":
        store.add_conversation_branch(replace(store.get_conversation_branch("first"), status=ConversationBranchStatus.CANCELLED))

    class Model:
        def create(self, **kwargs):
            return {"content": [{"type": "text", "text": json.dumps({"relationship": "ambiguous",
                "effect": effect, "confidence": .4 if case.startswith("unsure") else .9})}]}

    effect = (None if "no_effect" in case else {"revise": "revise", "interrupt": "interrupt",
                                                "new_result": "background_follow_up"}.get(case, "continue"))
    ids = ("last", "first")
    asked = route_turn_dispatch_with_context("¿Y cuál es menor?", active_turn_ids=ids, active_turn_texts=ids, model_client=Model())
    assert dispatch_choice_question(asked), "A running request must still ask"
    decision = continue_only_candidate(asked, store, "chat:1", registry)
    assert decision.dependency_turn_ids == (("last",) if linked else ())
    assert bool(dispatch_choice_question(decision)) is not linked
    if linked:
        assert decision.disposition is ConversationTurnDisposition.BACKGROUND_FOLLOW_UP
    else:
        record_dispatch_choice(store, "chat:1", "menu", "¿Y cuál es menor?", decision)
        row = store.list_recent_conversation_events("chat:1", event_type="conversation.dispatch_choice", limit=1)[-1]
        assert (row["model_effect"], row["model_confidence"]) == (effect, .4 if case.startswith("unsure") else .9)


@pytest.mark.parametrize("card", ["email", "limit"])
@pytest.mark.parametrize("status,linked", [("pending", True), ("approved", False), ("denied", True)])
def test_unnamed_continue_follows_the_card_of_a_paused_request(card, status, linked):
    """Waiting: linked, and the caller shows the card. Allowed: it may be running now, so ask. Refused: safe to go on."""
    from nullion.approvals import ApprovalStatus, create_approval_request
    from nullion.suspended_turns import SuspendedTurn
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_dispatch_choices import continue_only_candidate, open_card_id

    registry = ToolRegistry()
    registry.register(ToolSpec("email_send", "Send", ToolRiskLevel.LOW, ToolSideEffectClass.ACCOUNT_WRITE, False, 2),
                      lambda _: None)
    store = RuntimeStore()
    add_target(store, "paused", "Request")
    approval = create_approval_request(requested_by="chat:1", action="use_tool", resource="email_send")
    store.add_approval_request(approval)
    rows = [{"tool_name": "email_send", "status": "approval_required", "output": {
        "reason": "approval_required", "requires_approval": True, "approval_id": approval.approval_id}}]
    if card == "limit":
        rows = []
        store.add_suspended_turn(SuspendedTurn(approval.approval_id, "chat:1", None, "/chat Request", None, None,
            datetime.now(timezone.utc), resume_token={"conversation_turn_id": "paused"}))
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat:1", "turn_id": "paused",
        "assistant_reply": f"Tool approval requested: {approval.approval_id}", "history_state": "suspended",
        "response_fulfilled": False, "tool_results": rows})
    store.add_approval_request(replace(approval, status=ApprovalStatus(status)))
    # A message that only pointed to the card has a turn but no answer of its own.
    store.add_conversation_turn(replace(store.get_conversation_turn("paused"), turn_id="pointer", parent_turn_id="paused"))
    waiting = approval.approval_id if status == "pending" else None
    assert open_card_id(store, "chat:1", "paused") == open_card_id(store, "chat:1", "pointer") == waiting
    assert open_card_id(store, "chat:2", "paused") is None and open_card_id(store, "chat:1", None) is None
    asked = TurnDispatchDecision(policy=TurnDispatchPolicy.PARALLEL, reason="ambiguous_dispatch_target",
        clarification_targets=(("paused", "Request"),), unnamed_continuation=True)
    decision = continue_only_candidate(asked, store, "chat:1", registry)
    assert decision.dependency_turn_ids == (("paused",) if linked else ())


def test_only_an_allowed_request_that_still_runs_counts_as_running(tmp_path):
    from types import SimpleNamespace
    from nullion.approval_resume import approval_resume_running, claim_approval_resume, tracks_approval_resume
    from nullion.approvals import ApprovalStatus, create_approval_request
    from nullion.suspended_turns import SuspendedTurn

    store, now = RuntimeStore(), datetime.now(timezone.utc)
    runtime = SimpleNamespace(store=store, checkpoint_path=tmp_path / "runtime.db")
    card = create_approval_request(requested_by="chat:1", action="use_tool", resource="email_send")
    key = card.approval_id
    paused = SuspendedTurn(key, "chat:1", None, "/chat Request", None, None, now)
    store.add_suspended_turn(paused)
    assert not approval_resume_running(store, card)
    allowed = replace(card, status=ApprovalStatus.APPROVED, decided_at=now)
    # Not started here yet, or running in the process of another chat app.
    assert approval_resume_running(store, allowed)
    assert not approval_resume_running(store, replace(allowed, decided_at=now - timedelta(minutes=11)))

    @tracks_approval_resume
    def resume(runtime, *, approval_id, tapped_again=False):
        assert claim_approval_resume(runtime, approval_id) is not tapped_again
        if not tapped_again:
            resume(runtime, approval_id=approval_id, tapped_again=True)
            assert approval_resume_running(store, allowed)
            raise RuntimeError("the run broke")

    with pytest.raises(RuntimeError):
        resume(runtime, approval_id=key)
    # A broken run must not make every later message wait for it.
    assert not approval_resume_running(store, allowed) and not store.approval_resumes_running
    # A delegated task goes on in the background after its resume returned.
    store.add_suspended_turn(replace(paused, task_id="task-1"))
    assert approval_resume_running(store, allowed)
    store.remove_suspended_turn(key)
    assert not approval_resume_running(store, allowed)
    # The other process won this claim. A second press here says nothing about that run.
    second = replace(allowed, approval_id="second")
    store.add_suspended_turn(replace(paused, approval_id="second"))
    other = SimpleNamespace(store=RuntimeStore(), checkpoint_path=runtime.checkpoint_path)
    assert claim_approval_resume(other, "second")
    tracks_approval_resume(lambda runtime: claim_approval_resume(runtime, "second"))(runtime)
    assert approval_resume_running(store, second)


@pytest.mark.parametrize("case,closed", [
    ("new_card", True), ("acted", True), ("interrupt", True), ("answered_question", True), ("second_change", True),
    ("text_only", False),
    ("failed_action", False), ("stopped", False), ("question", False), ("not_verified", False), ("other_chat", False),
    ("card_of_other_chat", False)])
def test_old_cards_close_only_when_the_change_has_a_card_or_a_result(case, closed):
    from nullion.approvals import create_approval_request
    from nullion.conversation_runtime import ConversationTurnDisposition as Disposition
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_dispatch_choices import replaced_card_ids

    registry = ToolRegistry()
    registry.register(ToolSpec("email_send", "Send", ToolRiskLevel.LOW, ToolSideEffectClass.ACCOUNT_WRITE, False, 2),
                      lambda _: None)
    store = RuntimeStore()
    add_target(store, "old", "Request", *(("chat:2",) if case == "other_chat" else ()))
    conversation = store.get_conversation_turn("old").conversation_id
    card = create_approval_request(requested_by=conversation, action="use_tool", resource="email_send")
    store.add_approval_request(card)
    store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": conversation, "turn_id": "old",
        "assistant_reply": f"Tool approval requested: {card.approval_id}", "history_state": "suspended", "tool_results": []})
    if case == "card_of_other_chat":
        from nullion.suspended_turns import SuspendedTurn

        store.add_suspended_turn(SuspendedTurn(card.approval_id, "chat:2", None, "/chat Other", None, None,
                                               datetime.now(timezone.utc)))
    disposition = {"interrupt": Disposition.INTERRUPT, "question": Disposition.BACKGROUND_FOLLOW_UP}.get(case, Disposition.REVISE)
    turn = replace(store.get_conversation_turn("old"), turn_id="change", parent_turn_id="old",
                   conversation_id="chat:1", disposition=disposition)
    store.add_conversation_turn(turn)
    if case == "answered_question":
        # The change first asked something. The answer continues that change.
        turn = replace(turn, turn_id="answer", parent_turn_id="change", disposition=Disposition.CONTINUE)
        store.add_conversation_turn(turn)
    if case == "second_change":
        turn = replace(turn, turn_id="again", parent_turn_id="change")
        store.add_conversation_turn(turn)
    status = {"acted": "completed", "failed_action": "failed"}.get(case)
    found = replaced_card_ids(store, turn, registry=registry, paused=case in {"new_card", "card_of_other_chat", "answered_question", "second_change", "question"},
        tool_results=[ToolResult("1", "email_send", status, {})] if status else [],
        succeeded=case != "stopped", fulfilled=False if case == "not_verified" else True)
    assert found == ([card.approval_id] if closed else [])


PHOTO = [{"name": "photo.jpg", "path": "/tmp/photo.jpg", "media_type": "image/jpeg"}]


def relationship(**fields):
    """A model that always gives this decision and keeps what it was asked."""
    class Model:
        seen = []

        def create(self, **kwargs):
            self.seen.append(json.loads(kwargs["messages"][0]["content"][0]["text"]))
            return {"content": [{"type": "text", "text": json.dumps({"confidence": .9, **fields})}]}
    return Model()


def received(store, identity, message_id=None, branch=None):
    store.add_conversation_event({"event_type": "conversation.message_received", "conversation_id": "chat:1",
        "turn_id": identity, "message_id": message_id, "branch_id": branch or identity})


@pytest.mark.parametrize("message", ["can they be mixed?", "¿se pueden mezclar?", "混ぜてもいい？"])
@pytest.mark.parametrize("answer", [{"relationship": "ambiguous", "effect": "continue"}, {"relationship": "unusable"}])
def test_an_unclear_message_after_a_photo_without_words_belongs_to_the_photo(message, answer):
    """Also when the check itself gives no usable answer."""
    store, model = RuntimeStore(), relationship(**answer)
    add_target(store, "older", "Rucksack")

    async def replay():
        tracker = AsyncTurnDispatchTracker()
        reading = asyncio.create_task(asyncio.sleep(60))
        photo = await tracker.register("chat:1", "file", turn_id="photo", runtime_store=store,
            attachments=PHOTO, sent_without_words=True, task=reading)
        asked = await tracker.register("chat:1", message, turn_id="asked", model_client=model, runtime_store=store)
        assert asked.decision.dependency_turn_ids == ("photo",)
        assert asked.decision.disposition is ConversationTurnDisposition.REVISE
        assert dispatch_choice_question(asked.decision) is None
        assert photo.publication_gate.revoked
        # The next message can see that the running question works on the same photo.
        await tracker.register("chat:1", message, turn_id="more", model_client=model, runtime_store=store)
        shown = {row["user_request"]: row.get("attachments") for row in model.seen[-1]["active_requests"]}
        assert shown[message] == ["photo.jpg"]
        reading.cancel()
        for turn in ("photo", "asked", "more"):
            await tracker.finish("chat:1", turn)
        assert not tracker._files_by_conversation
    asyncio.run(replay())


def test_a_request_of_its_own_leaves_the_photo_alone():
    async def replay():
        tracker = AsyncTurnDispatchTracker()
        photo = await tracker.register("chat:1", "file", turn_id="photo", attachments=PHOTO, sent_without_words=True)
        other = await tracker.register("chat:1", "天気は？", turn_id="other", model_client=relationship(relationship="separate"))
        assert not other.decision.dependency_turn_ids and not photo.publication_gate.revoked
    asyncio.run(replay())


@pytest.mark.parametrize("unclear,disposition", [
    ({"effect": "continue", "plausible_target_indexes": [1]}, ConversationTurnDisposition.CONTINUE),
    # A stop must never turn into a change of the photo request.
    ({"effect": "interrupt"}, ConversationTurnDisposition.INTERRUPT),
])
def test_an_unclear_message_beside_a_photo_belongs_to_it_and_a_stop_stays_a_stop(unclear, disposition):
    store = RuntimeStore()
    add_target(store, "older", "Rucksack")

    async def replay():
        tracker = AsyncTurnDispatchTracker()
        reading = asyncio.create_task(asyncio.sleep(60))
        photo = await tracker.register("chat:1", "file", turn_id="photo", runtime_store=store,
            attachments=PHOTO, sent_without_words=True, task=reading)
        asked = await tracker.register("chat:1", "eso no", turn_id="asked", runtime_store=store,
            model_client=relationship(relationship="ambiguous", **unclear))
        assert dispatch_choice_question(asked.decision) is None and asked.decision.dependency_turn_ids == ("photo",)
        assert asked.decision.disposition is disposition
        assert photo.publication_gate.revoked is (disposition is ConversationTurnDisposition.INTERRUPT)
        reading.cancel()
    asyncio.run(replay())


@pytest.mark.parametrize("answer, running, target, reason", [
    ({"relationship": "follow_up", "effect": "continue", "target_index": 1, "target_is_explicit": True}, False, "a",
     "model_structured_follow_up"),
    # Still unclear: the newest running request that fits gets it, as a new result that changes nothing.
    ({"relationship": "ambiguous", "effect": "revise"}, True, "b", "newest_running_request"),
    # With nothing running it may have nothing to do with the question. It is a message like any other.
    ({"relationship": "ambiguous", "effect": "revise"}, False, None, "no_active_turn"),
])
def test_which_request_is_asked_only_once(answer, running, target, reason):
    store = RuntimeStore()
    add_target(store, "a", "Source inspection"); add_target(store, "b", "Invitation")
    pending(store); received(store, "question")

    async def replay():
        model, tracker = relationship(**answer), AsyncTurnDispatchTracker()
        if running:
            await tracker.register("chat:1", "Invitation", turn_id="b")
        registration = await tracker.register("chat:1", "la primera", turn_id="answer",
            model_client=model, runtime_store=store)
        decision = registration.decision
        assert model.seen[0]["open_question"]["original_message"] == "修正して"
        assert (decision.dependency_turn_ids, decision.reason) == ((target,) if target else (), reason)
        assert dispatch_choice_question(decision) is None
        if target is None:
            assert decision.resolved_message is None
            return
        assert decision.resolved_message == "修正して\nla primera"
        assert selected_dispatch_choice(store, "chat:1", "1") is None, "The answered question must be closed"
    asyncio.run(replay())


def test_an_unclear_wish_to_stop_is_asked_about_again():
    store = RuntimeStore()
    add_target(store, "a", "Source inspection"); add_target(store, "b", "Invitation")
    pending(store); received(store, "question")

    async def replay():
        registration = await AsyncTurnDispatchTracker().register("chat:1", "para eso", turn_id="answer",
            model_client=relationship(relationship="ambiguous", effect="interrupt"), runtime_store=store)
        assert dispatch_choice_question(registration.decision)
    asyncio.run(replay())


@pytest.mark.parametrize("continued, disposition", [
    (False, ConversationTurnDisposition.REVISE),
    (True, ConversationTurnDisposition.BACKGROUND_FOLLOW_UP),  # The later messages in it stay as they are.
])
def test_an_edited_message_is_a_new_version_of_its_own_request(continued, disposition):
    from nullion.turn_dispatch_choices import request_of_message

    store = RuntimeStore()
    add_target(store, "first", "can i mix ant"); add_target(store, "later", "Rucksack")
    received(store, "first", "message:7"); received(store, "later", "message:8")
    assert request_of_message(store, "chat:1", "message:7").turn_id == "first"
    assert request_of_message(store, "chat:1", "message:9") is None
    if continued:
        received(store, "second", "message:10", branch="first"); received(store, "third", "message:11", branch="first")

    async def replay():
        registration = await AsyncTurnDispatchTracker().register("chat:1", "can i mix any", turn_id="edit",
            model_client=object(), runtime_store=store, edited_turn_id="first")
        assert registration.decision.dependency_turn_ids == ("first",)
        assert registration.decision.disposition is disposition
    asyncio.run(replay())
