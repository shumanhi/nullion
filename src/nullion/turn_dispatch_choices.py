"""Durable target choices for unanchored concurrent follow-ups.

Only a structured dispatch decision can open this menu. Numeric replies are UI
selections, not natural-language intent classification. No task is changed until
the selected conversation/turn has been revalidated.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Lock

from pydantic import AwareDatetime, BaseModel, StrictStr, ValidationError

from .conversation_runtime import ConversationTurnDisposition


CHOICE_EVENT = "conversation.dispatch_choice"
CONTINUED_EVENT = "conversation.request_continued"
SHOWN_EVENT = "conversation.reply_shown"
_CONTINUED_LOCK = Lock()


class _PendingDispatchChoice(BaseModel):
    turn_id: StrictStr
    original_message: StrictStr
    question: StrictStr | None = None
    targets: tuple[tuple[StrictStr, StrictStr], ...]
    effect: ConversationTurnDisposition = ConversationTurnDisposition.CONTINUE
    valid_until: AwareDatetime
    beside: tuple[StrictStr, ...] = ()  # Requests that ran when it was asked. They can answer after it.

    def for_model(self):
        return {"original_message": self.original_message, "asked": self.question or ""}


def _events(store, conversation_id, event_type, limit):
    latest = getattr(store, "latest_conversation_event_after_reset", None)
    if limit == 1 and callable(latest):
        row = latest(conversation_id, event_type)
        return [row] if row is not None else []
    read = getattr(store, "list_recent_conversation_events_after_reset", None)
    return read(conversation_id, event_type=event_type, limit=limit) if callable(read) else []


def _eligible(store, conversation_id, turn_id):
    turn = store.get_conversation_turn(turn_id)
    if turn is None or turn.conversation_id != conversation_id:
        return False
    branch = store.get_conversation_branch(turn.branch_id)
    return branch is None or str(getattr(branch.status, "value", branch.status)) not in {"cancelled", "superseded"}


def sent_files(attachments, *, without_words):
    """What a running request was sent with, for messages that come while it is still being read."""
    names = [str(row.get("name") or row.get("media_type") or "file") for row in attachments or () if isinstance(row, dict)]
    return {"attachments": names[:8], **({"sent_without_words": True} if without_words else {})} if names else {}


def open_dispatch_question(store, conversation_id):
    """The question "Which request?" if the user's last message got it and it is still open."""
    rows = _events(store, conversation_id, CHOICE_EVENT, 1) if store is not None else []
    if not rows or rows[-1].get("status") != "pending":
        return None
    try:
        pending = _PendingDispatchChoice.model_validate(rows[-1])
    except ValidationError:
        return None
    last = _events(store, conversation_id, "conversation.message_received", 1)
    if pending.valid_until <= datetime.now(timezone.utc) or not last or last[-1].get("turn_id") not in {pending.turn_id, *pending.beside}:
        return None
    return pending


def settled_without_asking(store, conversation_id, decision, message, *, active_ids, files_by_id, files, question, edited,
                            labels=()):
    """Settle an unclear message without a question, unless a wrong guess could do harm.

    It goes to the newest running request that fits and waits for its result. A change replaces that request if no
    other one could be meant, running or finished. Otherwise the message gets a new result that changes nothing.
    A file sent without words is still waiting for its wish, so the message is that wish, even if the check failed.
    A new result that builds on the only finished request that fits is linked to it, because that changes nothing there.
    If it fits other finished requests, or the check names nothing that it would do to another request, it runs on its
    own at once, sees the recent chat and finds there what is meant.
    If exactly one request runs, three more cases go to it: a wish to stop, a bare "continue", and a message whose check
    failed. Such a message waits for the result. If a finished request that fits still waits for an answer or its card,
    the last two are asked about, because the message can be that answer. Jobs and trackers are no running requests, so a stop never ends one.
    Still asked if several run or none: these same three, because a finished request could do its actions twice. A wish to
    stop that fits only a finished request is asked about too, because it can mean what that one set up. The question
    names every running request.
    """
    from .turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    fitting = [identity for identity, _ in decision.clarification_targets]
    stop = ConversationTurnDisposition.INTERRUPT in (decision.clarification_effect, question and question.effect)
    unclear = (decision.reason == "ambiguous_dispatch_target" and bool(fitting) and not stop
               and (decision.model_confidence is not None or question is not None))
    running = [identity for identity in active_ids if identity in fitting]
    words = (decision.reason == "ambiguous_dispatch_target" and running and not files and running[-1] == active_ids[-1]
             and files_by_id.get(running[-1], {}).get("sent_without_words") and not stop)
    unsettled = decision.reason == "ambiguous_dispatch_target" and question is None and not files
    if unsettled and len(active_ids) == 1:
        failed = decision.model_confidence is None
        taken = failed or decision.unnamed_continuation and not running
        if stop and running or not stop and taken and not _waits_for_an_answer(
                store, conversation_id, [identity for identity in fitting if identity not in active_ids]):
            return replace(decision, policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE, dependency_turn_ids=(active_ids[0],),
                disposition=(ConversationTurnDisposition.INTERRUPT if stop
                             else ConversationTurnDisposition.BACKGROUND_FOLLOW_UP if failed and not words
                             else ConversationTurnDisposition.REVISE if words else ConversationTurnDisposition.CONTINUE),
                reason="words_for_sent_file" if words else "newest_running_request", clarification_targets=())
    # Without an effect, the check found nothing that the message would do to another request, so it doesn't wait for one.
    alone = question is None and decision.model_effect is None
    if words or unclear and running and not alone:
        wish = ConversationTurnDisposition(decision.model_effect or "background_follow_up")
        sure = fitting == running[:1] and (decision.model_confidence or 0) >= 0.55
        decision = replace(decision, policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE, dependency_turn_ids=(running[-1],),
            disposition=(ConversationTurnDisposition.REVISE if words else wish if sure
                         else ConversationTurnDisposition.BACKGROUND_FOLLOW_UP),
            reason="words_for_sent_file" if words else "newest_running_request", clarification_targets=())
    elif (unclear and question is None and len(fitting) == 1 and (decision.model_confidence or 0) >= 0.55
          and decision.model_effect == ConversationTurnDisposition.BACKGROUND_FOLLOW_UP.value):
        decision = replace(decision, dependency_turn_ids=(fitting[0],), reason="only_finished_request",
            disposition=ConversationTurnDisposition.BACKGROUND_FOLLOW_UP, clarification_targets=())
    elif unclear and (alone or question is not None or not decision.unnamed_continuation):
        return TurnDispatchDecision(policy=TurnDispatchPolicy.PARALLEL, reason="no_active_turn")
    if unsettled and not decision.dependency_turn_ids:
        labels = dict(labels)
        missing = tuple((identity, labels[identity]) for identity in active_ids if identity in labels and identity not in fitting)
        decision = replace(decision, clarification_targets=missing + decision.clarification_targets)
    if question is None or not decision.dependency_turn_ids:
        return decision
    store.add_conversation_event({**question.model_dump(mode="json"), "event_type": CHOICE_EVENT,
        "conversation_id": conversation_id, "status": "answered", "created_at": datetime.now(timezone.utc).isoformat()})
    # The answer names the request. What to do there is in the message the question was about.
    return decision if edited else replace(decision, resolved_message=f"{question.original_message}\n{message}")


def _waits_for_an_answer(store, conversation_id, identities):
    """Whether one of these requests asked the person something, has an open card, or ended before it was done."""
    if store is None or not identities:
        return False
    events = _turns_by_id(store, conversation_id)
    return any((row := events.get(identity) or {}).get("needs_input") is True or row.get("pending_request")
               or row.get("response_fulfilled") is False
               or request_card(store, conversation_id, identity, events=events)[0] is not None for identity in identities)


def edited_request_decision(store, conversation_id, edited_turn_id):
    """An edited message is a new version of its own request and keeps that request's files and context.

    A changed request retires its whole branch. With later messages in it, the edit gets
    its own new answer instead, so that those stay as they are.
    """
    from .turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    if store is None or not edited_turn_id or not _eligible(store, conversation_id, edited_turn_id):
        return None
    turn = store.get_conversation_turn(edited_turn_id)
    if _only_asked_which_request(turn):
        return None
    last = next((row for row in reversed(_events(store, conversation_id, "conversation.message_received", 50))
                 if row.get("branch_id") == turn.branch_id), None)
    continued = last is not None and last.get("turn_id") != edited_turn_id
    return TurnDispatchDecision(policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE, dependency_turn_ids=(edited_turn_id,),
        disposition=ConversationTurnDisposition.BACKGROUND_FOLLOW_UP if continued else ConversationTurnDisposition.REVISE,
        reason="edited_message")


def request_of_message(store, conversation_id, message_id):
    """The newest request that this chat message started, if it is a recent one."""
    row = next((row for row in reversed(_events(store, conversation_id, "conversation.message_received", 50))
                if message_id and row.get("message_id") == message_id), None)
    return store.get_conversation_turn(row.get("turn_id")) if row else None


def dispatch_candidates(store, conversation_id, active_ids, active_texts, *, question=None):
    """Include the current conversation alongside genuinely active requests.

    Historical requests are available to recall, but are not all candidates
    merely because they happen to be among the last few messages.
    """
    if store is None or not callable(getattr(store, "get_conversation_turn", None)):
        return active_ids, active_texts

    ids = list(active_ids)
    texts = [_request_label(store, turn) if (turn := store.get_conversation_turn(identity)) else text
             for identity, text in zip(active_ids, active_texts)]
    active_branches = {turn.branch_id for identity in ids if (turn := store.get_conversation_turn(identity))}
    for turn, _ in _recent_requests(store, conversation_id, 8):
        if turn.branch_id not in active_branches:
            ids.append(turn.turn_id)
            texts.append(_request_label(store, turn))
            break
    # An answer to "Which request?" can name any request that was offered.
    for identity, label in question.targets if question else ():
        if identity not in ids and _eligible(store, conversation_id, identity):
            ids.append(identity)
            texts.append(label)
    return tuple(ids), tuple(texts)


def other_recent_requests(store, conversation_id, shown):
    """The newest request of each other branch in this chat, newest first: identities, labels and what came of them.

    A person moves between several subjects in one chat. A check that only sees the last one can only pick that one.
    """
    from nullion.connections import workspace_id_for_principal
    from nullion.conversation_history_tools import _parse_created_at

    now, workspace_id = datetime.now(timezone.utc), workspace_id_for_principal(conversation_id)
    branches = {turn.branch_id for identity in shown if (turn := store.get_conversation_turn(identity))}
    ids, texts, contexts, events = [], [], [], _turns_by_id(store, conversation_id)
    # The same list of the person's own messages and files that a request without a link gets.
    for row in reversed(store.list_recent_requests_after_reset(conversation_id, limit=16)):
        event, turn = events.get(row["turn_id"]), store.get_conversation_turn(row["turn_id"])
        if (event is None or turn is None or turn.branch_id in branches or event.get("workspace_id") != workspace_id
                or _only_asked_which_request(turn) or not _eligible(store, conversation_id, turn.turn_id)):
            continue
        branches.add(turn.branch_id)
        ids.append(turn.turn_id)
        texts.append(_request_label(store, turn))
        card, allowed = request_card(store, conversation_id, turn.turn_id, events=events)
        contexts.append({"is_running": bool(allowed), "earlier_in_chat": True,
                         **({"attachments": [Path(path).name for path in row["files"][:8]]} if row["files"] else {}),
                         **({"waits_for_approval": True} if card and not allowed else {}),
                         "minutes_ago": max(0, int((now - _parse_created_at(row["at"])).total_seconds() // 60)),
                         "last_reply": str(event.get("assistant_reply") or "")[:300]})
        if len(ids) == 8:
            break
    return tuple(ids), tuple(texts), tuple(contexts)


def first_targets_only(decision, identities):
    """An unnamed "continue" and a failed check stay with the requests in question, not with one from earlier in the chat."""
    checked = decision.model_confidence is not None
    if decision.reason != "ambiguous_dispatch_target" or checked and not decision.unnamed_continuation:
        return decision
    first = tuple(row for row in decision.clarification_targets if row[0] in identities)
    # Only an older request fits, so this is no plain "continue" and the message is unclear like any other.
    return replace(decision, clarification_targets=first) if first else replace(decision, unnamed_continuation=False)


def needs_no_question(decision, store, conversation_id, registry):
    """Whether an unclear target can be left to the request itself, because nothing runs that it could change.

    The request sees the recent chat with its files, finds what is meant there, and asks about that itself if several
    things fit. Still asked here: a wish to stop something and anything unclear while an allowed request runs. After a failed
    check, and for a bare "continue", a request that already acted or waits for its card is asked about too.
    """
    if (decision.reason != "ambiguous_dispatch_target" or decision.dependency_turn_ids
            or decision.clarification_effect is ConversationTurnDisposition.INTERRUPT):
        return False
    from .request_lineage import selected_ancestor_turns

    identities, events = {identity for identity, _ in decision.clarification_targets}, _turns_by_id(store, conversation_id)
    cards = [request_card(store, conversation_id, identity, events=events) for identity in identities]
    if any(allowed for _, allowed in cards):
        return False
    if decision.model_confidence is not None and not decision.unnamed_continuation:
        return True
    # What a "continue" takes up can have begun in an earlier step.
    steps = identities | {turn.turn_id for identity in identities if decision.unnamed_continuation
                          for turn in selected_ancestor_turns(store, store.get_conversation_turn(identity))}
    return not (decision.unnamed_continuation and any(card for card, _ in cards)) and not any(
        _may_have_acted(row, registry) for identity in steps
        for row in (events.get(identity) or {}).get("tool_results") or ())


def _only_asked_which_request(turn):
    return turn.disposition_reason in {"dispatch_target_clarification", "dispatch:dispatch_target_clarification"}


def _recent_requests(store, conversation_id, limit):
    """Newest first, excluding dispatch menus, reset history and retired branches."""
    for event in reversed(_events(store, conversation_id, "conversation.chat_turn", limit)):
        identity = event.get("turn_id")
        if identity and _eligible(store, conversation_id, identity):
            turn = store.get_conversation_turn(identity)
            if not _only_asked_which_request(turn):
                yield turn, event


def _request_label(store, turn):
    """A continuation targets the latest turn but displays the branch's request."""
    branch = store.get_conversation_branch(turn.branch_id)
    root = store.get_conversation_turn(branch.created_from_turn_id) if branch else None
    if root and root.conversation_id == turn.conversation_id and root.branch_id == turn.branch_id:
        return root.user_message
    return turn.user_message


def completed_browser_dispatch_candidates(store, conversation_id, *, now):
    """Offer the current request alongside distinct recent browser requests."""
    from nullion.connections import workspace_id_for_principal
    from nullion.conversation_history_tools import _parse_created_at
    from nullion.request_lineage import selected_ancestor_turns

    reads = {"browser_run_task", "browser_read_pages", "browser_extract_text", "browser_extract_items",
             "browser_extract_detail"}
    recent = list(_recent_requests(store, conversation_id, 6))
    workspace_id = workspace_id_for_principal(conversation_id)
    readers = {event.get("turn_id") for event in _events(store, conversation_id, "conversation.chat_turn", 6)
               if event.get("workspace_id") == workspace_id
               and any(isinstance(row, dict) and row.get("status") == "completed" and row.get("tool_name") in reads
                       for row in event.get("tool_results") or ())}
    if not readers:
        return (), ()
    # A refined request takes the place of the one that read the pages, so it stands for those pages too.
    browser_ids = {turn.turn_id for turn, _ in recent if turn.turn_id in readers or any(
        earlier.turn_id in readers and not _eligible(store, conversation_id, earlier.turn_id)
        for earlier in selected_ancestor_turns(store, turn))}
    latest = {}
    sources = set()
    for turn, event in recent:
        age = (now - _parse_created_at(event.get("created_at"))).total_seconds()
        if event.get("workspace_id") != workspace_id or not 0 <= age <= 600:
            continue
        latest.setdefault(turn.branch_id, turn)
        if turn.turn_id in browser_ids:
            sources.add(turn.branch_id)
    if not sources:
        return (), ()
    sources.add(next(iter(latest)))
    targets = [turn for key, turn in latest.items() if key in sources][:3]
    return tuple(turn.turn_id for turn in targets), tuple(_request_label(store, turn) for turn in targets)


def _request_approvals(store, conversation_id, event):
    """The decisions this request asked for, from its own records and never from its wording."""
    from .approval_markers import split_tool_approval_marker

    marker = (split_tool_approval_marker(event.get("assistant_reply"))
              if event.get("history_state") == "suspended" else None)
    ids = [marker.approval_id if marker else None]
    for row in event.get("tool_results") or ():
        output = row.get("output") if isinstance(row, dict) else None
        ids.append(output.get("approval_id") if isinstance(output, dict) else None)
    ids.extend(turn.approval_id for turn in store.list_suspended_turns() if turn.conversation_id == conversation_id
               and (turn.resume_token or {}).get("conversation_turn_id") == event.get("turn_id"))
    found = (store.get_approval_request(identity) for identity in dict.fromkeys(ids)
             if isinstance(identity, str) and identity)
    return [approval for approval in found if approval is not None]


def _approval_status(approval):
    return str(getattr(approval.status, "value", approval.status))


def _turns_by_id(store, conversation_id):
    return {row.get("turn_id"): row for row in _events(store, conversation_id, "conversation.chat_turn", 50)}


def request_card(store, conversation_id, turn_id, *, events=None):
    """The card this request still waits for, or the allowed one it is running on: (approval id, running).

    A turn that only pointed to the card left no answer of its own, so the
    request it belongs to is looked up through its parent. For several requests, `events` is read only once.
    """
    if store is None:
        return None, False
    if events is None:
        events = _turns_by_id(store, conversation_id)
    seen = set()
    while turn_id and turn_id not in events and turn_id not in seen:
        seen.add(turn_id)
        turn = store.get_conversation_turn(turn_id)
        turn_id = turn.parent_turn_id if turn is not None and turn.conversation_id == conversation_id else None
    if turn_id not in events:
        return None, False
    from nullion.approval_resume import approval_resume_running

    approvals = _request_approvals(store, conversation_id, events[turn_id])
    waiting = next((approval.approval_id for approval in approvals if _approval_status(approval) == "pending"), None)
    if waiting is not None:
        return waiting, False
    running = next((approval.approval_id for approval in approvals if approval_resume_running(store, approval)), None)
    return running, running is not None


def open_card_id(store, conversation_id, turn_id):
    """The approval or Continue/Stop card that this request still waits for, if any."""
    card_id, running = request_card(store, conversation_id, turn_id)
    return None if running else card_id


def _earlier_version_cards(store, turn):
    """Open cards of the versions this turn changes, and whether one was called off: (cards by id, interrupted).

    An answer to a question about the change still belongs to that change.
    """
    conversation_id, child, seen, targets = turn.conversation_id, turn, set(), []
    interrupted = False
    changed = {ConversationTurnDisposition.REVISE, ConversationTurnDisposition.INTERRUPT}
    while (child is not None and child.turn_id not in seen and child.parent_turn_id
           and child.disposition in changed | {ConversationTurnDisposition.CONTINUE}):
        seen.add(child.turn_id)
        interrupted = interrupted or child.disposition is ConversationTurnDisposition.INTERRUPT
        if child.disposition in changed or targets:
            targets.append(child.parent_turn_id)
        child = store.get_conversation_turn(child.parent_turn_id)
        if child is not None and child.conversation_id != conversation_id:
            break
    if not targets:
        return {}, interrupted
    events = {row.get("turn_id"): row for row in _events(store, conversation_id, "conversation.chat_turn", 50)}
    return {approval.approval_id: approval for identity in targets if identity in events
            for approval in _request_approvals(store, conversation_id, events[identity])
            if _approval_status(approval) == "pending"
            and ((held := store.get_suspended_turn(approval.approval_id)) is None
                 or held.conversation_id in {None, conversation_id})}, interrupted


def cards_being_changed(store, turn):
    """The old cards that must wait while this change is worked out."""
    return tuple(_earlier_version_cards(store, turn)[0])


def replaced_card_ids(store, turn, *, tool_results, registry, paused, succeeded, fulfilled):
    """Open cards of the versions that this changed request replaces.

    They stay open until the change asks for its own card or gives a result, so a
    change that fails never leaves the user without a card.
    """
    from nullion.agent_turn_limits import AGENT_TURN_LIMIT_EXTENSION_ACTION

    if not paused and (not succeeded or fulfilled is False):
        return []
    cards, interrupted = _earlier_version_cards(store, turn)
    if not cards or paused or interrupted or any(
            _may_have_acted({"tool_name": row.tool_name, "status": row.status, "output": row.output,
                             "invocation_id": row.invocation_id, "response_requirements": row.response_requirements},
                            registry) for row in tool_results if row.status == "completed"):
        return list(cards)
    # Text alone does not prove that a changed action happened. For a request that
    # only waited for more time, the delivered answer is the result.
    return [key for key, approval in cards.items() if approval.action == AGENT_TURN_LIMIT_EXTENSION_ACTION]


def quoted_or_attached_decision(store, conversation_id, turn_id, message, *, attachments, model_client):
    """What a quoted reply or a new file means for a request that has a card.

    A quote names the request but not the wish: it can ask about the request, change
    it or let it go on. Only a request with a card needs this check, so every other
    message stays free of an extra model call. Without an answer nothing runs.
    """
    from .turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy, route_turn_dispatch_with_context

    card_id, running = request_card(store, conversation_id, turn_id)
    if card_id is None:
        return None
    contexts = dispatch_candidate_contexts(store, conversation_id, (turn_id,), ())
    decision = route_turn_dispatch_with_context(message, active_turn_ids=(turn_id,),
        active_turn_texts=(_request_label(store, store.get_conversation_turn(turn_id)),),
        candidate_contexts=({**contexts[0], "incoming_attachments": list(attachments)},),
        target_context_selected=True, model_client=model_client)
    if decision.disposition is ConversationTurnDisposition.CONTINUE and decision.dependency_turn_ids:
        # The waiting card was made without this file, so the request needs a new run.
        return decision if running or not attachments else replace(
            decision, disposition=ConversationTurnDisposition.REVISE, reason="request_with_new_file")
    if decision.dependency_turn_ids or decision.reason == "model_structured_separate":
        return decision
    return TurnDispatchDecision(policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE, dependency_turn_ids=(turn_id,),
        disposition=ConversationTurnDisposition.CONTINUE, reason="request_with_card")


def request_waiting_behind_question(store, conversation_id, event):
    """After a question about a request that waits for its card, that request is still the open one."""
    read_turn = getattr(store, "get_conversation_turn", None)
    if not callable(read_turn):
        return event
    events, current, seen = None, event, set()
    while current is not None and current.get("turn_id") not in seen:
        seen.add(current.get("turn_id"))
        turn = read_turn(current.get("turn_id"))
        if turn is None or turn.disposition is not ConversationTurnDisposition.BACKGROUND_FOLLOW_UP:
            break
        if events is None:
            events = {row.get("turn_id"): row for row in _events(store, conversation_id, "conversation.chat_turn", 50)}
        current = events.get(turn.parent_turn_id)
        if current is not None and open_card_id(store, conversation_id, turn.parent_turn_id) is not None:
            return current
    return event


def _may_have_acted(row, registry, denied=()):
    """Only a proven read, or a step that proves it changed nothing, is safe to continue past."""
    from nullion.tools import ToolResult, ToolSideEffectClass, is_completed_read_observation, native_tool_metadata

    if not isinstance(row, dict):
        return True
    name, status = row.get("tool_name"), row.get("status")
    output = row.get("output") if isinstance(row.get("output"), dict) else {}
    if name in {"request_tool_scope", "inspect_retained_evidence", "chat_history_search", "memory_search"}:
        return False
    if output.get("executed") is False or output.get("submitted") is False:
        return False
    if (status == "approval_required" or output.get("reason") == "approval_required"
            or output.get("requires_approval") is True):
        # Until the answer is no, the action can still happen or already has.
        spec = native_tool_metadata(registry, name)
        return output.get("approval_id") not in denied and (
            spec is None or spec.side_effect_class is not ToolSideEffectClass.READ)
    if status == "denied":
        return False
    if name == "code_mode":
        operations = output.get("operations")
        return not isinstance(operations, list) or any(
            not isinstance(item, dict) or item.get("operation_kind") != "read" for item in operations)
    spec = native_tool_metadata(registry, name)
    if spec is None:
        return True
    if spec.side_effect_class is ToolSideEffectClass.READ:
        return False
    return status != "completed" or not is_completed_read_observation(ToolResult(
        row.get("invocation_id") or "", name, "completed", output,
        response_requirements=row.get("response_requirements")), registry)


def _newest_of_finished_chain(store, conversation_id, targets, events):
    """The newest of several candidates when each is a finished step of one linked chain, else None."""
    from .request_lineage import selected_ancestor_turns

    identities = {identity for identity, _ in targets}
    if any(not _eligible(store, conversation_id, identity) or open_card_id(store, conversation_id, identity) is not None
           or (events.get(identity) or {}).get("response_fulfilled") is not True
           or events[identity].get("history_state") == "suspended" for identity in identities):
        return None
    for identity in identities:
        earlier = {turn.turn_id for turn in selected_ancestor_turns(store, store.get_conversation_turn(identity))}
        if identities - {identity} <= earlier:
            return identity
    return None


def waits_with_open_page(store, conversation_id, turn_id):
    """Whether the last reply asked the user something and kept the page of that request open for the answer."""
    latest = _events(store, conversation_id, "conversation.chat_turn", 1)
    if not latest or latest[-1].get("turn_id") != turn_id or latest[-1].get("response_fulfilled") is not False:
        return False
    pending = latest[-1].get("pending_request")
    return isinstance(pending, dict) and (
        isinstance(pending.get("browser_confirmation"), dict)
        or latest[-1].get("needs_input") is True and isinstance(pending.get("browser_page"), dict))


def continue_only_candidate(decision, store, conversation_id, registry):
    """Link an unnamed "continue" when one request fits and nothing in it could happen twice.

    A running request, a change, a cancellation and an unavailable model decision
    still need the user's choice. So does a request that already acted, for example
    by sending an email. The link adds context only, never permission or approval.
    A request that waits for its card is linked too: the caller shows that card and
    runs nothing. A request that asked for a detail and kept its page open is linked
    as well: its last press still needs a yes on its own card.

    Several candidates count as one when each is a finished step of the same chain.
    Nothing is left to continue there, so the message becomes a new question about
    the newest step and takes over no earlier work. For that, the model need not name
    "continue": a new result or no effect is enough, but never a change, a stop or a guess.
    """
    chain = len(decision.clarification_targets) > 1
    if not decision.clarification_targets or not (decision.unnamed_continuation or (
            chain and (decision.model_confidence or 0) >= 0.55
            and decision.model_effect in {None, "background_follow_up"})):
        return decision
    events = {row.get("turn_id"): row for row in _events(store, conversation_id, "conversation.chat_turn", 50)}
    target = identity = (_newest_of_finished_chain(store, conversation_id, decision.clarification_targets, events)
                         if chain else decision.clarification_targets[0][0])
    if target is None or not _eligible(store, conversation_id, target):
        return decision
    waiting = (open_card_id(store, conversation_id, target) is not None
               or not chain and waits_with_open_page(store, conversation_id, target))
    seen = set()
    while identity and not waiting:
        event, turn = events.get(identity), store.get_conversation_turn(identity)
        if identity in seen or event is None or turn is None:
            return decision
        approvals = _request_approvals(store, conversation_id, event)
        denied = {approval.approval_id for approval in approvals if _approval_status(approval) == "denied"}
        # An approved card whose request has no result yet may be running right now.
        if (event.get("history_state") == "suspended" and len(denied) < len(approvals)) or any(
                _may_have_acted(row, registry, denied) for row in event.get("tool_results") or ()):
            return decision
        if chain and turn.disposition is ConversationTurnDisposition.BACKGROUND_FOLLOW_UP:
            break  # This step had its own goal. What was done for the finished one before it is not taken up again.
        seen.add(identity)
        identity = turn.parent_turn_id
    from .turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    return TurnDispatchDecision(policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE, dependency_turn_ids=(target,),
        disposition=(ConversationTurnDisposition.BACKGROUND_FOLLOW_UP if chain else ConversationTurnDisposition.CONTINUE),
        reason="newest_of_finished_chain" if chain else "only_recent_request")


def _taken_up_by(store, turn_id, rows):
    """What a running request goes on from. Its own message can be as short as the number of an option."""
    turn = store.get_conversation_turn(turn_id)
    if turn is None or not turn.parent_turn_id:
        return {}
    before = next((row for row in rows if row.get("turn_id") == turn.parent_turn_id), {})
    return {"latest_message": turn.user_message[:700],
            "reply_before_it": str(before.get("assistant_reply") or "")[:700]}


def dispatch_candidate_contexts(store, conversation_id, ids, active_ids):
    """Bounded, indexed evidence for the existing semantic admission decision."""
    rows = list(reversed(_events(store, conversation_id, "conversation.chat_turn", 8))) if store else []
    contexts = []
    for identity in ids:
        match = next((row for row in rows if row.get("turn_id") == identity), None)
        target = store.get_conversation_turn(identity) if rows and match is None else None
        for row in rows if target else ():
            turn_id, seen = row.get("turn_id"), set()
            for _ in range(12):
                if turn_id == identity:
                    match = row
                    break
                if not turn_id or turn_id in seen:
                    break
                seen.add(turn_id)
                turn = store.get_conversation_turn(turn_id)
                if not turn or turn.branch_id != target.branch_id or turn.conversation_id != conversation_id:
                    break
                turn_id = turn.parent_turn_id
            if match is not None:
                break
        started_from = _taken_up_by(store, identity, rows) if store and identity in active_ids else {}
        contexts.append({"is_running": identity in active_ids, **started_from,
            "last_reply": str((match or {}).get("assistant_reply") or "")[:700],
            "completed_tools": [result.get("tool_name") for result in (match or {}).get("tool_results", ())
                                if isinstance(result, dict) and result.get("status") == "completed"][:12]})
    return tuple(contexts)


def conversation_choice_event(store, conversation_id, message):
    """Look up the last delivered menu only for a numeric UI reply."""
    numeric = str(message or "").strip()
    if store is None or not numeric.isdecimal() or len(numeric) > 2:
        return None, 0
    latest = _events(store, conversation_id, "conversation.chat_turn", 1)
    question = latest[-1] if latest else None
    identity = question.get("turn_id") if question else None
    return ((_as_shown(store, conversation_id, question), int(numeric))
            if identity and _eligible(store, conversation_id, identity) else (None, 0))


def record_shown_reply(store, conversation_id, turn_id, text):
    """Save what the person gets if the app adds a question of its own to the saved answer. A number then means that question."""
    store.add_conversation_event({"event_type": SHOWN_EVENT, "conversation_id": conversation_id, "turn_id": turn_id,
                                  "shown_text": text, "created_at": datetime.now(timezone.utc).isoformat()})


def _as_shown(store, conversation_id, turn):
    """This reply with the text and the choices that the person really got."""
    from nullion.table_delivery import text_shown_instead

    shown = text_shown_instead(store, conversation_id, turn.get("turn_id"))
    if shown is None:
        # Only the newest: it comes from an index, and a search for older ones would walk through the chat on each message.
        shown = next((row.get("shown_text") for row in _events(store, conversation_id, SHOWN_EVENT, 1)
                      if turn.get("turn_id") and row.get("turn_id") == turn["turn_id"]), None)
    if shown is None:
        return turn
    return {**{key: value for key, value in turn.items() if key not in {"numbered_choices", "choice_settings"}},
            "assistant_reply": shown, "shown_instead": True}


def _has_option(turn, message):
    from .intent_router import has_unambiguous_numbered_selection

    if "numbered_choices" in turn:
        return recorded_choice_label(turn, int(message)) is not None
    return has_unambiguous_numbered_selection(message, turn.get("assistant_reply"))


def number_belongs_to_later_reply(store, conversation_id, message, offer):
    """Whether a reply after this offer takes the number.

    A numbered list that has the number does. So does any reply to a request that began after the offer: the person
    has moved on, and the number can answer what that reply asked.
    """
    number = str(message or "").strip()
    if not number.isdecimal() or len(number) > 2:
        return False
    offered_at = offer["offered_at"] or offer["created_at"]

    def began_later(turn):
        request = store.get_conversation_turn(turn.get("turn_id"))
        return request is not None and request.created_at > datetime.fromisoformat(offered_at)

    return any(began_later(turn) or _has_option(_as_shown(store, conversation_id, turn), number)
               for turn in _events(store, conversation_id, "conversation.chat_turn", 8)
               if turn.get("turn_id") != offer["source_turn_id"] and str(turn.get("created_at") or "") > offered_at)


def _choices_were_shown(choices, reply):
    """Whether one numbered list in the delivered text has exactly these choices under these numbers."""
    from nullion.markdown_tables import markdown_numbered_groups

    def plain(text):
        text = str(text)
        return "".join(char for char in text if char.isalnum()) or "".join(text.split())

    def same(label, shown):
        # A line right below the last option belongs to it in Markdown, but it is not part of the label.
        rows = "\n".join(shown).splitlines()
        return plain(label) in {plain("\n".join(rows)), plain("\n".join(rows[:len(label.splitlines())]))}

    groups, _ = markdown_numbered_groups(str(reply or ""))
    return any(len(group) == len(choices) and all(
        str(number) in group and same(label, group[str(number)])
        for number, label in enumerate(choices, 1)) for group in groups)


def turn_choice_fields(presentation, reply):
    """One history format for a new or resumed request on any chat surface.

    A number must mean the option the person saw. When another text replaced the
    menu, its hidden choices are not saved and the number is read from that text.
    """
    from copy import deepcopy
    from nullion.redaction import redact_text

    if not isinstance(presentation, dict):
        return {}
    fields = {}
    choices = presentation.get("numbered_choices")
    if isinstance(choices, (list, tuple)):
        labels = [label for label in choices if isinstance(label, str)]
        shown = _choices_were_shown(labels, reply)
        if shown:
            fields["numbered_choices"] = [redact_text(label) for label in labels]
        settings = presentation.get("choice_settings")
        if shown and isinstance(settings, (list, tuple)) and len(settings) == len(labels):
            fields["choice_settings"] = deepcopy(list(settings))
            fields["choice_scope_is_plain"] = presentation.get("choice_scope_is_plain") is True
    pending = presentation.get("pending_request")
    if isinstance(pending, dict):
        fields["pending_request"] = deepcopy(pending)
        if isinstance(choices, (list, tuple)) and "numbered_choices" not in fields:
            # Their numbers belong to the menu nobody saw. A "1" for another list may never confirm a booking.
            for key in ("research_stop_option", "browser_confirmation"):
                fields["pending_request"].pop(key, None)
    if presentation.get("needs_input") is True:
        fields["needs_input"] = True
    return fields


def recorded_choice_label(question, option):
    choices = question.get("numbered_choices")
    if (isinstance(choices, (list, tuple)) and 1 <= option <= len(choices)
            and isinstance(label := choices[option - 1], str) and label.strip()):
        return label
    return None


def last_answer(store, conversation_id):
    """The last reply as the person got it, with its recorded menu."""
    latest = _events(store, conversation_id, "conversation.chat_turn", 1) if store is not None else ()
    return _as_shown(store, conversation_id, latest[-1]) if latest else {}


def accepted_words(message, answer, menu=()):
    """What a message takes from the last answer: the option behind its number, or else what was offered.

    Offered are the options of the recorded menu ("1 and 2", "both") and a question that ends the answer ("yes").
    Nothing else of an earlier answer was asked for, above all not the facts in a numbered result list.
    """
    from nullion.intent_router import _matching_numbered_options
    from nullion.markdown_tables import markdown_numbered_groups
    from nullion.turn_performance import without_performance

    answer = without_performance(str(answer or ""))
    selected, blocks, _ = _matching_numbered_options(message, answer)
    if menu and selected is not None:
        picked = recorded_choice_label({"numbered_choices": menu}, int(selected)) or ""
    else:
        picked = "\n".join(blocks[0][selected]) if len(blocks) == 1 else ""
    if picked:
        return picked
    last = markdown_numbered_groups(answer)[1].rpartition("\n")[2].strip()
    offer = last if last.rstrip("*_ )").endswith(("?", "\uff1f", "\u061f")) else ""
    return "\n".join(part for part in (*map(str, menu or ()), offer) if part)


def repeated_choice_card(store, conversation_id, parent_turn_id, message):
    """The card opened by the same number for the same menu, if it is open or running: (approval id, running).

    Another number, or a number for a newer menu, is a new choice. A bare number
    without a parent can only repeat the message right before it.
    """
    picked = str(message or "").strip()
    if store is None or not picked.isdecimal() or len(picked) > 2:
        return None, False
    rows = list(_events(store, conversation_id, "conversation.chat_turn", 16))
    if not parent_turn_id:
        rows = rows[-1:]
        parent_turn_id = rows[0].get("turn_id") if rows else None
    for row in reversed(rows):
        earlier = str(row.get("user_message") or "").strip()
        same_menu = (row.get("parent_turn_id") == parent_turn_id
                     or row.get("turn_id") == parent_turn_id and not row.get("numbered_choices"))
        if same_menu and earlier.isdecimal() and int(earlier) == int(picked):
            card_id, running = request_card(store, conversation_id, row.get("turn_id"))
            if card_id is not None:
                return card_id, running
    return None, False


def continue_once(store, conversation_id, turn, message, *, offered):
    """Note that this turn picked "Continue", so the same menu never starts its request a second time.

    None: this turn may go on. Else what the first pick brought: its saved turn, or an empty one while it is still at work.
    `offered` says that the message picks Continue from the menu of its parent turn. Without it, the same number again
    right after the continued request ended also counts, but only if that reply is finished and does not offer the number itself.
    Otherwise the number can answer what it asked.
    """
    picked = str(message or "").strip()
    if not picked.isdecimal() or len(picked) > 2:
        return None
    with _CONTINUED_LOCK:
        parent = turn.parent_turn_id
        if not offered and not parent:
            parent = next((row.get("turn_id") for row in _events(store, conversation_id, "conversation.chat_turn", 1)), None)
        marks = [row for row in _events(store, conversation_id, CONTINUED_EVENT, 50) if row.get("number") == int(picked)]
        mark = next((row for row in marks if row.get("menu_turn_id" if offered else "turn_id") == parent), None)
        if mark is None and not offered or mark is not None and mark.get("turn_id") == turn.turn_id:
            return None
        first = mark.get("first_turn_id") if mark else turn.turn_id
        reply = {}
        if mark is not None:
            rows = {row.get("turn_id"): row for row in _events(store, conversation_id, "conversation.chat_turn", 50)}
            before = rows.get(parent) or {}
            if not offered and (before.get("response_fulfilled") is not True or before.get("needs_input") or _has_option(before, picked)):
                return None
            reply = rows.get(first) or {}
        store.add_conversation_event({
            "event_type": CONTINUED_EVENT, "conversation_id": conversation_id, "turn_id": turn.turn_id, "number": int(picked),
            "menu_turn_id": mark.get("menu_turn_id") if mark else parent, "first_turn_id": first,
            "created_at": datetime.now(timezone.utc).isoformat()})
        return None if mark is None else reply


def tracking_choice_answer(store, conversation_id, turn, *, option=None, label=None):
    """What this reply settles in the tracking question its parent turn asked.

    Returns the question and its answer. No answer: the parent asked no such question,
    it was acted on already, or this message is not a reply to it. Empty: possibly
    answered in words. A number counts only when it picked its label from this very menu.
    """
    if store is None or not turn.parent_turn_id or turn.disposition not in (
            ConversationTurnDisposition.CONTINUE, ConversationTurnDisposition.REVISE):
        return None, None
    rows = list(_events(store, conversation_id, "conversation.chat_turn", 16))
    index = next((i for i in reversed(range(len(rows))) if rows[i].get("turn_id") == turn.parent_turn_id), None)
    if index is None:
        return None, None
    question = rows[index]
    settings, choices = question.get("choice_settings"), question.get("numbered_choices")
    if (not isinstance(settings, list) or not isinstance(choices, list) or len(settings) != len(choices)
            or not any(isinstance(row, dict) and row.get("tracking_mode") for row in settings)):
        return None, None
    linked = {turn.parent_turn_id}
    for row in rows[index + 1:]:
        if row.get("parent_turn_id") in linked:
            linked.add(row.get("turn_id"))
            if any(result.get("tool_name") in ("create_live_tracker", "create_cron") and result.get("status") == "completed"
                   for result in row.get("tool_results") or ()):
                return None, None
    if type(option) is not int or label is None:
        return question, {}
    if recorded_choice_label(question, option) != label:
        return None, None
    picked = settings[option - 1]
    return question, picked if isinstance(picked, dict) else {}


def selected_conversation_option(store, conversation_id, message):
    from .turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    question, option = conversation_choice_event(store, conversation_id, message)
    if question is None or not _has_option(question, str(option)):
        return None
    return TurnDispatchDecision(policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE,
        dependency_turn_ids=(question["turn_id"],), disposition=ConversationTurnDisposition.CONTINUE,
        reason="numbered_conversation_choice")


def record_dispatch_choice(store, conversation_id, question_turn_id, message, decision, *, beside=()):
    if store is None:
        return
    store.add_conversation_event({
        "event_type": CHOICE_EVENT, "conversation_id": conversation_id,
        "turn_id": question_turn_id, "status": "pending", "original_message": message, "beside": list(beside),
        "targets": [list(row) for row in decision.clarification_targets],
        "effect": decision.clarification_effect.value,
        "model_effect": decision.model_effect,
        "model_confidence": decision.model_confidence,
        "question": dispatch_choice_question(decision),
        "valid_until": (datetime.now(timezone.utc) + timedelta(hours=24)).isoformat(),
        "created_at": datetime.now(timezone.utc).isoformat(),
    })


def selected_dispatch_choice(store, conversation_id, message, reply_context=None):
    from .chat_text import strip_emoji_characters
    from .turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    if store is None:
        return None
    rows = _events(store, conversation_id, CHOICE_EVENT, 1)
    if not rows or rows[-1].get("status") != "pending":
        return None
    try:
        pending = _PendingDispatchChoice.model_validate(rows[-1])
    except ValidationError:
        return None
    if pending.valid_until <= datetime.now(timezone.utc):
        return None
    # An explicit reply to another message must never consume this question.
    context = reply_context or {}
    anchored = (str(context.get("reply_to_turn_id") or "") == pending.turn_id
        or bool(context.get("reply_to_text")
                # The quoted message carries the accent that the saved question does not have.
                and strip_emoji_characters(context["reply_to_text"]) == strip_emoji_characters(pending.question)))
    if context and not anchored:
        return None
    selected = str(message or "").strip()
    if not selected.isdecimal() or len(selected) > 2:
        return None
    targets = pending.targets
    option = int(selected)
    base = TurnDispatchDecision(policy=TurnDispatchPolicy.PARALLEL,
        reason="ambiguous_dispatch_target", clarification_targets=targets,
        clarification_effect=pending.effect,
        resolved_message=pending.original_message)
    latest = _events(store, conversation_id, "conversation.chat_turn", 1)
    if not anchored and (not latest or latest[-1].get("turn_id") != pending.turn_id):
        # An older concurrent task can finish after this menu was delivered.
        # Only the independent option can proceed without touching an older
        # task. A newer request or a competing choice still needs clarification.
        question = store.get_conversation_turn(pending.turn_id)
        completed = store.get_conversation_turn(latest[-1].get("turn_id")) if latest else None
        if question is None or completed is None or (
                completed.turn_id not in pending.beside and completed.created_at >= question.created_at):
            return None
        if option != len(targets) + 1:
            return base
        # The recorded dispatch menu owns numeric replies ahead of an
        # ordinary numbered list in a late answer. Only typed choices compete.
        recorded = _events(store, conversation_id, "conversation.turn_recorded", 1)
        if (
            not recorded or recorded[-1].get("turn_id") != pending.turn_id
            or latest[-1].get("pending_request") or latest[-1].get("numbered_choices")
        ):
            return base
    if not 1 <= option <= len(targets) + 1:
        return base
    dependencies = () if option == len(targets) + 1 else (targets[option - 1][0],)
    if dependencies and not _eligible(store, conversation_id, dependencies[0]):
        remaining = tuple(row for row in targets if _eligible(store, conversation_id, row[0]))
        return replace(base, clarification_targets=remaining, reason="dispatch_target_unavailable")
    effect = pending.effect
    decision = TurnDispatchDecision(
        policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE if dependencies else TurnDispatchPolicy.PARALLEL,
        dependency_turn_ids=dependencies,
        disposition=effect if dependencies else ConversationTurnDisposition.INDEPENDENT,
        reason="numbered_dispatch_choice", resolved_message=pending.original_message)
    store.add_conversation_event({**rows[-1], "status": "selected", "selected_option": option,
        "created_at": datetime.now(timezone.utc).isoformat()})
    return decision


def dispatch_choice_question(decision):
    if decision.reason not in {"ambiguous_dispatch_target", "dispatch_target_unavailable"}:
        return None
    lines = ["Which request is this message for? Reply with a number:"]
    if decision.reason == "dispatch_target_unavailable":
        lines.insert(0, "That request is no longer available. Please choose another target.")
    for index, (_, text) in enumerate(decision.clarification_targets, 1):
        summary = " ".join(str(text).split())
        lines.append(f"{index}. {summary[:157] + '…' if len(summary) > 160 else summary}")
    lines.append(f"{len(decision.clarification_targets) + 1}. A separate request.")
    return "\n".join(lines)
