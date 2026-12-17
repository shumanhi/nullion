"""Durable target choices for unanchored concurrent follow-ups.

Only a structured dispatch decision can open this menu. Numeric replies are UI
selections, not natural-language intent classification. No task is changed until
the selected conversation/turn has been revalidated.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

from pydantic import AwareDatetime, BaseModel, StrictStr, ValidationError

from .conversation_runtime import ConversationTurnDisposition


CHOICE_EVENT = "conversation.dispatch_choice"


class _PendingDispatchChoice(BaseModel):
    turn_id: StrictStr
    original_message: StrictStr
    question: StrictStr | None = None
    targets: tuple[tuple[StrictStr, StrictStr], ...]
    effect: ConversationTurnDisposition = ConversationTurnDisposition.CONTINUE
    valid_until: AwareDatetime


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


def dispatch_candidates(store, conversation_id, active_ids, active_texts):
    """Include the current conversation alongside genuinely active requests.

    Historical requests are available to recall, but are not all candidates
    merely because they happen to be among the last few messages.
    """
    if store is None or not callable(getattr(store, "get_conversation_turn", None)):
        return active_ids, active_texts

    ids, texts = list(active_ids), list(active_texts)
    active_branches = {turn.branch_id for identity in ids if (turn := store.get_conversation_turn(identity))}
    for turn, _ in _recent_requests(store, conversation_id, 8):
        if turn.branch_id not in active_branches:
            ids.append(turn.turn_id)
            texts.append(_request_label(store, turn))
            break
    return tuple(ids), tuple(texts)


def _recent_requests(store, conversation_id, limit):
    """Newest first, excluding dispatch menus, reset history and retired branches."""
    for event in reversed(_events(store, conversation_id, "conversation.chat_turn", limit)):
        identity = event.get("turn_id")
        if identity and _eligible(store, conversation_id, identity):
            turn = store.get_conversation_turn(identity)
            if turn.disposition_reason not in {"dispatch_target_clarification", "dispatch:dispatch_target_clarification"}:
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

    reads = {"browser_run_task", "browser_read_pages", "browser_extract_text", "browser_extract_items",
             "browser_extract_detail"}
    recent = list(_recent_requests(store, conversation_id, 6))
    browser_ids = {turn.turn_id for turn, event in recent
                   if any(isinstance(row, dict) and row.get("status") == "completed" and row.get("tool_name") in reads
                          for row in event.get("tool_results") or ())}
    if not browser_ids:
        return (), ()
    latest = {}
    sources = set()
    workspace_id = workspace_id_for_principal(conversation_id)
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
        contexts.append({"is_running": identity in active_ids,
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
    return (question, int(numeric)) if identity and _eligible(store, conversation_id, identity) else (None, 0)


def turn_choice_fields(presentation):
    """One history format for a new or resumed request on any chat surface."""
    from copy import deepcopy
    from nullion.redaction import redact_text

    if not isinstance(presentation, dict):
        return {}
    fields = {}
    choices = presentation.get("numbered_choices")
    if isinstance(choices, (list, tuple)):
        fields["numbered_choices"] = [redact_text(label) for label in choices if isinstance(label, str)]
    pending = presentation.get("pending_request")
    if isinstance(pending, dict):
        fields["pending_request"] = deepcopy(pending)
    if presentation.get("needs_input") is True:
        fields["needs_input"] = True
    return fields


def recorded_choice_label(question, option):
    choices = question.get("numbered_choices")
    if (isinstance(choices, (list, tuple)) and 1 <= option <= len(choices)
            and isinstance(label := choices[option - 1], str) and label.strip()):
        return label
    return None


def selected_conversation_option(store, conversation_id, message):
    from .intent_router import has_unambiguous_numbered_selection
    from .turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    question, option = conversation_choice_event(store, conversation_id, message)
    if question is None:
        return None
    if "numbered_choices" in question:
        if recorded_choice_label(question, option) is None:
            return None
    elif not has_unambiguous_numbered_selection(message, question.get("assistant_reply")):
        return None
    return TurnDispatchDecision(policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE,
        dependency_turn_ids=(question["turn_id"],), disposition=ConversationTurnDisposition.CONTINUE,
        reason="numbered_conversation_choice")


def record_dispatch_choice(store, conversation_id, question_turn_id, message, decision):
    if store is None:
        return
    store.add_conversation_event({
        "event_type": CHOICE_EVENT, "conversation_id": conversation_id,
        "turn_id": question_turn_id, "status": "pending", "original_message": message,
        "targets": [list(row) for row in decision.clarification_targets],
        "effect": decision.clarification_effect.value,
        "question": dispatch_choice_question(decision),
        "valid_until": (datetime.now(timezone.utc) + timedelta(hours=24)).isoformat(),
        "created_at": datetime.now(timezone.utc).isoformat(),
    })


def selected_dispatch_choice(store, conversation_id, message, reply_context=None):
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
        or bool(context.get("reply_to_text") and context["reply_to_text"] == pending.question))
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
        # Its late result is not a new user choice or a new request. Re-show
        # the menu rather than letting the number enter that task's context.
        question = store.get_conversation_turn(pending.turn_id)
        completed = store.get_conversation_turn(latest[-1].get("turn_id")) if latest else None
        if question is not None and completed is not None and completed.created_at < question.created_at:
            return base
        return None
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
