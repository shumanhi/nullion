"""Go on with a request after its approval. One owner for every chat.

A chat checks who may answer the card, claims the approval once, and then only shows and stores what
this module returns. Whether the approved step runs, what follows it and when to stop is decided here.
A request is never started over, so nothing it already did can happen twice.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
import logging

from nullion.approvals import requires_exact_tool_review
from nullion.tools import ToolRegistry, ToolResult, ToolSideEffectClass

logger = logging.getLogger(__name__)

NOT_RUN = "The saved program could not be resumed. The approved action was not run."
NOT_RESTORED = "I couldn't restore the approved action. The action was not replayed."
UNSURE = "The approved action could not finish. Check its result before requesting it again."
ASK_AGAIN = "This was allowed, but I couldn't continue. Please ask again, or run the scheduled task again."
NOT_SAVED = ("I couldn't complete this within the current tool budget, and I couldn't save a continuation request. "
             "The task is still incomplete.")


@dataclass(slots=True)
class Continuation:
    """What became of the approved step and the rest of its request. Exactly one of the first three is set."""

    stopped: str | None = None
    receipt: ToolResult | None = None  # The approved call ended the request, or its exact send did.
    result: object | None = None
    request: str = ""
    principal_id: str = ""
    registry: ToolRegistry | None = None
    prior: list[ToolResult] = field(default_factory=list)  # Finished before the pause.
    known: tuple[ToolResult, ...] = ()  # What ran after the approval, also when the request then stopped.
    from_checkpoint: object | None = None  # The saved result that a paused limit went on from.
    recovered: bool = False  # The receipt is a send whose program was lost.
    waiting: bool = False  # The result asks the reader to choose.
    sent: ToolResult | None = None  # A job that only had to confirm this send.
    next_approval_id: str | None = None
    report: object | None = None
    saving: Callable[[], None] = lambda: None

    @property
    def tool_results(self) -> list[ToolResult]:
        return list(getattr(self.result, "tool_results", None) or ())


def continue_approved_request(runtime, held, approval, *, orchestrator, registry, conversation_id: str,
                              principal_id: str, source_turn_id: str | None, settings=None, activity_callback=None,
                              ready_model: Callable | None = None) -> Continuation:
    """Run the approved step once and finish its request. The caller owns the claim on this approval."""
    # The snapshot can end with a recovery hint in the user's role. Only the saved message is the request.
    out = Continuation(request=str(held.message or "").removeprefix("/chat ").strip(), principal_id=principal_id)
    try:
        _go_on(out, runtime, held, approval, orchestrator, registry, conversation_id=conversation_id,
               source_turn_id=source_turn_id, settings=settings, activity_callback=activity_callback, ready_model=ready_model)
    except Exception:
        logger.exception("Approved request could not finish (approval_id=%s)", held.approval_id)
        # The receipt of the approved call is an answer of its own. Reads can simply be asked for again.
        if out.receipt is None:
            out.result = None
            out.stopped = UNSURE if _may_have_changed(out, held, approval, out.registry or registry) else ASK_AGAIN
    if out.stopped:
        try:
            _settle_stopped(runtime.store, held, approval, out)
        except Exception:
            # The reader still has to learn that the result needs a check.
            logger.exception("Stopped request could not be settled (approval_id=%s)", held.approval_id)
    return out


def _settle_stopped(store, held, approval, out) -> None:
    """A stopped request ends its scheduled run and its task here, with what is known to have run."""
    from nullion import approval_resume as approvals

    report = approvals.scheduled_approval_report(approval, conversation_id=held.conversation_id,
                                                 tool_results=out.known, paused_rows=held.pending_tool_calls)
    if not approvals.settle_prepared_report(store, approval, report, conversation_id=held.conversation_id, fulfilled=False):
        if approvals.scheduled_email_flow(approval, held.conversation_id):
            # The approval is used, so nothing can send or settle this later. Without a receipt the send counts as unconfirmed.
            call_id = approval.context["approval_invocation_id"]
            approvals.settle_scheduled_action(store, approval, next(
                (row for row in out.known if row.invocation_id == call_id and row.tool_name == approval.resource),
                ToolResult(call_id, approval.resource, "failed", {}, error="approved_call_unavailable")))
        else:
            approvals.settle_unfinished_calendar_run(
                store, approval, conversation_id=held.conversation_id, tool_results=out.known)
    approvals.update_resumed_task_frame(store, held, needs_input=False, complete=False)


def _go_on(out, runtime, held, approval, orchestrator, registry, *, conversation_id, source_turn_id, settings,
           activity_callback, ready_model) -> None:
    from nullion import chat_operator as chat
    from nullion.agent_turn_limits import has_research_budget_checkpoint, is_bound_hard_limit
    from nullion.approval_resume import confirm_scheduled_send, scheduled_calendar_continuation, scheduled_calendar_flow
    from nullion.code_mode_sessions import checkpoint_reference
    from nullion.execution_outcome import stored_tool_results
    from nullion.request_progress import approval_resume_progress
    from nullion.tools import normalize_tool_status

    can_resume = callable(getattr(orchestrator, "resume_turn", None))
    saved_program = checkpoint_reference(held.pending_tool_calls)
    delegated = bool((approval.context or {}).get("delegated_resume"))
    if held.mission_id and not can_resume:
        out.stopped = "The saved task could not resume."
        return
    if (saved_program or delegated) and (not can_resume or not held.messages_snapshot and not saved_program):
        out.stopped = NOT_RUN
        return

    callbacks, out.saving = approval_resume_progress(activity_callback, registry)
    out.registry = registry = chat.with_personal_tools_after_a_yes(runtime, held, approval, registry, settings)
    out.prior = [row for row in stored_tool_results(held.pending_tool_calls)
                 if normalize_tool_status(row.status) == "completed"]
    going_on = chat.approved_continuation(runtime, held, tool_registry=registry, orchestrator=orchestrator)
    exact = (requires_exact_tool_review(approval) or scheduled_calendar_flow(approval, held.conversation_id) is not None)
    done = None
    if not going_on:
        done = chat.execute_approved_pending_tool_call(runtime, held, tool_registry=registry)
        if done is None and (exact or _changes_something(approval, registry)):
            # The model never repeats an approved change whose arguments are saved.
            done = chat.execute_approved_tool_call_from_approval_context(
                runtime, held.approval_id, tool_registry=registry, resume_claim_owned=True)
        if done is not None:
            out.known = (done,)
            if callbacks:
                callbacks["tool_result_callback"](done)
            going_on = scheduled_calendar_continuation(approval, held, done, orchestrator=orchestrator)
            if not going_on:
                out.receipt = done
                out.sent = confirm_scheduled_send(runtime, approval, conversation_id=conversation_id,
                                                  tool_results=[done], prior=out.prior)
                return
        elif exact:
            out.stopped = NOT_RESTORED
            return
    if not can_resume or not out.request:
        out.stopped = "The saved request could not resume." if done is None else UNSURE
        return
    if ready_model is not None:
        orchestrator = ready_model()
    limit = has_research_budget_checkpoint(held) or is_bound_hard_limit(approval, held)
    _finish(out, runtime, held, approval, orchestrator, going_on, done, limit, callbacks,
            conversation_id=conversation_id, source_turn_id=source_turn_id)


def _is_change(name, registry) -> bool:
    try:
        return registry.get_spec(name).side_effect_class is not ToolSideEffectClass.READ
    except (AttributeError, KeyError):
        return True


def _changes_something(approval, registry) -> bool:
    return approval.action == "use_tool" and _is_change(
        (approval.context or {}).get("tool_name") or approval.resource, registry)


def _may_have_changed(out, held, approval, registry) -> bool:
    """Whether asking again could repeat a change: by the approved call, before the pause or after it.

    Only reads that all have a receipt say no. A change that Nullion ran but could not record is not seen here.
    """
    from nullion.execution_outcome import stored_tool_results

    context = approval.context or {}
    before = (*stored_tool_results(held.pending_tool_calls), *(getattr(out.from_checkpoint, "tool_results", None) or ()))
    if context.get("delegated_resume") or held.group_id or not before and len(held.messages_snapshot or ()) > 1:
        return True  # What ran before this pause is not known here.
    names = {row.tool_name for row in (*before, *out.known)}
    if name := context.get("tool_name") or approval.action == "use_tool" and approval.resource:
        names.add(name)
    return not names or any(_is_change(name, registry) for name in names)


def _finish(out, runtime, held, approval, orchestrator, going_on, done, limit, callbacks, *,
            conversation_id, source_turn_id):
    """Resume the saved step loop, then settle what only its end can tell."""
    from nullion import agent_turn_limits as limits, approval_resume as approvals, chat_operator as chat
    from nullion.reminders import reminder_chat_context

    store, snapshot = runtime.store, held.messages_snapshot or [
        {"role": "user", "content": [{"type": "text", "text": out.request}]}]
    request, options = out.request, {}
    if limit:
        try:
            if limits.has_research_budget_checkpoint(held):
                out.from_checkpoint, out.registry, out.principal_id = limits.restore_research_budget_approval(
                    runtime, held, out.registry)
            else:
                out.from_checkpoint, out.registry, out.principal_id, request = limits.restore_hard_limit_approval(
                    runtime, held, out.registry)
        except (ValueError, TypeError, KeyError) as exc:
            logger.warning("Saved limit rejected (approval_id=%s): %s", held.approval_id, type(exc).__name__)
            out.stopped = "The saved request could not resume."
            return
        options = {"previous_result": out.from_checkpoint, "tool_flow_context": {"allow_research_budget_pause": True}}
    rounds = limits.max_iterations_from_resume_token(held.resume_token)
    resume = orchestrator.resume_turn
    if done is not None:
        resume = approvals.resume_after_calendar_change(resume, done)
    ran, show = [], callbacks.get("tool_result_callback")

    def keep(row):
        ran.append(row)
        if show is not None:
            show(row)

    try:
        with reminder_chat_context(conversation_id):
            result = resume(conversation_id=conversation_id, principal_id=out.principal_id, user_message=request,
                            messages_snapshot=snapshot, **going_on, tool_registry=out.registry, policy_store=store,
                            approval_store=store, max_iterations=rounds, **options,
                            **{**callbacks, "tool_result_callback": keep})
    except Exception:
        out.known = (*out.known, *ran)  # What ran before it broke off still counts.
        raise
    out.known = (*out.known, *result.tool_results)
    out.waiting = approvals.awaiting_choice(result)
    if not out.waiting and not result.suspended_for_approval:
        out.sent = approvals.confirm_scheduled_send(runtime, approval, conversation_id=conversation_id,
                                                    tool_results=result.tool_results, prior=out.prior)
    pause = {"conversation_id": conversation_id, "principal_id": out.principal_id, "message": held.message,
             "chat_id": held.chat_id, "request_id": held.request_id, "message_id": held.message_id}
    if out.sent is None and not out.waiting:
        limits.attach_research_budget_approval(runtime, result, current_max_iterations=rounds,
                                               conversation_turn_id=source_turn_id, **pause)
        lost_send = chat.recover_approved_scheduled_email(runtime, held, result, tool_registry=out.registry)
        if lost_send is not None:
            out.receipt, out.recovered, out.known = lost_send, True, (*out.known, lost_send)
            if callbacks:
                callbacks["tool_result_callback"](lost_send)
            out.sent = approvals.confirm_scheduled_send(runtime, approval, conversation_id=conversation_id,
                                                        tool_results=[lost_send], prior=out.prior)
            return
    out.result = result
    if result.suspended_for_approval:
        out.next_approval_id = result.approval_id
    elif out.sent is None and not out.waiting:
        if getattr(result, "reached_iteration_limit", False) and result.response_fulfilled is not True:
            out.next_approval_id = _ask_for_more(runtime, result, held, out, rounds, source_turn_id, snapshot, pause)
            if out.next_approval_id is None:
                out.result, out.stopped = None, NOT_SAVED
                return
        out.report = approvals.scheduled_approval_report(approval, conversation_id=conversation_id,
            tool_results=result.tool_results, paused_rows=held.pending_tool_calls)


def _ask_for_more(runtime, result, held, out, rounds, source_turn_id, snapshot, pause):
    from nullion.agent_turn_limits import default_agent_turn_max_iterations, store_hard_limit_approval

    try:
        return store_hard_limit_approval(runtime, result=result,
            messages_snapshot=getattr(result, "messages_snapshot", None) or snapshot,
            current_max_iterations=rounds or default_agent_turn_max_iterations(),
            tool_result_count=len(result.tool_results), requested_extensions=(),
            resume_state={"conversation_turn_id": source_turn_id} if source_turn_id else None, **pause)
    except Exception:
        logger.warning("Could not save the card to go on (approval_id=%s)", held.approval_id, exc_info=True)
        return None
