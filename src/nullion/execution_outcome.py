"""Platform-neutral execution outcome classification.

This module is intentionally deterministic and cheap. It turns already-known
runtime facts into a shared outcome contract without calling a model, scanning
large stores, or loading connector inventories on the hot path.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Iterable, Mapping


class ExecutionStatus(str, Enum):
    SUCCEEDED = "succeeded"
    PARTIALLY_SUCCEEDED = "partially_succeeded"
    NEEDS_USER_ACTION = "needs_user_action"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL_EXECUTION_STATUSES = frozenset(status.value for status in ExecutionStatus)


@dataclass(frozen=True, slots=True)
class ExecutionOutcome:
    status: ExecutionStatus
    requested_outcome: str = ""
    user_visible_message: str = ""
    tools_used: tuple[str, ...] = ()
    failed_tools: tuple[str, ...] = ()
    artifacts_created: tuple[str, ...] = ()
    artifacts_delivered: tuple[str, ...] = ()
    evidence: tuple[str, ...] = ()
    missing_requirements: tuple[str, ...] = ()
    failure_reason: str | None = None
    next_action: str | None = None
    execution_succeeded: bool = False
    delivery_succeeded: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "status": self.status.value,
            "requested_outcome": self.requested_outcome,
            "user_visible_message": self.user_visible_message,
            "tools_used": list(self.tools_used),
            "failed_tools": list(self.failed_tools),
            "artifacts_created": list(self.artifacts_created),
            "artifacts_delivered": list(self.artifacts_delivered),
            "evidence": list(self.evidence),
            "missing_requirements": list(self.missing_requirements),
            "failure_reason": self.failure_reason,
            "next_action": self.next_action,
            "execution_succeeded": self.execution_succeeded,
            "delivery_succeeded": self.delivery_succeeded,
        }


@dataclass(frozen=True, slots=True)
class ExecutionOutcomeEvaluation:
    reply: str
    satisfied: bool
    missing_requirements: tuple[str, ...] = ()
    outcome: ExecutionOutcome = field(default_factory=lambda: ExecutionOutcome(status=ExecutionStatus.FAILED))


@dataclass(frozen=True, slots=True)
class PreparedAnswer:
    """The composer's immutable result; review and transport do not reauthor it."""
    outcome: ExecutionOutcome
    binding: str
    receipt_count: int
    finalized: bool = False


def prepare_answer(request, text, tool_results, artifacts=(), *, complete=False, remaining_work=(), finalized=False):
    from nullion.workflow_reasoning import outcome_binding
    receipts = tuple(tool_results)
    return PreparedAnswer(ExecutionOutcome(
        status=ExecutionStatus.SUCCEEDED if complete else ExecutionStatus.PARTIALLY_SUCCEEDED,
        requested_outcome=request, user_visible_message=text,
        missing_requirements=tuple(remaining_work)),
        outcome_binding(request, {}, text, receipts, artifacts), len(receipts), finalized)


def prepared_answer_matches(answer, request, tool_results, artifacts=()):
    from nullion.workflow_reasoning import outcome_binding
    return isinstance(answer, PreparedAnswer) and answer.binding == outcome_binding(
        request, {}, answer.outcome.user_visible_message, tool_results, artifacts)


def owned_prepared_answer(result, request):
    """The exact composed answer may cross transports, not execution authority."""
    from nullion.workflow_recovery import result_value
    answer = result_value(result, 'prepared_answer')
    text = result_value(result, 'final_text', result_value(result, 'text'))
    return answer if (prepared_answer_matches(answer, request,
        result_value(result, 'tool_results', ()) or (), result_value(result, 'artifacts', ()) or ())
        and answer.outcome.user_visible_message == text) else None


def build_execution_outcome(
    *,
    requested_outcome: str = "",
    user_visible_message: str = "",
    tool_results: Iterable[object] | None = None,
    artifacts_created: Iterable[str] | None = None,
    artifacts_delivered: Iterable[str] | None = None,
    delivery_status: str | None = None,
    fulfillment_satisfied: bool | None = True,
    partial_fulfillment: bool = False,
    partial_reconnect_action: str | None = None,
    missing_requirements: Iterable[str] | None = None,
    cancelled: bool = False,
    suspended_for_approval: bool = False,
    reason: str | None = None,
    reviewed_execution=None,
) -> ExecutionOutcome:
    """Build a normalized terminal outcome from structured execution facts."""
    tools_used: list[str] = []
    failed_tools: list[str] = []
    evidence: list[str] = []
    needs_user_action_reason = ""
    independent_user_action_reason = ""
    account_reconnect_seen = False
    first_failure_reason = str(reason or "").strip()
    completed_tools = 0
    failed_or_denied_tools = 0
    from nullion.workflow_recovery import recovered_failure_ids, result_id
    results = list(tool_results or ())
    from nullion.execution_review_evidence import ExecutionReviewEvidence
    review = reviewed_execution if isinstance(reviewed_execution, ExecutionReviewEvidence) else None
    missing = tuple(str(item).strip() for item in (missing_requirements or ()) if str(item).strip())
    verified_complete = bool(review and review.complete and fulfillment_satisfied
        and not review.blocking_failure_ids and not missing and not partial_fulfillment)
    recovered = recovered_failure_ids(results)
    if fulfillment_satisfied is True and not missing and not partial_fulfillment:
        recovered |= {result_id(result) for result in results if _only_a_program_failed(result)}
    for result in results:
        tool_name = tool_result_name(result, allow_name=True)
        if tool_name:
            tools_used.append(tool_name)
        status = normalized_tool_result_status(result)
        if result_id(result) in recovered:
            evidence.append(f"tool_recovered:{tool_name}")
            continue
        output = tool_result_output(result)
        causal = review is None or _tool_identity(result) in review.blocking_failure_ids
        if isinstance(output, dict):
            user_action_reason = _user_action_reason_from_output(output)
            if user_action_reason and not verified_complete and causal:
                needs_user_action_reason = needs_user_action_reason or user_action_reason
                if account_reconnect_required(output):
                    account_reconnect_seen = True
                else:
                    independent_user_action_reason = independent_user_action_reason or user_action_reason
                first_failure_reason = first_failure_reason or user_action_reason
        if status == "completed":
            completed_tools += 1
            if tool_name:
                evidence.append(f"tool_completed:{tool_name}")
        elif status in {"failed", "denied"}:
            failed_or_denied_tools += int(not verified_complete and causal)
            if tool_name:
                failed_tools.append(tool_name)
                evidence.append(f"tool_{status}:{tool_name}")
            if not causal or verified_complete:
                continue
            if isinstance(output, dict) and output.get("connection_state") == "pending_or_failed":
                app_id = str(output.get("connector_app_id") or "connector").strip()
                needs_user_action_reason = f"{app_id} connection is pending or failed"
                first_failure_reason = first_failure_reason or needs_user_action_reason
            if not first_failure_reason:
                first_failure_reason = tool_result_error(result) or f"{tool_name or 'tool'} {status}"
            if isinstance(output, dict) and output.get("reason") == "missing_dependency":
                package = str(output.get("package") or output.get("dependency") or "dependency").strip()
                needs_user_action_reason = f"missing dependency: {package}"
                independent_user_action_reason = needs_user_action_reason
    created = _unique_paths(artifacts_created or ())
    delivered = _unique_paths(artifacts_delivered or ())
    if created:
        evidence.append(f"artifacts_created:{len(created)}")
    if delivered:
        evidence.append(f"artifacts_delivered:{len(delivered)}")

    normalized_delivery = str(delivery_status or "").strip().lower()
    has_visible_output = bool(str(user_visible_message or "").strip()) or bool(delivered)

    if cancelled:
        return _outcome(
            ExecutionStatus.CANCELLED,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=first_failure_reason or "cancelled",
            next_action=None,
            delivery_status=normalized_delivery,
        )

    if suspended_for_approval or normalized_delivery == "paused_for_approval":
        return _outcome(
            ExecutionStatus.NEEDS_USER_ACTION,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=first_failure_reason or "waiting for approval",
            next_action="Approve or deny the pending action.",
            delivery_status=normalized_delivery,
        )

    confirmed_partial_reconnect = (
        partial_reconnect_action if partial_fulfillment and has_visible_output
        and not independent_user_action_reason and normalized_delivery in {"sent", "saved"} else None
    )
    if needs_user_action_reason and not confirmed_partial_reconnect:
        if (partial_fulfillment and independent_user_action_reason
                and (account_reconnect_seen or partial_reconnect_action)):
            needs_user_action_reason = independent_user_action_reason
        return _outcome(
            ExecutionStatus.NEEDS_USER_ACTION,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=needs_user_action_reason,
            next_action=_next_action_for_user_action_reason(needs_user_action_reason),
            delivery_status=normalized_delivery,
        )

    if normalized_delivery in {"unknown", "partial"}:
        return _outcome(ExecutionStatus.PARTIALLY_SUCCEEDED, requested_outcome=requested_outcome,
            user_visible_message=user_visible_message, tools_used=tools_used, failed_tools=failed_tools,
            artifacts_created=created, artifacts_delivered=delivered, evidence=evidence,
            missing_requirements=missing, failure_reason="delivery acknowledgement unresolved",
            next_action="Check the destination before requesting a resend; automatic replay is stopped.",
            delivery_status=normalized_delivery)

    if normalized_delivery == "partial_success":
        return _outcome(
            ExecutionStatus.PARTIALLY_SUCCEEDED,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=first_failure_reason or "delivery partially failed",
            next_action="Review the delivered text and retry attachment delivery if needed.",
            delivery_status=normalized_delivery,
        )

    if normalized_delivery == "deferred":
        return _outcome(
            ExecutionStatus.PARTIALLY_SUCCEEDED,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=first_failure_reason,
            next_action="Wait for the background run to deliver its terminal result.",
            delivery_status=normalized_delivery,
        )

    if partial_fulfillment and normalized_delivery != "failed" and has_visible_output:
        return _outcome(
            ExecutionStatus.PARTIALLY_SUCCEEDED,
            requested_outcome=requested_outcome, user_visible_message=user_visible_message,
            tools_used=tools_used, failed_tools=failed_tools, artifacts_created=created,
            artifacts_delivered=delivered, evidence=evidence, missing_requirements=missing,
            failure_reason=first_failure_reason or _missing_reason(missing) or "required work remains incomplete",
            next_action=confirmed_partial_reconnect or "Review the partial report and complete its remaining checks.",
            delivery_status=normalized_delivery,
        )

    if (fulfillment_satisfied is None and normalized_delivery in {'sent','saved'}
            and has_visible_output and (completed_tools or created)
            and not failed_or_denied_tools and not first_failure_reason and not missing):
        # Delivered work with unknown semantic completion is neither a proved
        # full success nor a failed source check. Keep that distinction without
        # inventing a missing-work warning or a failure for Doctor to repeat.
        return _outcome(ExecutionStatus.PARTIALLY_SUCCEEDED,
            requested_outcome=requested_outcome, user_visible_message=user_visible_message,
            tools_used=tools_used, failed_tools=failed_tools, artifacts_created=created,
            artifacts_delivered=delivered, evidence=evidence, missing_requirements=(),
            failure_reason=None, next_action=None, delivery_status=normalized_delivery)

    if normalized_delivery == "failed" or not fulfillment_satisfied:
        return _outcome(
            ExecutionStatus.FAILED,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=first_failure_reason or _missing_reason(missing) or "execution was not fulfilled",
            next_action="Retry after fixing the reported blocker." if first_failure_reason or missing else None,
            delivery_status=normalized_delivery,
        )

    if failed_or_denied_tools and (completed_tools or has_visible_output or created):
        return _outcome(
            ExecutionStatus.PARTIALLY_SUCCEEDED,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=first_failure_reason,
            next_action="Review the partial result and retry the failed step if needed.",
            delivery_status=normalized_delivery,
        )

    if failed_or_denied_tools and not has_visible_output:
        return _outcome(
            ExecutionStatus.FAILED,
            requested_outcome=requested_outcome,
            user_visible_message=user_visible_message,
            tools_used=tools_used,
            failed_tools=failed_tools,
            artifacts_created=created,
            artifacts_delivered=delivered,
            evidence=evidence,
            missing_requirements=missing,
            failure_reason=first_failure_reason or "all attempted tools failed",
            next_action="Retry after fixing the reported blocker.",
            delivery_status=normalized_delivery,
        )

    return _outcome(
        ExecutionStatus.SUCCEEDED,
        requested_outcome=requested_outcome,
        user_visible_message=user_visible_message,
        tools_used=tools_used,
        failed_tools=failed_tools,
        artifacts_created=created,
        artifacts_delivered=delivered,
        evidence=evidence,
        missing_requirements=missing,
        failure_reason=None,
        next_action=None,
        delivery_status=normalized_delivery,
    )


# A mistake in the program itself, which the model corrects. After any other end, such as a limit or a
# lost session, work can be left over that no step names.
_CORRECTED_PROGRAM_REASONS = frozenset({"code_mode_python_error", "invalid_tool_arguments"})


def _only_a_program_failed(result):
    """A program of the model had a mistake, and every step it had started was a finished read.

    The request went on without it. When all of it was fulfilled, nothing of the result is missing.
    """
    if tool_result_name(result, allow_name=True) != "code_mode" or normalized_tool_result_status(result) != "failed":
        return False
    output = tool_result_output(result)
    steps = output.get("operations") if isinstance(output, dict) else None
    return (isinstance(steps, list) and output.get("reason") in _CORRECTED_PROGRAM_REASONS
            and output.get("execution_state") != "unknown" and not output.get("uncertain_write")
            and all(isinstance(step, Mapping) and step.get("operation_kind") == "read"
                    and normalize_tool_status(step.get("status")) == "completed" for step in steps))


def _tool_identity(result):
    return result.get('invocation_id') if isinstance(result, dict) else getattr(result, 'invocation_id', None)


def _outcome(
    status: ExecutionStatus,
    *,
    requested_outcome: str,
    user_visible_message: str,
    tools_used: list[str],
    failed_tools: list[str],
    artifacts_created: tuple[str, ...],
    artifacts_delivered: tuple[str, ...],
    evidence: list[str],
    missing_requirements: tuple[str, ...],
    failure_reason: str | None,
    next_action: str | None,
    delivery_status: str,
) -> ExecutionOutcome:
    delivery_succeeded = delivery_status not in {"unknown", "partial"} and (
        delivery_status in {"sent", "saved", "silent", "partial_success"} or bool(artifacts_delivered))
    execution_succeeded = status in {ExecutionStatus.SUCCEEDED, ExecutionStatus.PARTIALLY_SUCCEEDED}
    return ExecutionOutcome(
        status=status,
        requested_outcome=str(requested_outcome or "").strip(),
        user_visible_message=str(user_visible_message or "").strip(),
        tools_used=tuple(dict.fromkeys(tool for tool in tools_used if tool)),
        failed_tools=tuple(dict.fromkeys(tool for tool in failed_tools if tool)),
        artifacts_created=artifacts_created,
        artifacts_delivered=artifacts_delivered,
        evidence=tuple(dict.fromkeys(item for item in evidence if item)),
        missing_requirements=missing_requirements,
        failure_reason=failure_reason,
        next_action=next_action,
        execution_succeeded=execution_succeeded,
        delivery_succeeded=delivery_succeeded,
    )


_CANONICAL_TOOL_STATUSES = {
    "completed",
    "failed",
    "denied",
    "nonterminal",
    "unknown",
}
_COMPLETED_TOOL_STATUS_ALIASES = {"completed", "complete", "success", "succeeded", "ok", "done"}
_FAILED_TOOL_STATUS_ALIASES = {"failed", "failure", "error", "errored", "timeout", "timed_out", "partial"}
_DENIED_TOOL_STATUS_ALIASES = {"denied", "blocked", "approval_required", "capability_denied", "capability_not_granted"}
_NONTERMINAL_TOOL_STATUS_ALIASES = {"running", "pending", "started", "in_progress", "queued"}


def normalize_tool_status(status: str | None) -> str:
    if not isinstance(status, str):
        return "unknown"
    normalized = status.strip().lower()
    if not normalized:
        return "unknown"
    if normalized in _CANONICAL_TOOL_STATUSES:
        return normalized
    if normalized in _COMPLETED_TOOL_STATUS_ALIASES:
        return "completed"
    if normalized in _FAILED_TOOL_STATUS_ALIASES:
        return "failed"
    if normalized in _DENIED_TOOL_STATUS_ALIASES:
        return "denied"
    if normalized in _NONTERMINAL_TOOL_STATUS_ALIASES:
        return "nonterminal"
    return "unknown"


def _result_field(result, field):
    return result.get(field) if isinstance(result, Mapping) else getattr(result, field, None)


def unfinished_parts(result):
    """What a completed step reports it could not do. Empty when the whole step was done."""
    output = _result_field(result, "output")
    parts = output.get("not_done") if isinstance(output, Mapping) else None
    return tuple(parts) if isinstance(parts, (list, tuple)) else ()


SCHEDULER_CREATION_TOOLS = frozenset({"create_cron", "set_reminder"})


def scheduler_creation_label(values):
    """The name a job or reminder is known by, in a request or in its receipt."""
    values = values if isinstance(values, Mapping) else {}
    return " ".join(str(values.get("name") or values.get("text") or "").split())


def missing_scheduler_creations(outcomes, results):
    """How many jobs or reminders exist and how many the plan counted, when only some were created."""
    planned = sum(row.get("new_jobs", 0) for row in outcomes.values() if row["required"] and row["kind"] == "action")
    created = len({_result_field(row, "invocation_id") for row in results or ()
                   if _result_field(row, "tool_name") in SCHEDULER_CREATION_TOOLS
                   and normalize_tool_status(_result_field(row, "status")) == "completed"})
    return (created, planned) if 0 < created < planned else None


def uncreated_scheduler_names(results):
    """Names of a further job or reminder that was refused and not created later in the same turn."""
    created, refused = set(), {}
    for row in results or ():
        tool, output = _result_field(row, "tool_name"), _result_field(row, "output")
        if tool not in SCHEDULER_CREATION_TOOLS or not isinstance(output, Mapping):
            continue
        if normalize_tool_status(_result_field(row, "status")) == "completed":
            created.add(scheduler_creation_label(output).casefold())
        # A job and a reminder for the same wish are alternatives. Only a second one of the same kind is missing.
        elif output.get("existing_scheduler_creation_tool") == tool and (name := output.get("requested_name")):
            refused[name.casefold()] = name
    return [name for key, name in refused.items() if key not in created]


def tool_output_failed(output):
    """A completed transport may carry a failed or denied tool operation."""
    return (normalize_tool_status(_result_field(output, "status")) in {"failed", "denied"}
            or bool(_result_field(output, "error")))


def latest_invocation_receipts(rows):
    """A resumed tool keeps its invocation ID. A completion supersedes its earlier pause."""
    receipts = {}
    for index, row in enumerate(rows or ()):
        key = _result_field(row, "invocation_id")
        name = _result_field(row, "tool_name")
        identity = (name, key) if isinstance(name, str) and isinstance(key, str) and key else index
        receipts[identity] = row
    return list(receipts.values())


def stored_tool_results(raw_results: object) -> list[object]:
    if not isinstance(raw_results, (tuple, list)):
        return []
    from nullion.tools import ToolResult

    results: list[object] = []
    for item in raw_results:
        if isinstance(item, ToolResult):
            results.append(item)
            continue
        if not isinstance(item, Mapping):
            continue
        output = item.get("output")
        results.append(
            ToolResult(
                str(item.get("invocation_id") or ""),
                str(item.get("tool_name") or item.get("name") or ""),
                str(item.get("status") or ""),
                output if isinstance(output, dict) else {},
                str(item.get("error")) if item.get("error") is not None else None,
                recovered_by=tuple(item.get("recovered_by") or ()),
                response_requirements=item.get("response_requirements") if isinstance(item.get("response_requirements"), dict) else None,
            )
        )
    return results


def tool_result_name(result: object, *, allow_name=False) -> str:
    value = _result_field(result, "tool_name")
    if allow_name and not value:
        value = _result_field(result, "name")
    return str(value or "").strip()


def tool_result_status(result: object) -> str:
    return str(_result_field(result, "status") or "").strip().lower()


def normalized_tool_result_status(result: object) -> str:
    return normalize_tool_status(tool_result_status(result))


def tool_result_output(result: object) -> Mapping[str, object]:
    output = _result_field(result, "output")
    return output if isinstance(output, Mapping) else {}


def tool_result_error(result: object) -> str:
    return str(_result_field(result, "error") or "").strip()


def account_reconnect_required(output: dict[object, object]) -> bool:
    return output.get("connection_state") == "pending_or_failed" or bool(
        output.get("terminal_user_action_required")
        and str(output.get("reason") or "").strip() == "account_connection_reconnect_required"
    )


def _user_action_reason_from_output(output: dict[object, object]) -> str:
    if account_reconnect_required(output):
        app_id = str(output.get("connector_app_id") or output.get("app") or "connector").strip()
        return f"{app_id} connection is pending or failed"
    if output.get("terminal_user_action_required"):
        result_text = str(output.get("result_text") or output.get("next_step") or "").strip()
        if result_text:
            return result_text
        return "user action required"
    return ""


def _unique_paths(paths: Iterable[str]) -> tuple[str, ...]:
    values: list[str] = []
    for path in paths:
        text = str(path or "").strip()
        if not text:
            continue
        try:
            text = str(Path(text).expanduser())
        except (OSError, RuntimeError, ValueError):
            pass
        if text not in values:
            values.append(text)
    return tuple(values)


def _missing_reason(missing_requirements: tuple[str, ...]) -> str | None:
    if not missing_requirements:
        return None
    return "missing requirement: " + "; ".join(missing_requirements)


def _next_action_for_user_action_reason(reason: str) -> str:
    if "connection is pending or failed" in reason:
        return "Reconnect the account, then retry the task."
    if reason.startswith("missing dependency:"):
        return "Install or approve the missing dependency, then retry the task."
    return "Complete the required user action, then retry the task."


__all__ = [
    "ExecutionOutcome",
    "ExecutionOutcomeEvaluation",
    "ExecutionStatus",
    "TERMINAL_EXECUTION_STATUSES",
    "account_reconnect_required",
    "build_execution_outcome",
]
