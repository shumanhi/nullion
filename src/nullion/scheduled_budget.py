"""Durable, permission-preserving budget approvals for one scheduled execution."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import asdict, dataclass
import json
import logging

from nullion.agent_turn_limits import (
    AGENT_TURN_LIMIT_EXTENSION_ACTION, AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
    chosen_multiplier_from_resume_token, max_iterations_from_resume_token,
    serialize_budget_result, restore_budget_result as restore_result,
)
from nullion.workflow_recovery import fingerprint

logger = logging.getLogger(__name__)


def job_binding(job):
    # next_run advances independently of this execution; last_run identifies
    # the execution being continued, so a newer run invalidates its approval.
    from nullion.crons import CronJob, _job_schedule_timezone, _timezone_display_name
    normalized = CronJob.from_dict(job.to_dict()).to_dict()
    normalized['schedule_timezone'] = _timezone_display_name(_job_schedule_timezone(job))
    return fingerprint({k: v for k, v in normalized.items() if k not in {'next_run', 'last_result'}})


def is_scheduled_budget_turn(turn):
    token = getattr(turn, 'resume_token', None)
    return isinstance(token, dict) and isinstance(token.get('scheduled_execution'), dict)


def _open_cards(runtime, cron_id):
    from nullion.approvals import ApprovalStatus

    return [approval for approval in runtime.store.list_approval_requests()
            if approval.status is ApprovalStatus.PENDING and (approval.context or {}).get('execution_scope') == 'scheduled_run'
            and approval.context.get('cron_id') == cron_id]


def _close_older_cards(runtime, cron_id, *, keep=None):
    """A newer run replaces the older card of the same job. That one could not be used anymore."""
    from dataclasses import replace
    from nullion.approvals import ApprovalStatus

    for approval in _open_cards(runtime, cron_id):
        if approval.approval_id != keep:
            runtime.store.add_approval_request(replace(approval, status=ApprovalStatus.DENIED,
                                                       decision_reason='A newer run of this task replaced this card.'))
            runtime.store.remove_suspended_turn(approval.approval_id)


def store_scheduled_budget_approval(runtime, *, job, original_job_binding, conversation_id,
        result, max_iterations, flow_context, connector_scope, tool_names, artifacts=(),
        agent_conversation_id=None, limit=None, message_state='sent'):
    if not result.messages_snapshot or not getattr(runtime, 'checkpoint_path', None):
        return None
    checkpoint = {'version': 1, 'job': job.to_dict(), 'job_binding': original_job_binding,
        'conversation_id': conversation_id, 'flow_context': flow_context,
        'agent_conversation_id': agent_conversation_id or conversation_id,
        'connector_scope': asdict(connector_scope), 'tool_names': list(tool_names),
        'snapshot_binding': fingerprint(result.messages_snapshot),
        'result': serialize_budget_result(result, artifacts), **({'limit': limit} if limit else {})}
    checkpoint = json.loads(json.dumps(checkpoint, ensure_ascii=False))
    from nullion.agent_turn_limits import store_budget_approval
    # A card the person already has stays the only one. It continues from the newest progress.
    shown = next((card.approval_id for card in _open_cards(runtime, job.id) if card.context.get('card_shown')), None)
    _close_older_cards(runtime, job.id, keep=shown)
    return store_budget_approval(runtime, conversation_id=conversation_id,
        chat_id=conversation_id.partition(':')[2] if conversation_id.startswith('telegram:') else None,
        message=job.task, messages_snapshot=result.messages_snapshot, current_max_iterations=max_iterations,
        tool_result_count=len(result.tool_results), requested_extensions=tuple(result.required_artifact_extensions),
        context={'scheduled_checkpoint_binding': fingerprint(checkpoint), 'cron_id': job.id,
            'scheduled_task_name': job.name, 'execution_scope': 'scheduled_run',
            'one_portion': True, 'message_state': message_state, 'reached_limit': (limit or {}).get('reason'),
            **({'card_shown': True} if shown else {})},
        resume_state={'scheduled_execution': checkpoint}, approval_id=shown)


@dataclass(frozen=True)
class ContinuationCard:
    """Doctor's card for one run that ended at a limit. A job has at most one open card."""
    runtime: object
    cron_id: str
    save: Callable[[str], str | None]
    open_parts: tuple[str, ...] = ()

    def was_shown(self, approval_id):
        return bool(self.runtime.store.get_approval_request(approval_id).context.get('card_shown'))

    def mark_shown(self, approval_id):
        from dataclasses import replace

        card = next((row for row in _open_cards(self.runtime, self.cron_id) if row.approval_id == approval_id), None)
        if card is not None:
            self.runtime.store.add_approval_request(replace(card, context={**card.context, 'card_shown': True}))
            self.runtime.checkpoint()

    def withdraw(self):
        """The run's own message is out, so nothing is left to ask, also not by an older card."""
        if _open_cards(self.runtime, self.cron_id):
            _close_older_cards(self.runtime, self.cron_id)
            self.runtime.checkpoint()


@dataclass(frozen=True)
class ScheduledBudgetResume:
    checkpoint: dict
    snapshot: list
    max_iterations: int
    approval_id: str | None = None
    portions: int = 1


def add_portions(result, limit, portions):
    """Let a continued run read and spend on from where it stopped."""
    from nullion.research_budget import approved_research_usage

    if limit:
        result.work_usage = approved_research_usage(result.work_usage, limit, portions)
    return result


def _current_job(runtime, cron_id):
    from nullion.sqlite_connections import sqlite_connection
    from nullion.crons import CronJob, _CRON_COLLECTION, _payload_is_deleted
    with sqlite_connection(str(runtime.checkpoint_path), timeout=10) as conn:
        row = conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',
                           (_CRON_COLLECTION, cron_id)).fetchone()
    if not row or _payload_is_deleted(row[0]):
        return None
    return CronJob.from_dict(json.loads(row[0]))


def resume_scheduled_budget_approval(runtime, suspended, *, background=False, return_result=False,
        cancellation_checker=None, _claim_owned=False):
    """Return an error reply, or None when the owning delivery flow handled it.

    Both Web and messaging approvals enter here before generic chat resume.
    The scheduled delivery graph owns the final report, not this adapter.
    """
    from nullion.approval_resume import approval_resume_claimed, claim_approval_resume, end_request
    from nullion.cron_scheduler_state import checkpoint_run_outcome, execution_lease, execution_result_label
    approval = runtime.store.get_approval_request(suspended.approval_id)
    if not _claim_owned and approval_resume_claimed(runtime, suspended.approval_id):
        return None
    token = suspended.resume_token or {}
    checkpoint = token.get('scheduled_execution')
    if (not approval or approval.status.value != 'approved'
            or approval.action != AGENT_TURN_LIMIT_EXTENSION_ACTION
            or approval.request_kind != AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
            or not chosen_multiplier_from_resume_token(token)
            or not isinstance(checkpoint, dict)):
        return 'This scheduled continuation has not been approved.'
    if (approval.requested_by != suspended.conversation_id
            or checkpoint.get('conversation_id') != suspended.conversation_id
            or fingerprint(checkpoint) != approval.context.get('scheduled_checkpoint_binding')
            or fingerprint(suspended.messages_snapshot) != checkpoint.get('snapshot_binding')
            or max_iterations_from_resume_token(token) != approval.context.get('approved_max_iterations')
            or runtime.store.get_suspended_turn(suspended.approval_id) is None):
        return 'The saved continuation changed. Run the scheduled task again to create a new request.'
    runner = getattr(runtime, 'scheduled_budget_runner', None)
    if not callable(runner):
        return 'The saved continuation is unavailable in this runtime. Open its original app to resume it.'
    job = _current_job(runtime, checkpoint['job']['id'])
    if job is None or job_binding(job) != checkpoint['job_binding']:
        return 'This task changed or a newer run replaced it. The older continuation was not started.'
    if background:
        from nullion.cron_scheduler_state import leases
        if job.id in leases(runtime.checkpoint_path):
            return 'This scheduled task is already running. Its saved continuation was not started.'
        if not claim_approval_resume(runtime, approval.approval_id):
            return None
        def execute(cancellation_checker=None):
            try:
                result = resume_scheduled_budget_approval(runtime, suspended, return_result=True,
                    cancellation_checker=cancellation_checker, _claim_owned=True)
            finally:
                end_request(runtime, approval.approval_id)
            if isinstance(result, dict):
                return result
            return {'cron_report_failed': True, 'cron_delivery_status': 'failed',
                'cron_failure_notice': True, 'response_fulfilled': False,
                'reason': 'scheduled_continuation_not_started', 'text': result or
                    'This continuation was already handled.'}
        runner(job, ScheduledBudgetResume(checkpoint, suspended.messages_snapshot or [],
            max_iterations_from_resume_token(token), approval.approval_id,
            chosen_multiplier_from_resume_token(token)), execution_callback=execute)
        return None
    with execution_lease(runtime.checkpoint_path, job.id) as acquired:
        if not acquired:
            return 'This scheduled task is already running. Its saved continuation was not started.'
        current = _current_job(runtime, job.id)
        if current is None or job_binding(current) != checkpoint['job_binding']:
            return 'This task changed. Its saved continuation was not started.'
        if not _claim_owned and not claim_approval_resume(runtime, approval.approval_id):
            return None
        snapshot = list(suspended.messages_snapshot or [])
        snapshot.append({'role': 'user', 'content': [{'type': 'text', 'text':
            'Runtime continuation: the user approved more execution budget for this saved scheduled request. '
            'Continue its unfinished work from the retained evidence. Do not restart completed source checks '
            'or repeat successful actions. The final report also keeps what was found before. This approval changes no source, action, or delivery permissions.'}]})
        continuation = ScheduledBudgetResume(checkpoint, snapshot,
            max_iterations_from_resume_token(token), portions=chosen_multiplier_from_resume_token(token))
        try:
            result = runner(job, continuation, **({'cancellation_checker': cancellation_checker} if cancellation_checker else {}))
        finally:
            runtime.store.remove_suspended_turn(approval.approval_id)  # The claim allowed this one run.
        if not return_result and not result.get("cron_web_publication_pending"):
            checkpoint_run_outcome(runtime.checkpoint_path, job, execution_result_label(result))
        # The resume claim committed before execution. Retiring the saved
        # turn is bookkeeping after the runner's delivery acknowledgement.
        from nullion.runtime_checkpoints import schedule_runtime_checkpoint
        schedule_runtime_checkpoint(runtime)
        if result.get('cron_delivery_failed') or result.get('cron_run_failed'):
            if return_result:
                return result
            return 'The scheduled continuation could not deliver its result. Its failure is recorded in the task history.'
    return result if return_result else None


def _deliver_continuation_status(job, origin, result, callbacks, *, approval_id=None):
    """Report a rejected approval resume to its bound chat, outside report delivery."""
    from nullion.cron_delivery import MESSAGING_CRON_DELIVERY_CHANNELS, _send_platform_delivery
    from nullion.delivery_acknowledgement import UnconfirmedDelivery

    channel, _, target = origin.partition(':')
    from nullion.users import parse_messaging_chat
    if (chat := parse_messaging_chat(origin)) is not None:
        target = chat.target_id
    if not target or (channel != 'web' and channel not in MESSAGING_CRON_DELIVERY_CHANNELS):
        return result
    result = {**result, 'cron_delivery_message_only': True}
    delivered = False
    try:
        if channel == 'web' and approval_id and callbacks.publish_web_delivery is not None:
            publication = callbacks.publish_web_delivery(job, origin, origin, result['text'], (),
                {**result, 'cron_continuation_approval_id': approval_id},
                run_id=f'scheduled-continuation-{approval_id}', run_label='Scheduled task', notice_only=True)
            delivered = publication == 'saved'
            if publication == 'deferred':
                result['cron_web_publication_pending'] = True
        elif channel == 'web':
            delivered = callbacks.save_web_delivery(job, origin, result['text'], (), result) is True
        else:
            delivered = _send_platform_delivery(callbacks.send_platform_delivery, job, channel,
                                                target, result['text'], exact_artifact_paths=())
    except UnconfirmedDelivery as error:
        delivered = error.notice_sent is True
        result['cron_delivery_progress'] = error.progress()
    except Exception:
        logger.warning('Could not deliver the scheduled continuation status', exc_info=True)
    result.update(cron_failure_notice_sent=delivered, cron_user_output_delivered=delivered)
    try:
        callbacks.record_event('cron.continuation.not_started', job, channel, origin if channel == 'web' else target,
                               origin, reason=result['reason'], notice_delivered=delivered)
    except Exception:
        logger.warning('Could not record the scheduled continuation status', exc_info=True)
    return result


def run_scheduled_continuation(job, continuation, *, callbacks, execution_callback=None, cancellation_checker=None):
    """One continuation dispatch path; adapters supply only delivery callbacks."""
    from nullion.cron_delivery import run_cron_delivery_workflow, start_manual_cron_background_delivery
    if execution_callback:
        origin = continuation.checkpoint['conversation_id']

        def execute_saved(cron_job, *, label, callbacks, cancellation_checker=None):
            result = execution_callback(cancellation_checker=cancellation_checker)
            if isinstance(result, dict) and result.get('reason') == 'scheduled_continuation_not_started':
                if cancellation_checker and cancellation_checker():
                    return {'cron_delivery_status': 'cancelled', 'cron_run_cancelled': True,
                            'cron_execution_not_started': True}
                return _deliver_continuation_status(cron_job, origin,
                    {**result, 'cron_execution_not_started': True}, callbacks, approval_id=continuation.approval_id)
            return result
        return start_manual_cron_background_delivery(job, label='Scheduled task', callbacks=callbacks,
            origin_conversation_id=origin,
            task_group_id='scheduled-budget-'+str(continuation.checkpoint['result']['turn_id']),
            workflow_runner=execute_saved, background_start_grace_seconds=0, record_outcome_before_execution=False)
    return run_cron_delivery_workflow(job, label='Scheduled task', callbacks=callbacks,
        cancellation_checker=cancellation_checker)
