"""Doctor's scheduled-task policy, driven only by verified runtime facts."""
from __future__ import annotations
from dataclasses import dataclass
import hashlib
import json

STREAK_LIMIT = 12
FAILURE_STREAK_LIMIT = 3
# A job that runs at most once a day would stay broken for days, so each failed run of it is told.
DAILY_FAILURE_STREAK_LIMIT = 1
# An alert job is silent when all is well, so its first failed check must be told.
ALERT_FAILURE_STREAK_LIMIT = 1

@dataclass(frozen=True)
class CronNotice:
    kind: str
    episode: str
    message: str

# These are internal result-schema codes, never classifications of user prose.
ISSUES = {
    'model_timeout': 'The model/provider did not respond before the check timed out.',
    'empty_answer': 'The model returned an empty answer after reading the sources, so the result stayed unclear.',
    'source_unverified': 'The source evidence could not be verified.',
    'review_timeout': 'The final review timed out, so completion could not be confirmed.',
    'review_unavailable': 'The final review was unavailable, so completion could not be confirmed.',
    'delivery_failed': 'The result could not be delivered.',
    'file_not_created': 'The run did not create a required report file.',
    'file_not_verified': 'A report file was created, but the required attachments could not all be verified for delivery.',
    'file_stage_unknown': 'The required report files could not be confirmed for delivery.',
    'partial_delivered': 'The report was delivered. Some required work could not be confirmed.',
    'interrupted': 'The worker stopped before recording a completed result.',
    'incomplete': 'The check did not produce a verified, complete outcome. No more specific cause was recorded.',
}

def unread_sites_text(sites) -> str:
    """Name the websites a check could not read. Only their host names, as plain text and never as links."""
    names = [str(site)[:80] for site in sites if site]
    more = f' and {len(names) - 5} more' if len(names) > 5 else ''
    return f"The check could not read these websites: {', '.join(names[:5])}{more}. So it can't say whether something new is there."


def scheduled_check_summary(facts: dict, next_check: str) -> str:
    if facts.get('state') == 'running':
        return 'A check is in progress.'
    if not facts.get('next_check_at'):
        return 'The next check time is not available.'
    if facts.get('next_check_due'):
        return f'Check due since {next_check}.'
    return f'Next scheduled check: {next_check}.'


def cron_recovery_notice(*, label: str, outcome: str, completed_at: str) -> str:
    from nullion.chat_text import UserMessage, render_user_message

    result = {
        "no_match": "Nothing met the saved conditions.",
        "match": "A match met the saved conditions.",
    }.get(outcome)
    return render_user_message(UserMessage(
        kind="success",
        summary=f'"{label}" works again. Checked {completed_at}.' + (f" {result}" if result else ""),
    ))


def cron_notice(job, facts: dict, *, label: str, schedule: str, last_success: str, next_check: str) -> CronNotice | None:
    from nullion.chat_text import UserMessage, ReplySection, render_user_message
    if not job.enabled or facts.get('state') in {'waiting_for_approval','cancelled'}:
        return None
    limit = facts.get('doctor_streak_limit',STREAK_LIMIT)
    failed = int(facts.get('consecutive_failures',0))
    empty = int(facts.get('consecutive_no_matches',0))
    timing = scheduled_check_summary(facts, next_check)
    if (failed >= facts.get('doctor_failure_streak_limit', limit)
            and facts.get('last_delivery_succeeded') is not True and facts.get('state') != 'running'):
        each_run = facts.get('each_failure_told') is True
        kind='failure';episode=facts.get('last_attempt_at') if each_run else facts.get('failure_since')
        issue = facts.get('last_issue')
        review_unavailable = issue in {'review_timeout', 'review_unavailable'}
        summary = (f'"{label}" could not finish its last check.' if failed == 1 else
                   f'"{label}" sent no output in its last {failed} checks.')
        advice = ('The review needs a successful retry before completion can be confirmed. Source access may still have separate limitations.'
            if review_unavailable else
            '' if issue in {'partial_delivered', 'file_not_created', 'file_not_verified', 'file_stage_unknown'} else
            'No repair has been confirmed. Review its source access, permissions, and task settings if the problem continues.')
        if each_run or facts.get('state') == 'running' and not review_unavailable:
            advice = ''
        text=render_user_message(UserMessage(kind='error',
            summary=summary,
            sections=(ReplySection('Latest recorded problem', paragraphs=(
                unread_sites_text(facts['last_unread_sites']) if issue == 'source_unverified' and facts.get('last_unread_sites')
                else ISSUES.get(issue, ISSUES['incomplete']),)),),
            footer=f'Last successful check: {last_success}.\nThe task remains enabled. {timing}'
                + (f' {advice}' if advice else '')))
    elif (empty >= limit and facts.get('state') != 'running'
            and (getattr(job, 'artifact_delivery_options', {}) or {}).get('tracker_no_match_notifications') is True):
        kind='no_match';episode=facts.get('no_match_since')
        text=render_user_message(UserMessage(kind='update',
            summary=f'I checked "{label}" {empty} consecutive times successfully. No match met its saved conditions.',
            paragraphs=(f'The tracker is still active. Schedule: {schedule}.',),
            footer=f'Latest successful check: {last_success}. {timing}\n'
                'I will alert you when a verified match is found. This is one status notice for this streak.'))
    else:
        return None
    if not episode:
        return None
    return CronNotice(kind,str(episode),text)


UNSEEN_APPROVAL_CODE = 'cron_approval_unseen'


def report_unseen_approval(runtime, job, approval_id: str) -> None:
    """A job waits for an answer, but its question is not known to have reached anybody."""
    from dataclasses import asdict
    from nullion.doctor_actions import create_doctor_action

    identity = 'cron-approval-' + hashlib.sha256(approval_id.encode()).hexdigest()[:24]
    if runtime.store.get_doctor_action(identity) is not None:
        return
    record = asdict(create_doctor_action(action_id=identity, recommendation_code=UNSEEN_APPROVAL_CODE,
        summary=f'"{job.name}" is waiting for an answer.', severity='warning', owner='doctor',
        source_reason=f'approval_id={approval_id}'))
    record.update(action_type='review_scheduled_task', details={'cron_id': job.id, 'job_name': str(job.name),
        'workspace_id': job.workspace_id, 'approval_id': approval_id})
    runtime.store.add_doctor_action(record)
    runtime.checkpoint()


def _close_answered_approvals(runtime) -> bool:
    from nullion.approvals import ApprovalStatus

    changed = False
    for action in runtime.store.list_doctor_actions():
        if action.get('recommendation_code') != UNSEEN_APPROVAL_CODE or action.get('status') not in {'pending', 'in_progress'}:
            continue
        approval = runtime.store.get_approval_request(str((action.get('details') or {}).get('approval_id')))
        if approval is not None and approval.status is not ApprovalStatus.PENDING:
            runtime.cancel_doctor_action(action['action_id'], reason='The question was answered.')
            changed = True
    return changed


def sync_cron_doctor_action(runtime, job, facts: dict, notice: CronNotice | None, *, scope: str) -> None:
    """Persist one actionable Doctor incident and resolve it on verified success."""
    from nullion.doctor_actions import create_doctor_action
    from dataclasses import asdict
    changed=_close_answered_approvals(runtime)
    actions=runtime.store.list_doctor_actions()
    for action in actions:
        try:
            details=json.loads(action.get('source_reason') or '{}')
        except (ValueError,TypeError):
            details={}
        if not isinstance(details,dict):
            continue
        if (details.get('cron_id')==job.id and details.get('workspace_id')==job.workspace_id
                and action.get('status') in {'pending','in_progress'}):
            reason = ('The scheduled task or its Doctor monitoring was disabled.' if not job.enabled or not facts.get('notifications_enabled') else
                      'The scheduled task requirements or delivery route changed.' if details.get('cron_scope')!=scope else
                      'A later scheduled check completed successfully.' if facts.get('last_outcome') in {'match','no_match','succeeded'} else
                      'A later scheduled check delivered output.' if facts.get('last_delivery_succeeded') is True else None)
            if reason:
                runtime.cancel_doctor_action(action['action_id'],reason=reason)
                changed=True
    if notice and notice.kind=='failure':
        # A streak is one incident, also if each of its runs is told.
        episode=str(facts.get('failure_since') or notice.episode)
        identity='cron-'+hashlib.sha256((scope+episode).encode()).hexdigest()[:24]
        if runtime.store.get_doctor_action(identity) is None:
            record=asdict(create_doctor_action(action_id=identity,recommendation_code='cron_verification_failed',
                summary=notice.message,severity='warning',owner='doctor',source_reason=json.dumps({'cron_id':job.id,'cron_scope':scope,'workspace_id':job.workspace_id,'episode':episode})))
            record.update(action_type='review_scheduled_task',details={'cron_id':job.id,'cron_scope':scope,
                'workspace_id':job.workspace_id,'episode':episode,'consecutive_failures':facts['consecutive_failures']})
            runtime.store.add_doctor_action(record)
            changed=True
        saved=runtime.store.get_doctor_action(identity)
        if facts.get('failure_notice_lost') and not (saved.get('details') or {}).get('notice_lost'):
            runtime.store.update_doctor_action({**saved,'details':{**(saved.get('details') or {}),'notice_lost':True}})
            changed=True
    if changed:
        runtime.checkpoint()
