from __future__ import annotations

from nullion.execution_outcome import ExecutionStatus, build_execution_outcome
from nullion.response_fulfillment_contract import evaluate_response_execution_outcome
from nullion.tools import ToolResult
import pytest


class EmptyStore:
    def get_active_task_frame_id(self, conversation_id: str):  # noqa: ARG002
        return None


@pytest.mark.parametrize('effect,source_only,required,replaced',[
    ('write',False,False,True),('account_write',False,False,False),
    ('write',True,False,False),('write',False,True,False),
])
def test_verified_alternative_file_does_not_keep_an_optional_producer_billing_blocker(tmp_path,effect,source_only,required,replaced):
    from PIL import Image
    from nullion.tools import ToolRegistry,ToolSpec,ToolSideEffectClass,ToolRiskLevel,ToolInvocation
    output=tmp_path/'verified.png';Image.new('RGB',(20,20),'navy').save(output)
    registry=ToolRegistry()
    registry.register(ToolSpec('producer','File producer',ToolRiskLevel.LOW,ToolSideEffectClass(effect),False,5,
        produced_artifact_extensions=('.png',),source_artifact_only=source_only),
        lambda inv:ToolResult(inv.invocation_id,inv.tool_name,'failed',
            {'failure_scope':'tool','terminal_user_action_required':True,'http_status_code':402},
            response_requirements={'_native_unavailable_file_producer_formats':['.png']}))
    failed=registry.invoke(ToolInvocation('unavailable','producer','member',{}))
    completed=ToolResult('actual-render','file_write','completed',{'path':str(output)})
    result=evaluate_response_execution_outcome(store=EmptyStore(),conversation_id='web:replacement',
        user_message='図 .png',reply='Created the image.',tool_results=[failed,completed],
        artifact_paths=[str(output)],artifact_roots=(tmp_path,),required_attachment_extensions=('.png',),
        required_tool_names=('producer',) if required else (),delivery_status='saved')
    assert bool(failed.recovered_by) is replaced
    assert (result.outcome.status is ExecutionStatus.SUCCEEDED) is replaced
    if replaced:assert result.reply=='Created the image.' and result.satisfied
    else:assert result.outcome.status is ExecutionStatus.NEEDS_USER_ACTION


def test_unrelated_completed_tool_cannot_retire_a_file_producer_blocker(tmp_path):
    from PIL import Image
    output=tmp_path/'unrelated.png';Image.new('RGB',(10,10),'navy').save(output)
    failed=ToolResult('unavailable','producer','failed',{'failure_scope':'tool','terminal_user_action_required':True},
        response_requirements={'_native_unavailable_file_producer_formats':['.png']})
    completed=ToolResult('read-source','web_fetch','completed',{'text':'Read a source.'})
    result=evaluate_response_execution_outcome(store=EmptyStore(),conversation_id='web:unrelated',user_message='図 .png',
        reply='Created the image.',tool_results=[failed,completed],artifact_paths=[str(output)],artifact_roots=(tmp_path,),
        required_attachment_extensions=('.png',),delivery_status='saved')
    assert not failed.recovered_by and result.outcome.status is ExecutionStatus.NEEDS_USER_ACTION


def test_execution_outcome_marks_connector_reauth_as_user_action() -> None:
    result = ToolResult(
        "tool-1",
        "connector_request",
        "failed",
        {"connection_state": "pending_or_failed", "connector_app_id": "google-mail"},
        "google-mail connection is pending or failed",
    )

    outcome = build_execution_outcome(
        requested_outcome="check email",
        tool_results=[result],
        fulfillment_satisfied=False,
    )

    assert outcome.status is ExecutionStatus.NEEDS_USER_ACTION
    assert outcome.failure_reason == "google-mail connection is pending or failed"
    assert outcome.next_action == "Reconnect the account, then retry the task."
    assert outcome.execution_succeeded is False



@pytest.mark.parametrize(('delivery_status', 'approval_required', 'expected_status'), [
    ('sent', False, ExecutionStatus.PARTIALLY_SUCCEEDED),
    ('saved', False, ExecutionStatus.PARTIALLY_SUCCEEDED),
    ('failed', False, ExecutionStatus.NEEDS_USER_ACTION),
    ('unknown', False, ExecutionStatus.NEEDS_USER_ACTION),
    ('sent', True, ExecutionStatus.NEEDS_USER_ACTION),
])
def test_partial_reconnect_requires_confirmed_delivery_and_respects_approval(
        delivery_status, approval_required, expected_status):
    result = ToolResult('blocked', 'email_read', 'failed',
                        {'connection_state': 'pending_or_failed', 'connector_app_id': 'provider detail'})
    reason = 'An account connection is unavailable.'
    next_action = 'Reconnect the account to complete the remaining checks.'

    outcome = build_execution_outcome(
        tool_results=[result], user_visible_message='La reunión empieza a las 19:00.',
        delivery_status=delivery_status, fulfillment_satisfied=False, partial_fulfillment=True,
        partial_reconnect_action=next_action, reason=reason, suspended_for_approval=approval_required,
    )

    assert outcome.status is expected_status
    if expected_status is ExecutionStatus.PARTIALLY_SUCCEEDED:
        assert outcome.delivery_succeeded and outcome.failure_reason == reason
        assert outcome.next_action == next_action



@pytest.mark.parametrize('reverse', [False, True])
def test_partial_reconnect_keeps_a_separate_required_action(reverse):
    reconnect = ToolResult('blocked', 'email_read', 'failed', {'connection_state': 'pending_or_failed'})
    dependency = ToolResult('install', 'document_read', 'failed', {'reason': 'missing_dependency', 'package': 'fixture'})
    results = [reconnect, dependency]
    if reverse:
        results.reverse()

    outcome = build_execution_outcome(
        tool_results=results, user_visible_message='La reunión empieza a las 19:00.',
        delivery_status='saved', fulfillment_satisfied=False, partial_fulfillment=True,
        partial_reconnect_action='Reconnect the account to complete the remaining checks.',
    )

    assert outcome.status is ExecutionStatus.NEEDS_USER_ACTION
    assert outcome.failure_reason == 'missing dependency: fixture'
    assert outcome.next_action == 'Install or approve the missing dependency, then retry the task.'
    assert outcome.delivery_succeeded



@pytest.mark.parametrize('reverse', [False, True])
def test_partial_report_preserves_independent_account_action_without_reconnect_hint(reverse):
    reconnect = ToolResult('blocked', 'email_read', 'failed', {'connection_state': 'pending_or_failed'})
    choose_folder = ToolResult('select', 'email_read', 'completed', {
        'terminal_user_action_required': True,
        'reason': 'select_account_resource',
        'result_text': 'Choose the folder to check.',
    })
    results = [choose_folder, reconnect]
    if reverse:
        results.reverse()

    outcome = build_execution_outcome(
        tool_results=results, user_visible_message='La reunión empieza a las 19:00.',
        delivery_status='saved', fulfillment_satisfied=False, partial_fulfillment=True,
    )

    assert outcome.status is ExecutionStatus.NEEDS_USER_ACTION
    assert outcome.failure_reason == 'Choose the folder to check.'
    assert outcome.delivery_succeeded


def test_execution_outcome_marks_terminal_user_action_result_as_user_action() -> None:
    result = ToolResult(
        "tool-1",
        "email_search",
        "completed",
        {
            "terminal_user_action_required": True,
            "reason": "account_connection_reconnect_required",
            "connector_app_id": "google-mail",
            "result_text": "Reconnect Google Mail.",
        },
    )

    outcome = build_execution_outcome(
        requested_outcome="check email",
        tool_results=[result],
        fulfillment_satisfied=True,
    )

    assert outcome.status is ExecutionStatus.NEEDS_USER_ACTION
    assert outcome.failure_reason == "google-mail connection is pending or failed"
    assert outcome.next_action == "Reconnect the account, then retry the task."


def test_execution_outcome_marks_attachment_contract_failure_as_failed() -> None:
    evaluation = evaluate_response_execution_outcome(
        store=EmptyStore(),
        conversation_id="telegram:1",
        user_message="make a pdf",
        reply="Done.",
        required_attachment_extensions=[".pdf"],
    )

    assert evaluation.satisfied is False
    assert evaluation.outcome.status is ExecutionStatus.FAILED
    assert evaluation.outcome.missing_requirements == ("pdf attachment",)


def test_response_execution_outcome_rewrites_connector_reauth_reply() -> None:
    result = ToolResult(
        "tool-1",
        "connector_request",
        "failed",
        {"connection_state": "pending_or_failed", "connector_app_id": "google-mail"},
        "google-mail connection is pending or failed",
    )

    evaluation = evaluate_response_execution_outcome(
        store=EmptyStore(),
        conversation_id="telegram:1",
        user_message="check my email",
        reply="Done.",
        tool_results=[result],
    )

    assert evaluation.outcome.status is ExecutionStatus.NEEDS_USER_ACTION
    assert evaluation.satisfied is False
    assert evaluation.reply == (
        "I need one more step before I can complete this: google-mail connection is pending or failed. "
        "Reconnect the account, then retry the task."
    )


def test_execution_outcome_marks_partial_delivery_success() -> None:
    outcome = build_execution_outcome(
        requested_outcome="send report",
        user_visible_message="The report ran, but the attachment failed.",
        artifacts_created=["/tmp/report.pdf"],
        delivery_status="partial_success",
        reason="attachment delivery failed",
    )

    assert outcome.status is ExecutionStatus.PARTIALLY_SUCCEEDED
    assert outcome.execution_succeeded is True
    assert outcome.delivery_succeeded is True
    assert outcome.failure_reason == "attachment delivery failed"


def test_execution_outcome_marks_deferred_as_visible_background_start() -> None:
    outcome = build_execution_outcome(
        requested_outcome="run scheduled job",
        user_visible_message="Manual scheduled task run started.",
        delivery_status="deferred",
    )

    assert outcome.status is ExecutionStatus.PARTIALLY_SUCCEEDED
    assert outcome.delivery_succeeded is False
    assert outcome.next_action == "Wait for the background run to deliver its terminal result."


def _failed_program(operations, **extra):
    from nullion.tools import ToolResult

    return ToolResult("program", "code_mode", "failed", {"reason": "code_mode_python_error", "operations": operations, **extra},
                      "NameError")


_READ = {"invocation_id": "w", "tool_name": "weather_forecast", "operation_kind": "read", "status": "completed"}


@pytest.mark.parametrize("operations", [[], [_READ]])
@pytest.mark.parametrize("text", ["12 °C et sec.", "晴れ、12度。"])
def test_a_corrected_program_does_not_make_a_finished_job_partly_done(operations, text):
    from nullion.cron_scheduler_state import execution_result_label
    from nullion.tools import ToolResult

    results = [ToolResult("w", "weather_forecast", "completed", {}), _failed_program(operations),
               ToolResult("again", "code_mode", "completed", {"operations": []})]
    outcome = build_execution_outcome(user_visible_message=text, tool_results=results, delivery_status="sent")
    assert outcome.status is ExecutionStatus.SUCCEEDED
    assert execution_result_label({"execution_outcome": outcome.to_dict()}) == "ok"


@pytest.mark.parametrize("program,options", [
    (_failed_program([{**_READ, "status": "failed"}]), {}),
    (_failed_program([{**_READ, "operation_kind": "write"}]), {}),
    (_failed_program([], execution_state="unknown"), {}),
    *((_failed_program([], reason=reason), {}) for reason in (
        "code_mode_unknown_write_outcome", "code_mode_resource_limit", "code_mode_worker_lost", "code_mode_host_failure",
        "code_mode_call_limit", "code_mode_deadline", "code_mode_tool_unavailable", "code_mode_scope_denied", None)),
    (_failed_program([], uncertain_write=True), {}),
    (_failed_program(None), {}),
    (_failed_program([_READ]), {"fulfillment_satisfied": False}),
    (_failed_program([_READ]), {"partial_fulfillment": True}),
    (_failed_program([_READ]), {"missing_requirements": ("calendar",)}),
])
def test_a_program_that_left_something_open_still_counts(program, options):
    outcome = build_execution_outcome(user_visible_message="完了", tool_results=[program], delivery_status="sent", **options)
    assert outcome.status is not ExecutionStatus.SUCCEEDED
