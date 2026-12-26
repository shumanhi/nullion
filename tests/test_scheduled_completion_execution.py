from copy import deepcopy
import json

import pytest

import nullion.agent_turn.artifacts as turn_artifacts
import nullion.agent_turn.state as turn_state
from nullion.cron_delivery import _cron_remaining_execution_tools
from nullion.report_completion import MARKER, bind_report_outcome, generated_report_outcome, report_outcome_contract
from nullion.tools import ToolResult


def reply(value):
    return {'content': [{'type': 'text', 'text': json.dumps(value)}]}


def negative_review():
    return turn_state._CompletionReviewDecision('retry', ('不要な下書きを抑制',), (),
        all_material_requirements_enumerated=True,
        material_requirements=(turn_state._CompletionReviewMaterialRequirement('r1', '確認', 'fact', True, False, ('source',)),),
        scheduled_alert_delivery=('silent', 'no_verified_match'))


def test_report_can_propose_exact_remaining_tools_without_granting_execution(tmp_path):
    contract = report_outcome_contract({'request': '確認'}, recovery_tool_names=['opaque_read'])
    value = {'contract_id': contract['contract_id'], 'status': 'partial',
        'all_material_requirements_enumerated': True, 'remaining_work': ['残りの記録を確認'],
        'retry_tool_names': ['opaque_read']}
    def report():
        return '<html><body>7<!--'+MARKER+json.dumps(value)+'--></body></html>'

    outcome = generated_report_outcome(report(), contract)
    assert outcome['retry_tool_names'] == ['opaque_read']
    path = tmp_path/'report.html'; path.write_text('<!doctype html><html><body>7</body></html>')
    result = {'cron_task': '確認', 'artifacts': [str(path)], 'cron_recovery_tool_names': ['opaque_read'],
        'cron_report_content_receipt': bind_report_outcome('確認', outcome, [str(path)])}
    assert _cron_remaining_execution_tools(result) == ['opaque_read']
    for mutate in ('changed_file', 'foreign_request', 'unavailable', 'review_failed', 'blocked'):
        modified = deepcopy(result)
        if mutate == 'changed_file': modified['cron_report_content_receipt']['files'][str(path.resolve())] = 'old'
        if mutate == 'foreign_request': modified['cron_task'] = '別の依頼'
        if mutate == 'unavailable': modified['cron_recovery_tool_names'] = []
        if mutate == 'review_failed': modified['cron_source_verification_feedback'] = {'review_error': 'invalid_coverage'}
        if mutate == 'blocked': modified['cron_source_verification_feedback'] = {'disposition': 'needs_approval'}
        assert _cron_remaining_execution_tools(modified) == [], mutate
    value['retry_tool_names'] = ['unavailable']
    assert generated_report_outcome(report(), contract)['status'] == 'unknown'


@pytest.mark.parametrize('extension', ['.html', '.csv', '.pdf', '.docx'])
def test_known_partial_file_cannot_trigger_completion_shortcut_before_it_changes(tmp_path, extension):
    import hashlib
    path = tmp_path/('selected'+extension)
    path.write_bytes(b'partial file bytes')
    state = {'user_message': '選択された出力', 'tool_results': [], 'tool_flow_context': {
        'requires_artifact_delivery': True, 'required_artifact_extensions': [extension],
        'incomplete_artifact_versions': {str(path.resolve()): hashlib.sha256(path.read_bytes()).hexdigest()}}}
    assert turn_artifacts._completed_required_artifact_paths_for_turn(state, [str(path)]) == ()
    path.write_bytes(b'updated file bytes')
    assert turn_artifacts._completed_required_artifact_paths_for_turn(state, [str(path)]) == (str(path),)
    # This early shortcut only offers a candidate. It is not content validation
    # or a delivery receipt; malformed PDF/DOCX bytes still fail later gates.


@pytest.mark.parametrize('change', [None, 'request', 'evidence', 'file', 'forged', 'delivery', 'approval',
                                    'missing_upload', 'remaining_work', 'invalid_execution_review',
                                    'unconfirmed_upload', 'unconfirmed_upload_with_successful_tools'])
def test_report_completion_authority_is_bound_to_current_sources_files_and_delivery(tmp_path, monkeypatch, change):
    from nullion.crons import CronJob
    from nullion.cron_delivery import (_VerifiedCronReportReview, _cron_report_review_evidence_binding,
        _attach_cron_execution_outcome)
    monkeypatch.setattr('nullion.artifacts.artifact_root_for_principal', lambda _: str(tmp_path))
    path = tmp_path/'report.html'; path.write_text('<!doctype html><html><body><p>7</p></body></html>')
    job = CronJob(id='selected', name='確認', task='選択された結果を報告。', schedule='* * * * *')
    result = {'text': 'Report attached.', 'response_fulfilled': True, 'cron_delivery_status': 'saved',
        'artifacts': [str(path)], 'tool_results': [
            ToolResult('optional', 'optional_read', 'failed', {'reason': 'source_unavailable'}, 'Unavailable'),
            ToolResult('source', 'opaque_read', 'completed', {'value': 7}),
            ToolResult('write', 'file_write', 'completed', {'path': str(path)})],
        'cron_report_content_receipt': bind_report_outcome(job.task, {'status': 'complete', 'remaining_work': []}, [str(path)])}
    if change == 'unconfirmed_upload_with_successful_tools': result['tool_results'].pop(0)
    result['_verified_cron_report_review'] = _VerifiedCronReportReview(_cron_report_review_evidence_binding(job, result))
    if change == 'request': job.task = '別の依頼'
    if change == 'evidence': result['tool_results'][1].output['value'] = 8
    if change == 'file': path.write_text('<!doctype html><html><body><p>8</p></body></html>')
    if change == 'forged': result['_verified_cron_report_review'] = {'evidence_binding': result['_verified_cron_report_review'].evidence_binding}
    if change == 'delivery': result['cron_delivery_status'] = 'failed'; result['cron_delivery_failed'] = True
    if change == 'approval': result['suspended_for_approval'] = True
    if change == 'remaining_work': result['cron_completion_required'] = True
    if change == 'invalid_execution_review':
        result.pop('_verified_cron_report_review')
        result['tool_results'][-1].response_requirements = {'execution_review': {'version': 2}}
    _attach_cron_execution_outcome({'job': job, 'conversation_id': 'web:report'}, result,
        delivered_artifacts=[] if change == 'missing_upload' else [str(path)],
        exact_attachments_acknowledged=change not in {'unconfirmed_upload', 'unconfirmed_upload_with_successful_tools'})
    assert (result['execution_outcome']['status'] == 'succeeded') is (change is None), result['execution_outcome']
    assert result['execution_outcome']['completion_verified'] is (change is None)
