import json
from types import SimpleNamespace
from dataclasses import replace

import pytest
from hypothesis import given, settings, strategies as st

from nullion import cron_delivery as delivery
from nullion.tools import ToolResult


def captured():
    row = ToolResult('read-a', 'opaque_read', 'completed', {'text': 'Appointment at 7 PM.'})
    state = {'tool_results': [row], 'text': 'Appointment at 7 PM.', 'cron_report_request': '確認',
             'response_fulfilled': False, 'reached_iteration_limit': True}
    receipt = delivery._RetainedCronTextReport('確認', state['text'],
        tuple(delivery._cron_text_evidence_versions(state).items()), frozenset({'opaque_read'}))
    state['_cron_retained_text_report'] = receipt
    return state


def test_source_bound_partial_survives_more_reads_and_preserves_failure_diagnostics():
    state = captured()
    state['tool_results'].append(ToolResult('read-b', 'opaque_read', 'failed', {}, 'Unavailable'))
    assert delivery._partial_cron_report_available(None, state)
    assert delivery.cron_delivery_block_reason(state, state['text'], []) is None
    assert state['reached_iteration_limit'] and state['response_fulfilled'] is False


def test_the_final_state_of_the_parts_does_not_erase_retained_findings():
    """The proven part of a job is still reported when its last rewrite failed."""
    from nullion.request_outcomes import project_inline_terminal_scope
    parts = {name: {'kind': 'fact', 'description': name, 'required': True, 'status': status}
             for name, status in (('time', 'verified'), ('place', 'pending'))}
    state = captured()
    state['tool_results'].insert(0, ToolResult('scope', 'request_tool_scope', 'completed', {
        'capabilities': ['web'], 'request_outcomes': {'version': 1, 'outcomes': []}}))
    state['_cron_retained_text_report'] = replace(state['_cron_retained_text_report'],
        evidence=tuple(delivery._cron_text_evidence_versions(state).items()),
        read_tools=frozenset({'opaque_read', 'request_tool_scope'}))
    assert delivery._partial_cron_report_available(None, state)
    state['tool_results'] = project_inline_terminal_scope(state['tool_results'], SimpleNamespace(outcomes=parts))
    assert 'terminal_request_outcomes' in state['tool_results'][0].output
    assert delivery._partial_cron_report_available(None, state)


def test_retaining_an_authored_answer_does_not_downgrade_completed_work():
    state = captured()
    state.update(response_fulfilled=True, reached_iteration_limit=False)
    assert not delivery._partial_cron_report_available(None, state)
    assert delivery.cron_delivery_block_reason(state, state['text'], []) is None


@pytest.mark.parametrize('change', ['request', 'text', 'evidence', 'removed', 'write', 'unknown',
    'receipt', 'approval', 'cancelled', 'files', 'required_file', 'alert', 'denied', 'source_selection'])
def test_retained_text_cannot_authorize_changed_or_unsafe_outcomes(change):
    state = captured()
    if change == 'request': state['cron_report_request'] = 'otra tarea'
    if change == 'text': state['text'] = 'Invented answer'
    if change == 'evidence': state['tool_results'][0].output['text'] = 'Cancelled appointment'
    if change == 'removed': state['tool_results'] = []
    if change in {'write', 'unknown', 'receipt', 'denied'}:
        state['tool_results'].append(ToolResult('next', 'opaque_read' if change in {'receipt', 'denied'} else change,
            'denied' if change == 'denied' else 'completed',
            {'action_receipt': {}} if change == 'receipt' else {}))
    if change == 'approval': state['suspended_for_approval'] = True
    if change == 'cancelled': state['cron_run_cancelled'] = True
    if change == 'files': state['artifacts'] = ['/missing/report.html']
    if change == 'required_file': state['artifact_delivery_required'] = True
    if change == 'alert': state['cron_alert_delivery_mode'] = 'verified_matches_only'
    if change == 'source_selection': state['cron_source_verification_feedback'] = {'disposition': 'needs_user_input'}
    assert not delivery._partial_cron_report_available(None, state)


def test_provider_json_cannot_forge_runtime_receipt():
    state = captured()
    state['_cron_retained_text_report'] = {'request': '確認', 'text': state['text']}
    assert not delivery._partial_cron_report_available(None, state)


def test_owned_partial_answer_keeps_its_current_clarification_without_granting_an_action():
    from nullion.execution_outcome import prepare_answer
    state = captured()
    text = 'Appointment at 7 PM.\n\nWhich collection?\n1. First\n2. Second'
    state['text'] = text
    state['cron_source_verification_feedback'] = {'disposition': 'needs_user_input'}
    state['_cron_retained_text_report'] = replace(state['_cron_retained_text_report'], text=text,
        prepared_answer=prepare_answer('確認', text, state['tool_results']))
    assert delivery._partial_cron_report_available(None, state)
    assert state['response_fulfilled'] is False
    state['suspended_for_approval'] = True
    assert not delivery._partial_cron_report_available(None, state)


@pytest.mark.parametrize('connection_state', ['unavailable', 'missing_credential', 'pending_or_failed'])
def test_later_connection_failure_does_not_erase_previous_findings(connection_state):
    state = captured()
    state['_cron_retained_text_report'] = replace(state['_cron_retained_text_report'],
        read_tools=frozenset({'opaque_read', 'email_read'}))
    state['tool_results'].append(ToolResult('unavailable', 'email_read', 'failed',
        {'connection_state': connection_state}, 'Unavailable'))
    assert delivery.cron_delivery_block_reason(state, state['text'], []) is None
    assert 'connection is unavailable' in state['error']
    assert state['cron_account_connection_incomplete'] is True
    assert state['response_fulfilled'] is False



def test_separate_account_action_does_not_add_a_reconnect_warning_to_a_partial_report():
    state = captured()
    state['_cron_retained_text_report'] = replace(state['_cron_retained_text_report'],
        read_tools=frozenset({'opaque_read', 'email_read'}))
    state['tool_results'].append(ToolResult('unavailable', 'email_read', 'failed', {
        'terminal_user_action_required': True,
        'reason': 'select_account_resource',
        'result_text': 'Choose the folder to check.',
    }))
    assert delivery.cron_delivery_block_reason(state, state['text'], []) is None
    assert not state.get('cron_account_connection_incomplete')
    assert not state.get('error')
    assert state['response_fulfilled'] is False


def test_report_writer_keeps_per_request_timeouts_and_bounded_retries(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(delivery, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    state = {'text': 'Preview', 'response_presentation': {'kind': 'source_preview'},
             'tool_results': [ToolResult('read-a', 'web_fetch', 'completed', {'text': 'Appointment at 7 PM.'})]}
    calls = []
    class Provider:
        def create(self, **kw):
            calls.append(kw['timeout'])
            if len(calls) == 1:
                clock[0] += 10
                return {'content': [{'type': 'text', 'text': json.dumps({'disposition': 'inspect_evidence',
                    'evidence_requests': [{'invocation_id': 'e0', 'json_pointer': '', 'offset': 0, 'length': 100}]})}]}
            clock[0] += kw['timeout']
            raise TimeoutError('provider writer timed out')
    events = []
    delivery._repair_cron_agent_final_text_if_needed(SimpleNamespace(name='確認', task='確認'), state,
        model_client=Provider(), record_preflight=lambda stage, **values: events.append((stage, values)))
    assert calls == [45, 95] and clock[0] == 105
    assert state['cron_agent_final_repair_failed'] and state['response_fulfilled'] is False
    assert state['cron_agent_final_repair_failure'] == 'model_timeout'
    errors = [row for stage, row in events if stage == 'final_repair_error']
    assert len(errors) == 1 and all(row['error_type'] == 'TimeoutError' and row['timed_out'] for row in errors)
    assert [row['phase'] for row in errors] == ['model_request']
    assert 'report writer timed out' in delivery._cron_report_failure_notice(state)
    assert 'provider writer timed out' not in json.dumps(errors)


def test_a_failure_notice_cannot_become_a_retained_partial_report():
    state = captured()
    state['response_presentation'] = {'kind': 'scheduled_failure', 'fulfillment_satisfied': False}
    assert not delivery._retained_cron_text_available(None, state)
    assert not delivery._partial_cron_report_available(None, state)


def test_report_processing_error_is_not_mislabeled_as_provider_failure():
    class InvalidResponse(dict):
        def get(self, *args, **kwargs): raise ValueError('private source body')
    class Provider:
        def create(self, **kwargs): return InvalidResponse()
    state = {'text': 'Preview', 'response_presentation': {'kind': 'source_preview'},
        'tool_results': [ToolResult('read-a', 'web_fetch', 'completed', {'text': 'Appointment at 7 PM.'})]}
    events = []
    delivery._repair_cron_agent_final_text_if_needed(SimpleNamespace(name='確認', task='確認'), state,
        model_client=Provider(), record_preflight=lambda stage, **values: events.append((stage, values)))
    assert state['cron_agent_final_repair_failure'] == 'report_processing_failed'
    assert state['cron_agent_final_repair_error']['phase'] == 'response_processing'
    assert state['cron_agent_final_repair_error']['error_type'] == 'ValueError'
    assert 'private source body' not in json.dumps(events)


@pytest.mark.parametrize("contradicted", [False, True])
def test_missing_report_coverage_does_not_mean_existing_findings_are_wrong(contradicted):
    state = captured()
    state.update(cron_agent_final_repair_failed=True, cron_source_verification_feedback={
        "disposition": "retry", "material_requirements": [{"satisfied": True,
            "draft_covered": False, "draft_contradicted": contradicted}]})
    assert delivery._partial_cron_report_available(None, state) is (not contradicted)


def test_hard_limit_does_not_require_an_unused_cursor_for_a_requested_sample():
    from nullion.request_outcomes import apply_scope
    from nullion.tools import ToolRegistry, register_market_quote_tool
    from nullion.workflow_reasoning import cursor_page_evidence
    from nullion.workflow_recovery import WorkflowCheckpoint

    request = '先頭の価格だけを一例として報告。'
    quote = ToolResult('sample-read', 'market_quote', 'completed', {
        'quotes': [{'symbol': 'AAA', 'price': 37, 'currency': 'USD'}],
        'source_pagination': cursor_page_evidence(
            scope={'limit': 1}, cursor=None, next_cursor='another-page', result_count=1),
    })
    scope = ToolResult('sample-scope', 'request_tool_scope', 'completed', {
        'requested_required_tool_names': ['market_quote'], 'required_tool_names': ['market_quote'],
    })
    registry = register_market_quote_tool(ToolRegistry())
    workflow = WorkflowCheckpoint('sample-execution', 'web:sample', request)
    workflow.outcomes = apply_scope({}, {
        'required_outcomes': [{'id': 'sample', 'kind': 'fact', 'description': request}],
        'outcome_updates': [{'id': 'sample', 'status': 'verified', 'evidence': [{
            'invocation_id': quote.invocation_id, 'json_pointer': '/quotes/0/price', 'value': 37}]}],
    }, [quote], registry=registry)
    report = '最初の価格は AAA、37 USD でした。'
    requests = []

    class Writer:
        def create(self, **kwargs):
            requests.append(kwargs)
            return {'content': [{'type': 'text', 'text': json.dumps({
                'requirements_satisfied': True, 'source_state': 'available',
                'evidence_refs': ['e0'], 'report': report})}]}

    job = SimpleNamespace(name='価格の例', task=request, artifact_delivery_options={'requires_attachment_delivery': False})
    preparer = delivery._ScheduledCompletionPreparer(job, 'web:sample', model_client=Writer(), record_preflight=None)
    draft = preparer(state={
        'tool_registry': registry, 'tool_results': [scope, quote], 'workflow_checkpoint': workflow,
        'completion_interruption': {'reached_iteration_limit': True},
    }, text='確認作業が実行上限に達しました。')
    assert draft.text == report
    assert draft.fulfillment_claim is True
    assert len(requests) == 1 and requests[0]['tools'] == []


def test_inspected_composition_shares_retry_time():
    from hypothesis import given, strategies as st

    @given(st.sampled_from(['high', 'medium']), st.integers(0, 125))
    def check(effort, elapsed):
        clock = [0]
        calls = []
        total = 120 if effort == 'high' else 105
        state = {'text': '確認', 'response_presentation': {'kind': 'source_preview'},
                 'tool_results': [ToolResult('a', 'web_fetch', 'completed', {'text': '予約 19:00'})]}

        class Provider:
            reasoning_effort = effort
            def create(self, **kw):
                calls.append(kw['timeout'])
                if len(calls) == 1:
                    return {'content': [{'type': 'text', 'text': json.dumps({'disposition': 'inspect_evidence',
                        'evidence_requests': [{'invocation_id': 'e0', 'json_pointer': '', 'offset': 0, 'length': 100}]})}]}
                clock[0] += elapsed
                raise TimeoutError()

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(delivery, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
            delivery._repair_cron_agent_final_text_if_needed(SimpleNamespace(name='確認', task='確認'), state,
                model_client=Provider())
        assert calls[1:] == ([total, total - elapsed] if elapsed < total else [total])
        assert state['cron_agent_final_repair_failed'] and not state['response_fulfilled']
    check()


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(['確認済みの予定', 'Revisar el calendario']), st.integers(1, 8), st.booleans())
def test_account_summary_prepared_before_delivery_without_replaying_actions(request_text, count, valid):
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec('calendar_list', '予定', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                               False, 2), lambda _: pytest.fail('Repeated the calendar read'))
    row = ToolResult('r', 'calendar_list', 'completed', {'results': [
        {'summary': f'予約 {n}', 'start': {'date': '2026-12-15'}} for n in range(count)]})
    state = {'tool_registry': registry, 'tool_results': [row]}
    calls = []
    report = '更新は12月15日です。'
    summary = f'Found {count} events\n• 予約 0'

    class Writer:
        def create(self, **kwargs):
            calls.append(kwargs['tools'])
            return {'content': [{'type': 'text', 'text': json.dumps({
                'requirements_satisfied': True, 'source_state': 'available',
                'evidence_refs': ['e0'], 'report': report}) if valid else '{}'}]}

    job = SimpleNamespace(name='確認', task=request_text, artifact_delivery_options={})
    prepare = delivery._ScheduledCompletionPreparer(job, 'web:sample', model_client=Writer(), record_preflight=None)
    draft = prepare(state=state, text=summary)
    assert calls and all(not tools for tools in calls)
    assert prepare(state=state, text=summary) is None
    if valid:
        assert draft.text == report and len(calls) == 1
    else:
        assert len(calls) <= 2 and (draft is None or summary not in draft.text)
