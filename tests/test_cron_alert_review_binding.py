import pytest
from types import SimpleNamespace
from nullion.cron_delivery import _apply_cron_alert_delivery_policy, _cron_alert_delivery_decision
from nullion.tools import ToolResult


def fixture():
    job = SimpleNamespace(id='job-1', task='選択した条件だけ通知。', delivery_channel='telegram', delivery_target='123',
        artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
    result = {'text': 'Verified current condition.', 'response_fulfilled': True,
        'tool_results': [ToolResult('read', 'collection_read', 'completed', {'value': 37})],
        'cron_run_time_context': {'current_datetime': '2028-04-09T12:00:00Z'},
        'cron_prior_delivery_history': {'no_prior_delivered_messages': True},
        'cron_known_user_context': 'Collection A', 'cron_source_action_contract': {}}
    class Provider:
        def create(self, **kwargs):
            return {'content': [{'type': 'text', 'text': '{"decision":"send","reason":"verified_match"}'}]}
    _apply_cron_alert_delivery_policy(job, result, model_client=Provider())
    return job, result


def test_current_bound_alert_needs_no_second_model_decision():
    job, result = fixture()
    _apply_cron_alert_delivery_policy(job, result, model_client=None)
    assert result['cron_alert_delivery_decision'] == 'send'
    assert result['response_fulfilled'] is True and not result.get('cron_report_failed')


@pytest.mark.parametrize('change', [None, 'output', 'retained', 'unverified', 'account', 'account_batch', 'account_secret', 'script', 'secret'])
def test_alert_classifier_sees_selected_current_source_field(change):
    import json
    from nullion.request_outcomes import apply_scope

    job, result = fixture()
    result.pop('_verified_cron_alert_decision')
    key = 'Ouverture prioritaire'
    field = ' ' + 'Préambule ' * 65 + key + ' — fermeture confirmée'
    if change in {'secret', 'account_secret'}:
        field += ' refresh_token=fixture-secret-value'
    if change in {'account_batch', 'account_secret'}:
        source = ToolResult('source', 'email_read', 'completed',
            {'messages': [{'output': {'message': {'body': field}}}]})
        pointer = '/messages/0/output/message/body'
    else:
        tool = {'account': 'email_read', 'script': 'browser_run_js'}.get(change, 'browser_extract_text')
        source = ToolResult('source', tool, 'completed',
                            {'text': field, 'result_kind': 'browser_rendered_text', 'rendered_text_verified': True})
        pointer = '/text'
    result['tool_results'] = [source]
    evidence = {'invocation_id': 'source', 'json_pointer': pointer, 'value': field}
    if change in {'secret', 'account_secret'}:
        evidence.update(offset=field.index('fixture-secret-value'), value='fixture-secret-value')
    outcomes = apply_scope({}, {'required_outcomes': [{'id': 'availability', 'description': 'Vérifier le tarif'}],
        'outcome_updates': [{'id': 'availability', 'status': 'verified',
            'evidence': [evidence]}]}, [source])
    if change == 'output':
        source.output['text'] = 'Changed after original capture'
    elif change == 'retained':
        source.response_requirements = {'_retained_observation': True}
    elif change == 'unverified':
        outcomes['availability']['status'] = 'pending'

    class Provider:
        def create(self, **kwargs):
            prompt = kwargs['messages'][0]['content'][0]['text']
            if change in {'secret', 'account_secret'}:
                assert 'fixture-secret-value' not in prompt
            selected = prompt.split('Exact source fields selected during this run', 1)[1]
            selected = selected.split('\n', 1)[1].split('\n\nVerified compact tool evidence', 1)[0]
            rows = json.loads(selected)
            assert bool(rows) is (change in {None, 'account_batch'})
            if rows:
                assert rows[0]['value'] == field
            return {'content': [{'type': 'text', 'text': json.dumps({
                'decision': 'silent', 'reason': 'no_verified_match' if rows else 'insufficient_evidence',
            })}]}

    _apply_cron_alert_delivery_policy(job, result, model_client=Provider(), workflow_checkpoint={'outcomes': outcomes})
    assert result['response_fulfilled'] is (change in {None, 'account_batch'})


def test_silent_unverified_check_is_not_successful_just_because_it_retained_text():
    from nullion.cron_delivery import _attach_cron_execution_outcome
    job, result = fixture()
    result.update(cron_delivery_status='silent', cron_alert_delivery_decision='silent',
        cron_alert_delivery_reason='insufficient_evidence', cron_completion_required=True,
        cron_report_failed=True, response_fulfilled=False)
    _attach_cron_execution_outcome({'job': job}, result)
    assert result['execution_outcome']['execution_succeeded'] is False


def test_alert_pagination_cannot_borrow_another_tools_displayed_scope(monkeypatch):
    import json

    from nullion.workflow_reasoning import cursor_page_evidence

    job, result = fixture()
    result.pop('_verified_cron_alert_decision')
    page = cursor_page_evidence(scope={'query':'fixtures'}, cursor=None, next_cursor=None, result_count=0)
    output = {'query':'fixtures','source_pagination':page,'results':[]}
    result['tool_results'] = [ToolResult('admitted','admitted_listing','completed',output),
        ToolResult('omitted','omitted_listing','completed',output)]
    monkeypatch.setattr('nullion.cron_delivery._cron_final_repair_tool_evidence',
        lambda *args, **kwargs: json.dumps([{'tool_name':'admitted_listing','invocation_id':'admitted',
                                            'output_summary':output}]))

    class Provider:
        def create(self, **kwargs):
            prompt = kwargs['messages'][0]['content'][0]['text']
            scopes = json.loads(prompt.split('Native listing coverage for this run (scope only):\n')[1])['scopes']
            assert [row['invocation_id'] for row in scopes] == ['admitted']
            return {'content':[{'type':'text','text':json.dumps({
                'decision':'silent','reason':'insufficient_evidence'})}]}

    _apply_cron_alert_delivery_policy(job, result, model_client=Provider())
    assert result['cron_alert_delivery_reason'] == 'insufficient_evidence'


def test_unknown_producer_completion_is_not_promoted_by_successful_text_delivery():
    from nullion.cron_delivery import _attach_cron_execution_outcome
    job, result = fixture()
    result.update(response_fulfilled=None, tool_results=[], cron_delivery_status='sent')
    _attach_cron_execution_outcome({'job':job},result)
    assert result['execution_outcome']['delivery_succeeded'] is True
    assert result['execution_outcome']['execution_succeeded'] is False


@pytest.mark.parametrize('change', ['draft', 'source', 'request', 'target', 'history', 'clock', 'context', 'scope', 'forged'])
def test_changed_or_forged_review_never_reuses_alert_authority(change):
    job, result = fixture()
    if change == 'draft': result['text'] = 'A different unsupported claim.'
    elif change == 'source': result['tool_results'][0].output['value'] = 38
    elif change == 'request': job.task = '別の条件。'
    elif change == 'target': job.delivery_target = 'another-recipient'
    elif change == 'history': result['cron_prior_delivery_history'] = {'no_prior_delivered_messages': False}
    elif change == 'clock': result['cron_run_time_context'] = {'current_datetime': '2028-04-10T12:00:00Z'}
    elif change == 'context': result['cron_known_user_context'] = 'Collection B'
    elif change == 'scope': result['cron_source_action_contract'] = {'missing_callable_required_tool_names': ['other_read']}
    else: result['_verified_cron_alert_decision'] = {'decision': 'send', 'reason': 'verified_match'}
    _apply_cron_alert_delivery_policy(job, result, model_client=None)
    assert result['cron_alert_delivery_decision'] == 'silent'
    assert result['response_fulfilled'] is False and result['cron_report_failed'] is True


@pytest.mark.parametrize('text, valid', [
    ('{"decision":"send","reason":"verified_match"}', True),
    ('```json\n{"decision":"silent","reason":"no_verified_match"}\n```', True),
    ('{"decision":"silent","reason":"verified_match"}', False),
    ('{"decision":"silent","reason":"no_verified_match","required_page_invocation_id":"old"}', False),
    ('{"decision":"silent","reason":"insufficient_evidence","required_page_invocation_id":"current"}', True),
    ('{"decision":"send","reason":"verified_match"', False),
    ('{"decision":"send","reason":"verified_match","unexpected":true}', False),
])
def test_alert_output_uses_strict_decision_schema(text, valid):
    output = {'content': [{'type': 'text', 'text': text}]}
    assert (_cron_alert_delivery_decision(output) is not None) is valid
    assert _cron_alert_delivery_decision({**output, 'completion': {'status': 'incomplete'}}) is None
