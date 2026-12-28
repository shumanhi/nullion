"""A scheduled run plans plain facts. It never gets the layout for itemized goals, because it could not prove them."""
import json
from copy import deepcopy

import pytest


def _tool():
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

    return {'name': 'request_tool_scope', 'description': 'x', 'input_schema': deepcopy(_SCOPE_REQUEST_TOOL_SPEC.input_schema)}


@pytest.mark.parametrize('label', ['Rechnungen, die bald fällig sind', '期限が近い請求書'])
def test_the_short_form_still_updates_goals(label):
    from jsonschema import Draft202012Validator
    from nullion.cron_execution_tools import scheduled_model_tool

    full, short = _tool(), scheduled_model_tool(_tool())
    fields = full['input_schema']['properties']['required_outcomes']['items']['properties']
    rest = short['input_schema']['properties']['required_outcomes']['items']['properties']
    assert set(fields) - set(rest) == {'itemized', 'cron_write'}
    assert len(json.dumps(short)) < 0.6 * len(json.dumps(full))
    check = Draft202012Validator(short['input_schema']['properties']['required_outcomes'])
    assert check.is_valid([{'id': 'a', 'description': label, 'kind': 'fact'}])


def _goal(name, *, listed=False, status='pending'):
    return {'id': name, 'kind': 'fact', 'description': name, 'required': True, 'status': status,
            **({'itemized': {'fields': [{'id': 'title'}]}} if listed else {})}


def _long_form(outcomes, errors=(), *, error=None, web=True):
    """Whether the next step of a scheduled run still sees the layout."""
    from types import SimpleNamespace

    from nullion.agent_turn.prepare import _prepare_read_tools
    from nullion.agent_turn.request import _ModelPrompt, _ModelRequest, _SourceContext
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    for name in ['calendar_read', *(['web_search'] if web else [])]:
        tools.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), lambda call: None)
    tools.list_tool_definitions = lambda: [_tool()]
    output = {**({'outcome_validation_errors': list(errors)} if errors else {}),
              **({'outcome_validation_error': error} if error else {})}
    turn = _ModelRequest({'tool_results': [ToolResult('plan', 'request_tool_scope', 'completed', output)],
                          'tool_flow_context': {'scheduled_task_run': True}, 'tool_registry': tools}, None, None, {}, [], 2, 8)
    turn.checkpoint = SimpleNamespace(outcomes={goal['id']: goal for goal in outcomes})
    prompt = _ModelPrompt()
    _prepare_read_tools(turn, _SourceContext(registry=tools, scope={'capabilities': ['web']}), prompt)
    form = next(tool for tool in prompt.options['tools'] if tool['name'] == 'request_tool_scope')
    return 'itemized' in form['input_schema']['properties']['required_outcomes']['items']['properties']


@pytest.mark.parametrize('name', ['Veranstaltungen', '催し物'])
def test_a_run_never_gets_the_layout_whatever_was_recorded_or_refused(name):
    listed = _goal('Partys', listed=True)
    assert not _long_form([])
    assert not _long_form([listed])
    # A refused goal is corrected as a plain fact too.
    assert not _long_form([listed], [{'id': name, 'error': 'x', 'error_type': 'ValueError'}])
    assert not _long_form([listed], [{'id': None, 'error': 'x', 'error_type': 'ValueError'}])
    assert not _long_form([listed], error='refused as a whole')
    assert not _long_form([listed, _goal(name, listed=True)])
    assert not _long_form([listed], [{'id': 'Partys', 'error': 'x', 'error_type': 'KeyError'}])


@pytest.mark.parametrize('name', ['Veranstaltungen', '催し物'])
def test_a_plain_web_fact_stays_a_plain_fact(name):
    assert not _long_form([_goal(name)])
    assert not _long_form([_goal(name, listed=True)])
    assert not _long_form([_goal(name, status='verified')])
    assert not _long_form([_goal(name)], web=False)


def test_an_alert_opens_with_what_was_found():
    from tests.test_scheduled_budget import _alert_budget

    alert, report = _alert_budget(), _alert_budget('always')
    line = 'Open the message with what was found'
    assert line in alert.prompt(phase='final_answer') and line not in report.prompt(phase='final_answer')


def test_an_alert_at_the_reading_limit_still_names_what_is_missing():
    from tests.test_scheduled_budget import _alert_budget

    alert = _alert_budget()
    alert.reason = 'native_call_limit'
    assert alert.job_reading_closed()
    prompt = alert.prompt(phase='final_answer')
    assert 'Say in one short sentence what was not read or checked' in prompt
    assert 'Still say in one line what could not be read or checked' in prompt


@pytest.mark.parametrize('name', ['Konzertkarten', '前売り券'])
@pytest.mark.parametrize('scheduled', [True, False])
def test_a_list_goal_becomes_a_plain_fact_only_in_a_job(name, scheduled):
    from nullion.tools import ToolRegistry, ToolResult
    from nullion.workflow_recovery import WorkflowCheckpoint

    listed = {'id': 'new', 'description': name, 'kind': 'fact', 'itemized': {
        'fields': [{'id': 'price', 'label': 'Preis', 'kind': 'fact'}]}}
    checkpoint = WorkflowCheckpoint(workflow_id='w', conversation_id='c', goal_digest='g')
    # A plan that an older version saved.
    checkpoint.outcomes = {'old': {**listed, 'id': 'old', 'required': True, 'status': 'pending', 'evidence': []}}
    checkpoint.outcomes['old'].pop('id')
    page = ToolResult('page', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://tickets.test/a', 'text': '37 €'}]})
    plan = ToolResult('plan', 'request_tool_scope', 'completed', {})
    proof = ToolResult('proof', 'request_tool_scope', 'completed', {})
    refs = [{'invocation_id': 'page', 'json_pointer': '/documents/0/text', 'value': '37 €'}]
    checkpoint.observe([page, plan, proof], {
        'plan': {'arguments': {'capabilities': ['web'], 'required_outcomes': [listed]}},
        'proof': {'arguments': {'outcome_updates': [
            {'id': key, 'status': 'verified', 'evidence': refs} for key in ('old', 'new')]}},
    }, ToolRegistry(), scheduled_producer=scheduled)
    assert {key: ('itemized' in row, row['status']) for key, row in checkpoint.outcomes.items()} == dict.fromkeys(
        ('old', 'new'), (False, 'verified') if scheduled else (True, 'pending'))


@pytest.mark.parametrize('names', [('Hafenfest', 'Loftfest'), ('港の祭り', 'ロフトの祭り')])
@pytest.mark.parametrize('kind', ['item_sources', 'requested_subjects', 'one_item_per_explicit_url'])
def test_each_page_that_a_list_names_needs_its_own_proof(names, kind):
    from nullion.tools import ToolRegistry, ToolResult
    from nullion.workflow_recovery import WorkflowCheckpoint

    urls = ['https://tickets.test/a', 'https://tickets.test/b']
    plan = {'item_sources': [{'title': name, 'urls': [url]} for name, url in zip(names, urls)],
            'requested_subjects': [{'name': name, 'evidence_name': name} for name in names],
            'one_item_per_explicit_url': True}[kind]
    goal = {'id': 'partys', 'description': 'Karten', 'kind': 'fact', 'itemized': {'fields': [], kind: plan}}
    checkpoint = WorkflowCheckpoint(workflow_id='w', conversation_id='c', goal_digest='g')
    page = ToolResult('page', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [{'url': urls[0], 'text': '37 €'}]})
    declare = {'arguments': {'capabilities': ['web'], 'required_outcomes': [goal]}}
    checkpoint.observe([page, ToolResult('plan', 'request_tool_scope', 'completed', {}),
                        ToolResult('proof', 'request_tool_scope', 'completed', {}),
                        ToolResult('again', 'request_tool_scope', 'completed', {})], {
        'plan': declare, 'again': declare,
        'proof': {'arguments': {'outcome_updates': [{'id': 'partys-1', 'status': 'verified', 'evidence': [
            {'invocation_id': 'page', 'json_pointer': '/documents/0/text', 'value': '37 €'}]}]}},
    }, ToolRegistry(), scheduled_producer=True, user_message=' '.join((*names, *urls)))
    assert {key: row['status'] for key, row in checkpoint.outcomes.items()} == {'partys-1': 'verified', 'partys-2': 'pending'}
    shown = urls if kind == 'one_item_per_explicit_url' else names
    assert all(name in row['description'] for name, row in zip(shown, checkpoint.outcomes.values()))
