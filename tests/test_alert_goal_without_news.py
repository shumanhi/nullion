"""How an alert job closes a goal when its pages show nothing it hasn't sent before."""
import json
from types import SimpleNamespace

import pytest

from nullion.cron_delivery import _UNDECIDED_NOTICE, _apply_cron_alert_delivery_policy
from nullion.cron_execution_tools import CronExecutionToolRegistry, ScheduledDeliveryHistory, scheduled_model_tool
from nullion.nothing_new import only_nothing_new, unread_pages
from nullion.request_outcomes import apply_scope, continuation_update, outcome_only_scope_receipt, pending, research_answer_definition
from nullion.research_budget import _FixedResearchScope
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

SEARCH = 'https://suche.test/finden?q=fiesta'
PASSAGES = ('1月23日 倉庫パーティー、出演 A・B', 'Sábado 20 de febrero: fiesta en el almacén')
JOB = SimpleNamespace(id='job', task='新しい催しだけを知らせる', delivery_channel='telegram', delivery_target='1',
                      artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})


@pytest.fixture(autouse=True)
def _engine(monkeypatch):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://suche.test/finden?q={searchTerms}')


def _registry(alert=True):
    tools = ToolRegistry()
    for name, tags in (('browser_read_pages', ('browser',)), ('email_read', ('account_read',))):
        tools.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 30, capability_tags=tags),
                       lambda call: None)
    history = ScheduledDeliveryHistory('run', 'job', 'telegram:1', '2026-12-27', 'America/New_York', True) if alert else None
    return _FixedResearchScope(CronExecutionToolRegistry(tools, scheduled_delivery_history=history))


def _read(identity='read', loaded=(('https://club.example/agenda', PASSAGES[0]),), failed=()):
    return ToolResult(identity, 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'source_url': url, 'text': f'予定\n{text}\n以上'} for url, text in loaded],
        'pages': [*({'status': 'completed', 'requested_url': url, 'page_url': url, 'read_kind': 'text'} for url, _ in loaded),
                  *({'status': 'failed', 'requested_url': url, 'read_kind': 'text', 'failure_reason': 'source_error'} for url in failed)]})


def _search(*titles, status='completed', identity='search'):
    """A page of the search engine with these results. Without any, it shows only the engine's own menu."""
    if status == 'failed':
        return _read(identity, loaded=(), failed=(SEARCH,))
    row = _read(identity, loaded=((SEARCH, 'メニュー'),))
    row.output['documents'][0].update(document_title='fiesta - Suche', publisher_collection=True, links=[
        {'url': f'https://{number}.example/x', 'text': title, 'listing_content_link': True} for number, title in enumerate(titles)])
    return row


def _goals(*names):
    return apply_scope({}, {'required_outcomes': [{'id': name, 'description': f'{name} の新しい催し'} for name in names]}, ())


def _update(name='goal', quote=PASSAGES[0], document=0, **extra):
    return {'id': name, 'status': 'verified', 'nothing_new': True, 'evidence': [
        {'invocation_id': 'read', 'json_pointer': f'/documents/{document}/text', 'text_match': 'unique_substring', 'quote': quote}], **extra}


@pytest.mark.parametrize('passage', PASSAGES)
def test_a_goal_without_a_new_item_is_closed_with_what_the_page_lists(passage):
    done = apply_scope(_goals('goal'), {'outcome_updates': [_update(quote=passage)]},
                       [_read(loaded=(('https://club.example/agenda', passage),))], registry=_registry())
    assert not pending(done) and only_nothing_new(done)
    # A later proof of a real match takes the mark away again.
    proof = {key: value for key, value in _update(quote=passage).items() if key != 'nothing_new'}
    done = apply_scope(done, {'outcome_updates': [proof]}, [_read(loaded=(('https://club.example/agenda', passage),))], registry=_registry())
    assert not only_nothing_new(done)


PLAN = ToolResult('plan', 'request_tool_scope', 'completed', {}, response_requirements={
    '_planned_reads': {'search': ['fiesta'], 'pages': ['https://venue.example/shows'], 'backup': ['https://spare.example/']}})


PLANNED_SEARCH = ToolResult('plan', 'request_tool_scope', 'completed', {}, response_requirements={
    '_planned_reads': {'search': ['fiesta'], 'pages': [], 'backup': []}})


@pytest.mark.parametrize('results, alert, reason', [
    ([_read()], False, 'Only an alert job'),
    ([_read(failed=('https://tickets.example/42',))], True, 'https://tickets.example/42'),
    ([PLAN, _read()], True, 'https://venue.example/shows'),
    ([_read(), ToolResult('mail', 'email_read', 'completed', {})], True, 'personal account'),
    ([_read(loaded=((SEARCH, PASSAGES[0]),)), _search('倉庫パーティー')], True, 'Cite a passage'),
    # A search that was refused, or that showed only the engine's own menu, says nothing about new items.
    ([_read(), _search(status='failed')], True, 'None of the searches'),
    ([_read(), _search()], True, 'None of the searches'),
    ([_read(), PLANNED_SEARCH], True, 'None of the searches'),
    ([_read(), ToolResult('web', 'web_search', 'failed', {'reason': 'web_search_failed'})], True, 'None of the searches'),
])
def test_a_check_that_cannot_show_it_stays_open(results, alert, reason):
    goals = _goals('goal')
    with pytest.raises(ValueError, match=reason):
        apply_scope(goals, {'outcome_updates': [_update()]}, results, registry=_registry(alert))
    assert pending(goals)


@pytest.mark.parametrize('answered', [_search('倉庫パーティー'), _search('Fiesta en el almacén')])
def test_one_search_that_answered_is_enough(answered):
    results = [PLANNED_SEARCH, _read(), _search(status='failed', identity='refused'), answered]
    assert not pending(apply_scope(_goals('goal'), {'outcome_updates': [_update()]}, results, registry=_registry()))


def test_a_page_counts_as_read_once_it_loaded():
    failed, other = _read('first', failed=('https://www.tickets.example/42/', SEARCH)), 'https://tickets.example/42'
    assert unread_pages([failed]) == ('https://www.tickets.example/42/',)
    assert not unread_pages([failed, _read('second', loaded=((other, PASSAGES[1]),))])
    assert unread_pages([PLAN]) == ('https://venue.example/shows',)
    visit = ToolResult('visit', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'goal_status': 'blocked', 'page_url': other, 'captured_documents': [
            {'record_kind': 'captured_page_document', 'source_url': other, 'main_document_text': 'x', 'visible_text_verified': True}]})
    assert unread_pages([visit]) == (other,)
    # The pages of that visit can come as a read of their own, before it. They don't make the visit a success.
    kept = _read('kept', loaded=((other, PASSAGES[0]),))
    kept.output['read_during'] = 'visit'
    assert unread_pages([kept, visit]) == (other,)


def test_only_alert_jobs_are_offered_the_mark():
    form = next(tool for tool in _registry(alert=False).list_tool_definitions() if tool['name'] == 'request_tool_scope')
    for offered in (True, False):
        shown = scheduled_model_tool(form, nothing_new=offered)
        fields = shown['input_schema']['properties']['outcome_updates']['items']['properties']
        assert ('nothing_new' in fields) is offered and ('nothing_new' in shown['description']) is offered
        answer = research_answer_definition(SimpleNamespace(outcomes=_goals('goal')), nothing_new=offered)
        assert ('nothing_new' in json.dumps(answer)) is offered
    call = ToolInvocation('call', 'request_tool_scope', 'job', {'capabilities': [], 'outcome_updates': [_update()]})
    assert outcome_only_scope_receipt(call, research_effort='standard').status == 'completed'
    # A request that also asks for tools is checked against the whole form.
    call = ToolInvocation('call', 'request_tool_scope', 'job', {
        'capabilities': ['web'], 'research_effort': 'standard', 'tool_names': ['browser_read_pages'], 'outcome_updates': [_update()]})
    assert [_registry(alert).apply_scope_request(call)[0].status for alert in (True, False)] == ['completed', 'failed']


def _checkpoint(rows, results):
    goals = _goals(*(row['id'] for row in rows))
    closed = [row for row in rows if 'evidence' in row]
    return {'outcomes': apply_scope(goals, {'outcome_updates': closed}, results, registry=_registry())}


@pytest.mark.parametrize('reason, silent', [('no_verified_match', True), ('verified_match', False), ('insufficient_evidence', False)])
def test_a_check_that_found_nothing_new_ends_silently_only_if_the_decision_agrees(reason, silent):
    read, prompts = _read(), []

    class Provider:
        def create(self, **kwargs):
            prompts.append(kwargs['system'])
            return {'content': [{'type': 'text', 'text': json.dumps(
                {'decision': 'send' if reason == 'verified_match' else 'silent', 'reason': reason})}]}

    result = {'response_fulfilled': True, '_cron_public_sources_only': True, 'tool_results': [read], 'text': '新しい催しはない'}
    _apply_cron_alert_delivery_policy(JOB, result, model_client=Provider(), workflow_checkpoint=_checkpoint([_update()], [read]))
    assert 'closed these findings as nothing new' in prompts[0]
    if reason == 'insufficient_evidence':  # Every goal was proven, so the person is told that the check couldn't decide.
        assert result['text'].startswith(_UNDECIDED_NOTICE) and '新しい催しはない' not in result['text']
        assert result['cron_alert_delivery_reason'] == reason and not result.get('cron_report_failed')
        return
    assert result['cron_alert_delivery_decision'] == 'silent'
    assert bool(result.get('cron_report_failed')) is not silent
    assert result['response_fulfilled'] is silent


def test_an_open_goal_beside_a_closed_one_is_never_sent():
    read = _read()

    class Provider:
        def create(self, **kwargs):
            return {'content': [{'type': 'text', 'text': '{"decision":"send","reason":"verified_match"}'}]}

    result = {'response_fulfilled': False, '_cron_public_sources_only': True, 'tool_results': [read], 'text': '催し'}
    _apply_cron_alert_delivery_policy(JOB, result, model_client=Provider(),
                                      workflow_checkpoint=_checkpoint([_update(), {'id': 'other'}], [read]))
    assert result['cron_alert_delivery_decision'] == 'silent' and result['cron_report_failed']


@pytest.mark.parametrize('alert', [True, False])
def test_an_alert_job_that_stops_with_open_goals_learns_how_to_close_them(monkeypatch, alert):
    from nullion import workflow_recovery

    checkpoint = SimpleNamespace(outcomes=_goals('goal'), open_issues={}, revision=0, recovery_context=lambda *a, **k: {})
    monkeypatch.setattr(workflow_recovery, 'observe_state', lambda state: checkpoint)
    monkeypatch.setattr(workflow_recovery, 'persist_state', lambda state: None)
    update = continuation_update({'tool_registry': _registry(alert), 'tool_results': (), 'messages': ()}, '', [])
    assert ('nothing_new true' in update['messages'][-1]['content'][0]['text']) is alert
