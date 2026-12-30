import json
import threading
import time

import pytest
from hypothesis import given, strategies as st


def test_browser_text_model_views_preserve_complete_empty_heading_evidence():
    from nullion.agent_turn.context import _compact_tool_output_for_model_context, _project_tool_output_for_repair

    metadata = {
        'document_title': '予約案内', 'page_url': 'https://example.test/',
        'headings': [], 'heading_coverage': {'scope_found': True, 'observed_count': 0,
                                           'returned_count': 0, 'truncated': False},
    }
    output = {'text': '本文', **metadata}
    for project in (_compact_tool_output_for_model_context, _project_tool_output_for_repair):
        view = project('browser_extract_text', output)
        assert {key: view[key] for key in metadata} == metadata


@pytest.mark.parametrize('queries', [['甲','乙','丙'], ['uno','dos','tres'], ['أ','ب','ج']])
def test_search_batch_is_bounded_preserves_all_results_and_partial_failures(queries):
    from nullion.tools import ToolRegistry, ToolInvocation, register_search_plugin
    active, peak = 0, 0
    lock = threading.Lock()
    def search(query, limit):
        nonlocal active, peak
        with lock: active += 1; peak = max(peak, active)
        try:
            time.sleep(.06)
            if query == queries[1]: raise ValueError('Source unavailable')
            return [{'title':query, 'url':'https://example.test/'+query, 'snippet':'Current displayed value: 17'}]
        finally:
            with lock: active -= 1
    registry = ToolRegistry(); register_search_plugin(registry, web_searcher=search)
    progress = []
    result = registry.invoke(ToolInvocation('batch','web_search','member',
        {'queries':queries,'independent_queries':True}, progress_callback=progress.append))
    assert result.status == 'completed' and result.output['completed_queries'] == 2
    assert peak == 2 and active == 0
    assert progress[0] == {'pages_checked': 0, 'findings_found': 0,
                           'current_sources': {'searches': queries, 'sites': []}}
    assert [row['query_index'] for row in result.output['results']] == [0,2]
    assert [row['status'] for row in result.output['query_outcomes']] == ['completed','failed','completed']
    assert progress[-1] == {'pages_checked':3,'findings_found':2,
        'source_progress': {'unit':'searches','total':3,'completed':2,'failed':1,'records':2}}


@pytest.mark.parametrize('arguments', [
    {'queries':['a','b']}, {'queries':['a',1],'independent_queries':True},
    {'query':'a','queries':['b'],'independent_queries':True},
    {'queries':['a']*7,'independent_queries':True},
    {'queries':['a'],'independent_queries':'true'},
])
def test_invalid_batch_never_calls_provider(arguments):
    from nullion.tools import _build_web_search_handler, ToolInvocation
    def never(*args):raise AssertionError('Invalid arguments cannot start provider work')
    result = _build_web_search_handler(never)(ToolInvocation('bad','web_search','member',arguments))
    assert result.status == 'failed' and result.output['reason'] == 'invalid_tool_arguments'


def test_search_batch_retries_transient_query_only():
    from collections import Counter
    from urllib.error import HTTPError

    from nullion.tools import ToolInvocation, ToolRegistry, register_search_plugin

    calls = Counter()

    def search(query, limit):
        calls[query] += 1
        if query == '再試行' and calls[query] == 1:
            raise HTTPError('https://example.test/transient', 503, 'Unavailable', {}, None)
        if query == '拒否':
            raise HTTPError('https://example.test/denied', 403, 'Forbidden', {}, None)
        return [{'title': query, 'url': f'https://example.test/{query}', 'snippet': '現在利用できます。'}]

    registry = ToolRegistry()
    register_search_plugin(registry, web_searcher=search)
    result = registry.invoke(ToolInvocation('batch', 'web_search', 'member',
        {'queries': ['成功', '再試行', '拒否'], 'independent_queries': True}))
    assert calls == {'成功': 1, '再試行': 2, '拒否': 1}
    assert [row['status'] for row in result.output['query_outcomes']] == ['completed', 'completed', 'failed']
    assert result.output['query_outcomes'][2]['status_code'] == 403


@pytest.mark.parametrize('cancelled', [False, True])
def test_batch_interruption_keeps_completed_evidence_and_stops_new_work(monkeypatch, cancelled):
    from nullion import tools
    from nullion.public_search_batch import search_batch
    first_completed, release = threading.Event(), threading.Event()
    calls = []
    progress = []
    monkeypatch.setattr(tools, 'tool_execution_remaining_seconds', lambda: 1.08)
    monkeypatch.setattr(tools, 'tool_execution_cancelled',
        lambda: cancelled and first_completed.is_set())
    def read(invocation):
        calls.append(invocation.arguments['query'])
        if invocation.arguments['query'] == '甲':
            first_completed.set()
            return tools.ToolResult(invocation.invocation_id, 'web_search', 'completed',
                {'results': [{'title': '甲', 'url': 'https://example.test/a'}]})
        assert release.wait(2)
        return tools.ToolResult(invocation.invocation_id, 'web_search', 'completed', {'results': []})
    try:
        started = time.monotonic()
        result = search_batch(tools.ToolInvocation('read', 'web_search', 'member',
            {'queries': ['甲', '乙', '丙', '丁'], 'independent_queries': True}, progress_callback=progress.append), read)
        assert time.monotonic() - started < .5
        assert result.status == 'completed' and result.output['completed_queries'] == 1
        assert result.output['results'][0]['url'] == 'https://example.test/a'
        assert len(calls) <= 3
        assert all(row['reason'] == ('request_cancelled' if cancelled else 'source_timeout')
            for row in result.output['query_outcomes'][1:])
        if not cancelled:
            assert progress[-1]['source_progress']['failed'] == 3
    finally:
        release.set()


@pytest.mark.parametrize('saved_history_available', [False, True])
def test_plain_public_reads_are_visible_without_scope_model_connector_inventory_or_io(saved_history_available):
    from nullion.tools import ToolRegistry, ToolSpec, ToolSideEffectClass, ToolRiskLevel, ToolResult
    from nullion.turn_context_policy import build_turn_tool_evidence, turn_tool_registry_for_evidence
    registry = ToolRegistry()
    def never(invocation):raise AssertionError('Listing tools must not execute them')
    for name, effect in [('web_search','read'),('browser_read_pages','read'),('browser_run_task','write'),('email_read','read')]:
        registry.register(ToolSpec(name,name,ToolRiskLevel.LOW,ToolSideEffectClass(effect),False,1),never)
    class Model:
        def create(self, **kwargs):raise AssertionError('Plain turns must not invoke a scope classifier')
    for prompt in ('こんにちは','Hola','مرحبا'):
        evidence = build_turn_tool_evidence(user_message=prompt,conversation_result=None,
            saved_history_available=saved_history_available)
        scoped = turn_tool_registry_for_evidence(registry,evidence=evidence,model_client=Model(),
            user_message=prompt,skip_tool_scope_decision=True)
        names = {row['name'] for row in scoped.list_tool_definitions()}
        assert {'web_search','browser_read_pages'} <= names
        assert not {'browser_run_task','email_read'} & names
        # Visibility must not masquerade as an already selected mission and
        # prevent later planner/mini-agent materialization of the real request.
        assert not {'web_search', 'browser_read_pages'} & set(scoped.turn_tool_scope_decision.requested_tool_names)
        from nullion.turn_context_policy import _tool_scope_decision_has_substantive_scope
        assert not _tool_scope_decision_has_substantive_scope(scoped.turn_tool_scope_decision)


def test_browser_projection_reduces_exact_duplicates_without_losing_records_or_links():
    from nullion.agent_turn.context import _compact_tool_output_for_model_context
    url = 'https://example.test/item?' + 'q=' + 'x'*800
    original = {'result_kind':'browser_page_collection', 'items':[{
        'source_index':i,'title':f'項目{i}','link_text':f'項目{i}', 'url':url+str(i),
        'canonical_url':url+str(i),'price':'$17','unused':None} for i in range(13)],
        'documents':[{'url':'https://example.test/','text':'Current page text',
            'links':[{'url':url,'text':'Exact listing'}]*20, 'link_coverage':{'observed_count':20,'truncated':False}}]}
    before = json.dumps(original, ensure_ascii=False)
    projected = _compact_tool_output_for_model_context('browser_read_pages', original)
    assert json.dumps(original, ensure_ascii=False) == before
    assert len(projected['items']) == 13 and all(row['price']=='$17' for row in projected['items'])
    assert projected['documents'][0]['links'] == [{'url':url,'text':'Exact listing'}]
    assert projected['documents'][0]['link_coverage']['observed_count'] == 20
    assert len(json.dumps(projected,ensure_ascii=False)) < len(before)*.6


def test_search_projection_keeps_every_source_and_exact_long_link():
    from nullion.agent_turn.context import _compact_tool_output_for_model_context
    records = [{'title':f'項目{i}','url':'https://example.test/'+str(i)+'?q='+'x'*700,
        'snippet':'Displayed price $17','query_index':i//5} for i in range(13)]
    compact = _compact_tool_output_for_model_context('web_search',{'result_kind':'public_search_results','results':records})
    assert [row['url'] for row in compact['results']] == [row['url'] for row in records]
    assert compact['results_compaction'] == {'shown':13,'total':13}


def test_public_search_timing_exposes_provider_codes_without_query_or_provider_text():
    from types import SimpleNamespace
    from urllib.error import HTTPError

    from nullion.agent_turn.telemetry import _record_agent_tool_timing
    from nullion.tools import ToolInvocation, ToolRegistry, register_search_plugin

    def provider(query, _limit):
        if query == '秘密の検索':
            raise HTTPError('https://example.test/?token=private-fixture', 429, 'provider-private-fixture', {}, None)
        return [{'title': 'Published opening', 'url': 'https://example.test/start', 'snippet': 'Opens at 10.'}]

    registry = ToolRegistry()
    register_search_plugin(registry, web_searcher=provider)
    invocation = ToolInvocation('search', 'web_search', 'member',
        {'queries': ['秘密の検索', '開館時間'], 'independent_queries': True})
    result = registry.invoke(invocation)
    assert result.status == 'completed'
    events = []
    _record_agent_tool_timing(SimpleNamespace(add_conversation_event=events.append),
        conversation_id='web:fixture', iteration=1, invocation=invocation,
        result=result, duration_ms=12.0, artifact_count=0)
    event, = events
    assert event['search_result_count'] == 1
    assert event['search_query_failures'] == [
        {'query_index': 0, 'reason': 'web_search_failed', 'failure_scope': 'tool', 'status_code': 429}]
    assert all(value not in str(event) for value in ('秘密の検索', 'private-fixture'))

def test_tool_timing_distinguishes_empty_searches_and_counts_rejected_evidence():
    from types import SimpleNamespace

    from nullion.agent_turn.telemetry import _record_agent_tool_timing
    from nullion.tools import ToolInvocation, ToolResult

    events = []
    store = SimpleNamespace(add_conversation_event=events.append)
    for tool, status, output in (
        ('web_search', 'failed', {'result_count': 0, 'reason': 'no_usable_search_results'}),
        ('request_tool_scope', 'completed', {'outcome_validation_errors': [
            {'error': 'unredacted source output'}, {'error': 'unredacted source output'},
        ]}),
    ):
        invocation = ToolInvocation(tool, tool, 'member', {})
        _record_agent_tool_timing(store, conversation_id='web:fixture', iteration=1,
            invocation=invocation, result=ToolResult(tool, tool, status, output), duration_ms=2, artifact_count=0)

    assert events[0]['search_result_count'] == 0
    assert events[1]['outcome_rejection_count'] == 2
    assert 'unredacted source output' not in str(events)


def test_browser_page_timing_does_not_change_partial_batch_recovery():
    from types import SimpleNamespace

    from nullion.agent_turn.destinations import _public_research_source_recovery
    from nullion.agent_turn.telemetry import _record_agent_tool_timing
    from nullion.tools import ToolInvocation, ToolResult

    tool = 'browser_read_pages'
    pages = [
        {'status': 'completed', 'requested_url': 'https://example.test/agenda',
         'page_url': 'https://example.test/agenda', 'read_kind': 'text'},
        {'status': 'failed', 'requested_url': 'https://example.test/missing',
         'read_kind': 'text', 'failure_reason': 'source_error'},
    ]
    result = ToolResult('partial', tool, 'completed', {'result_kind': 'browser_page_collection', 'pages': pages},
                        response_requirements={'_native_page_timings': {'1': {'navigation_ms': 8}}})
    assert _public_research_source_recovery([result], {tool}) == (True, [pages[1]])

    events = []
    _record_agent_tool_timing(SimpleNamespace(add_conversation_event=events.append),
        conversation_id='web:fixture', iteration=1, invocation=ToolInvocation('partial', tool, 'member', {}),
        result=result, duration_ms=10, artifact_count=0)
    assert events[0]['browser_page_timings'] == [{'index': 1, 'status': 'failed', 'navigation_ms': 8}]


def test_recovery_schema_projects_failures_without_hiding_completed_reads():
    from nullion.agent_turn.destinations import _public_research_source_recovery
    from nullion.tools import ToolResult

    tool = 'browser_read_pages'
    pages = [
        {'status': 'failed', 'requested_url': f'https://example.test/{index}',
         'failure_reason': 'source_error', 'read_timing': {'navigation_ms': 5}}
        for index in range(5)
    ]
    output = {'result_kind': 'browser_page_collection', 'pages': pages}
    batch = ToolResult('batch', tool, 'completed', output)
    pending, projected = _public_research_source_recovery([batch], {tool})
    assert pending and len(projected) == 4
    assert all('read_timing' not in page for page in projected)

    pages[0]['terminal_user_action_required'] = True
    assert _public_research_source_recovery([batch], {tool}) == (True, None)

    pages[0].pop('terminal_user_action_required')
    pages[0]['read_constraints'] = {'selector': ['#unexpected']}
    assert _public_research_source_recovery([batch], {tool}) == (True, None)


def _opened(name, tool, *pages, failed=False):
    from nullion.tools import ToolResult

    return ToolResult(name, tool, 'failed' if failed else 'completed', {'result_kind': 'browser_page_collection', 'pages': [
        {'requested_url': f'https://example.test/{page}', 'read_kind': 'text',
         **({'status': 'completed'} if opened else {'status': 'failed', 'failure_reason': 'source_error', 'status_code': 404})}
        for page, opened in pages]}, 'not found' if failed else None)


def _settled(events):
    """What stays open, told the slow way: a page read settles only its pages, any success of the worker settles the worker."""
    from nullion.agent_turn.destinations import _public_research_source_recovery

    reader, worker, left = 'browser_read_pages', 'browser_run_task', {}
    for tool, page, opened in events:
        if opened:
            left.pop(page, None)
            if tool == worker:
                left = {key: by for key, by in left.items() if by != worker}
        else:
            left[page] = tool
    results = [_opened(str(index), tool, (page, opened), failed=not opened and tool == worker)
               for index, (tool, page, opened) in enumerate(events)]
    pending, projected = _public_research_source_recovery(results, {reader, worker})
    assert pending is bool(left)
    # Pages that only the worker missed can't be projected as a failed read.
    assert (projected is None) is (worker in left.values())


@given(st.lists(st.tuples(st.sampled_from(['browser_read_pages', 'browser_run_task']), st.sampled_from('abc'), st.booleans()), max_size=9))
def test_only_the_same_page_or_a_later_success_of_the_worker_settles_a_failure(events):
    _settled(events)


def test_a_wrong_first_address_of_the_worker_never_keeps_the_writer_from_the_whole_pages():
    reader, worker = 'browser_read_pages', 'browser_run_task'
    _settled([(worker, 'guessed', False), (reader, 'home', True), (worker, 'home', True), (reader, 'timetable', True)])
    _settled([(reader, 'guessed', False), (worker, 'home', True)])
    _settled([(worker, 'guessed', False), (reader, 'home', True)])


@pytest.mark.parametrize('report, open_', [
    ({'result_kind': 'source_observations', 'goal_status': 'answered'}, False),
    ({'result_kind': 'source_observations', 'goal_status': 'partial'}, False),
    ({'result_kind': 'source_observations', 'goal_status': 'blocked'}, True),
    ({'result_kind': 'user_choice_required', 'requires_user_choice': True}, True)])
@pytest.mark.parametrize('first', [_opened('first', 'browser_run_task', ('guessed', False), failed=True), None])
def test_a_visit_that_was_blocked_or_only_asks_settles_nothing(first, report, open_):
    from nullion.agent_turn.destinations import _public_research_source_recovery
    from nullion.tools import ToolResult

    first = first or ToolResult('first', 'browser_run_task', 'failed', {}, 'browser gone')
    later = ToolResult('later', 'browser_run_task', 'completed', report)
    assert _public_research_source_recovery([first, later], {'browser_run_task'})[0] is open_
