from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest
from hypothesis import given, strategies as st

from nullion.tools import ToolResult
from nullion.workflow_reasoning import cursor_page_evidence, source_pagination_summary


def page(identity, cursor, following, *, scope='opaque-scope', tool='opaque_read', status='completed', count=1):
    return ToolResult(identity, tool, status, {'source_pagination': cursor_page_evidence(
        scope=scope, cursor=cursor, next_cursor=following, result_count=count)})


@pytest.mark.parametrize('scope', ['選択した範囲', 'النطاق المحدد'])
@pytest.mark.parametrize('tool', ['opaque_read', 'adapter_scan'])
def test_complete_page_chain_preserves_older_nonterminal_flags_without_repeating_pages(scope, tool):
    rows = [page('first', None, 'a', scope=scope, tool=tool),
            page('middle', 'a', 'b', scope=scope, tool=tool),
            page('last', 'b', None, scope=scope, tool=tool)]
    original = [asdict(row) for row in rows]
    result = source_pagination_summary(rows, references={'e0':'first','e1':'middle','e2':'last'})[0]
    assert result['complete'] is True and result['observed_pages'] == result['linked_pages'] == 3
    assert result['linked_result_count'] == 3 and not result['pending_after_invocation_ids']
    assert result['page_invocation_ids'] == ['e0', 'e1', 'e2']
    assert [asdict(row) for row in rows] == original
    assert source_pagination_summary([asdict(row) for row in rows])[0]['complete'] is True


@pytest.mark.parametrize('rows,reason', [
    ([page('first', None, 'a'), page('last', 'b', None)], 'missing_next_page'),
    ([page('last', 'b', None)], 'missing_initial_page'),
    ([page('first', None, 'a'), page('again', 'a', 'a')], 'cursor_cycle'),
    ([page('first', None, 'a'), page('changed', None, 'b')], 'conflicting_page_receipts'),
    ([page('first', None, None), page('unlinked', 'a', None)], 'unlinked_page_receipts'),
    ([page('first', None, 'a'), page('failed', 'a', None, status='failed')], 'missing_next_page'),
])
def test_terminal_page_or_failed_call_cannot_hide_missing_coverage(rows, reason):
    result = source_pagination_summary(rows)[0]
    assert result['complete'] is False and result['reason'] == reason
    if reason == 'missing_next_page': assert result['pending_after_invocation_ids'] == ['first']


def test_scopes_are_separate_and_repeated_same_page_does_not_inflate_coverage():
    rows = [page('one', None, 'a'), page('duplicate', None, 'a'), page('two', 'a', None),
            page('another', None, 'a', scope='another-scope')]
    result = source_pagination_summary(rows)
    assert result[0]['complete'] and result[0]['linked_result_count'] == 2
    assert result[0]['observed_pages'] == 2
    assert result[1]['complete'] is False
    assert all('cursor' not in row and 'next_cursor' not in row for row in result)


@pytest.mark.parametrize('value', [True, -1, '2'])
def test_adapter_page_count_requires_an_actual_nonnegative_integer(value):
    with pytest.raises(ValueError):
        cursor_page_evidence(scope='opaque', cursor=None, next_cursor=None, result_count=value)


def listing_registry():
    from nullion.tools import ToolSideEffectClass

    specs = {name: SimpleNamespace(capability_tags=('account_read',), side_effect_class=ToolSideEffectClass.READ,
                                   input_schema={'properties': {'page_token': {}}} if name != 'detail' else {})
             for name in ('opaque_read', 'other', 'detail')}
    return SimpleNamespace(get_spec=specs.__getitem__)


@given(st.sampled_from(('ok', 'retained', 'reused', 'identity', 'missing', 'blocked', 'error', 'foreign', 'gap')),
       st.booleans(), st.booleans(), st.booleans(), st.integers(0, 100))
def test_runtime_coverage_uses_fresh_native_chains_across_amendments(
        mode, require_other, include_other, reverse, count):
    from nullion.request_outcomes import apply_scope, current_run_verified_evidence, refresh

    registry = listing_registry()
    args = {'capabilities': ['email', 'web', 'local_files'],
            'tool_names': ['opaque_read', 'other', 'detail', 'browser_read_pages', 'file_read'],
            'required_tool_names': ['opaque_read', 'detail'] + (['other'] if require_other else []),
            'required_outcomes': [{'id': 'all', 'kind': 'read_coverage', 'description': 'すべての記録'},
                                  {'id': 'date', 'kind': 'fact', 'description': '期日'}]}
    plan = apply_scope({}, args, [], registry=registry)
    first, last = page('a', None, '秘密', count=count), page('b', '秘密', None, count=0)
    siblings = [page('c', None, None, tool='other')] if include_other else []
    refresh(plan, [first, last, *siblings], registry=registry)
    assert (plan['all']['status'] == 'verified') == (include_other or not require_other)
    plan = apply_scope(plan, {'tool_names': ['file_read'], 'capabilities': ['local_files'],
                              'required_outcomes': args['required_outcomes'][:1]}, [], registry=registry)
    if mode in {'retained', 'reused'}:
        flag = '_retained_observation' if mode == 'retained' else '_native_reused_observation'
        last = replace(last, response_requirements={flag: True})
    elif mode == 'identity':
        last = replace(last, invocation_id='')
    elif mode == 'missing':
        last = replace(last, output={})
    elif mode == 'blocked':
        last = replace(last, output={**last.output, 'executed': False})
    elif mode == 'error':
        last = replace(last, error='途中')
    elif mode == 'foreign':
        last = page('b', '秘密', None, scope='別の接続')
    elif mode == 'gap':
        siblings.append(page('gap', None, '続き', scope='別の検索'))
    reads = [first, last, *siblings, page('x', None, 'z', tool='unrelated'),
             ToolResult('d', 'detail', 'completed', {'id': 'd'}),
             ToolResult('b1', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
                 'pages': [{'status': 'completed', 'page_url': 'https://example.org/page'}]}),
             ToolResult('f1', 'file_read', 'completed', {'path': 'a.txt', 'content': '文字'})]
    if reverse:
        reads.reverse()
    refresh(plan, reads, registry=registry)
    complete = mode == 'ok' and (include_other or not require_other)
    assert plan['all']['status'] == ('verified' if complete else 'pending')
    assert plan['date']['status'] == 'pending'
    assert not list(current_run_verified_evidence(plan, reads))
    assert '秘密' not in str(plan)
    if complete:
        witness, = plan['all']['evidence']
        assert set(witness['page_invocation_ids']) == ({'a', 'b', 'c'} if require_other else {'a', 'b'})
    else:
        assert not plan['all']['evidence']


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_scheduled_fact_recovery_does_not_ask_model_to_verify_read_coverage(complete, required, pending, action):
    from nullion.cron_delivery import _recoverable_cron_facts
    from nullion.request_outcomes import apply_scope, refresh

    registry = listing_registry()
    plan = apply_scope({}, {'tool_names': ['opaque_read'], 'required_tool_names': ['opaque_read'],
        'capabilities': ['calendar'], 'required_outcomes': [
            {'id': 'all', 'kind': 'read_coverage', 'description': '日程', 'required': required},
            {'id': 'item', 'kind': 'action' if action else 'fact', 'description': '日時'}]}, [], registry=registry)
    reads = [page('a', None, 'pending' if pending else None)]
    if not complete:
        reads = [replace(reads[0], output={})]
    refresh(plan, reads, registry=registry)
    scope = dict.fromkeys(('missing_callable_required_tool_names', 'unavailable_required_tool_names',
        'source_selection_required', 'source_resolution_required', 'connector_source_unavailable',
        'missing_connector_app_scope'), False)
    scope['requested_required_tool_names'] = ['opaque_read']
    recovery = _recoverable_cron_facts(SimpleNamespace(outcomes=plan), reads, scope, source_pagination_summary(reads))
    assert recovery == (None if action or (complete and pending) or (required and not complete) else {'item': '日時'})


@given(st.sampled_from(['email_search', 'calendar_list']),
       st.sampled_from(['none', 'principal', 'provider', 'connection', 'credential', 'query']),
       st.sampled_from(['ok', 'truncated', 'missing', 'empty']))
def test_native_cursor_scope_is_bound_at_transport(name, change, shape):
    from io import BytesIO
    import json
    from nullion import tools

    mail = name == 'email_search'
    handler = tools._build_connector_email_search_handler() if mail else tools._build_connector_calendar_list_handler()
    field = 'messages' if mail else 'items'
    listing = {field: [{'id': '甲'}], 'nextPageToken': 'cursor'}
    terminal = {field: [{'id': '乙'}]}
    if shape == 'truncated':
        terminal[field].append({'id': '丙'})
    elif shape == 'missing':
        terminal = {}
    elif shape == 'empty':
        terminal = {'resultSizeEstimate': 0} if mail else {'items': []}
    pages = [listing, terminal, {field: [{'id': '乙'}]}]
    connection = SimpleNamespace(connection_id='initial')
    credential = 'fixture-generation-1'
    base = 'https://example.invalid/'
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(tools, '_connector_connection_for_invocation', lambda *_: connection)
        patch.setattr(tools, '_connector_allowed_base_urls', lambda *_: (base,))
        patch.setattr(tools, '_connector_request_headers', lambda *_: {'X-Account': credential})
        patch.setattr(tools, '_connector_request_target', lambda url, *_a, **_k: (url, None))
        patch.setattr(tools, '_calendar_events_endpoint_for_provider', lambda *_: base + 'events')
        patch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *_: base + 'messages')
        patch.setattr(tools, '_email_search_detail_fetch_limit', lambda: 0)
        patch.setattr(tools, '_build_web_fetch_opener', lambda: SimpleNamespace(
            open=lambda *a, **kw: BytesIO(json.dumps(pages.pop(0)).encode())))
        args = {'provider_id': 'test', 'query': '場所', **({'limit': 1} if mail else {
            'max': 1, 'start': '2028-11-15T00:00:00Z', 'end': '2028-11-19T00:00:00Z'})}
        first = handler(tools.ToolInvocation('first', name, 'web:a', args))
        assert first.status == 'completed', first.error
        if change == 'credential':
            credential = 'fixture-generation-2'
        if change == 'connection':
            connection.connection_id = 'new'
        args = {**args, 'page_token': 'cursor'}
        if change in {'provider', 'query'}:
            args['provider_id' if change == 'provider' else 'query'] = '別'
        principal = 'web:b' if change == 'principal' else 'web:a'
        second = handler(tools.ToolInvocation('second', name, principal, args))
        assert second.status == 'completed', second.error
        assert len(second.output['results']) == int(shape in {'truncated', 'ok'})
        assert 'fixture-generation' not in str(first.output) + str(second.output)
        chains = source_pagination_summary([second, first])
        if change != 'none':
            assert len(chains) == 2 and not any(c['complete'] for c in chains)
        elif shape in {'truncated', 'missing'}:
            from nullion.cron_delivery import _cron_pending_read_page_steps
            from nullion.request_outcomes import apply_scope, refresh

            assert chains[0]['reason'] == 'incomplete_page'
            registry = tools.ToolRegistry()
            tools.register_connector_plugin(registry)
            retry = _cron_pending_read_page_steps([first, second], registry)
            assert list(retry) == ['first'] and retry['first'][1] == args
            clean = handler(tools.ToolInvocation('fresh', name, principal, retry['first'][1]))
            receipts = [second, clean, first]
            repaired, = source_pagination_summary(receipts)
            assert repaired['complete'] and repaired['linked_result_count'] == 2
            assert repaired['incomplete_page_invocation_ids'] == ['second']
            assert repaired['page_invocation_ids'] == ['fresh', 'first']
            assert not _cron_pending_read_page_steps(receipts, registry)
            plan = apply_scope({}, {'tool_names': [name], 'required_tool_names': [name],
                'capabilities': ['email' if mail else 'calendar'], 'required_outcomes': [
                    {'id': 'all', 'kind': 'read_coverage', 'description': '日程'}]}, [], registry=registry)
            refresh(plan, receipts, registry=registry)
            witness, = plan['all']['evidence']
            assert witness['invocation_id'] == 'fresh' and witness['page_invocation_ids'] == ['fresh', 'first']
        else:
            assert len(chains) == 1 and chains[0]['complete']
        assert tools._CONNECTOR_READ_OBSERVATION.get() is None


@given(st.sampled_from(['ok', 'foreign', 'changed', 'malformed', 'partial']))
def test_listing_does_not_replace_native_message_with_another_account_or_id(mode):
    from io import BytesIO
    import json
    from nullion import tools

    base = 'https://example.invalid/'
    account = SimpleNamespace(connection_id='one')
    calls = []

    def wire(*args, **kwargs):
        calls.append(account.connection_id)
        if len(calls) == 1:
            if mode == 'changed':
                account.connection_id = 'two'
            data = {'messages': {'id': 'a'}} if mode == 'malformed' else {
                'messages': [{'id': 'a'}, {}] if mode == 'partial' else [{'id': 'a'}]}
        else:
            data = {'id': 'b' if mode == 'foreign' else 'a', 'snippet': '本文'}
        return BytesIO(json.dumps(data).encode())

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(tools, '_connector_connection_for_invocation', lambda *_: account)
        patch.setattr(tools, '_connector_allowed_base_urls', lambda *_: (base,))
        patch.setattr(tools, '_connector_request_headers', lambda *_: {})
        patch.setattr(tools, '_connector_request_target', lambda url, *_a, **_k: (url, None))
        patch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *_: base + 'messages')
        patch.setattr(tools, '_email_search_detail_fetch_limit', lambda: 1)
        patch.setattr(tools, '_build_web_fetch_opener', lambda: SimpleNamespace(open=wire))
        result = tools._build_connector_email_search_handler()(tools.ToolInvocation(
            'id', 'email_search', 'web:a', {'provider_id': 'fixture', 'query': '空'}))
    assert result.status == 'completed', result.error
    assert source_pagination_summary([result])[0]['complete'] == (mode not in {'malformed', 'partial'})
    assert set(calls) == {'one'}
    if mode != 'malformed':
        row, = result.output['results']
        assert row['id'] == 'a' and (row.get('snippet') == '本文') == (mode in {'ok', 'partial'})


@given(st.booleans(), st.booleans(), st.booleans())
def test_required_listing_does_not_consume_an_optional_listing(required, optional_complete, present):
    from nullion.request_outcomes import apply_scope, refresh

    registry = listing_registry()
    plan = apply_scope({}, {'tool_names': ['opaque_read', 'other'], 'capabilities': ['email'],
        'required_tool_names': ['opaque_read'] if required else [],
        'required_outcomes': [{'id': 'list', 'kind': 'read_coverage', 'description': '目録'}]}, [],
        registry=registry)
    reads = [page('b', None, None if optional_complete else 'next', tool='other')]
    if present:
        reads.append(page('a', None, None))
    refresh(plan, reads, registry=registry)
    assert (plan['list']['status'] == 'verified') == (present if required else optional_complete)


@given(st.sampled_from(['missing', 'truncated', 'repaired', 'foreign', 'reused', 'blocked', 'error']),
       st.booleans(), st.booleans())
def test_code_mode_retries_across_programs_only_for_the_observed_listing(mode, reverse, hint_matches):
    from nullion.code_mode import _native_source_continuations
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.workflow_reasoning import pending_read_page_requests

    registry = ToolRegistry()
    registry.register(ToolSpec('opaque_read', 'scan', ToolRiskLevel.LOW,
                               ToolSideEffectClass.READ, False, 5), lambda _: None)
    first = page('a', None, 'cursor')
    args = {'query': '全件', 'page_token': 'cursor' if hint_matches else 'different'}
    first.output['next_page_request'] = args
    unrelated = page('x', None, 'cursor', scope='other')
    unrelated.output['next_page_request'] = args
    second = page('b', 'cursor', None, scope='foreign' if mode == 'foreign' else 'opaque-scope')
    second.output['source_pagination']['page_complete'] = False
    if mode == 'reused':
        second = replace(second, response_requirements={'_native_reused_observation': True})
    if mode == 'blocked':
        second.output['executed'] = False
    if mode == 'error':
        second = replace(second, error='不可')
    program = [first] if mode == 'missing' else [second]
    history = [first, unrelated] if mode == 'missing' else [first, second, unrelated]
    if mode == 'repaired':
        history.append(page('repaired', 'cursor', None))
    if reverse:
        history.reverse()
    visible = hint_matches and mode in {'missing', 'truncated'}
    steps = _native_source_continuations(program, history, registry, {})
    assert steps == ([{'invocation_id': 'a', 'tool_name': 'opaque_read', 'arguments': args}] if visible else [])
    assert source_pagination_summary(history) == source_pagination_summary([asdict(row) for row in history])
    pending = pending_read_page_requests(history)
    assert pending == pending_read_page_requests([asdict(row) for row in history])
    assert ('a' in pending) == (mode != 'repaired' and hint_matches)


@given(st.sampled_from(['same', 'conflict', 'wrong_request', 'missing', 'stale', 'failed']),
       st.booleans(), st.booleans())
def test_cursor_owner_never_lends_retry_arguments_to_an_unrelated_receipt(mode, reverse, mapping):
    from nullion.workflow_reasoning import pending_read_page_requests

    read = page('a', None, 'token')
    read.output['next_page_request'] = {'query': '第一', 'page_token': 'token'}
    second = page('a', 'token', None) if mode == 'conflict' else page('a', None, 'token')
    second.output['next_page_request'] = {'query': '第一' if mode == 'same' else '第二', 'page_token': 'token'}
    if mode == 'missing':
        second = replace(second, invocation_id='')
    elif mode == 'stale':
        second = replace(second, response_requirements={'_retained_observation': True})
    elif mode == 'failed':
        second = replace(second, status='failed', output={})
    rows = [read, second, page('independent', None, None, scope='他')]
    if reverse:
        rows.reverse()
    if mapping:
        rows = [asdict(row) for row in rows]
    actual = pending_read_page_requests(rows)
    assert actual == ({} if mode in {'conflict', 'wrong_request'} else {
        'a': ('opaque_read', {'query': '第一', 'page_token': 'token'}, read.output['source_pagination']['scope_id'])})
    assert [c['page_invocation_ids'] for c in source_pagination_summary(rows) if c['complete']] == [['independent']]


@given(st.booleans(), st.sampled_from(['empty', 'malformed', 'exact']))
def test_coverage_cannot_use_an_empty_receipt_as_a_witness(reverse, mode):
    from nullion.request_outcomes import apply_scope, refresh

    registry = listing_registry()
    plan = apply_scope({}, {'tool_names': ['opaque_read'], 'capabilities': ['email'],
        'required_outcomes': [{'id': 'list', 'kind': 'read_coverage', 'description': '全件'}]}, [],
        registry=registry)
    valid = page('shared', None, None)
    other = replace(valid, output={'empty': {}, 'malformed': {'source_pagination': {}}, 'exact': valid.output}[mode])
    reads = [valid, other] if reverse else [other, valid]
    refresh(plan, reads, registry=registry)
    assert (plan['list']['status'] == 'verified') == (mode == 'exact')
    assert bool(plan['list']['evidence']) == (mode == 'exact')


@given(st.sampled_from(('failed', 'denied', 'completed')), st.booleans(), st.booleans(), st.booleans())
def test_only_admitted_reader_owns_coverage_after_retry(first, capability_only, required, finished):
    from nullion.request_outcomes import refresh
    from nullion.workflow_recovery import WorkflowCheckpoint

    check = WorkflowCheckpoint('w', 'c', 'g')
    registry = listing_registry()
    metadata = {}
    results = []
    args = {'capabilities': ['email'], 'required_outcomes': [
        {'id': 'all', 'kind': 'read_coverage', 'description': '一覧'}]}
    if not capability_only:
        args['tool_names'] = ['other']
    web = ToolResult('unrelated', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'pages': [{'page_url': 'https://ex.test/', 'status': 'completed', 'read_kind': 'text'}]})

    def observe(status, key):
        metadata[key] = {'arguments': args}
        row = ToolResult(key, 'request_tool_scope', status, {'capabilities': ['email'],
            'available_tools': ['opaque_read', 'detail'],
            'selected_tool_names': [] if capability_only else ['opaque_read'],
            'required_tool_names': ['opaque_read'] if required else []})
        results.append(row)
        check.observe(results, metadata, registry)
        assert not row.output.get('outcome_validation_error')

    observe(first, 'scope')
    refresh(check.outcomes, [web, page('unrelated-read', None, None, tool='other')], registry=registry)
    assert check.outcomes['all']['status'] == 'pending'
    if first != 'completed':
        assert check.outcomes['all']['coverage_source'] == 'unassigned'
        assert not check.outcomes['all'].get('coverage_tools')
        observe('completed', 'retry')
    assert check.outcomes['all']['coverage_tools'] == {'opaque_read': required}
    refresh(check.outcomes, [web, page('bound', None, None if finished else 'next')], registry=registry)
    assert (check.outcomes['all']['status'] == 'verified') == finished


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_page_continuation_honors_coverage_only_when_still_needed(required, pending, callable_now, closed, named):
    from nullion.cron_delivery import scheduled_read_continuation_context
    from nullion.tools import ToolSideEffectClass

    registry = SimpleNamespace(can_invoke_tool=lambda name: callable_now,
        get_spec=lambda name: SimpleNamespace(side_effect_class=ToolSideEffectClass.READ,
                                             requires_approval=False, handler_managed_approval=False))
    def first(name, cursor):
        row = page(name, None, cursor, tool=name)
        row.output['next_page_request'] = {'tool_name': name, 'arguments': {'page_token': cursor}}
        return row
    reads = [first('active', 'next-current'), first('other', 'next-unrelated')]
    if closed:
        reads.append(page('last', 'next-current', None, tool='active'))
    outcomes = {'o': {'kind': 'read_coverage', 'required': required,
                      'status': 'pending' if pending else 'verified', 'coverage_tools': {'active': False}}}
    context = scheduled_read_continuation_context(reads, registry, {'active'} if named else set(), outcomes=outcomes)
    assert bool(context) == (callable_now and not closed and (named or required and pending))
    if context:
        assert 'next-current' in context and 'next-unrelated' not in context


@given(st.permutations(('opaque_read', 'browser_read_pages', 'detail')), st.booleans(),
       st.sampled_from(('opaque_read', 'browser_read_pages')))
def test_mixed_grant_does_not_pick_a_reader_by_availability(order, terminal, selected):
    from nullion.request_outcomes import apply_scope, refresh

    args = {'capabilities': ['web', 'email'], 'required_outcomes': [
        {'id': 'all', 'kind': 'read_coverage', 'description': '全件'}]}
    registry = listing_registry()
    scope = ToolResult('first', 'request_tool_scope', 'completed', {'available_tools': list(order)})
    plan = apply_scope({}, args, [], registry=registry, scope_receipt=scope)
    reads = [page('bound', None, None if terminal else 'next'),
        ToolResult('web', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'page_url': 'https://ex.test/'}]})]
    refresh(plan, reads, registry=registry)
    assert plan['all']['status'] == 'pending'
    retry = ToolResult('second', 'request_tool_scope', 'completed',
                       {'available_tools': list(order), 'selected_tool_names': [selected]})
    plan = apply_scope(plan, args, reads, registry=registry, scope_receipt=retry)
    refresh(plan, reads, registry=registry)
    assert (plan['all']['status'] == 'verified') == (terminal or selected == 'browser_read_pages')
    if plan['all']['evidence']:
        assert plan['all']['evidence'][0]['invocation_id'] == ('web' if selected == 'browser_read_pages' else 'bound')
