from tests.test_turn_context_policy_tool_scope import _registry, _spec
from nullion.tools import ToolInvocation
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, build_turn_tool_evidence

from hypothesis import given, settings, strategies as st

from nullion import request_outcomes as ro
from nullion.live_tracking import public_tracker
from nullion.response_fulfillment_contract import operation_failure_reply
from nullion.tools import ToolResult
from nullion.turn_context_policy import _tracker_preparation_only
from nullion.workflow_recovery import WorkflowCheckpoint


@given(st.booleans(), st.integers(0, 5), st.sampled_from(['no_match', 'matched', 'error', None]))
def test_expiry_is_not_a_check(stamped, checks, observation):
    row = public_tracker(dict(state='expired', last_outcome='expired', checks=checks,
                              last_checked_at='2026-01-01' if stamped else None,
                              last_outcome_before_expiry=observation))
    assert row['last_outcome'] == 'expired'
    assert row.get('last_check_outcome') == (observation if stamped and checks else None)


@given(st.lists(st.sampled_from(['fact', 'action', 'setup_preparation', None]), max_size=5),
       st.booleans(), st.booleans())
def test_only_prepared_tracker_can_use_alternative_probe(kinds, live, selected):
    plan = dict(tracking_mode='live' if live else 'clarify',
                required_tool_names=['create_live_tracker'] if selected else [],
                required_outcomes=[dict(kind=k, description='時刻') for k in kinds])
    assert _tracker_preparation_only(plan) == (
        live and selected and kinds.count('action') == 1 and 'setup_preparation' in kinds
        and not set(kinds).difference({'action', 'setup_preparation'}))


@given(st.booleans(), st.integers(0, 4), st.booleans())
def test_failure_summary_requires_current_receipt(retained, probes, completed):
    result = ToolResult('a', 'create_live_tracker', 'completed' if completed else 'failed', {
        'state': 'active', 'source_preparation': {'status': 'verified', 'admitted_probe_count': probes},
        'action_receipt': {'type': 'action_receipt', 'action': 'created', 'object_id': 'owned'},
        'deferred_execution': {'version': 1, 'owner': 'live_tracking', 'phase': 'accepted',
                               'handle': 'owned', 'configuration': {}},
    })
    result.response_requirements = {'_retained_observation': retained}
    failed = ToolResult('b', 'browser_read_pages', 'failed', {})
    text = operation_failure_reply([failed, result], required_tool_names=[failed.tool_name])
    assert ('tracker was created' in text) == bool(completed and probes and not retained)


@settings(deadline=2000)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_document_is_bound_only_to_its_own_source(other, duplicate, unknown, missing):
    urls = ['https://results.test/a', 'https://results.test/b']
    doc = '開館時間は午前九時です。'
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [dict(page_url=u, status='completed', read_kind='text')
                  for u in urls + urls[:int(duplicate)]],
        'documents': [dict(url=u, text=doc) for u in urls]})
    c = WorkflowCheckpoint('r', 'c', '資料')
    c.outcomes = ro.apply_scope({}, {'required_outcomes': [
        dict(id='link', kind='source_link', description='原文')]}, [])
    ref = ro.register_excerpt_reference(read, '/documents/0/text', 0, doc)
    catalog = ro.research_citation_catalog(c, [read], lambda _: True)
    ro.apply_research_answer({'answer': '本文 ' + urls[int(other)], 'outcome_updates': [
        dict(id='link', status='verified', evidence=[{'evidence_ref': 'E0000000000000000' if unknown else ref}])
    ]}, c, [read], None, lambda _: True, citation_catalog={} if missing else catalog)
    assert ro.satisfied(c.outcomes) == (not any((other, duplicate, unknown, missing)))


@given(st.integers(1, 20), st.integers(0, 5), st.booleans(), st.booleans())
def test_check_belongs_to_current_window_and_revision(start, extra, changed, checked):
    job = dict(last_checked_at='2026-01-01', checks=start + extra, window_start_checks=start,
               condition_revision=int(changed), last_outcome_before_expiry='no_match')
    if checked:
        job['last_check_revision'] = int(changed)
    assert ('last_check_outcome' in public_tracker(job)) == bool(extra and (checked or not changed))


@given(st.sampled_from(['browser_snapshot', 'browser_navigate', 'browser_read_pages', 'email_search']),
       st.sampled_from(['https://example.test/path', 'https://me:password@example.test/', None]))
def test_tracker_confirmation_uses_only_browser_host(tool, url):
    from nullion.live_tracking_tools import _browser_probe_hosts

    step = {'tool_name': tool, 'arguments': {'url': url}}
    if tool == 'browser_read_pages':
        step['arguments'] = {'pages': [{}, {'url': url}, {'url': url}]}
    assert _browser_probe_hosts(dict(probe=[step], probe_contexts=[dict(observation_setup=[step])])) == (
        ('example.test',) if tool.startswith('browser_') and url == 'https://example.test/path' else ())


@given(st.booleans(), st.booleans())
def test_multiple_passages_need_one_document(mixed, include_link):
    urls = ['https://library.test/a', 'https://library.test/b']
    read = ToolResult('batch', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [dict(page_url=u, status='completed', read_kind='text') for u in urls],
        'documents': [dict(url=u, text='長い文章') for u in urls]})
    c = WorkflowCheckpoint('r', 'c', '資料')
    c.outcomes = ro.apply_scope({}, {'required_outcomes': [
        dict(id='link', kind='source_link', description='原文')]}, [])
    catalog = ro.research_citation_catalog(c, [read], lambda _: True)
    refs = [ro.register_excerpt_reference(read, '/documents/0/text', 0, '長い'),
            ro.register_excerpt_reference(read, f'/documents/{int(mixed)}/text', 2, '文章')]
    if include_link:
        refs.append(next(key for key, value in catalog.items() if value['url'] == urls[0]))
    ro.apply_research_answer({'answer': '本文 ' + urls[0], 'proofs': [
        dict(outcomes=['link'], refs=refs)]}, c, [read], None, lambda _: True, citation_catalog=catalog)
    assert ro.satisfied(c.outcomes) != mixed


@given(st.sampled_from([None, 'listed_items', 'supplied_only']), st.booleans())
@settings(deadline=2000)
def test_follow_links_preserves_prior_selection(prior, browser):
    registry = _registry()
    registry.register(_spec('browser_read_pages', ('web',)), lambda _: None)
    scoped = ScopedTurnToolRegistry(registry,
        evidence=build_turn_tool_evidence(user_message='資料 https://museum.test/list', conversation_result=None),
        tool_scope_decision=TurnToolScopeDecision(valid=True, web_action='live_research', public_source_scope=prior))
    args = dict(capabilities=['web'], tool_names=['browser_read_pages'], browser_only=browser,
                public_source_scope='follow_links')
    result, _ = scoped.apply_scope_request(ToolInvocation('id', 'request_tool_scope', 'u', args))
    assert result.status == 'completed' and result.output.get('public_source_scope') == prior


@given(st.integers(0, 2), st.booleans())
def test_unavailable_prerequisite_is_recoverable(missing, available):
    from types import SimpleNamespace
    from nullion.live_tracking import observation_preparation
    from nullion.tools import ToolSideEffectClass

    names = ('load', 'wait', 'inspect')
    spec = SimpleNamespace(observation_setup_tools=names, side_effect_class=ToolSideEffectClass.READ,
        delegated_tools=(), source_artifact_extensions=(), source_artifact_only=False,
        requires_approval=False, timeout_seconds=5, input_schema={}, observation_repair_parameters=(),
        observation_setup_arguments={})

    def lookup(name):
        if not available and name == names[missing]:
            raise KeyError(name)
        return spec

    result = observation_preparation({'tool_name': 'source', 'arguments': {}},
        {'observation_setup': [{'tool_name': n, 'arguments': {}} for n in names]},
        SimpleNamespace(get_spec=lookup))
    assert result['status'] == ('ready' if available else 'needs_source_replay')


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_partial_comparison_reuses_existing_recovery(verified, pending, cited, action):
    from nullion.agent_turn.reply import _partial_fact_evidence

    rows = {name: dict(kind=kind, status=status, required=required)
            for name, kind, status, required in [('a', 'fact', 'verified', verified),
                ('b', 'fact', 'pending', pending), ('c', 'source_link', 'verified', cited),
                ('d', 'action', 'pending', action)]}
    assert _partial_fact_evidence(rows) == (verified and pending and cited and not action)


@given(st.sampled_from(['browser_read_pages', 'browser_snapshot', 'email_search', 'create_cron']),
       st.sampled_from(['failed', 'denied', 'completed']), st.booleans())
def test_verified_setup_retires_only_failed_probe_methods(reader, status, setup):
    from nullion.agent_turn.native import _tracker_confirmation_results
    from nullion.agent_turn.policy import _completion_review_scope_contract

    names = ['create_live_tracker', reader]
    scope = ToolResult('s', 'request_tool_scope', 'completed', {
        'required_tool_names': names, 'requested_required_tool_names': names})
    results = [scope, ToolResult('r', reader, status, {}), ToolResult('a', 'create_live_tracker', 'completed', {})]
    projected = _tracker_confirmation_results(results, {reader}, [{'kind': 'setup_preparation' if setup else 'action'}])
    assert (projected is not None) == (reader.startswith('browser_') and status != 'completed' and setup)
    if projected:
        contract = _completion_review_scope_contract(None, projected)
        assert contract['missing_callable_required_tool_names'] == []
        assert contract['requested_required_tool_names'] == ['create_live_tracker']
        assert contract['retired_preparatory_read_tools'] == [reader]
    assert reader in scope.output['required_tool_names'] and reader in scope.output['requested_required_tool_names']


@settings(deadline=2000, max_examples=40)
@given(st.integers(2, 80), st.integers(0, 79), st.booleans())
def test_matched_record_keeps_visible_siblings(count, index, clipped):
    import json
    from nullion.retained_work_context import _inspection_evidence_fields

    index %= count
    links = [{'text': f'候補 №{i}.', 'url': f'https://library.test/{i}'} for i in range(count)]
    result = ToolResult('r', 'browser_read_pages', 'completed', {'documents': [{'links': links}]})
    content = json.dumps(links, sort_keys=True, ensure_ascii=False)
    if clipped:
        content = content[:content.index(links[index]['url']) + 3]
    window = dict(json_pointer='/documents/0/links', offset=0, content=content, matched_literal=links[index]['text'])
    fields = _inspection_evidence_fields(result, window)
    assert len(fields) <= 48
    assert fields[0]['field'] == f'/documents/0/links/{index}/text'
    assert (f'/documents/0/links/{index}/url' in [f['field'] for f in fields[:2]]) != clipped


def test_clipped_literal_does_not_promote_later_duplicate():
    import json
    from nullion.retained_work_context import _inspection_evidence_fields

    links = [dict(text='前半と表示', url='https://library.test/a'), dict(text='表示', url='https://library.test/b')]
    result = ToolResult('r', 'browser_read_pages', 'completed', {'documents': [{'links': links}]})
    content = json.dumps(links, sort_keys=True, ensure_ascii=False)
    start = content.index('表示')
    window = dict(json_pointer='/documents/0/links', offset=start, content=content[start:], matched_literal='表示')
    fields = _inspection_evidence_fields(result, window)
    assert fields[0]['field'] == '/documents/0/links/0/url'
