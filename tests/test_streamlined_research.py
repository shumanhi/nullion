"""Regression coverage for receipt identity between capture, review and presentation."""
import asyncio
from datetime import date
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from nullion.tools import ToolResult
from nullion.agent_turn.discovery import _itemized_lookup_capacity
from nullion.request_outcomes import _displayable_research_scalar

LABELS = st.sampled_from(['谷間', 'Altura', 'موقع'])
SITE = 'https://example.test/results'


@example("谷間", False, True)
@given(LABELS, st.booleans(), st.booleans())
def test_control_identity_is_capture_local(label, repeat, changed):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import compact_source_observations

    store = PageEvidence('operator', BrowserPolicy())
    controls = [{'text': label, 'label': label, 'tag': 'BUTTON', 'visible': True,
                 'disabled': changed and i == 0} for i in range(2)]

    async def capture():
        return {'url': SITE, 'text': label, 'controls': controls}

    store.text_capture = capture
    state = SimpleNamespace(url=SITE, title=label, dom_state=None, screenshot=None)
    for _ in range(2):
        asyncio.run(store.capture(state))
    rows = [{'label': label, 'semantic_role': 'interface_control', 'source_id': i,
             'control_index': j, 'control_property': 'text'} for i in range(2) for j in range(2)]
    store.retain(BrowserReport(goal_status='answered', next_action='report',
                              observations=rows + (rows[:1] if repeat else [])))
    compact = compact_source_observations(store.result(error=None, elapsed=1, steps=1, done=True))
    # Disabled controls are state evidence, not available choices.
    assert len(compact['observations']) == (2 if changed else 4)
    owners = {(compact['sources'][r['source_index']]['source_id'], r['control_index']):
              r['control_state']['disabled'] for r in compact['observations']}
    assert owners == {(i, j): False for i in range(2) for j in range(2) if j or not changed}
    if changed:
        assert store.rejection_counts['control_property_not_captured'] == 2 + int(repeat)


@given(LABELS, st.sampled_from([0, 1, 2, 3]), st.booleans())
@settings(deadline=None)
def test_calendar_only_inherits_the_owning_section(label, conflict, sibling):
    from nullion.research_dates import schedule_starts

    heading = 'Sun, Dec 20, 2026 - Tue, Dec 22, 2026'
    value = 'Sun\nDec 20\n7:00pm'
    headings = [(1, 'Répertoire'), (2, heading)]
    if sibling:
        headings.append((2, 'Autre'))
    headings.append((3, label))
    text = '\n'.join(title for _, title in headings) + '\n' + value + '\nRépertoire'
    doc = {'text': text, 'atomic_text_capture': True, 'headings': [
        {'level': level, 'text': title} for level, title in headings],
        'heading_coverage': {'scope_found': True, 'truncated': False, 'observed_count': len(headings)}}
    rows = {'a': ToolResult('a', 'browser_read_pages', 'completed', {'documents': [doc]})}
    publication = PublicationEvidence()
    publication.store = SimpleNamespace(get_node=lambda identity: SimpleNamespace(start_char_idx=0))
    ref = {'invocation_id': 'a', 'json_pointer': '/documents/0/text', 'offset': text.index(value), 'value': value}
    selected = {**ref, 'offset': text.index(heading), 'value': heading}
    if conflict == 1:
        selected['invocation_id'] = 'unrelated'
    elif conflict == 2:
        selected['offset'] += 1
    period = publication.schedule_period(ref, {'capture_id': 'x'}, label, rows,
                                         title={}, context=selected if conflict else None)
    if sibling or conflict in (1, 2):
        assert period is None
    else:
        day = _day_in_period(value, *period, schedule=True)
        assert day == date(2026, 12, 20)
        assert schedule_starts(value, calendar_day=day)[0].hour == 19
        assert not schedule_starts(value.replace('Sun', 'Mon'), calendar_day=day)


@given(LABELS, st.booleans(), st.booleans(), st.booleans())
@settings(deadline=None)
def test_date_needs_an_adjacent_same_capture_title_and_unique_month(label, same, adjacent, explicit):
    passage = 'DECEMBER 4'
    body = passage + ('\n' if adjacent else '\nAutre\n') + label
    ref = {'invocation_id': 'a', 'json_pointer': '/documents/0/text', 'offset': 0, 'value': passage}
    title = {**ref, 'invocation_id': 'a' if same else 'b', 'offset': body.index(label), 'value': label}
    page = {'document_title': 'Agenda December 2026' if explicit else 'Agenda December 2026 and January 2027',
            'text': body, 'atomic_text_capture': True}
    rows = {'a': ToolResult('a', 'browser_read_pages', 'completed', {'documents': [page]})}
    month = PublicationEvidence().listing_month(ref, title, rows)
    assert month == (date(2026, 12, 1) if same and adjacent and explicit else None)


@given(st.integers(1, 480), LABELS)
def test_long_heading_stays_bound_and_only_the_display_is_shortened(n, label):
    from nullion.research_presentation import _item_heading

    row = ToolResult('a', 'browser_read_pages', 'completed', {})
    value = label + '\n' + 'x' * n
    name = _displayable_research_scalar(row, value, heading=True)
    assert name == value.replace('\n', ' ')
    item = SimpleNamespace(title=name, source_url=SITE, listed_url=None)
    assert label in _item_heading(item) and len(_item_heading(item)) <= 180
    assert not _displayable_research_scalar(row, value)


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans())
def test_repeated_headings_require_the_selected_record_offset(label, right, other_receipt):
    heading = 'Sun, Dec 20, 2026 - Tue, Dec 22, 2026'
    text = f'{heading}\n{label}\n1:00pm\n{label}\n7:00pm'
    doc = {'text': text, 'atomic_text_capture': True, 'headings': [
        {'level': 2, 'text': heading}, {'level': 3, 'text': label}, {'level': 3, 'text': label}],
        'heading_coverage': {'scope_found': True, 'truncated': False, 'observed_count': 3}}
    rows = {'a': ToolResult('a', 'browser_read_pages', 'completed', {'documents': [doc]})}
    publication = PublicationEvidence()
    publication.store = SimpleNamespace(get_node=lambda identity: SimpleNamespace(start_char_idx=0))
    ref = {'invocation_id': 'a', 'json_pointer': '/documents/0/text', 'offset': text.index('7:00pm'), 'value': '7:00pm'}
    title = {**ref, 'invocation_id': 'b' if other_receipt else 'a', 'value': label,
             'offset': text.rindex(label) if right else text.index(label)}
    period = publication.schedule_period(ref, {'capture_id': 'x'}, label, rows, title=title, context=None)
    assert bool(period) == (right and not other_receipt)


@example(0, False, 'browser')
@given(st.integers(0, 7), st.booleans(), st.sampled_from(['browser', 'search']))
def test_lookup_budget_preserves_unrelated_sources(available, reserved, route):
    budget = SimpleNamespace(required_sources={'browser_read_pages', 'email_read'},
        attempted_sources=set() if reserved else {'email_read'}, native_calls=2,
        limits=lambda: {'native_calls': available + 2})
    expected = max(0, available - int(reserved))
    assert _itemized_lookup_capacity(budget, route) == (expected if route == 'browser' else expected // 2)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_browser_resolution_is_per_invocation(recovered, new_scope, linked, blocked):
    from nullion.research_presentation import research_read_limits

    issue = ToolResult('a', 'browser_read_pages', 'failed',
                       {'pages': [{'status': 'failed', 'status_code': 503}]})
    attempt = ToolResult('b', 'browser_run_task', 'completed',
        {'report_status': 'blocked' if blocked else 'completed', 'steps': 0,
         'execution_audit': {'action_names': []}, 'observations': []})
    history = {'b': {'state': 'recovered'}} if recovered else {}
    checkpoint = SimpleNamespace(open_issues={'a': {'state': 'open'}}, issues=history)
    if linked:
        issue.recovered_by = ('b',)
    receipts = [issue]
    if new_scope:
        receipts.append(ToolResult('s', 'request_tool_scope', 'completed', {}))
    receipts.append(attempt)
    text = research_read_limits(checkpoint, receipts)
    assert ('interactive step' in text) == (blocked and not recovered)
    assert ('503' in text) == (not new_scope and not linked and (not blocked or recovered))


@settings(max_examples=12, deadline=None)
@example("谷間", True, False)
@given(LABELS, st.booleans(), st.booleans())
def test_omitted_receipts_remain_inspectable(label, available, snapshot):
    import json
    from nullion.retained_work_context import inspect_retained, research_document_context

    output = {'result_kind': 'source_observations', 'report_status': 'completed', 'goal_status': 'answered',
              'next_action': 'report', 'completion_scope': 'tool_step', 'page_url': SITE,
              'observations': [{'value': label, 'quote': label, 'semantic_role': 'entity',
                                'source_url': SITE, 'captured_at': 100}]}
    read = ToolResult('native', 'browser_run_task', 'completed', output)
    if snapshot:
        helper = ToolResult('other', 'browser_snapshot', 'completed', {'page_url': SITE,
            'snapshot': {'elements': [{'text': label * 4000, 'tag': 'BUTTON'}]}})
        pointer = '/snapshot/elements/0/text'
    else:
        helper = ToolResult('other', 'browser_find', 'completed',
                            {'result_kind': 'browser_find', 'matches': [{'text': label}]})
        pointer = '/matches/0/text'
    metrics = {}
    receipts = [helper, read]
    packet = research_document_context(receipts, lambda r: True, max_chars=12000,
        include_inspected_text=True, publication=PublicationEvidence(), allow_partial_documents=True,
        can_inspect=available, diagnostics=metrics)
    records = json.loads(packet['content'][0]['text'].splitlines()[-2])
    assert any(v.get('observations') for v in records)
    assert any(v.get('omitted_observation_invocation_ids') == ['other'] for v in records)
    assert bool(metrics.get('inspectable_pages')) == available
    if available:
        examined = inspect_retained({'requests': [{'invocation_id': 'other', 'json_pointer': pointer,
                                                    'offset': 0, 'length': 100}]}, receipts)
        assert examined['windows'][0]['content'].startswith(label)


@given(LABELS, st.booleans(), st.booleans(), st.booleans())
def test_common_prose_requires_a_bound_passage(label, same_id, missing, literal):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    statement = label + ' 72'
    items = tuple(ResearchItem(name, SITE, (
        ResearchItemField('説明', 'fact', statement if literal else '原文', source_url=SITE,
                          statement=statement, statement_ref=None if missing else ('E1' if same_id else name)),), '')
        for name in ('北', '南'))
    visible = render_research_items(items)
    assert visible.count(statement) == (1 if same_id and not missing and not literal else 2)
    if literal:
        left, right = visible.split('**南**')
        assert statement in left and statement in right


@given(st.booleans(), st.booleans())
def test_definite_time_survives_sparse_retries(reverse, confirmed):
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.request_outcomes import _merge_itemized_item

    plan = {'fields': [{'id': 'when', 'label': '時刻', 'kind': 'fact', 'required': True,
                        'qualifies_item': True, 'date_window': {'start_time': '17:00'}}]}

    def item(value=None, outside=False):
        fields = (ResearchItemField('時刻', 'fact', value, outside_date_window=outside),)
        return _VerifiedResearchItem(ResearchItem('北', SITE, fields, ''), 'a', {},
            _FieldReview.assess(plan, fields, None), ('a', 'native', ()))

    rows = [item('19:30' if confirmed else None), item(outside=True)]
    if reverse:
        rows.reverse()
    merged = _merge_itemized_item(*rows, {'itemized': plan})
    assert merged.review.status.outside_required_time == (not confirmed)
    assert merged.complete == confirmed


@settings(deadline=None)
@given(LABELS, st.booleans())
def test_shared_display_window_does_not_merge_distinct_bound_quotes(label, same):
    from nullion.request_outcomes import (
        _project_itemized_research, register_excerpt_reference, register_field_reference,
    )
    from nullion.research_presentation import render_research_items

    texts = [label + ' 25 mm', label + ' 79 mm']
    docs = [{'url': SITE + suffix, 'document_title': name, 'text': '説明', 'atomic_text_capture': True,
             'captured_subject_id': 'id-' + name} for suffix, name in [('/a', '北'), ('/b', '南')]]
    docs.append({'url': SITE + '/all', 'document_title': '比較', 'publisher_article': True,
                 'atomic_text_capture': True, 'text': '\n'.join(texts)})
    read = ToolResult('r', 'browser_read_pages', 'completed',
                      {'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    titles = [register_field_reference(read, f'/documents/{i}/document_title', docs[i]['document_title'],
                                       publication=store) for i in (0, 1)]
    ref = register_excerpt_reference(read, '/documents/2/text', 0, docs[2]['text'], publication=store)
    store.admit([*titles, ref])
    statement = '長さの比較。'
    claims = [{'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'f', 'publication_status': 'supported', 'statement': statement,
         'evidence': {'evidence_ref': ref, 'quote': texts[0 if same else i]}}]} for i, title in enumerate(titles)]
    plan = {'allow_alternative_items': True,
            'fields': [{'id': 'f', 'kind': 'fact', 'label': '寸法', 'presentation': 'synthesis'}]}
    rows = _project_itemized_research(claims, {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert len(rows) == 2
    keys = [row.presentation.fields[0].statement_ref for row in rows]
    assert all(keys) and (keys[0] == keys[1]) == same
    assert render_research_items(tuple(r.presentation for r in rows)).count(statement) == (1 if same else 2)


@example(2, False, 4)
@given(st.integers(1, 6), st.booleans(), st.integers(0, 5))
def test_fallback_keeps_one_checked_source_without_listing_unselected_pages(count, selected, verified):
    from nullion.request_outcomes import _receipt, retained_research_source_links

    unselected = [SITE + '/extra/' + str(i) for i in range(count)]
    linked = [SITE + '/selected/' + str(i) for i in range(verified)]
    urls = linked + unselected
    result = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in urls],
        'documents': [{'url': url, 'atomic_text_capture': True, 'text': '概要'} for url in urls]})
    checkpoint = SimpleNamespace(outcomes={'x': {'required': True, 'status': 'pending', 'kind': 'fact',
                                                'itemized': {'minimum': 2}}})
    for i, url in enumerate(linked):
        checkpoint.outcomes[str(i)] = {'kind': 'source_link', 'status': 'verified', 'required': True,
            'evidence': [{'invocation_id': 'read', 'json_pointer': f'/documents/{i}/url', 'value': url,
                          'receipt': _receipt(result)}]}
    text = retained_research_source_links(checkpoint, [result], lambda r: True,
                                         include_fact_sources=True, single_page_only=not selected)
    assert all(text.count(url) == 1 for url in linked)
    expected = min(count, 5 - verified) if selected or count == 1 else 0
    assert sum(url in text for url in unselected) == expected


@example(0, 1, True, True, '東京')
@given(st.integers(0, 5), st.one_of(st.none(), st.integers(0, 5)), st.booleans(), st.booleans(), LABELS)
def test_history_and_review_bind_observations_to_the_receipt_and_capture_id(owner, other, reverse, text, label):
    from nullion.source_observation_contract import (
        compact_source_observations, source_answer_context, source_review_documents)
    from nullion.conversation_history_tools import browser_snapshot_from_events

    place = dict(source_url=SITE, captured_at=99, visible_text_verified=True)
    detail = {'text_selection': {'line_index': 0}} if text else {'control_index': 0}
    docs = [dict(place, source_id=owner, main_document_text=label),
            dict(place, source_id=other, main_document_text='別の記録')]
    raw = {'result_kind': 'source_observations', 'report_status': 'completed',
           'captured_documents': docs[::-1] if reverse else docs,
           'observations': [dict(place, source_id=owner, quote=label, value=label, semantic_role='entity', **detail)]}
    compact = compact_source_observations(raw, retain_result_page=True)
    receipt = dict(tool_name='browser_run_task', status='completed', invocation_id='a', output=compact)
    event = dict(conversation_id='web:a', turn_id='older', workspace_id='home', tool_results=[receipt])
    snapshot = browser_snapshot_from_events([event], 'web:a', 'home', 60, now=100)
    row, = snapshot['observations']
    assert row['source_id'] == owner and detail.items() <= row.items()
    if owner == other:
        assert 'page' not in snapshot
    else:
        assert snapshot['page']['text'] == label and snapshot['page']['source_id'] == owner
    if owner != other and other is not None:
        # Captures of the same URL at one instant can contain different facts.
        records = [dict(place, source_id=x['source_id'], covers_main_document=True, semantic_role='entity',
                        value=x['main_document_text'], quote=x['main_document_text']) for x in docs]
        outputs = [ToolResult(n, 'browser_run_task', 'completed', {**raw, 'observations': records})
                   for n in ['a', 'b']]
        ctx = source_answer_context(outputs, include_bindings=True)
        assert len(ctx['capture_times']) == 4
        assert all(len(refs) == 1 for refs in ctx['_capture_invocations'].values())
        projected, documents = source_review_documents(outputs)
        assert len(documents) == 4
        for result in projected:
            for source in result.output['sources']:
                assert documents[source['source_document_id']]['text'] == (label if source['source_id'] == owner else '別の記録')


@given(st.sampled_from([None, False, -1, '0', 0, 1]), st.booleans(), st.booleans())
def test_missing_or_malformed_capture_ids_do_not_rebind_quoted_facts(index, legacy, duplicate):
    from nullion.source_observation_contract import quoted_result_page
    metadata = {'source_url': SITE, 'captured_at': 10}
    row = dict(metadata, quote='青', semantic_role='attribute')
    doc = dict(metadata, main_document_text='青い空', visible_text_verified=True)
    if not legacy:
        row['source_id'] = 0
        doc['source_id'] = index
    page = quoted_result_page([row], [doc, doc] if duplicate else [doc])
    assert bool(page) == (not duplicate and (legacy or type(index) is int and index == 0))
    assert quoted_result_page([row], [{**doc, 'visible_text_verified': False}]) is None
    assert quoted_result_page([row], [{**doc, 'source_id': 2}]) is None


@example('browser_read_pages', 1, 20, '太陽')
@given(st.sampled_from(['browser_read_pages', 'fixture_read', 'file_write']),
       st.integers(1, 10), st.integers(1, 20), LABELS)
def test_repair_identity_uses_error_codes_and_ignores_prose_counts_and_arguments(name, n, count, label):
    from nullion.agent_turn.policy import _tool_failure_fingerprint
    from tests.test_browser_repair_contract import repair_result

    def fingerprint(issues, signature='first'):
        result = repair_result(name, kind='correct_arguments', error=label)
        result.output['validation'] = issues
        return _tool_failure_fingerprint(result=result, invocation_signature=signature)

    first = fingerprint([{'type': 'too_long', 'loc': ['a', i], 'msg': label} for i in range(n)])
    repeated = fingerprint([{'type': 'too_long', 'loc': ['a', i], 'msg': 'oo'} for i in range(count)], 'retry')
    assert first == repeated and label not in first
    second = [{'type': 'extra_forbidden'}, {'type': 'literal_error'}]
    assert fingerprint(second) == fingerprint(second[::-1] * count, 'other') != first
    assert fingerprint({'code': 'missing'}) != fingerprint({'code': 'invalid'})
    assert fingerprint([None, {}, {'type': []}]) == fingerprint(None) == fingerprint([])
    assert fingerprint([{'msg': label}]) == fingerprint(None)


@given(st.sampled_from(['failed', 'completed', 'unavailable', 'unrelated']), st.booleans())
@settings(deadline=None)
def test_scheduled_signature_shows_nested_contract_only_while_correcting(status, scheduled):
    import json
    from unittest.mock import patch
    from nullion import code_mode
    from nullion.tools import ToolRegistry
    from nullion.plugins.browser_plugin import register_browser_tools
    from tests.test_browser_repair_contract import repair_result

    with patch.dict('os.environ', {'NULLION_CODE_MODE': 'on'}):
        registry = ToolRegistry()
        register_browser_tools(registry)
        name = 'browser_read_pages'
        results = [repair_result(name, kind='correct_arguments')]
        if status in {'completed', 'unrelated'}:
            results.append(ToolResult('done', name if status == 'completed' else 'other', 'completed', {}))
        state = {'tool_flow_context': {'scheduled_task_run': scheduled}, 'tool_results': results,
                 'code_mode_unavailable_tools': [name] if status == 'unavailable' else []}
        offered = code_mode.offer_code_mode(registry.list_tool_definitions(), registry, state=state)
        program = next(tool for tool in offered if tool['name'] == 'code_mode')
        signatures = json.loads(program['description'].split('Compact scoped signatures: ', 1)[1])
        if status == 'unavailable':
            assert name not in signatures
        elif status == 'completed' and scheduled:
            assert 'input_schema' not in signatures[name]
        else:
            schema = signatures[name]['input_schema']
            assert schema['properties']['pages']['maxItems'] == registry.get_spec(name).input_schema['properties']['pages']['maxItems']
            assert '$defs' in schema


@given(st.sampled_from(['legacy', 'duplicate', 'malformed', 'different']), LABELS, st.booleans())
def test_answer_and_review_share_document_bindings_even_on_collisions(mode, label, reverse):
    from nullion.source_observation_contract import source_answer_context, source_review_documents

    def capture(i, name):
        row = dict(source_url=SITE, captured_at=20, quote=name, value=name, covers_main_document=True,
                   semantic_role='entity')
        if mode != 'legacy':
            row['source_id'] = {'duplicate': 0, 'malformed': '0', 'different': i}[mode]
        return row

    rows = [capture(0, label), capture(1, '別の記録')]
    if reverse:
        rows.reverse()
    split = mode == 'legacy'
    inputs = [[rows[0]], [rows[1]]] if split else [rows]
    results = [ToolResult(f'read-{i}', 'browser_run_task', 'completed',
                          {'result_kind': 'source_observations', 'report_status': 'completed',
                           'observations': entries}) for i, entries in enumerate(inputs)]
    context = source_answer_context(results, include_bindings=True)
    projected, documents = source_review_documents(results)
    assert set(context['capture_documents']) == set(documents)
    assert {item['value'] for item in context['evidence']} == {label, '別の記録'}
    if mode in {'legacy', 'different'}:
        assert len(documents) == 2
        assert {record['text'] for record in documents.values()} == {label, '別の記録'}
        assert all(len(owners) == 1 for owners in context['_capture_invocations'].values())
    else:
        assert not documents
        assert all('source_document_id' not in source for source in projected[0].output['sources'])


@given(st.lists(st.booleans(), min_size=1, max_size=3), st.booleans(), st.booleans())
@example([True, False], True, True)
def test_browser_batch_recovery_preserves_prior_receipts(reused, needs_choice, attempted):
    from nullion.plugins.browser_plugin.backends.session_recovery import BrowserRecoveryRequired
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    from nullion.plugins.browser_plugin.public_page_reads import unavailable_batch

    batch = PageReadBatch(pages=[{'url': SITE, 'read_kind': 'text'} for _ in reused])
    prior = {i: {'status': 'completed', 'reused_from': {'invocation_id': f'old-{i}'}}
             for i, present in enumerate(reused) if present}
    if needs_choice:
        facts = BrowserRecoveryRequired(retry_attempted=attempted).recovery_output()
        pages, _, _ = unavailable_batch(batch, prior, **facts)
    else:
        facts = {'failure_reason': 'browser_busy', 'browser_read_phase': 'lease'}
        pages, _, _ = unavailable_batch(batch, prior, 'browser_busy', browser_read_phase='lease')
    assert len(pages) == len(reused)
    for i, page in enumerate(pages):
        if reused[i]:
            assert page == {'status': 'completed', 'reused_from': {'invocation_id': f'old-{i}'}}
        else:
            assert page == {'status': 'failed', 'read_kind': 'text', 'requested_url': SITE,
                            'failure_scope': 'invocation', **facts}


@settings(deadline=None, max_examples=42)
@given(LABELS, st.sampled_from(['telegram', 'slack', 'discord', 'web']),
       st.sampled_from(['1', '2', '3', '0', '?']), st.booleans(), st.booleans())
@example('谷間', 'telegram', '2', True, False)
@example('谷間', 'web', '1', False, True)
def test_scheduled_recovery_follows_the_exact_delivered_turn(label, channel, reply, valid, earlier):
    from nullion.cron_delivery import _scheduled_check_id, record_cron_delivery_chat_turn
    from nullion.plugins.browser_plugin.backends.session_recovery import BrowserRecoveryRequired
    from nullion.plugins.browser_plugin.browser_config import selected_browser_recovery
    from nullion.runtime_store import RuntimeStore

    store = RuntimeStore()
    cid = channel + ':123'
    i = 0 if earlier else 1
    turns = []
    for n in (0, 1):
        run_id = f'run-{n}'
        publication = f'web-{n}' if channel == 'web' else None
        output = BrowserRecoveryRequired().recovery_output()
        if not valid and n == i:
            output.pop('requires_user_choice')
        token = _scheduled_check_id.set(run_id)
        try:
            turn = record_cron_delivery_chat_turn(store, SimpleNamespace(name=label, id='a'),
                conversation_id=cid, delivery_channel=channel, delivery_target='123',
                publication_id=publication, delivered_text=label,
                browser_recovery_choices=[ToolResult(f'read-{n}', 'browser_read_pages', 'failed', output)])
        finally:
            _scheduled_check_id.reset(token)
        assert turn['turn_id'] == (publication or run_id)
        turns.append(turn['turn_id'])

    def choose(parent):
        return selected_browser_recovery(store, reply=reply, conversation_id=cid,
                                         parent_turn_id=parent, principal_id=cid)
    assert choose(None) is None and choose('unrelated') is None
    mode = {'1': 'configured', '2': 'headless'}.get(reply)
    assert choose(turns[i]) == ({'mode': mode, 'principal_id': cid,
        'source_turn_id': turns[i], 'source_invocation_id': f'read-{i}'} if mode and valid else None)


@given(LABELS, st.booleans(), st.booleans(), st.sampled_from(['action', 'fact']), st.booleans())
@example('موقع', False, True, 'action', False)
@example('موقع', True, True, 'action', True)
@example('موقع', False, False, 'action', True)
def test_confirmed_session_uses_the_planners_action_priority(label, required, resumed, kind, conflict):
    from nullion.agent_turn.resources import _adopt_browser_confirmation
    from nullion.request_outcomes import apply_scope

    declaration = {'id': 'a', 'kind': kind, 'description': label, 'required': required}
    replay = {key: value for key, value in declaration.items() if key != 'required'}
    if conflict:
        replay['required'] = not required
    prior = apply_scope({}, {'required_outcomes': [declaration]}, []) if resumed else {}
    declarations = [replay] if resumed else [declaration, replay]
    invocation = SimpleNamespace(arguments={'capabilities': ['web'], 'required_outcomes': declarations})
    confirmation = {'lease_id': 'l', 'scope': 'old', 'session_id': 's', 'url': SITE}
    state = {'workflow_checkpoint': SimpleNamespace(outcomes=prior), 'cleanup_scope': 'new',
             'tool_flow_context': {'browser_confirmation': confirmation}}
    leases = []
    def adopt(lease_id, **kwargs):
        leases.append((lease_id, kwargs))
        return True
    registry = SimpleNamespace(get_resumable_resource=lambda _: SimpleNamespace(adopt_paused_sessions=adopt))
    notice = _adopt_browser_confirmation(state, registry, invocation)
    expected = required and kind == 'action' and not conflict
    assert bool(notice) is expected
    assert leases == ([('l', {'browser_scope': 'old', 'destination_scope': 'new'})] if expected else [])
    assert ('browser_confirmation' in state['tool_flow_context']) is (not expected)


@given(LABELS, st.permutations(['action', 'fact']), st.booleans())
@example('谷間', ('fact', 'action'), False)
def test_same_id_cannot_change_kind_before_browser_adoption(label, kinds, resumed):
    from nullion.request_outcomes import proposed_required_action

    first, second = [{'id': 'a', 'description': label, 'kind': k} for k in kinds]
    prior = {'a': first} if resumed else {}
    assert not proposed_required_action(prior, [second] if resumed else [first, second])


@given(LABELS, st.sampled_from(['127.0.0.1', 'configured.test']), st.booleans())
@settings(deadline=None)
def test_worker_uses_the_bound_backend_lifecycle_once(label, host, active):
    from unittest.mock import AsyncMock, patch

    from nullion.plugins.browser_plugin.backends import auto_backend
    from nullion.plugins.browser_plugin.browser_tab_lease import playwright_worker_context

    endpoint = f'http://{host}:9321'
    connect = AsyncMock(return_value=SimpleNamespace(contexts=[label]))
    browser = SimpleNamespace(chromium=SimpleNamespace(connect_over_cdp=connect))

    async def attach():
        async with playwright_worker_context(browser, endpoint, 'operator') as pair:
            assert pair == (label, endpoint)

    with (patch.dict('os.environ', {'NULLION_BROWSER_CDP_URL': 'http://other.test:9331',
                                   'NULLION_BROWSER_HEADLESS': 'false'}),
          patch.object(auto_backend, '_is_cdp_reachable_at', return_value=active) as probe,
          patch.object(auto_backend, '_find_chrome', return_value=None) as find):
        asyncio.run(attach())
        if host == '127.0.0.1':
            probe.assert_called_once_with(host, 9321)
        else:
            probe.assert_not_called()
        assert find.call_count == int(host == '127.0.0.1' and not active)
        connect.assert_awaited_once_with(endpoint, timeout=7000)


@given(st.sampled_from(['cancel', 'expired', 'another_owner', 'ready']),
       st.sampled_from(['127.0.0.1', 'localhost', '[::1]']))
@settings(deadline=None)
def test_only_current_worker_may_launch_after_waiting_for_profile_lock(state, host):
    import threading
    from hashlib import sha256
    from contextlib import contextmanager, suppress
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from unittest.mock import patch

    from nullion.plugins.browser_plugin.backends import auto_backend
    from nullion.plugins.browser_plugin.browser_resources import browser_resource_directory

    entered, release = threading.Event(), threading.Event()

    @contextmanager
    def busy(path, **kwargs):
        assert Path(path).stem == sha256(b'http://127.0.0.1:9321').hexdigest()
        entered.set()
        assert release.wait(3)
        yield

    async def attempt():
        task = asyncio.create_task(auto_backend.prepare_desktop_browser(
            f'http://{host}:9321/', deadline=0 if state == 'expired' else None))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            if state == 'cancel':
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
                assert task.cancelled()
        finally:
            release.set()
        if state != 'cancel':
            assert (await task) is (state != 'expired')

    with (TemporaryDirectory() as root,
          patch.dict('os.environ', {'NULLION_HOME': root, 'NULLION_BROWSER_HEADLESS': 'false',
                                   'NULLION_BROWSER_PREFERRED': ''}),
          patch.object(auto_backend, '_find_chrome', return_value='brave-browser'),
          patch.object(auto_backend, '_browser_profile_dir', return_value=Path(root)),
          patch.object(auto_backend, '_is_cdp_reachable_at', side_effect=[False, state == 'another_owner', True]),
          patch('portalocker.Lock', busy), patch.object(auto_backend.subprocess, 'Popen') as launch):
        with browser_resource_directory(Path(root)) as scratch, patch.dict(
                'os.environ', {key: str(scratch) for key in ('TMPDIR', 'TEMP', 'TMP')}):
            asyncio.run(attempt())
        assert launch.call_count == int(state == 'ready')
        if state == 'ready':
            assert not scratch.exists()
            assert all(launch.call_args.kwargs['env'][key] == root for key in ('TMPDIR', 'TEMP', 'TMP'))


@given(LABELS, st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_opened_publisher_origin_is_scoped_to_the_field(label, same, owned, opened, supported):
    from nullion.research_binding import ItemEvidence
    from nullion.research_presentation import ResearchItemField

    owner = SimpleNamespace(source=SITE, scope=())
    item = SimpleNamespace(owner=owner, plan={}, has_candidate_page_ref=False, opened_item_page=False)
    relation = SimpleNamespace(reference={'value': SITE}, same_document=same, opened_item_fact=owned)
    meta = {'source': SITE, 'opened_document_url': opened}
    claim = {'publication_status': 'supported' if supported else 'partial'}
    field = ResearchItemField(label, 'source_link', None, link_authority='publisher')
    result, rejection = ItemEvidence.opened_link(
        item, relation, meta, claim, field, {'link_authority': 'publisher'}, [], [], set())
    assert rejection is None and not item.opened_item_page
    assert result.opened_item_link is (owned and opened and supported)
    assert result.opened_item_origin is (same and owned and opened and supported)

    # Previously retained fields have only the original boolean. Their
    # origin was not captured, even when their link is identical.
    from dataclasses import asdict
    from pydantic import TypeAdapter

    saved = asdict(result)
    del saved['opened_item_origin']
    prior = TypeAdapter(ResearchItemField).validate_python(saved)
    assert prior.opened_item_link == result.opened_item_link and not prior.opened_item_origin


@given(LABELS, st.booleans(), st.booleans(), st.booleans())
@settings(deadline=None)
def test_unrepairable_fact_preserves_reviewed_groups_only(label, unresolvable, selected, bounded):
    from nullion.agent_turn.request import _ModelAnswer
    from nullion.agent_turn.reply import _ResearchReply
    from nullion.workflow_recovery import WorkflowCheckpoint

    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    checkpoint.outcomes = {
        key: {'id': key, 'kind': kind, 'required': True, 'status': status, 'description': key, 'evidence': []}
        for key, kind, status in [('a', 'fact', 'verified'), ('b', 'fact', 'pending'),
                                  ('c', 'source_link', 'verified')]}
    budget = SimpleNamespace(writing=lambda: False, source_completed=lambda row: row.status == 'completed')
    from nullion.tools import ToolRegistry
    registry = ToolRegistry()
    turn = SimpleNamespace(checkpoint=checkpoint, state={"tool_registry": registry}, registry=registry,
                           usage={}, max_iterations=None, results=[], iterations=1, budget=budget)
    writer = SimpleNamespace(sections=False, required_action=False, retained_scope_option=False,
                             bounded=bounded, fresh_links=False)
    source = SimpleNamespace(scope={'capabilities': ['web']}, unopened_links=[])
    attempt = SimpleNamespace(phase='research', response={}, evidence=SimpleNamespace(catalog={'r': 1}))
    parsed = _ModelAnswer(errors=[{'id': 'b', 'resolved_field_mismatch': True,
                                    'unresolvable_reference': unresolvable}])
    reply = _ResearchReply(SimpleNamespace(turn=turn, writer=writer, source=source), attempt, parsed)
    if selected:
        reply.source_groups = [('r', label)]
    reply.answer = 'unsupported'
    step = reply._text_reply(checkpoint.outcomes)
    if unresolvable and selected and bounded:
        assert step is None and label in reply.partial_reply and 'unsupported' not in reply.partial_reply
    else:
        assert not reply.partial_reply
        assert step and step['completion_recovery_pending']
    assert checkpoint.outcomes['b']['status'] == 'pending'


ENDED = dict(phase='research', stop='end_turn', offered=False, controls=None, pages=1, publication=True, pending=True,
             retained=(), submissions=False, accepted=False)


@pytest.mark.parametrize('change', [
    {}, {'pages': 3}, {'phase': 'final_answer'}, {'stop': 'tool_use'}, {'offered': True}, {'controls': object()}, {'pages': 0},
    {'publication': None}, {'pending': False}, {'retained': ({'item': 1},)}, {'submissions': True}, {'accepted': True}], ids=str)
def test_a_turn_that_ends_with_unanswered_pages_gets_one_step_to_submit(change):
    from nullion.agent_turn.request import _ModelAnswer
    from nullion.agent_turn.reply import _ResearchReply
    from nullion.tools import ToolRegistry
    from nullion.workflow_recovery import WorkflowCheckpoint

    now = {**ENDED, **change}
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    checkpoint.outcomes = {'a': {'id': 'a', 'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'a',
                                 'evidence': [], 'itemized': {'fields': []}}}
    registry = ToolRegistry()
    turn = SimpleNamespace(checkpoint=checkpoint, registry=registry, usage={}, max_iterations=None, iterations=1, results=[],
                           state={'tool_registry': registry, 'retained_itemized_results': now['retained']},
                           budget=SimpleNamespace(writing=lambda: False))
    prepared = SimpleNamespace(turn=turn, writer=SimpleNamespace(sections=False, required_action=False),
                               source=SimpleNamespace(item_pending=now['pending'], control_handoff=now['controls']))
    evidence = SimpleNamespace(compact=True, pages=now['publication'], metrics={'projected_document_count': now['pages']})
    attempt = SimpleNamespace(phase=now['phase'], publish_items=now['offered'], evidence=evidence)
    reply = _ResearchReply(prepared, attempt, _ModelAnswer(stop_reason=now['stop'], accepted=now['accepted']))
    assert reply._ended_before_submitting(now['submissions']) is (change in ({}, {'pages': 3}))


@given(LABELS, st.sampled_from(['source_link', 'fact']), st.booleans(), st.booleans(), st.booleans())
def test_link_visibility_comes_from_plan_not_destination(label, kind, required, preference, inferred):
    from nullion.research_item_review import requested_item_link

    spec = {'id': 'a', 'kind': kind, 'label': label, 'required': required}
    if preference:
        spec['lookup_preference'] = True
    if inferred:
        spec['link_authority'] = 'publisher'
    assert requested_item_link(spec) is (kind == 'source_link' and (required or preference or not inferred))


@settings(deadline=None)
@given(st.sampled_from(['ready', 'timeout', 'raw', 'cancelled', 'failed']),
       st.booleans(), st.sampled_from([0, 0.1, 3]))
def test_shared_observation_does_not_turn_slow_pages_into_rejections(state, controls, budget):
    from unittest.mock import AsyncMock
    import pytest
    from playwright.async_api import Error, TimeoutError as BrowserTimeout
    from nullion.plugins.browser_plugin.browser_observation import wait_for_document

    handle = SimpleNamespace(dispose=AsyncMock())
    error = {'timeout': BrowserTimeout('遅延'), 'failed': Error('失敗'),
             'cancelled': asyncio.CancelledError()}.get(state)
    page = SimpleNamespace(evaluate=AsyncMock(return_value=True))
    if state != 'raw':
        page.wait_for_function = AsyncMock(return_value=handle, side_effect=error)
    attempt = wait_for_document(page, budget, controls=controls)
    if budget and state in {'cancelled', 'failed'}:
        with pytest.raises(type(error)):
            asyncio.run(attempt)
    else:
        asyncio.run(attempt)
    if state == 'raw':
        assert page.evaluate.await_count == int(budget > 0)
    else:
        assert page.wait_for_function.await_count == int(budget > 0)
        assert handle.dispose.await_count == int(budget > 0 and state == 'ready')


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans())
def test_capture_failure_is_reported_without_publishing_controller_errors(label, failed, completed):
    from unittest.mock import AsyncMock
    from playwright.async_api import Error
    import pytest
    from nullion.plugins.browser_plugin.adaptive_browser import _capture_ready_page, _PageCaptureError
    from nullion.research_presentation import research_read_limits
    from nullion.source_observation_contract import compact_source_observations

    page = SimpleNamespace(wait_for_function=AsyncMock(return_value=None), is_closed=lambda: False, evaluate=AsyncMock(
        side_effect=Error(label) if failed else None, return_value={'text': label, 'controls': []}))
    if not failed:
        assert asyncio.run(_capture_ready_page(page))['text'] == label
        return
    with pytest.raises(_PageCaptureError):
        asyncio.run(_capture_ready_page(page))
    assert page.evaluate.await_count == 2  # one more read, in case a navigation replaced the document
    status = 'completed' if completed else 'failed'
    output = compact_source_observations({'result_kind': 'source_observations', 'report_status': 'blocked',
        'failure_reason': 'browser_capture_failed', 'page_url': SITE, 'blocker': label, 'observations': []})
    result = ToolResult('c', 'browser_run_task', status, output)
    check = SimpleNamespace(open_issues={'c': {'state': 'open'}}, issues={})
    notice = research_read_limits(check, [result])
    assert 'page controls' in notice and label not in notice


@given(LABELS, st.booleans(), st.booleans(), st.booleans())
def test_capture_continuation_uses_the_live_receipt(label, allow, accepted, shared):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence

    capture = PageEvidence('operator', BrowserPolicy())
    capture.pages = [{'source_id': 4, 'url': SITE, 'visible_text': label, 'captured_at': 1,
                      'controls': [{'text': label}], 'path': None}]
    if accepted:
        capture.observations.append({'label': label, 'value': label, 'evidence_path': None, 'source_id': 4})
    capture.next_action = 'alternative_source'
    capture.pending_controls = [{'source_id': 4, 'control_index': 0}]
    result = capture.result(error='interrupted', elapsed=0.2, steps=0 if shared else 1, done=False,
                            allow_continuation=allow, shared_read=shared)
    assert result['captured_documents'][0]['source_id'] == 4
    assert result['report_status'] == ('partial' if accepted else 'blocked')
    if allow:
        assert result['continuation']['pending_controls'] == capture.pending_controls
    else:
        assert result['next_action'] == 'report' and not result.get('continuation')


@example('谷間', 'html', 'html', {'data': ''}, False)
@example('谷間', 'plain', 'html', {}, False)
@given(LABELS, st.sampled_from(['plain', 'html']), st.sampled_from(['plain', 'html']),
       st.sampled_from([None, {}, {'data': None}, {'data': ''}, {'attachmentId': 'outside'}, {'data': '~'}, {'data': 7}]),
       st.booleans())
def test_missing_inline_part_preserves_one_message_identity(label, missing, usable, body, attachment):
    from base64 import urlsafe_b64encode
    from nullion.tools import _compact_gmail_message

    first = {'mimeType': 'text/' + missing, 'body': body}
    data = urlsafe_b64encode(label.encode()).decode().rstrip('=')
    second = {'mimeType': 'text/' + usable, 'body': {'data': data}, 'filename': 'file.txt' if attachment else ''}
    for kind in ('alternative', 'related'):
        payload = {'mimeType': 'multipart/' + kind, 'parts': [first, second]}
        row = _compact_gmail_message({'id': 'original', 'payload': payload}, include_body=True)
        assert row['id'] == 'original'
        assert row.get('body') == (None if attachment or kind == 'related' else label)
    pointed = {'mimeType': 'multipart/related', 'headers': [
        {'name': 'Content-Type', 'value': 'multipart/related; start="<root>"'}],
        'parts': [second, dict(first, headers=[{'name': 'Content-ID', 'value': '<root>'}])]}
    row = _compact_gmail_message({'id': 'pointed', 'payload': pointed}, include_body=True)
    assert 'body' not in row
    related = {'mimeType': 'multipart/related', 'parts': [first, second]}
    nested = {'mimeType': 'multipart/alternative', 'parts': [related, second]}
    row = _compact_gmail_message({'id': 'nested', 'payload': nested}, include_body=True)
    assert row.get('body') == (None if attachment else label)
    row = _compact_gmail_message({'id': 'single', 'payload': first, 'snippet': label}, include_body=True)
    assert row['body_is_preview'] is True and row['body'] == label


@given(LABELS, st.sampled_from([None, 400, 401, 403, 404, 410, 429, 503]), st.booleans())
def test_mail_failure_retains_the_failed_record_and_reason(label, status, timeout):
    from urllib.error import HTTPError
    from unittest.mock import patch
    from nullion import tools

    def read(identifier):
        if status:
            raise HTTPError(SITE, status, label, {}, None)
        raise TimeoutError(label) if timeout else AttributeError(label)

    with patch.object(tools, '_available_connector_provider_summaries', return_value=[]):
        result = tools._build_email_read_handler(read)(tools.ToolInvocation(
            'read', 'email_read', 'person', {'id': 'selected'}))
    assert result.status == 'failed' and result.output['id'] == 'selected'
    assert result.output.get('http_status') == status
    invalid = status in (400, 404, 410)
    assert ('required_source_tool' in result.output) is invalid
    assert result.output['reason'] == ('invalid_message_id' if invalid else
                                      'source_timeout' if not status and timeout else 'email_read_failed')
    assert label not in result.error


@given(st.sampled_from([400, 401, 403, 404, 410, 429, 503, None]), LABELS)
def test_mail_transport_error_crosses_the_native_connector(status, label):
    from contextlib import ExitStack
    from io import BytesIO
    from urllib.error import HTTPError, URLError
    from unittest.mock import patch
    from nullion import tools

    def transport(*args, **kwargs):
        if status is None:
            raise URLError(TimeoutError())
        raise HTTPError(SITE, status, label, {}, BytesIO(b'{}'))

    with ExitStack() as stack:
        for name, result in {
            '_connector_connection_for_invocation': SimpleNamespace(),
            '_email_messages_endpoint_for_provider': SITE,
            '_connector_allowed_base_urls': (),
            '_connector_request_headers': {},
            '_connector_request_target': (SITE + '/selected', None),
            '_build_web_fetch_opener': SimpleNamespace(open=transport),
            '_available_connector_provider_summaries': [],
        }.items():
            stack.enter_context(patch.object(tools, name, return_value=result))
        reader = tools._build_connector_email_read_handler()
        result = reader(tools.ToolInvocation('read', 'email_read', 'account',
                                             {'id': 'selected', 'provider_id': 'fixture'}))
    assert result.status == 'failed' and result.output['id'] == 'selected'
    assert result.output.get('http_status') == status
    invalid = status in (400, 404, 410)
    assert ('required_source_tool' in result.output) is invalid
    assert result.output['reason'] == ('invalid_message_id' if invalid else
                                      'source_timeout' if not status else 'email_read_failed')
    assert label not in result.error


@given(LABELS, st.sampled_from(['supplied_only', 'listed_items', None]))
def test_browser_mode_contract_follows_current_scope(label, mode):
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, build_turn_tool_evidence
    from nullion.tools import ToolRegistry
    from unittest.mock import patch

    base = ToolRegistry()
    with patch("nullion.plugins.browser_plugin.browser_use_adapter.browser_use_available", return_value=True):
        register_browser_tools(base, model_client_getter=lambda: object())
    name = "browser_run_task"
    original = base.get_spec(name)
    evidence = build_turn_tool_evidence(user_message=label + " " + SITE, conversation_result=None)
    scope = TurnToolScopeDecision(valid=True, web_action="live_research", public_source_scope=mode,
                                  requested_tool_names=(name,), required_tool_names=(name,))
    current = ScopedTurnToolRegistry(base, evidence=evidence, tool_scope_decision=scope)
    projected = next(x for x in current.list_tool_definitions(include={name}) if x['name'] == name)
    listed = next(x for x in current.list_specs() if x.name == name)
    assert projected['input_schema'] == listed.input_schema == current.get_spec(name).input_schema
    assert projected['description'] == listed.description == current.get_spec(name).description
    assert (listed.side_effect_class, listed.requires_approval) == (original.side_effect_class, original.requires_approval)
    modes = projected['input_schema']['properties']['execution_kind']['enum']
    assert (modes == ['read']) is (mode == 'supplied_only')
    assert ('adaptive_interaction' in listed.description) is (mode != 'supplied_only')
    assert 'adaptive_interaction' in original.input_schema['properties']['execution_kind']['enum']


@given(LABELS, st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_preflight_cannot_serve_a_missing_or_sibling_page(label, missing, sibling, failed, followed):
    from nullion.plugins.browser_plugin.browser_reads import BrowserReadFirstPolicy, browser_task_read_preflight
    from nullion.tools import ToolInvocation
    from unittest.mock import Mock

    inv = ToolInvocation('target', 'browser_run_task', label, {'url': SITE, 'task': label})
    policy = BrowserReadFirstPolicy()
    page = {'page_url': SITE, 'status': 'failed' if missing else 'completed', 'requested_url': SITE}
    def observed(key):
        return ToolResult(key, 'browser_read_pages', 'completed', {
            'completed_pages': 1, 'pages': [dict(page, status='completed')]})
    policy.remember_result(inv, observed('old'))
    current = observed('current')
    current.status = 'failed' if failed else 'completed'
    current.output['pages'] = [page] + ([dict(page, page_url=SITE + '/2')] if sibling else [])
    if followed:
        page.update(followed_link={'source_url': SITE}, page_url=SITE + '/destination')
    policy.remember_result(inv, current)
    execute = Mock(return_value=observed('fresh'))
    result = browser_task_read_preflight(SimpleNamespace(_read_first_policy=policy, browser_read_pages=execute), inv)
    fresh = failed or missing or sibling or followed
    assert execute.call_count == int(fresh)
    assert result.output['strategy']['source_invocation_id'] == ('fresh' if fresh else 'current')


@given(st.booleans(), st.sampled_from([None, True, -1, 0, 1, 2]), st.booleans())
def test_worker_cleanup_projection_is_shared(verified, closed, remaining):
    from nullion.source_observation_contract import worker_tab_closed, compact_source_observations

    cleanup = {'verified': verified, 'closed_count': closed, 'remaining_target_ids': ['pending'] if remaining else []}
    receipt = {'result_kind': 'source_observations', 'observations': [], 'browser_tab_cleanup': cleanup}
    expected = verified and type(closed) is int and closed > 0 and not remaining
    assert worker_tab_closed(receipt) is expected
    for compact in [compact_source_observations(receipt), compact_source_observations(receipt, reference_sources=True)]:
        assert bool(compact.get('worker_tab_closed')) is expected
        assert worker_tab_closed(compact) is expected


@given(LABELS, st.sampled_from(['text', 'items', 'detail']), st.booleans())
def test_missing_parent_document_has_a_scoped_repair(label, kind, explicit):
    from unittest.mock import AsyncMock
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation

    backend = SimpleNamespace(run_js=AsyncMock(return_value="about:blank"), navigate=AsyncMock(), close=AsyncMock())
    tools = BrowserTools(backend, SimpleNamespace(), BrowserPolicy())
    request = {'read_kind': kind, 'selector': 'main'}
    if explicit:
        request['url'] = SITE
    inv = ToolInvocation('read', 'browser_read_pages', label, {'pages': [request], 'session_id': 'current'})
    result = tools.browser_read_pages(inv)
    assert result.status == 'failed'
    if explicit:
        assert result.output.get('reason') != 'source_not_ready'
    else:
        assert result.output['reason'] == 'source_not_ready'
        assert result.output['recovery']['kind'] == 'correct_arguments'
        assert result.output['recovery']['retry_tool_name'] == inv.tool_name
        assert result.output['pages'][0]['requested_url'] is None
        assert not backend.navigate.called


@given(LABELS, st.booleans(), st.booleans(), st.sampled_from(['loaded_page', 'unrelated', None]))
def test_blank_read_streak_only_retires_the_unchanged_request(label, handled, planned, stage):
    from nullion.agent_turn.execution import _record_repeated_tool_failure
    from unittest.mock import patch

    repair = {'kind': 'correct_arguments', 'retry_tool_name': 'browser_read_pages',
              'precondition': {'kind': stage} if stage else None, 'argument_constraints': {'url': label}}
    output = {'result_kind': 'browser_page_collection', 'reason': 'source_not_ready', 'session_id': label,
              'recovery': repair, 'pages': [{'status': 'failed', 'failure_reason': 'source_not_ready'}]}
    failure = ToolResult('plan', 'browser_read_pages', 'failed', output)
    batch = SimpleNamespace(state={'enable_repeated_failure_guard': True, 'repeated_failure_limit': 2,
        'code_mode_handles_failure': handled, 'code_mode_active': handled,
        'itemized_fact_read_ids': ('plan',) if planned else (), 'itemized_search_plan': [label]},
        results=[failure], failure_fingerprints={}, registry=None, stalled_read_tools=set(),
        stalled_read_signatures=set(), stalled_read=False)
    call = SimpleNamespace(call_id='plan', name='browser_read_pages', result=failure, safe_read_failure=True,
                           signature='current')
    with patch("nullion.agent_turn.execution._has_retained_read_evidence", return_value=True):
        for i in range(2):
            _record_repeated_tool_failure(batch, call)
            if not i:
                assert not batch.stalled_read_signatures
    expected = stage == 'loaded_page' or (not handled and not planned)
    assert batch.stalled_read_signatures == ({'current'} if expected else set())
    assert not batch.stalled_read_tools


@example('候補', [False, True], True)
@given(LABELS, st.lists(st.one_of(st.none(), st.booleans()), min_size=1, max_size=12), st.booleans())
def test_selection_states_preserve_snapshot_ids_in_both_model_views(label, states, handoff):
    from nullion.agent_turn.context import _compact_tool_output_for_model_context
    from nullion.code_mode import _project_browser_snapshot

    controls = [{"element_id": f"n-{n}", "role": "option", "text": label,
                 **({"selected": state} if state is not None else {})} for n, state in enumerate(states)]
    source = {"snapshot": {"elements": controls}}
    if handoff:
        source["native_interaction"] = {"action_tools": ["browser_click"]}
    native = _compact_tool_output_for_model_context('browser_snapshot', source)
    code = _project_browser_snapshot(source, budget=10000)['snapshot']
    for view in (native, code):
        assert {c["element_id"]: c.get("selected") for c in view["elements"]} == {
            f"n-{n}": state for n, state in enumerate(states)}
        assert all(c["text"] == label for c in view["elements"])


@example("browser_click_id", "ok", "選択")
@example("browser_select_combobox", "different_input", "予約")
@example("browser_type_id", "earlier_binding", "同名")
@given(st.sampled_from(["browser_click_id", "browser_type_id", "browser_select_combobox"]),
       st.sampled_from(["ok", "other_tab", "earlier_binding", "navigation", "executed", "missing_snapshot",
                        "snapshot_url", "intervening_url",
                        "wrong_id", "different_input", "unverified", "partial", "another_action", "other_field"]),
       LABELS)
def test_one_repair_for_rebound_control_only(tool, gap, label):
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.response_sanitizer import _browser_form_action_failed
    from nullion.tools import ToolRegistry
    from nullion.workflow_recovery import WorkflowCheckpoint, recovered_failure_ids

    registry = ToolRegistry()
    checkpoint = WorkflowCheckpoint("control", "c", "goal")
    session = "tab"
    code = "combobox_not_found" if tool == "browser_select_combobox" else "element_not_found"
    output = BrowserTools._control_refresh(SimpleNamespace(tool_name=tool), code, {session})
    output.update(session_id=session, executed=gap == "executed")
    failed = ToolResult("miss", tool, "failed", output)
    first = {"element_id": "old", "query": label} if tool == "browser_select_combobox" else {"element_id": "old"}
    if tool == "browser_type_id":
        first["text"] = label
    second = {**first, "element_id": "new"}
    if gap == "different_input":
        second["text" if tool == "browser_type_id" else "query"] = "異なる"
    metadata = {"miss": {"arguments": first}, "act": {"arguments": second}}
    def snap(key, element):
        return ToolResult(key, "browser_snapshot", "completed", {"session_id": session, "snapshot": {
            "elements": [{"element_id": element, "text": label}] if gap != "partial" else None}})
    rows = ([snap("original", "old")] if gap == "earlier_binding" else []) + [failed]
    if gap == "intervening_url":
        navigated = snap("visited", "elsewhere")
        navigated.output["navigated"] = True
        rows.append(navigated)
    if gap == "snapshot_url":
        metadata["source"] = {"arguments": {"url": SITE}}
    if gap != "missing_snapshot":
        rows.append(snap("source", "sibling" if gap == "wrong_id" else "new"))
    if gap in {"navigation", "another_action"}:
        rows.append(ToolResult("change", "browser_navigate" if gap == "navigation" else "browser_click_id",
                               "completed", {"session_id": session}))
    checkpoint.observe(rows, metadata, registry)
    receipt = {"element_id": "other" if gap == "other_field" else "new",
               ("clicked" if tool == "browser_click_id" else "verified"): gap != "unverified"}
    rows.append(ToolResult("act", tool, "completed", {
        "session_id": "tab2" if gap == "other_tab" else session, "result": receipt}))
    checkpoint.observe(rows, metadata, registry)
    checkpoint.finish(rows, verified=True)
    if gap == "ok":
        assert failed.recovered_by == ("source", "act")
        assert recovered_failure_ids(rows) == {"miss"}
        assert not _browser_form_action_failed(rows)
        assert checkpoint.recovery_context(registry) is None
    else:
        assert not failed.recovered_by and "miss" in checkpoint.open_issues
        assert _browser_form_action_failed(rows)


@example("席", "ok", "ambiguous_combobox")
@given(LABELS, st.sampled_from(["ok", "different_tab", "different_selection", "navigation", "not_ready", "missing_read"]),
       st.sampled_from(["ambiguous_combobox", "combobox_not_found"]))
def test_selection_receipts_without_ids_require_exact_selection_and_ready_read(label, gap, error):
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.response_sanitizer import _browser_form_action_failed
    from nullion.tools import ToolRegistry
    from nullion.workflow_recovery import WorkflowCheckpoint

    tool = "browser_select_combobox"
    data = BrowserTools._control_refresh(SimpleNamespace(tool_name=tool), error, {"a"})
    data.update(session_id="a", selection_id=label)
    failed = ToolResult("missing", tool, "failed", data)
    source = ToolResult("snap", "browser_snapshot", "completed",
                        {"session_id": "a", "navigated": gap == "navigation"})
    choice = ToolResult("selected", tool, "completed", {"session_id": "a", "result": {"verified": True},
                        "selection_id": "different" if gap == "different_selection" else label})
    observed = ToolResult("read", "browser_extract_text", "completed", {
        "session_id": "b" if gap == "different_tab" else "a", "text": label,
        "observation_readiness": {"verified": gap != "not_ready"}})
    rows = [failed, source, choice]
    checkpoint = WorkflowCheckpoint("selection", "c", "goal")
    registry = ToolRegistry()
    checkpoint.observe(rows, {}, registry)
    assert not failed.recovered_by
    if gap != "missing_read":
        rows.append(observed)
    checkpoint.observe(rows, {}, registry)
    assert bool(failed.recovered_by) == (gap == "ok")
    if gap == "ok":
        assert failed.recovered_by == ("selected", "read")
    assert _browser_form_action_failed(rows) == (gap != "ok")


@example("browser_select_combobox", "席", False)
@given(st.sampled_from(["browser_select_combobox", "browser_click_id", "browser_type_id"]), LABELS, st.booleans())
def test_refreshed_same_id_does_not_need_another_read(tool, label, changed):
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.tools import ToolRegistry
    from nullion.workflow_recovery import WorkflowCheckpoint

    code = "combobox_not_found" if tool == "browser_select_combobox" else "element_disabled"
    data = BrowserTools._control_refresh(SimpleNamespace(tool_name=tool), code, {"a"})
    selection = {"selection_id": "same"} if tool == "browser_select_combobox" else {}
    failed = ToolResult("missing", tool, "failed", {**data, **selection, "session_id": "a"})
    target = "different" if changed else "authored"
    snap = ToolResult("source", "browser_snapshot", "completed", {
        "session_id": "a", "snapshot": {"elements": [{"element_id": target, "text": label}]}})
    action = ToolResult("act", tool, "completed", {**selection, "session_id": "a", "result": {
        "element_id": target, "clicked" if tool == "browser_click_id" else "verified": True}})
    args = {"missing": {"arguments": {"element_id": "authored"}}, "act": {"arguments": {"element_id": target}}}
    earlier = ToolResult("earlier", "browser_snapshot", "completed", {
        "session_id": "a", "snapshot": {"elements": [{"element_id": "authored", "text": label, "disabled": True}]}})
    checkpoint = WorkflowCheckpoint("refreshed", "c", "goal")
    checkpoint.observe([earlier, failed, snap, action], args, ToolRegistry())
    assert failed.recovered_by == (() if changed else ("source", "act"))


@given(st.sampled_from(["open", "closed", "missing", "blank"]), st.booleans(), LABELS)
def test_readiness_observes_only_the_requested_open_tab(state, controls, label):
    from unittest.mock import AsyncMock
    from nullion.plugins.browser_plugin.backends.browser_controls import PageOperations

    wait = AsyncMock(return_value=None)
    page = SimpleNamespace(url="about:blank" if state == "blank" else SITE, is_closed=lambda: state == "closed",
                           wait_for_function=wait)
    backend = SimpleNamespace(_pages={"other" if state == "missing" else label: page},
                              _get_page=AsyncMock(side_effect=AssertionError("unexpected new page")))
    asyncio.run(PageOperations.wait_for_document_load(backend, label, 1, controls=controls))
    backend._get_page.assert_not_called()
    assert wait.await_count == int(state == "open")


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans(), st.sampled_from([
    'one', 'linked', 'siblings', 'different', 'missing', 'conflicting', 'partial', 'legacy', 'control', 'blocker']))
def test_observed_attributes_keep_their_native_owner(label, reverse, compact, mode):
    from nullion.request_outcomes import register_field_reference
    from nullion.source_observation_contract import compact_source_observations

    capture = {'source_url': SITE, 'source_id': 0, 'captured_at': 42.0}
    entity = dict(capture, semantic_role='entity', value=label, quote=label, native_observation_index=9)
    other = dict(entity, native_observation_index=5)
    prop = dict(capture, semantic_role='attribute', value='38 €', quote='38 €', native_observation_index=3)
    if mode in ('one', 'linked', 'different', 'missing', 'conflicting', 'control', 'blocker', 'legacy'):
        prop['native_entity_index'] = 9
    if mode == 'different':
        prop['source_id'] = 1
    if mode == 'missing':
        prop['native_entity_index'] = 17
    if mode == 'conflicting':
        prop['captured_at'] = 43.0
    if mode == 'legacy':
        prop.pop('source_id')
    if mode == 'control':
        prop.update(control_index=1, control_state={'tag': 'SELECT', 'observed_property': 'value'})
    if mode == 'blocker':
        prop['evidence_kind'] = 'source_blocker'
    rows = [entity, prop] + ([other] if mode in ('linked', 'siblings') else [])
    if reverse:
        rows.reverse()
    output = {'result_kind': 'source_observations', 'report_status': 'completed', 'goal_status': 'answered',
              'page_url': SITE, 'observations': rows}
    if mode == 'partial':
        output['omitted_observation_count'] = 1
    read = ToolResult('a', 'browser_run_task', 'completed',
                      compact_source_observations(output) if compact else output)
    store = PublicationEvidence()
    parents = {}
    for i, row in enumerate(rows):
        identity = register_field_reference(read, f'/observations/{i}/value', row['value'], publication=store)
        parents[row['native_observation_index']] = store.store.get_node(identity).parent_node.node_id
    assert (parents[9] == parents[3]) == (mode in ('one', 'linked'))
    assert parents.get(5) not in (parents[9], parents[3])


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans(), st.booleans())
def test_native_report_translates_entity_indices_after_filtering(label, reverse, conflict, lost):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import compact_source_observations, observation_relationships

    store = PageEvidence('operator', BrowserPolicy())
    text = f'{label}\n22\n{label} B'
    # The page marks the first two lines as one row.
    store.pages = [{'source_id': 0, 'text_lines': text.split('\n'), 'text': text, 'visible_text': text,
                    'captured_at': 7, 'path': '', 'controls': [], 'url': SITE,
                    'marks': [(0, len(label) + 3, 1, 2), (len(label) + 4, len(text), 1, 2)]}]
    records = [{'label': label, 'semantic_role': role,
                'text_selection': {'source_id': 0, 'start_line': i, 'end_line': i}}
               for i, role in ((0, 'entity'), (2, 'entity'), (1, 'attribute'))]
    if lost:
        records[0]['text_selection'].update(start_line=13, end_line=13)
    if reverse:
        records.reverse()
    start = 2 if reverse else 0
    records[2 - start]['entity_index'] = start
    store.retain(BrowserReport(goal_status='answered', next_action='report', observations=records))
    if conflict:
        records[2 - start]['entity_index'] = 1
        store.retain(BrowserReport(goal_status='answered', next_action='report', observations=records))
    output = compact_source_observations(store.result(error=None, elapsed=1, steps=1, done=True))
    owners, _ = observation_relationships(ToolResult('a', 'browser_run_task', 'completed', output))
    # A later report that names the other row's item cannot move the value there.
    assert owners == ({} if lost else {2 - start: start})


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans(), st.sampled_from(['text', 'value', 'label']))
def test_single_subject_is_report_local_across_retries_and_history(label, separate, explicit, prop):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import compact_source_observations, observation_relationships
    from nullion.conversation_history_tools import browser_snapshot_from_events

    store = PageEvidence('operator', BrowserPolicy())
    text, end = f'{label}\n54\n{label}', len(label) + 3
    store.pages = [{'source_id': 0, 'text_lines': text.split('\n'), 'text': text, 'visible_text': text,
                    'captured_at': 7, 'path': '', 'url': SITE, 'control_places': [(end - 2, end)],
                    'marks': [(0, end, 1, 2), (end + 1, len(text), 1, 2)],
                    'controls': [{'tag': 'INPUT', 'visible': True, 'disabled': False, 'text': '54', 'label': '54', 'value': '54'}]}]
    entities = [{'label': label, 'semantic_role': 'entity',
                 'text_selection': {'source_id': 0, 'start_line': i, 'end_line': i}} for i in (0, 2)]
    detail = {'label': label, 'semantic_role': 'attribute', 'source_id': 0, 'control_index': 0,
              'control_property': prop, 'entity_index': 1 if explicit else None}
    reports = [[detail], entities] if separate else [
        [detail, entities[0]], [entities[1]], [dict(detail, entity_index=44)]]
    for batch in reports:
        store.retain(BrowserReport(goal_status='answered', next_action='report', observations=batch))
    raw = store.result(error=None, elapsed=1, steps=1, done=True)
    compact = compact_source_observations(raw)
    receipt = dict(tool_name='browser_run_task', status='completed', invocation_id='a', output=compact)
    event = dict(conversation_id='web:a', turn_id='older', workspace_id='home', tool_results=[receipt])
    recalled = browser_snapshot_from_events([event], 'web:a', 'home', 60, now=10)
    for output in (raw, compact, recalled):
        assert len(output['observations']) == 3
        owners, _ = observation_relationships(ToolResult('a', 'browser_run_task', 'completed', output))
        assert owners == ({} if separate or prop == 'value' else {0: 1})


@settings(deadline=None)
@example('Times are shown in EST.', 'Today, Sunday, Dec 20, 2026', False, False, 'complete')
@given(st.sampled_from(['', 'Hora local', '時刻は現地時間です', 'Heure locale']),
       st.sampled_from(['2026-12-20', 'Today, Sunday, Dec 20, 2026', '20 décembre 2026']),
       st.booleans(), st.booleans(),
       st.sampled_from(['complete', 'partial', 'conflict', 'different', 'missing', 'ambiguous']))
def test_schedule_heading_never_creates_a_clock_or_borrows_a_day(note, anchor, reverse, hours, case):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    parts = [note, {'different': '2026-12-21', 'missing': 'Dimanche',
                    'ambiguous': '05/06/2026'}.get(case, anchor)]
    if case == 'conflict':
        parts.append('2026-12-21')
    value = '\n'.join(reversed(parts) if reverse else parts).strip()
    window = {'start': '2026-12-20', 'end': '2026-12-20', 'match': 'schedule'}
    if hours:
        window.update(start_time='18:00', end_time='23:59', timezone='America/New_York')
    field = _project_captured_fact(ResearchItemField('日付', 'fact', None),
        {'day_only': not hours, 'date_window': window},
        {'publication_status': 'partial' if case == 'partial' else 'supported', 'evidence': {'quote': value}},
        value, SITE, request_day='2026-12-20')
    assert field.confirmed == (case == 'complete' and not hours)
    if field.confirmed:
        assert field.source_day == date(2026, 12, 20) and field.value == '2026-12-20'


@settings(deadline=None)
@given(st.sampled_from(['ready', 'slow', 'unavailable', 'disconnected', 'cancelled', 'expired']), st.booleans())
def test_worker_retry_cannot_reenter_a_task_or_outlive_its_deadline(mode, worker_timeout):
    from unittest.mock import AsyncMock, patch
    import time

    from playwright.async_api import Error, TimeoutError as PlaywrightTimeout
    from nullion.plugins.browser_plugin.backends import auto_backend
    from nullion.plugins.browser_plugin.browser_tab_lease import playwright_worker_context

    endpoint = 'http://configured.test:9321'
    ok = SimpleNamespace(contexts=['α'])
    slow = PlaywrightTimeout('fixture')
    outcomes = {'ready': [ok], 'slow': [slow, ok], 'unavailable': [slow, slow],
                'disconnected': [Error('closed')], 'cancelled': [asyncio.CancelledError()], 'expired': []}
    calls = AsyncMock(side_effect=outcomes[mode])
    browser = SimpleNamespace(chromium=SimpleNamespace(connect_over_cdp=calls))
    metrics, entries = {}, []

    async def attach():
        deadline = time.monotonic() + (-1 if mode == 'expired' else 2)
        try:
            async with playwright_worker_context(browser, endpoint, 'x', deadline=deadline,
                                                  performance=metrics) as pair:
                entries.append(pair)
                if worker_timeout:
                    raise PlaywrightTimeout('post-attach')
        except (Error, asyncio.CancelledError, TimeoutError) as exc:
            return type(exc)
        return None

    with patch.object(auto_backend, 'prepare_desktop_browser', new_callable=AsyncMock) as prepare:
        failure = asyncio.run(attach())
    prepare.assert_awaited_once()
    assert calls.await_count == len(outcomes[mode]) == metrics.get('attach_attempts', 0)
    assert all(a.args == (endpoint,) and 0 < a.kwargs['timeout'] <= 2000 for a in calls.await_args_list)
    assert metrics['attach_ms'] >= 0
    if mode in ('ready', 'slow'):
        assert entries == [('α', endpoint)] and failure is (PlaywrightTimeout if worker_timeout else None)
    else:
        assert not entries and failure is {'unavailable': PlaywrightTimeout, 'disconnected': Error,
                                           'cancelled': asyncio.CancelledError, 'expired': TimeoutError}[mode]


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans())
def test_expired_handshake_never_claims_a_page_failure(label, cancelled, second):
    from contextlib import nullcontext
    from unittest.mock import AsyncMock, patch

    from playwright.async_api import TimeoutError as PlaywrightTimeout
    from nullion.plugins.browser_plugin import browser_use_adapter
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.backends import auto_backend
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    connect = AsyncMock(side_effect=[PlaywrightTimeout('slow')] * int(second) + [TimeoutError()])
    browser = SimpleNamespace(chromium=SimpleNamespace(connect_over_cdp=connect))
    with (patch.object(browser_use_adapter, 'interaction_lease', return_value=nullcontext()),
          patch('playwright.async_api.async_playwright', return_value=nullcontext(browser)),
          patch.object(auto_backend, 'prepare_desktop_browser', new_callable=AsyncMock),
          patch('nullion.tools.tool_execution_cancelled',
                side_effect=lambda: cancelled and connect.await_count >= int(second))):
        result = asyncio.run(run_adaptive_browser_task(
            browser_use_adapter.BrowserTask(task=label, url=SITE),
            client=object(), principal_id='x', policy=BrowserPolicy(), browser_connection=('http://configured.test', False)))
    assert connect.await_count == int(not cancelled) + int(second)
    assert result['execution_audit']['action_names'] == [] and not result.get('continuation')
    if cancelled:
        assert 'browser_session_recovery' not in result
    else:
        assert result['failure_reason'] == 'browser_connection_unavailable'
        assert result['browser_session_recovery']['shared_session_preserved']


def test_second_handshake_is_cancelled_at_the_original_deadline():
    from contextlib import nullcontext
    from unittest.mock import AsyncMock, patch

    from playwright.async_api import TimeoutError as PlaywrightTimeout
    from nullion.plugins.browser_plugin import browser_use_adapter
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.backends import auto_backend
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    attempts = []

    async def attach(endpoint, *, timeout):
        attempts.append(timeout)
        if len(attempts) == 1:
            raise PlaywrightTimeout('slow')
        await asyncio.Event().wait()

    browser = SimpleNamespace(chromium=SimpleNamespace(connect_over_cdp=attach))
    with (patch.object(browser_use_adapter, 'interaction_lease', return_value=nullcontext()),
          patch('playwright.async_api.async_playwright', return_value=nullcontext(browser)),
          patch.object(auto_backend, 'prepare_desktop_browser', new_callable=AsyncMock)):
        result = asyncio.run(run_adaptive_browser_task(
            browser_use_adapter.BrowserTask(task='調べる', url=SITE), timeout=.2,
            client=object(), principal_id='x', policy=BrowserPolicy(), browser_connection=('http://configured.test', False)))
    assert len(attempts) == 2 and 0 < attempts[-1] <= attempts[0] <= 200
    assert result['failure_reason'] == 'browser_connection_unavailable'
    assert result['execution_audit']['action_names'] == []


@settings(deadline=None)
@given(LABELS, st.permutations([0, 1, 2, 3]), st.booleans(),
       st.sampled_from(['shared', 'different', 'conflict', 'control', 'unassigned', 'blocker', 'missing', 'label', 'text', 'value']))
def test_selected_context_keeps_record_ids(label, order, compact, mode):
    from nullion.source_observation_contract import compact_source_observations, with_source_observation_refs
    from nullion.retained_work_context import index_displayed_candidates

    rows = [dict(source_id=4, captured_at=2, source_url=SITE, native_observation_index=i,
                 semantic_role='entity', value=label, quote=label) for i in (3, 8, 11)]
    point = dict(rows[0], native_observation_index=7, semantic_role='context', native_entity_indices=[3, 11, 25],
                 value='2026-12-26', quote='2026-12-26')
    if mode in ('label', 'text', 'value'):
        point.update(control_index=1, control_state={'observed_property': mode})
    if mode == 'different':
        point['source_id'] = 5
    elif mode == 'conflict':
        point['captured_at'] = 5
    elif mode == 'control':
        point['control_index'] = 1
    elif mode == 'unassigned':
        del point['native_entity_indices']
    elif mode == 'blocker':
        point['evidence_kind'] = 'source_blocker'
    elif mode == 'missing':
        del point['source_id']
    rows.append(point)
    output = dict(result_kind='source_observations', report_status='completed', goal_status='answered',
                  page_url=SITE, observations=[rows[i] for i in order])
    if compact:
        output = compact_source_observations(output)
    read = ToolResult('a', 'browser_run_task', 'completed', output)
    store = PublicationEvidence()
    view = with_source_observation_refs(read, output, publication=store)
    store.admit(view)
    choices = {}
    index_displayed_candidates([view], choices, publication=store, detail_titles={}, articles_as_items=False)
    refs = {r['native_observation_index']: r['evidence_ref'] for r in view['observations']}
    for n in (3, 8, 11):
        assert (refs[7] in choices[refs[n]]['record_refs']) == (mode in ('shared', 'label', 'text') and n in (3, 11))


@given(LABELS, st.booleans(), st.booleans())
def test_report_shared_context_translates_only_accepted_entities(label, retry, dropped):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    store = PageEvidence('member', BrowserPolicy())
    store.pages = [dict(source_id=0, text_lines=[label, '12', '34'], text=label+' 12 34',
                        visible_text=label+' 12 34', captured_at=7, path='', controls=[], url=SITE)]
    rows = [dict(label=label, semantic_role=role, text_selection=dict(source_id=0, start_line=i, end_line=i))
            for i, role in enumerate(['entity', 'context', 'entity'])]
    rows[1]['entity_indices'] = [0, 2, 33]
    if dropped:
        rows[0]['text_selection'].update(start_line=10, end_line=10)
    report = BrowserReport(goal_status='answered', next_action='report', observations=rows)
    store.retain(report)
    if retry:
        store.retain(report)
    assert store.observations[int(not dropped)]['native_entity_indices'] == ([1] if dropped else [0, 2])


@given(LABELS, st.booleans(), st.sampled_from(['attribute', 'context']), st.booleans())
def test_same_passage_with_two_values_keeps_distinct_targets(label, separate, role, reverse):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import compact_source_observations, observation_relationships
    text = quote = f'{label} A 12\n{label} B 34'
    cut = text.index('\n')
    store = PageEvidence('member', BrowserPolicy())
    store.pages = [dict(source_id=0, text_lines=text.splitlines(), text=text, visible_text=text,
                        captured_at=7, path='', controls=[], url=SITE, marks=[(0, cut, 1, 2), (cut + 1, len(text), 1, 2)])]
    rows = [dict(label=label, semantic_role='entity', source_id=0, value=label+' '+suffix, quote=text)
            for suffix in ('A', 'B')]
    facts = [dict(label=label, semantic_role=role, source_id=0, value=v, quote=quote,
                  **({'entity_indices': [i]} if role == 'context' else {'entity_index': i}))
             for i, v in enumerate(('12', '34'))]
    if reverse:
        facts.reverse()
    for batch in ([[facts[0]], [facts[1]]] if separate else [facts]) + [facts[::-1]]:
        store.retain(BrowserReport(goal_status='answered', next_action='report', observations=rows + batch))
    output = compact_source_observations(store.result(error=None, elapsed=1, steps=1, done=True))
    assert len(output['observations']) == 4
    owners, shared = observation_relationships(ToolResult('a', 'browser_run_task', 'completed', output))
    links = shared if role == 'context' else {i: {target} for i, target in owners.items()}
    assert {output['observations'][i]['value']: targets for i, targets in links.items()} == {'12': {0}, '34': {1}}


@settings(deadline=None)
@given(LABELS, st.booleans(), st.sampled_from(['Description', 'Publication date']), st.booleans())
def test_description_sentence_uses_only_named_item_and_capture(label, sibling, field, collection):
    passage = f'{label} 2026-12-26. Otra 2026-12-27.'
    doc = dict(publisher_article=True, publisher_collection=collection, text=f'{label} 2026-12-27.',
               structured_metadata=[{'label': field, 'value': passage}])
    result = ToolResult('a', 'browser_read_pages', 'completed', {'documents': [doc]})
    value = '2026-12-27' if sibling else '2026-12-26'
    claim = dict(invocation_id='a', json_pointer='/documents/0/structured_metadata/0/value',
                 offset=passage.index(value), value=value)
    sentence = PublicationEvidence.supporting_sentence(claim, {'a': result}, label)
    assert bool(sentence) == (field == 'Description' and not sibling and not collection)


@settings(deadline=None)
@given(LABELS, st.sampled_from(['Nov. 23', 'Dec. 26, 2026', '2026-12-26']), st.booleans())
def test_quoted_dates_stay_with_their_original_sentence(label, when, adjacent):
    name = 'Otra' if adjacent else label
    passage = f'{label} 2024. {name} — {when}.'
    doc = dict(publisher_article=True, primary_heading=label, structured_metadata=[
        {'label': 'Description', 'value': passage}])
    result = ToolResult('a', 'browser_read_pages', 'completed', {'documents': [doc]})
    ref = dict(invocation_id='a', json_pointer='/documents/0/structured_metadata/0/value',
               offset=passage.index(when), value=when)
    sentence = PublicationEvidence.supporting_sentence(ref, {'a': result}, label)
    assert sentence == (None if adjacent else f'{label} — {when}.')


@given(LABELS, st.integers(1900, 2099))
@settings(deadline=None)
def test_date_citation_cannot_bridge_a_year_and_the_next_sentence(label, year):
    from nullion.llama_research import containing_source_sentence
    quote = f'{year}. Nov. 23'
    text = f'{label} {quote} — B.'
    assert containing_source_sentence(text, text.index(quote), len(quote)) is None


@settings(deadline=None)
@example("Track prices from New York to Chicago departing", 26, 26, True)
@given(LABELS, st.integers(10, 28), st.integers(10, 28), st.booleans())
def test_shared_date_repetition_must_agree(label, day, again, shared):
    from nullion.research_dates import schedule_day_label

    value = f'{label} 2026-12-{day}\nDec {again}'
    assert schedule_day_label(value, shared=shared) == (date(2026, 12, day) if day == again and shared else None)
    assert schedule_day_label(value + '\n2027-12-19', shared=shared) is None
    assert schedule_day_label(value.splitlines()[0] + ' / Dec 30', shared=shared) is None


@given(LABELS, st.sampled_from(['text', 'label', 'value']))
def test_explicit_context_display_properties_from_browser(label, prop):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import observation_relationships, compact_source_observations
    store = PageEvidence('member', BrowserPolicy())
    control = dict(tag='BUTTON', label=label, text=label, value=label, visible=True, disabled=False)
    store.pages = [dict(source_id=0, text_lines=['A', 'B'], text='A B', visible_text='A B',
                        captured_at=7, path='', controls=[control], url=SITE)]
    entities = [dict(label=label, semantic_role='entity', text_selection=dict(source_id=0, start_line=i, end_line=i))
                for i in (0, 1)]
    fact = dict(label=label, semantic_role='context', source_id=0, control_index=0,
                control_property=prop, entity_indices=[1])
    store.retain(BrowserReport(goal_status='answered', next_action='report', observations=[*entities, fact]))
    output = compact_source_observations(store.result(error=None, elapsed=1, steps=1, done=True))
    _, shared = observation_relationships(ToolResult('a', 'browser_run_task', 'completed', output))
    assert shared == ({} if prop == 'value' else {2: {1}})


@settings(deadline=None)
@given(st.sampled_from([('December 2026', 'Sun Mon Tue Wed Thu Fri Sat'),
                         ('diciembre 2026', 'domingo lunes martes miércoles jueves viernes sábado')]),
       st.sampled_from(['adjacent', 'one', 'both', 'no_month', 'no_header', 'two_months', 'other_day']))
def test_calendar_citation_only_owns_its_selected_day(locale, mode):
    from datetime import datetime
    from nullion.research_dates import calendar_cell_starts, listing_line_index

    month, week = locale
    prefix = [] if mode == 'no_month' else [month, month, 'January 2027']
    if mode == 'two_months':
        prefix.append('January 2027')
    if mode != 'no_header':
        prefix.extend(week.split())
    cell = '20' if mode == 'adjacent' else '20\n18:00\n20:00'
    body = '\n'.join([*prefix, cell, '21', '19:00', '22'])
    start = body.index('\n20\n') + 1
    end = body.index('\n22') if mode == 'other_day' else start + (len('20\n18:00') if mode == 'one' else len(cell))
    hours = (18, 20) if mode == 'both' else (18,) if mode == 'one' else ()
    assert calendar_cell_starts(listing_line_index(body), start, end-start) == tuple(
        datetime(2026, 12, 20, hour) for hour in hours)


@given(LABELS, st.booleans())
def test_discover_candidates_for_one_winner(label, single):
    from nullion.request_outcomes import apply_scope

    plan = {'allow_alternative_items': True, 'fields': [{'id': 'x', 'label': label}]}
    if single:
        plan['requested_count'] = {'count': 1, 'quote': label}
    row = {'id': 'r', 'description': label, 'itemized': plan}
    scope = apply_scope({}, {'required_outcomes': [row]}, [], user_message=label)
    decided = scope['r']['itemized']
    assert decided['allow_alternative_items'] and decided['minimum'] == (1 if single else 3)


@given(LABELS, st.booleans())
def test_calendar_grid_stops_at_another_record_or_month(label, split):
    from nullion.research_dates import calendar_cell_starts, listing_line_index

    header = 'Sun\nMon\nTue\nWed\nThu\nFri\nSat\n'
    before = f'December 2026\nDecember 2026\n{header}20\n19:00\n'
    cell = '20\n19:00' if split else f'20\n{label}\n19:00'
    text = before + 'January 2027\n' + header + cell
    assert not calendar_cell_starts(listing_line_index(text), text.rindex('20\n')+int(split), len(cell))
    indented = before.replace('19:00', '  19:00')
    assert not calendar_cell_starts(listing_line_index(indented), indented.index('20\n'), len('20\n  19:'))
    body = before + 'January 2027\n' + header + '17\n19:00'
    when, = calendar_cell_starts(listing_line_index(body), body.rindex('17\n'), len('17\n19:00'))
    assert when.date() == date(2027, 1, 17)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.sampled_from([SITE, None, 'about:blank']))
def test_closed_interaction_continues_only_pending_controls(closed, pending, interrupted, allowed, source):
    from nullion.agent_turn.destinations import _control_handoff
    from nullion.research_presentation import research_read_limits

    scope = dict(required_tool_names=['browser_run_task'],
                 available_tools=['browser_run_task'] if allowed else [])
    failed = ToolResult('f', 'browser_read_pages', 'failed', {'pages': [{'status': 'failed', 'status_code': 404}]})
    result = ToolResult('r', 'browser_run_task', 'completed', dict(
        result_kind='source_observations', report_status='partial', page_url=SITE,
        terminal_user_action_required=interrupted, browser_tab_cleanup=dict(verified=closed, closed_count=1),
        continuation=dict(kind='alternative_source', tool_names=['browser_run_task'], source_url=source,
                          pending_controls=[dict(source_id=0, control_index=1)] if pending else [])))
    check = SimpleNamespace(open_issues={'f': {}}, issues={})
    active = closed and pending and not interrupted
    handoff = _control_handoff([failed, result], scope)
    assert (handoff.kind if handoff else None) == ('released_controls' if active and allowed and source == SITE else None)
    text = research_read_limits(check, [failed, result])
    assert ('404' in text) != active
    assert ('example.test' in text) == active


@given(LABELS, st.sampled_from([' ', '  ', '\n', '\t']), st.booleans())
def test_repair_does_not_reassign_a_selected_attribute(label, separator, repeat):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    quote = '12 EUR / 12 EUR' if repeat else '12 EUR / 34 EUR'
    store = PageEvidence('member', BrowserPolicy())
    text = f'A {quote}\nB'
    store.pages = [dict(source_id=0, text=text, visible_text=text, captured_at=7, path='', controls=[], url=SITE,
                        marks=[(0, len(text) - 2, 1, 2), (len(text) - 1, len(text), 1, 2)])]
    entities = [dict(label=label, source_id=0, semantic_role='entity', quote=name, value=name) for name in 'AB']
    attempts = [('12 EUR', 0), ('88 EUR', 1)]
    if not repeat:
        attempts.insert(1, ('12'+separator+'EUR', 0))
    for value, target in attempts:
        attribute = dict(label=label, source_id=0, semantic_role='attribute', value=value,
                         quote=quote, entity_index=target)
        store.retain(BrowserReport(goal_status='answered', next_action='report', observations=entities+[attribute]))
    assert len(store.observations) == 3
    assert store.observations[2]['value'] == '12 EUR'
    assert store.observations[2]['native_entity_index'] == 0


@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(["案内", "موعد", "Entradas"]))
def test_listing_navigation_retains_exact_receipts(reverse, stale, opened, label):
    from nullion.agent_turn.destinations import _unattempted_public_listing_links

    target = "https://example.org/event"
    def page(key, url, links):
        return ToolResult(key, "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"page_url": url, "requested_url": url, "status": "completed", "read_kind": "text"}],
            "documents": [{"url": url, "text": label, "links": links}]})
    rows = [page(k, "https://example.org/" + k, [{"text": label, "url": target}]) for k in ("a", "b")]
    if stale:
        rows[0].response_requirements = {"_retained_observation": True}
    if reverse:
        rows.reverse()
    if opened:
        rows.append(page("c", target, []))
    records = []
    pending = _unattempted_public_listing_links(rows, {}, listing_candidates=records)
    from nullion.agent_turn.destinations import _public_destination_candidates
    source = SimpleNamespace(unopened_links=pending, listing_candidates=records,
                             ledger={"candidates": [{"url": target, "title": "別名"}]})
    choices = _public_destination_candidates(rows, source)
    assert list(choices) == ([] if opened else [target])
    assert choices.get(target, []) == [
        {k: row[k] for k in ("title", "invocation_id", "json_pointer")} for row in reversed(records)]
    assert (target in pending) == (not opened)
    assert {r["invocation_id"] for r in records} == (set() if opened else {"b"} if stale else {"a","b"})
    assert all(r["title"] == label and r["url"] == target and
               r["json_pointer"] == "/documents/0/links/0/url" for r in records)


@given(st.sampled_from([None, {}, {"unconfirmed_dispatches": 1}]), st.booleans())
def test_interrupt_notice_uses_only_current_dispatch(performance, replaced):
    from nullion.research_presentation import research_read_limits

    task = ToolResult("task", "browser_run_task", "completed", {
        "page_url": "https://example.org/a", "report_status": "blocked",
        "failure_reason": "browser_interaction_interrupted", "performance": performance})
    rows = [task]
    if replaced:
        rows.append(ToolResult("latest", "browser_run_task", "completed", {"report_status": "completed"}))
    text = research_read_limits(None, rows)
    assert ("avoid repeating" in text) == (bool(performance) and not replaced)


@given(st.integers(10, 25), st.booleans())
def test_latest_discovery_keeps_room_for_current_selection(count, search_last):
    from nullion.agent_turn.destinations import _public_destination_candidates, _unattempted_public_listing_links
    url = "https://example.org"
    reads = [ToolResult("a", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"page_url": url, "status": "completed", "read_kind": "text"}],
        "documents": [{"url": url, "text": "案内", "links": [
            {"url": f"{url}/{i}", "text": str(i)} for i in range(count)]}]})]
    searches = [ToolResult(k, "web_search", "completed", {"result_kind": "public_search_results",
                "results": [{"url": url+"/"+k, "title": k}]}) for k in ("b","c")]
    rows = reads + searches if search_last else searches + reads
    records = []
    pending = _unattempted_public_listing_links(rows, {}, listing_candidates=records)
    source = SimpleNamespace(unopened_links=pending, listing_candidates=records, ledger=None)
    choices = _public_destination_candidates(rows, source)
    assert list(choices)[:2] == [url+"/"+k for k in (("c","b") if search_last else ("0","1"))]
    assert len(choices) <= 10


@given(st.sampled_from(["選択", "عرض", "Entradas"]), st.booleans(), st.booleans())
def test_retry_identity_and_recovery_share_owned_read(label, owned, invocation):
    from nullion.agent_turn.policy import _tool_failure_fingerprint
    from nullion.agent_turn.destinations import _public_research_source_recovery

    def failure(value):
        page = {"status":"failed", "requested_url":"https://example.org/list", "read_kind":"detail",
                "failure_reason":"source_link_unavailable", "failure_scope":"invocation" if invocation else "source"}
        row = ToolResult("r","browser_read_pages","failed",{"result_kind":"browser_page_collection","pages":[page]})
        constraints = {"follow_link_text": value}
        if owned:
            constraints["retain_link_source"] = {"selector": "main", "row_selector": "li",
                "context": [{"selector": "p", "text": label}], "fields": {"title": "a"}}
        if owned:
            row.response_requirements = {"_native_page_read_constraints":{"0":constraints}}
        else:
            page["read_constraints"] = constraints
        return row
    first, other = failure(label), failure(label+"2")
    def key(row, signature):
        return _tool_failure_fingerprint(result=row, invocation_signature=signature)
    assert key(first, "a") == key(first, "b") == key(failure("  " + label + "\t"), "c")
    assert (key(first, "a") != key(other, "a")) == invocation
    needed, failures = _public_research_source_recovery([first, other], {"browser_read_pages"})
    assert needed and [f["read_constraints"]["follow_link_text"] for f in failures] == [label, label+"2"]


@given(st.sampled_from(["Today, Monday, Dec 21, 2026", "21 décembre 2026", "2026年12月21日"]),
       st.sampled_from(["2026-12-21", "Dec 21, 2026", "2026-12-22", "Dec 21", "2026-12-21 12:00"]))
@settings(deadline=None)
def test_equivalent_displayed_days_need_full_same_day(value, quote):
    from nullion.research_dates import same_displayed_day
    assert same_displayed_day(value, quote) == (quote in {"2026-12-21", "Dec 21, 2026"})
    assert not same_displayed_day(value + "\n2026-12-22", quote)
    assert not same_displayed_day("12/10/2026", "2026-12-10")


@settings(deadline=None)
@given(st.sampled_from(["model_call_limit", "native_call_limit", "focused_limit", None]),
       st.booleans(), st.booleans())
def test_empty_research_uses_current_limit_after_specific_issues(reason, active, specific):
    from nullion.research_budget import ResearchBudget

    from nullion.request_outcomes import apply_research_answer
    from nullion.workflow_recovery import WorkflowCheckpoint

    budget = ResearchBudget(active=active, reason=reason)
    rows = [
        ToolResult("old", "browser_run_task", "completed", {
            "report_status": "blocked", "failure_reason": "browser_navigation_failed"}),
        ToolResult("handoff", "browser_run_task", "completed", {
            "native_interaction": {"session_id": "a", "action_tools": {"click": "browser_click_id"}}}),
        ToolResult("s", "request_tool_scope", "completed", {"selected_tool_names": ["browser_snapshot"]}),
        ToolResult("snapshot", "browser_snapshot", "completed", {"session_id": "a"}),
    ]
    if specific:
        rows.append(ToolResult("r", "browser_run_task", "completed", {
            "report_status": "blocked", "failure_reason": "browser_busy"}))
    checkpoint = WorkflowCheckpoint("x", "y", "z")
    checkpoint.outcomes = {"id": {"id": "id", "kind": "fact", "status": "pending", "required": True,
        "description": "山", "itemized": {"fields": [{"id": "x", "label": "山", "kind": "fact", "required": True}]}}}
    note = apply_research_answer({"items": []}, checkpoint, [], None, lambda row: False,
        read_attempts=rows, reached_call_limit=budget.reached_call_limit)
    assert ("research limit" in note) == (active and reason in {"model_call_limit", "native_call_limit"} and not specific)
    assert "could not open" not in note
    assert ("still in use" in note) == specific


@given(st.integers(1, 8), st.integers(0, 9), st.booleans(), st.booleans())
def test_reserving_answer_agrees_with_next_provider_phase(limit, used, active, native_limit):
    from nullion.research_budget import ResearchBudget, prepare_model_request

    def budget():
        return ResearchBudget(approved_limits={"model_calls": limit, "native_calls": 1},
                              model_calls=used, active=active, native_calls=int(native_limit))

    check, actual = budget(), budget()
    writing = check.writing(reserve_answer=True)
    attempt = prepare_model_request({}, actual)
    assert writing == (active and (native_limit or used + 1 >= limit))
    assert writing == bool(attempt and attempt.phase == "writing")
    assert check.reason == actual.reason
    assert check.model_calls == used and check.writing_calls == 0
    assert check.writing() == writing


@given(LABELS, st.integers(0, 1))
@settings(deadline=None)
def test_pending_resolution_precedes_accepted_partial_answer(label, nudges):
    from nullion.agent_turn.finalize import _ReplyDraft
    from nullion.agent_turn.provider import _can_retry_research_publication
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry
    from nullion.workflow_recovery import WorkflowCheckpoint, MAX_RECOVERY_ROUNDS

    prior = ToolResult("r", "browser_read_pages", "completed", {"documents": [{"url": SITE, "text": label}]})
    scope = ToolResult("s", "request_tool_scope", "completed",
                       {"source_resolution_required": True, "source_evidence_verified": True})
    checkpoint = WorkflowCheckpoint("w", "c", "g", recovery_rounds=MAX_RECOVERY_ROUNDS)
    checkpoint.outcomes = {"f": {"id": "f", "kind": "fact", "required": True, "status": "pending",
                                 "description": label, "evidence": []}}
    state = {"tool_results": [prior, scope], "workflow_checkpoint": checkpoint, "tool_registry": ToolRegistry(),
             "user_message": label, "research_answer_applied": True, "source_resolution_nudge_count": nudges,
             "content": [{"type": "text", "text": label}]}
    with research_context() as budget:
        budget.activate()
        budget.source_names.add(prior.tool_name)
        budget.model_calls = budget.limits()["model_calls"] - 1
        turn = SimpleNamespace(state=state, results=state["tool_results"])
        plan = SimpleNamespace(turn=turn, writer=SimpleNamespace(tool={"name": "present_research_answer"}))
        assert not _can_retry_research_publication(plan, SimpleNamespace(phase="research"), 1, 2)
        update = _ReplyDraft(state)._resume_or_read()
        assert update["source_resolution_nudge_count"] == nudges + 1
        assert not budget.writing()


@given(LABELS, st.booleans(), st.sampled_from(["ok", "missing", "edited", "boolean", "ambiguous",
                                              "failed", "write", "absent", "mismatch"]))
def test_program_bare_value_preserves_the_host_read_only(label, archived, case):
    from nullion.code_mode import _native_value_id, archived_read_output
    from nullion.retained_work_context import program_read_ids

    data = {"result_kind": "browser_page_collection", "pages": [{"url": SITE}],
            "details": [{"source_page_url": SITE, "name": label, "price": 1}]}
    owner = ToolResult("a", "browser_read_pages", "completed", data)
    other = ToolResult("b", owner.tool_name, owner.status, data)
    operations = [{"invocation_id": {"missing": "", "mismatch": "b"}.get(case, "a"),
                   "operation_kind": "write" if case == "write" else "read",
                   "status": "failed" if case == "failed" else "completed"}]
    results = [owner]
    if case == "ambiguous":
        operations.append({**operations[0], "invocation_id": "b"})
        results.append(other)
    value = {**data, "details": [{**data["details"][0], "price": {"edited": 2, "boolean": True}.get(case, 1)}]}
    output = {"operations": operations, "value": value}
    identity = _native_value_id(output, results)
    assert identity == ("a" if case in ("ok", "absent") else None)
    if identity:
        output["value_reference"] = {"invocation_id": identity, "json_pointer": ""}
    visible = archived_read_output(output) if archived else output
    view = program_read_ids(visible, {"b": other} if case == "absent" else {"b": other, "a": owner})
    assert ("/details/0/price" in view["value"].get("evidence_refs", {})) == (case == "ok")
    assert "evidence_refs" not in data and "evidence_refs" not in value


@given(st.integers(65, 230), st.integers(0, 32), LABELS)
def test_program_value_reference_survives_real_size_compaction(length, allowance, label):
    import json
    from nullion.code_mode import archived_read_output
    from nullion.workflow_reasoning import compact_evidence_value

    identity = "call-" + "k" * length
    source = {"operations": [{"operation_kind": "read", "status": "completed", "invocation_id": identity}],
              "value_reference": {"invocation_id": identity, "json_pointer": ""},
              "value": {"text": label * 900}}
    archive = archived_read_output(source)
    budget = len(json.dumps({**archive, "value": {"text": ""}})) + allowance
    compact, omitted = compact_evidence_value(archive, max_chars=budget)
    assert compact["value_reference"] == source["value_reference"]
    assert omitted == [["value", "text"]]
    assert compact_evidence_value(archive, max_chars=length) == (None, [[]])


def _native_status(identity, text, *, url=SITE, session=None):
    return ToolResult(identity, "browser_snapshot", "completed", {
        "page_url": url, "session_id": session or identity,
        "snapshot": {"url": url, "title": "選択", "scope_selector": "#view", "page_text_excerpt": text,
                     "elements": []}})


@settings(deadline=None, max_examples=28)
@example("庭", 401, True, False)
@example("庭", 400, False, True)
@given(LABELS, st.integers(1, 1800), st.booleans(), st.booleans())
def test_snapshot_text_keeps_its_receipt_through_research_and_code_mode(label, size, reverse, moved):
    import json
    from nullion.request_outcomes import short_native_browser_text
    from nullion.retained_work_context import browser_read_references, research_document_context

    text = (label * size)[:size]
    first = _native_status("a", text)
    second = _native_status("b", text, url=SITE + ("/next" if moved else ""))
    receipts = [first, second] if not reverse else [second, first]
    assert bool(short_native_browser_text(first)) == (size <= 400)
    refs = browser_read_references([*receipts, receipts[0]])
    for key in ("observed_text", "page_title"):
        selected = [r for r in refs if key in r]
        assert {r["invocation_id"] for r in selected} == {"a", "b"}
        assert len({r["evidence_ref"] for r in selected}) == len(selected)
    assert all(ref["selector"] == "#view" for ref in refs if "observed_text" in ref)
    publication, shown, choices = PublicationEvidence(), {}, {}
    packet = research_document_context(receipts, lambda _: True, max_chars=18000,
        include_inspected_text=True, publication=publication, allow_partial_documents=True, displayed_excerpts=shown,
        displayed_candidate_titles=choices)
    records = json.loads(packet["content"][0]["text"].splitlines()[-2])
    assert {v["invocation_id"] for v in records} == {"a", "b"}
    native = {r.invocation_id: r for r in receipts}
    for record in records:
        identity = record["title_evidence_ref"]
        assert choices[identity]["page_url"] == record["source_url"] and choices[identity]["has_fact_evidence"]
        resolved, rejection = publication.resolve({"evidence_ref": identity}, native, item_title=True)
        assert rejection is None
        assert resolved[0]["invocation_id"] == record["invocation_id"]
        assert resolved[0]["json_pointer"] == "/snapshot/title"
        blocks = record["inspected_evidence_blocks"]
        assert "".join(b["text"] for b in blocks) == text
        for block in blocks:
            identity = block["evidence_ref"]
            assert identity in publication.displayed_ids and shown[identity] == block["text"]
            resolved, rejection = publication.resolve({"evidence_ref": identity}, native)
            assert rejection is None
            assert resolved[0]["invocation_id"] == record["invocation_id"] == block["invocation_id"]
            assert resolved[0]["json_pointer"] == "/snapshot/page_text_excerpt"


@settings(deadline=None)
@given(LABELS, st.sampled_from(["failed", "earlier", "reused", "unready", "missing", "changed", "unscoped",
                               "untrusted-action", "action", "ok"]), st.booleans())
def test_snapshot_never_borrows_another_receipt_or_exposes_failed_state(label, mode, controls):
    from nullion.retained_work_context import _snapshot_view

    row = _native_status("native", label)
    if controls:
        row.output["snapshot"]["elements"] = [{"role": "button", "label": "続き", "visible": True, "disabled": False}]
    if mode == "failed":
        row.status = "failed"
    elif mode in ("earlier", "reused"):
        row.response_requirements = {"_retained_observation" if mode == "earlier" else "_native_reused_observation": True}
    elif mode == "unready":
        row.output["observation_readiness"] = {"reason": "source_not_ready"}
    elif mode == "changed":
        row.output["page_url"] += "/elsewhere"
    elif mode in ("missing", "unscoped"):
        del row.output["snapshot"]["scope_selector" if mode == "unscoped" else "page_text_excerpt"]
    elif mode in ("action", "untrusted-action"):
        row.tool_name = "browser_click_id"
        row.output["observation_status"] = "completed"
        row.response_requirements = {"_native_research_observation": mode == "action"}
    view = _snapshot_view(row, budget=1300, publication=PublicationEvidence()) or {}
    assert bool(view.get("inspected_evidence_blocks")) == (mode in ("action", "ok"))
    assert bool(view.get("displayed_actions")) == (controls and mode in ("action", "ok", "unscoped", "missing"))


@settings(deadline=None, max_examples=20)
@given(LABELS, st.booleans(), st.booleans())
def test_snapshot_quotes_stay_with_the_displayed_record(label, reverse, split):
    from nullion.research_evidence_nodes import RecordOwner
    from nullion.retained_work_context import browser_text_references

    lines = [f"{label} A €37", f"{label} B €72"]
    if reverse:
        lines.reverse()
    read = _native_status("a", ("\n" + "z" * 410 + "\n" if split else "\n").join(lines))
    pub = PublicationEvidence()
    views = list(browser_text_references(read, publication=pub))
    assert all("\n" not in row["observed_text"] for row in views)
    assert len(views) >= 2
    assert "".join(row["observed_text"] for row in browser_text_references(read)) == read.output["snapshot"]["page_text_excerpt"]
    pub.admit(views)
    native = {"a": read}
    def resolve(quote, title=False):
        record, = [row for row in views if quote in row["observed_text"]]
        result, reason = pub.resolve({"evidence_ref": record["evidence_ref"], "quote": quote}, native, item_title=title)
        assert not reason
        return result
    name = label + " A"
    anchor, metadata = resolve(name, True)
    owner = RecordOwner(SITE, metadata["scope"], anchor, metadata.get("capture_parent"), None, False)
    for price in ("€37", "€72"):
        ref, meta = resolve(price)
        assert pub.owns_record(owner, ref, meta, native, {}, listed_url=None, assigned=False,
                               authored=False, cited=True, requested=None, name=name) == (price == "€37")


@settings(deadline=None, max_examples=36)
@example("谷間", True, "ok", True)
@given(LABELS, st.booleans(), st.sampled_from(["ok", "legacy", "missing", "overlap", "partial", "empty"]), st.booleans())
def test_snapshot_capture_scopes_survive_reordering_without_crossing_siblings(label, reverse, mode, moved):
    from nullion.research_evidence_nodes import RecordOwner
    from nullion.retained_work_context import _snapshot_view

    pub = PublicationEvidence()
    native, displayed = {}, {}
    for call in ("first", "again"):
        chunks = {"left": f"{label}\n€37", "right": f"{label}\n€72"}
        if reverse != (call == "again"):
            chunks = dict(reversed(chunks.items()))
        text = "🌿\n" + "\n".join(chunks.values())
        records = {key: [text.index(v), text.index(v) + len(v)] for key, v in chunks.items()}
        if mode == "overlap":
            records["unknown"] = records["left"]
        elif mode == "missing":
            del records["left"]
        elif mode == "empty":
            records[""] = records.pop("left")
        elif mode == "partial":
            records["left"] = [2]
        read = _native_status(call, text, url=SITE + ("/v2" if moved and call == "again" else ""))
        if mode != "legacy":
            read.output["snapshot"]["text_records"] = records
        native[call] = read
        displayed[call] = _snapshot_view(read, budget=5400, publication=pub)["inspected_evidence_blocks"]
    pub.admit(displayed)
    for call, blocks in displayed.items():
        price, = [r for r in blocks if r["text"] == "€37"]
        title = blocks[blocks.index(price)-1]
        assert (price.get("record_id") == title.get("record_id") == "left") == (mode == "ok")
        (ref, data), _ = pub.resolve({"evidence_ref": title["evidence_ref"]}, native, item_title=True)
        owner = RecordOwner(data["source"], data["scope"], ref, data.get("capture_parent"), None, False)
        for rows in displayed.values():
            for r in rows:
                if r["text"] in ("€37", "€72"):
                    (claim, meta), _ = pub.resolve({"evidence_ref": r["evidence_ref"]}, native)
                    assert pub.owns_record(owner, claim, meta, native, {}, listed_url=None, assigned=False,
                                           authored=False, cited=True, requested=None, name=label) == (
                        mode == "ok" and r["evidence_ref"] == price["evidence_ref"])


@settings(deadline=None, max_examples=42)
@example("資料", False, False, False, False)
@given(LABELS, st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_quote_ids_survive_field_changes_retries_and_compaction(label, typed, duplicate, explicit, reverse):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import compact_source_observations

    store = PageEvidence("member", BrowserPolicy())
    quote = "甲 €37 乙 €72"
    text = quote + ("\n" + quote if duplicate else "")
    store.pages = [dict(source_id=i, text_lines=text.splitlines(), text=text, visible_text=text,
                        captured_at=7, path="", controls=[], url=SITE) for i in range(2)]
    for i in (1, 0):
        rows = []
        for j in range(2):
            value = ("€37", "€72")[j] if typed else ("€37" if j else quote)
            row = dict(label=label + str(j), source_id=i, value=value, quote=quote)
            if typed:
                row.update(semantic_role="attribute")
            if explicit:
                line = j if duplicate else 0
                row.update(text_selection=dict(source_id=i, start_line=line, end_line=line))
            rows.append(row)
        if reverse:
            rows.reverse()
        for batch in [rows, rows[::-1]]:
            store.retain(BrowserReport(goal_status="answered", next_action="report", observations=batch))
    # No location can be inferred for an ambiguous legacy excerpt. Keep
    # separate receipts even when both reports use identical labels and URLs.
    per_source = 4 if duplicate and not explicit else (2 if typed or duplicate else 1)
    assert len(store.observations) == 2 * per_source
    result = store.result(error=None, elapsed=1, steps=2, done=True)
    result["observations"] = list(reversed(result["observations"]))
    compact = compact_source_observations(result)
    ids = [row["native_observation_index"] for row in compact["observations"]]
    assert ids == list(reversed(range(2 * per_source)))
    for row in compact["observations"]:
        original = store.observations[row["native_observation_index"]]
        assert row["value"] == original["value"]
        assert compact["sources"][row["source_index"]]["source_id"] == original["source_id"]


@given(LABELS, st.booleans())
def test_value_missing_from_its_quote_never_becomes_another_items_price(label, reverse):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import compact_source_observations, observation_relationships

    store = PageEvidence("member", BrowserPolicy())
    quote = "€37"
    names = ["甲", "乙"]
    if reverse:
        names.reverse()
    text = "\n".join(name + " " + quote for name in names)
    store.pages = [dict(source_id=0, text=text, visible_text=text, captured_at=7, path="", controls=[], url=SITE,
                        marks=[(0, 5, 1, 2), (6, 11, 1, 2)])]
    entities = [dict(label=label, source_id=0, semantic_role="entity", quote=name, value=name) for name in names]
    for i, value in enumerate([quote, "€99"]):
        field = dict(label=label, source_id=0, semantic_role="attribute", value=value, quote=quote, entity_index=i)
        store.retain(BrowserReport(goal_status="answered", next_action="report", observations=entities + [field]))
    assert [r["value"] for r in store.observations] == names + [quote]
    assert store.last_rejections[0]["reason"] == "value_not_in_cited_text"
    output = compact_source_observations(store.result(error=None, elapsed=1, steps=2, done=True))
    assert observation_relationships(ToolResult("a", "browser_run_task", "completed", output))[0] == {2: 0}


@given(LABELS, st.permutations(("disabled", "value", "legacy")))
def test_control_properties_keep_distinct_ids_on_one_hidden_select(label, order):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.source_observation_contract import compact_source_observations

    store = PageEvidence("member", BrowserPolicy())
    control = dict(tag="SELECT", visible=False, disabled=False, label=label, value="乙",
                   options=[dict(value="乙", selected=True, disabled=False)])
    store.pages = [dict(source_id=0, text="", visible_text="", captured_at=1, path="", controls=[control], url=SITE)]
    for prop in order:
        row = dict(label=label, source_id=0, control_index=0)
        row.update(dict(value="乙", quote="乙") if prop == "legacy" else dict(control_property=prop))
        store.retain(BrowserReport(goal_status="answered", next_action="report", observations=[row]))
    output = compact_source_observations(store.result(error=None, elapsed=1, steps=3, done=True))
    assert len(output["observations"]) == 2
    assert {r["control_state"]["observed_property"]: r["value"] for r in output["observations"]} == {
        "value": "乙", "disabled": "false"}
    assert {r["native_observation_index"] for r in output["observations"]} == {0, 1}


@settings(deadline=None, max_examples=40)
@given(LABELS, st.booleans(), st.booleans(), st.booleans())
def test_same_planner_schema_owns_hoisted_fields_and_keeps_conflicts(label, typed, empty, reverse):
    from nullion.request_outcomes import apply_scope
    import pytest

    outcome = {"id": "a", "description": label, "kind": "fact"}
    details = [{"id": name, "label": label, "role": "requested_fact"} for name in ("a1", "a2")]
    if reverse:
        details.reverse()
    plan = {"answer": {"id": "name", "label": label, "presentation": "item_identity"},
            "fields": [] if empty else details, "allow_alternative_items": True, "timing": []}
    if typed:
        plan["timing"].append({"id": "when", "event": "schedule", "mode": "window", "role": "required_for_inclusion",
            "precision": "time", "label": label, "date_window": {"start": "2026-12-11", "end": "2026-12-11",
            "start_time": "18:00", "end_time": "23:59", "timezone": "Asia/Tokyo", "match": "overlap"}})
    def apply(row):
        return apply_scope({}, {"required_outcomes": [row], "capabilities": ["web"]}, [])
    nested = apply(dict(outcome, itemized=plan))
    assert nested == apply({**outcome, **plan})
    fields = nested["a"]["itemized"]["fields"]
    assert [f["id"] for f in fields] == ["name"] + (["when"] if typed else []) + [r["id"] for r in plan["fields"]]
    if typed:
        assert fields[1]["date_window"] == plan["timing"][0]["date_window"]
    for conflict in ({"itemized": plan}, {"unknown": label}):
        with pytest.raises(ValueError):
            apply({**outcome, **plan, **conflict})


@settings(deadline=None, max_examples=70)
@example("朝", -7, 7, False, False, False)
@example("朝", 0, 0, True, False, False)
@given(LABELS, st.integers(-48, 62), st.integers(0, 40), st.booleans(), st.booleans(), st.booleans())
def test_timed_overlap_uses_both_endpoints_and_the_typed_zone(label, hour, length, daily, aware, partial):
    from datetime import datetime, timedelta, timezone
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    window = {"start": "2026-12-11", "end": "2026-12-12", "start_time": "18:00", "end_time": "23:59",
              "timezone": "Asia/Tokyo", "match": "overlap"}
    if daily:
        window["time_match"] = "daily"
    base = datetime(2026, 12, 11, 18)
    start = base + timedelta(hours=hour)
    end = start + timedelta(hours=length)
    inside = any(begin <= end and finish >= start for begin, finish in (
        [(base, base.replace(hour=23, minute=59)), (base.replace(day=12), base.replace(day=12, hour=23, minute=59))]
        if daily else [(base, base.replace(day=12, hour=23, minute=59))]))
    def show(local):
        return (local - timedelta(hours=9)).replace(tzinfo=timezone.utc).isoformat() if aware else local.isoformat()
    value = show(start) + " – " + show(end)
    field = ResearchItemField(label, "fact", None)
    def project(source):
        return _project_captured_fact(field, {"date_window": window},
            {"publication_status": "partial" if partial else "supported"}, source, SITE)
    result = project(value)
    assert result.confirmed is (inside and not partial)
    assert result.outside_date_window is (not inside and not partial)
    if result.confirmed:
        assert result.source_day == start.date() and result.value == value and result.source_url == SITE
    assert not project(show(start)).confirmed
    assert not project("2026-12-11 – 2026-12-12").confirmed


@settings(deadline=None)
@example(6, 8, 12)
@given(st.integers(1, 9), st.integers(10, 11), st.integers(0, 23))
def test_overlap_uses_one_visible_meridiem_and_no_unobserved_day(first, last, at):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from nullion.research_dates import timed_overlap

    when = datetime(2026, 12, 11, at)
    bounds = when, when, ZoneInfo("America/New_York"), False
    period = f"2026-12-11 {first:02}:00 – {last}:00 PM"
    assert timed_overlap(period, bounds) == (when.date(), first+12 <= at <= last+12)
    assert timed_overlap(period.split(" ", 1)[1], bounds) is None


@given(st.sampled_from(["America/New_York", "UTC", "Asia/Tokyo"]))
def test_overlap_never_hides_reversed_or_overflowing_source_offsets(zone):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from nullion.research_dates import timed_overlap

    bounds = datetime(2026, 10, 31), datetime(2026, 11, 2), ZoneInfo(zone), False
    assert timed_overlap("2026-11-01T01:15:00-05:00 – 2026-11-01T01:45:00-04:00", bounds) is None
    assert timed_overlap("0001-01-01T00:00:00+14:00 – 0001-01-02T00:00:00+14:00", bounds) is None
    assert timed_overlap("9999-12-31T23:00:00-12:00 – 9999-12-31T23:59:00-12:00", bounds) is None


@given(st.integers(0, 59), st.booleans(), st.booleans())
def test_timed_overlap_never_matches_a_missing_local_hour(minute, daily, second_day):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from nullion.research_dates import timed_overlap

    zone = ZoneInfo("America/New_York")
    a = datetime(2026, 3, 8, 2, minute)
    b = a.replace(day=9) if second_day else a
    end = "09" if second_day else "08"
    value = f"2026-03-08T01:30-05:00 – 2026-03-{end}T03:30-04:00"
    assert timed_overlap(value, (a, b, zone, daily)) == (a.date(), second_day)
    assert timed_overlap("2026-03-08 02:30 – 2026-03-08 03:30", (a, b, zone, daily)) is None


@settings(deadline=None)
@given(LABELS, st.booleans(), st.sampled_from(['answered', 'partial', 'blocked', 'omitted']), st.booleans())
def test_multiline_selection_preserves_its_value_and_publication_identity(label, reverse, mode, full_value):
    from nullion.source_observation_contract import (
        compact_source_observations, source_review_documents, with_source_observation_refs)

    rows = []
    for i in (8, 3):
        last = f"{label} {i}"
        text = f"入口\n{last}"
        rows.append(dict(source_id=i, source_url=SITE, captured_at=7, native_observation_index=i,
                         covers_main_document=True, main_document_text=text, quote=text,
                         value=text if full_value else last, semantic_role='context',
                         text_selection=dict(source_id=i, start_line=0, end_line=1)))
    if reverse:
        rows.reverse()
    status = 'completed' if mode in ('answered', 'omitted') else mode
    raw = dict(result_kind='source_observations', page_url=SITE, observations=rows, report_status=status,
               goal_status='answered' if status == 'completed' else status)
    read = ToolResult('r', 'browser_run_task', 'completed', raw)
    store = PublicationEvidence()
    issued = with_source_observation_refs(read, raw, publication=store)
    normal = compact_source_observations(issued)
    projected, docs = source_review_documents([ToolResult('r', read.tool_name, read.status, normal)])
    writer = compact_source_observations(normal, reference_sources=True, max_chars=300 if mode == 'omitted' else 12000)
    store.admit(writer)
    for i, original in enumerate(rows):
        ref = issued['observations'][i].get('evidence_ref')
        assert bool(ref) == (mode != 'blocked')
        for view in [normal, projected[0].output] + ([] if mode == 'omitted' else [writer]):
            row = view['observations'][i]
            assert row['value'] == original['value'] and row['quote'] == original['quote']
            assert row.get('evidence_ref') == ref and row['native_observation_index'] == original['source_id']
            source = view['sources'][row['source_index']]
            assert source['source_id'] == original['source_id']
            if view is writer:
                assert 'main_document_text' not in source
            if view is projected[0].output:
                assert docs[source['source_document_id']]['text'] == original['quote']
        if mode == 'omitted':
            assert not writer['observations'] and not store.displayed_ids and writer['omitted_observation_count'] == 2
        elif ref:
            selected = original['quote'].splitlines()[-1]
            resolved, issue = store.resolve({'evidence_ref': ref, 'quote': selected}, {'r': read})
            assert issue is None and resolved[0]['value'] == selected
            assert resolved[0]['json_pointer'] == f'/observations/{i}/value'


@settings(deadline=None)
@given(LABELS, st.permutations(('a', 'b', 'c')), st.booleans(), st.booleans(), st.booleans())
def test_retained_review_round_trip_and_merge_by_planned_id(label, order, change, extra, reverse):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.request_outcomes import _merge_itemized_item
    from tests.replay_publication import _RETAINED_ITEMS

    def record(keys, values, amended=False):
        specs = [dict(id=k, label=label, kind='fact', required=True) for k in keys]
        if amended and change:
            next(s for s in specs if s['id'] == 'b')['date_property'] = 'dateCreated'
        plan = dict(fields=specs)
        fields = tuple(ResearchItemField(label, 'fact', values.get(k)) for k in keys)
        return _VerifiedResearchItem(
            ResearchItem(label, SITE, fields, ''), 'items', {'invocation_id': 'source'},
            _FieldReview.assess(plan, fields, None), ('items', SITE, ()),
            field_evidence={key: {'invocation_id': key} for key in values})

    before = record(('a', 'b', 'c'), {'a': '甲', 'b': '乙'})
    saved, = _RETAINED_ITEMS.validate_json(_RETAINED_ITEMS.dump_json([before]))
    assert saved == before and saved.for_plan(before.review.plan) is saved
    new_order = [*order, *(['d'] if extra else [])]
    new = record(new_order, {'c': '丙'}, amended=True)
    plan = new.review.plan
    from dataclasses import replace
    rejected = replace(record(('a', 'b', 'c'), {'a': '甲'}), evidence_issues=(("b", "different_record"),))
    reviewed = rejected.for_plan(plan)
    assert reviewed.gap_reference("b") == {
        "gap_id": reviewed.search_gap_id("b"),
        **({} if change else {"previous_evidence_issue": "different_record"})}
    assert "previous_evidence_issue" not in reviewed.gap_reference("c")
    merged = _merge_itemized_item(*((new, saved) if reverse else (saved, new)), {'itemized': plan})
    expected = {'a': '甲', 'c': '丙'}
    if not change:
        expected['b'] = '乙'
    assert [f.value for f in merged.presentation.fields] == [expected.get(k) for k in new_order]
    assert merged.field_evidence == {k: {'invocation_id': k} for k in expected}
    assert merged.complete == (not change and not extra)
    assert merged.for_plan(plan) is merged and saved == before


@given(LABELS, st.booleans(), st.booleans(), st.booleans())
def test_new_identity_uses_the_verified_title_and_its_receipt(label, reverse, prealigned, repurposed):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.request_outcomes import _merge_itemized_item

    fact = dict(id='where', kind='fact', label=label)
    title = dict(id='which', kind='fact', label=label)
    plan = {'fields': [dict(title, presentation='item_identity'), fact]}
    original = {'fields': [fact, title] if repurposed else [fact]}
    fields = (ResearchItemField(label, 'fact', '南'),)
    if repurposed:
        fields += (ResearchItemField(label, 'fact', '北'),)
    prior = _VerifiedResearchItem(ResearchItem(label, SITE, fields, ''), 'x', {'invocation_id': 'owner'},
        _FieldReview.assess(original, fields, None), ('x', SITE, ()), document_title=True,
        field_evidence={'which': {'invocation_id': 'other'}} if repurposed else {})
    if prealigned:
        prior = prior.for_plan(plan)
        assert prior.field_evidence['which'] == prior.title_evidence
    fields = (ResearchItemField(label, 'fact', '短', included_in_listing=True), ResearchItemField(label, 'fact', None))
    incoming = _VerifiedResearchItem(ResearchItem('短', SITE, fields, '', source_is_supporting=True),
        'x', {'invocation_id': 'extra'}, _FieldReview.assess(plan, fields, None), ('x', SITE, ()))
    merged = _merge_itemized_item(*((incoming, prior) if reverse else (prior, incoming)), {'itemized': plan})
    assert merged.complete and merged.presentation.title == label
    assert [f.value for f in merged.presentation.fields] == [label, '南']
    assert merged.presentation.fields[0].included_in_listing
    assert merged.field_evidence['which'] == prior.title_evidence


@given(st.sampled_from(['changed', 'distinct', 'absent', 'invalid']), st.booleans(), LABELS)
def test_worker_source_versions_keep_their_own_identity(mode, reverse, label):
    from nullion.source_context_projection import compact_native_document_evidence
    rows = [dict(source_url=SITE, main_document_text=label + str(index), visible_text_verified=True,
                 captured_at=80 + index) for index in range(2)]
    if mode == 'changed':
        rows[1]['source_url'] += '/new'
    if mode != 'absent':
        for index, row in enumerate(rows):
            row['source_id'] = {'changed': 0, 'distinct': index, 'invalid': []}[mode]
    if reverse:
        rows.reverse()
    packet = compact_native_document_evidence(dict(result_kind='source_observations', observations=[],
                                                  captured_documents=rows))
    shown = [w for d in packet['document_evidence'] for w in d['text_windows']]
    assert [(w['json_pointer'], w['value']) for w in shown] == [
        (f'/captured_documents/{i}/main_document_text', row['main_document_text'])
        for i, row in enumerate(rows) if mode != 'changed' or row['captured_at'] == 81]


@given(st.sampled_from(["ok", "absent", "conflict", "other", "wrong-session"]), st.booleans(), LABELS)
def test_reuse_follows_page_capture_id_across_reordered_siblings(mode, reverse, label):
    from nullion.plugins.browser_plugin.browser_reads import reusable_text_pages
    from nullion.tools import ToolInvocation

    owner = SimpleNamespace(_session_id=lambda invocation: 'tab', _policy=SimpleNamespace(is_allowed=lambda url: True))
    request = ToolInvocation('req', 'browser_read_pages', 'operator',
                             {'pages': [{'url': SITE, 'read_kind': 'text'}]}, capsule_id='same-request')
    page = dict(page_url=SITE, requested_url=SITE, capture_id='a', status='completed',
                read_kind='text', captured_at=22)
    rows = [dict(url=SITE, capture_id=k, captured_at=22, text=label+k, text_length=len(label)+1,
                 truncated=False) for k in ('a', 'b')]
    if mode == 'absent':
        page.pop('capture_id')
        for row in rows:
            row.pop('capture_id')
    if mode == 'conflict':
        rows[1]['capture_id'] = 'a'
    if mode == 'other':
        page['capture_id'] = 'c'
    if reverse:
        rows.reverse()
    receipt = ToolResult('r', 'browser_read_pages', 'completed', dict(
        result_kind='browser_page_collection', session_id='other' if mode == 'wrong-session' else 'tab',
        pages=[page], documents=rows))
    reused = reusable_text_pages(owner, request, [receipt])
    if mode != 'ok':
        assert reused is None
        return
    assert reused.items[0]['data']['text'] == label+'a'
    assert reused.items[0]['reused_from'] == dict(invocation_id='r', page_index=0, document_index=int(reverse))


@given(st.lists(st.tuples(st.booleans(), st.sampled_from([1000, 1400, 2500])), min_size=1, max_size=4))
@example([(False, 1000), (False, 1000)])
@example([(True, 1000)])
@example([(True, 2500), (False, 1000)])
@example([(True, 1000), (False, 2500)])
def test_shared_reuse_projects_one_widest_window_with_original_receipts(requests):
    from nullion.plugins.browser_plugin.browser_reads import reusable_text_pages
    from nullion.tools import ToolInvocation

    owner = SimpleNamespace(_session_id=lambda invocation: 'tab', _policy=SimpleNamespace(is_allowed=lambda url: True))
    alias = SITE + '/redirect'
    widths = [width for _, width in requests]
    request = ToolInvocation('req', 'browser_read_pages', 'operator', {'independent_pages': True,
        'pages': [{'url': alias if alternate else SITE, 'read_kind': 'text', 'max_text_chars': n}
                  for alternate, n in requests]}, capsule_id='same-request')
    page = dict(page_url=SITE, requested_url=SITE, capture_id='a', status='completed', read_kind='text')
    document = dict(url=SITE, capture_id='a', text='案' * 1800, text_length=1800, truncated=False)
    receipt = ToolResult('r', 'browser_read_pages', 'completed', dict(
        result_kind='browser_page_collection', session_id='tab',
        pages=[page, dict(page, requested_url=alias, shared_capture=True)], documents=[document]))
    reused = reusable_text_pages(owner, request, [receipt])
    assert len(reused.items) == len(widths)
    window, = [p['data'] for p in reused.items.values() if not p.get('shared_capture')]
    assert window['text'] == document['text'][:max(widths)]
    assert window['truncated'] == (max(widths) < 1800)
    for index, p in reused.items.items():
        assert p['capture_id'] == window['capture_id'] == 'a'
        assert p['reused_from'] == dict(invocation_id='r', page_index=int(requests[index][0]), document_index=0)
        assert ('data' in p) != bool(p.get('shared_capture'))


@settings(max_examples=16, deadline=None)
@given(LABELS, st.booleans(), st.booleans(), st.booleans())
def test_document_context_retains_original_refs_on_same_url_and_changed_addresses(label, reverse, alias, legacy):
    import json
    from nullion.retained_work_context import research_document_context
    originals = []
    for index in range(3):
        url = SITE + ('/moved' if index == 2 else '')
        doc = {'url': url, 'document_title': label, 'text': label + str(index)}
        if not legacy:
            doc['capture_id'] = 'a' if not index or alias and index == 2 else 'b' + str(index)
        originals.append(ToolResult(f'read-{index}', 'browser_read_pages', 'completed',
            {'result_kind': 'browser_page_collection', 'documents': [doc],
             'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}]}))
    if reverse:
        originals.reverse()
    reused = ToolResult('cache', 'browser_read_pages', 'completed',
        {'result_kind': 'browser_page_collection', 'reused_pages': 1,
         'documents': [{'url': SITE, 'text': label, 'reused_from': {'invocation_id': 'read-1', 'document_index': 0}}]})
    pub = PublicationEvidence()
    results = {r.invocation_id: r for r in [*originals, reused]}
    packet = research_document_context(list(results.values()), lambda _: True, max_chars=8700,
        publication=pub, include_inspected_text=True, allow_partial_documents=True, destination_focus_terms={label})
    views = json.loads(packet['content'][0]['text'].splitlines()[-2])
    expected = originals[1:] if alias and not legacy else originals
    assert {v['invocation_id'] for v in views if v.get('documents')} == {r.invocation_id for r in expected}
    for view in views:
        for shown in view.get('documents', ()):
            ref = shown['text_windows'][0]['evidence_ref']
            proof, _ = pub.read({'evidence_ref': ref}, results)
            assert proof['invocation_id'] == view['invocation_id']
            assert proof['value'] == results[view['invocation_id']].output['documents'][0]['text']
            assert proof['json_pointer'] == '/documents/0/text'


@settings(max_examples=10, deadline=None)
@given(LABELS, st.booleans(), st.integers(5800, 9700))
def test_crowded_publication_balances_passages_and_preserves_every_inspection_id(label, reverse, budget):
    import json
    from nullion.retained_work_context import research_document_context

    rows = []
    for index in range(12):
        url = SITE + ('/detail' if index == 0 else '')
        title = label if not index else '通知'
        body = (f'{title} {index} ' + '文書 ' * 80 + '\n') * 10
        rows.append(ToolResult(f'p{index}', 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [dict(page_url=url, status='completed', read_kind='text')],
            'documents': [dict(capture_id=f'c{index}', url=url, document_title=title, text=body)]}))
    if reverse:
        rows.reverse()
    stats, omitted = {}, []
    packet = research_document_context(rows, lambda _: True, max_chars=budget, publication=PublicationEvidence(),
        can_inspect=True, include_inspected_text=True, allow_partial_documents=True, destination_focus_terms={label},
        diagnostics=stats, omitted_opened_documents=omitted)
    content = packet['content'][0]['text']
    assert len(content) <= budget
    views = json.loads(content.splitlines()[-2])
    shown = {v['invocation_id'] for v in views if v.get('documents')}
    missing = {o['invocation_id'] for o in omitted}
    assert 'p0' in shown and missing and not shown & missing
    assert all(o['text_pointer'] == '/documents/0/text' for o in omitted)
    assert shown | missing == {r.invocation_id for r in rows}
    handles = {k: paths for view in views for k, paths in view.get('omitted_document_pointers', {}).items()}
    assert handles == {identity: ['/documents/0/text'] for identity in missing}
    assert stats['document_count'] == len(rows) and stats['projected_document_count'] == len(shown)
    assert all(d['text_windows'][0]['evidence_ref'] for view in views for d in view.get('documents', ()))


@given(st.integers(1, 6), st.sampled_from(["", "🌨", "—"]))
def test_nonlexical_samples_preserve_source_order(count, empty):
    from nullion.research_ranking import diverse_passage_indices
    assert list(diverse_passage_indices([empty] * 8, '道', count)) == list(range(count))
    assert list(diverse_passage_indices(['道'] * 8, empty, count)) == list(range(count))


@settings(max_examples=8, deadline=None)
@given(LABELS, st.booleans())
def test_followup_priority_precedes_lexical_overflow(label, reverse):
    import json
    from nullion.retained_work_context import research_document_context

    url = SITE + '/' + 'folio/' * 39
    reads = []
    for i in range(12):
        doc = dict(url=url if i == 0 else SITE, text='• ' * 470 + ' 25 €' if i == 0 else (label + ' ') * 360)
        reads.append(ToolResult(str(i), 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [dict(status='completed', page_url=doc['url'], read_kind='text')],
            'documents': [doc]}))
    packet = research_document_context(reads[::-1] if reverse else reads, lambda _: True,
        include_inspected_text=True, publication=PublicationEvidence(), max_chars=8300,
        preferred_document_urls=(url,), destination_focus_terms={label}, allow_partial_documents=True)
    views = json.loads(packet['content'][0]['text'].splitlines()[-2])
    assert any(v.get('invocation_id') == '0' and v['documents'][0]['text_windows'] for v in views)


@settings(max_examples=8, deadline=None)
@example('谷間', False)
@given(LABELS, st.booleans())
def test_final_packet_keeps_prioritized_documents_and_handles_for_displaced_previews(label, reverse):
    import json
    from nullion.retained_work_context import research_document_context

    def mixed(i):
        body = (label + ' ' + str(i) + ' 文書 ' * 50 + '\n') * 20
        url = SITE + f'/{i}'
        doc = dict(url=url, document_title='公開地点' * 25, text=body, text_length=len(body),
                   links=[dict(url=url, text='公開地点' * 14)],
                   atomic_text_capture=True, truncated=False, structured_metadata=[
                       dict(label='Description', value='公開地点' * 47), dict(label='Publication date', value='2026-12-17')])
        return ToolResult(f'm{i}', 'browser_read_pages', 'completed', dict(
            result_kind='browser_page_collection', documents=[doc],
            pages=[dict(page_url=url, status='completed', read_kind='text'),
                   dict(page_url=SITE, status='completed', read_kind='detail')],
            details=[dict(capture_id=f'c{i}', title=label, source_page_url=SITE, observed_text=label * 140)],
            source_record_collections=[dict(path=['details'], identity_fields=['capture_id'], cardinality='many',
                                             context_fields=['title', 'observed_text'])]))
    rows = [mixed(i) for i in range(5)]
    if reverse:
        rows.reverse()
    publish = PublicationEvidence()
    stats = {}
    packet = research_document_context(rows, lambda _: True, max_chars=12400, publication=publish, can_inspect=True,
        diagnostics=stats,
        include_inspected_text=True, allow_partial_documents=True, destination_focus_terms={label},
        preferred_document_urls={rows[-1].output['documents'][0]['url']})
    body = packet['content'][0]['text']
    assert len(body) <= 12400
    views = json.loads(body.splitlines()[-2])
    ids = {r.invocation_id for r in rows}
    previews = {v['invocation_id'] for v in views if v.get('detail_records')}
    deferred = {k for v in views for k in v.get('omitted_observation_invocation_ids', ())}
    assert previews | deferred == ids
    if label == '谷間':
        # All five previews originally fit. The final source IDs displaced
        # one without displacing the selected articles.
        assert len(previews) < stats['detail_count'] == 5
        assert deferred and stats['projected_document_count'] == 5
    assert rows[-1].invocation_id in {v['invocation_id'] for v in views if v.get('documents')}


@settings(max_examples=12, deadline=None)
@example('谷間', 5, False)
@given(LABELS, st.integers(2, 6), st.booleans())
def test_first_review_preserves_new_single_read_beside_earlier_batches(label, size, cached):
    import json
    from nullion.retained_work_context import research_document_context

    def read(owner, texts):
        docs = [dict(url=f'{SITE}/{owner}/{i}', text=t) for i, t in enumerate(texts)]
        return ToolResult(owner, 'browser_read_pages', 'completed', dict(
            result_kind='browser_page_collection', documents=docs,
            pages=[dict(status='completed', page_url=d['url'], read_kind='text') for d in docs]))
    rows = [read(str(k), [label * 100] * size) for k in range(3)] + [read('fresh', ['18 €'])]
    if cached:
        tail = read('alias', [label])
        tail.response_requirements = {'_native_reused_observation': {'same_request': True}}
        rows.append(tail)
    packet = research_document_context(rows, lambda _: True, max_chars=8700, publication=PublicationEvidence(),
        include_inspected_text=True, allow_partial_documents=True, destination_focus_terms={label})
    views = json.loads(packet['content'][0]['text'].splitlines()[-2])
    fresh, = [v for v in views if v.get('invocation_id') == 'fresh']
    assert fresh['documents'][0]['text_windows'][0]['value'] == '18 €'
    assert not any(v.get('invocation_id') == 'alias' for v in views)


@given(LABELS, st.booleans(), st.booleans(), st.sampled_from(['empty','disabled','private','omitted','stale','new','none','filled','uncertain','conflict']))
def test_captured_blocker_keeps_the_current_control_and_no_other_values(label, reverse, compact, state):
    from nullion.research_presentation import research_read_limits
    from nullion.source_observation_contract import compact_source_observations

    def detail(key, title):
        return {'evidence_kind': 'source_blocker', 'control_index': 2, 'semantic_role': 'interface_control',
                'source_id': key, 'source_url': SITE, 'captured_at': float(key),
                'control_state': {'label': title, 'value': None if state == 'private' else 'secret' if state == 'filled' else '',
                                  'visible': True, 'disabled': state == 'disabled', 'tag': 'INPUT', 'observed_property': 'label'},
                'quote': title, 'value': title}

    rows = [detail(9, label + '\nhttps://untrusted.test'), detail(17, '別の画面')]
    output = {'result_kind': 'source_observations', 'report_status': 'blocked', 'goal_status': 'blocked',
              'page_url': SITE, 'blocker': 'untrusted explanation', 'next_action': 'report',
              'current_source_id': 81 if state == 'stale' else 9, 'observations': rows[::-1] if reverse else rows}
    if state == 'omitted':
        output.pop('current_source_id')
        output.update(captured_document_count=1, captured_document_index=[{'source_id': 9, 'captured_at': 9.0}])
    if state == 'none':
        rows[0].pop('source_id')
    if state == 'uncertain':
        output.update(failure_reason='browser_interaction_interrupted', performance={'unconfirmed_dispatches': 1})
    if compact or state == 'conflict':
        output = compact_source_observations(output)
    if state == 'conflict':
        from nullion.search_coverage import observation_source_url
        from nullion.source_observation_contract import recall_observation

        conflict = output['observations'][int(reverse)]
        conflict['source_id'] = 17
        assert not recall_observation(output, conflict)
        assert not observation_source_url(output, conflict)
        other = output['observations'][int(not reverse)]
        assert recall_observation(output, other)['source_id'] == 17
        assert observation_source_url(output, other) == SITE
        if compact:
            output = compact_source_observations(output)
            assert len(output['observations']) == 1 and output['omitted_observation_count'] == 1
    reads = [ToolResult('x', 'browser_run_task', 'completed', output)]
    if state == 'new':
        reads.append(ToolResult('y', 'browser_run_task', 'completed', {'report_status': 'completed'}))
    answer = research_read_limits(None, reads)
    assert (label in answer) == (state in ('empty','disabled'))
    assert not any(word in answer for word in ('別の画面', 'untrusted', 'secret'))
    if state == 'uncertain':
        assert 'avoid repeating' in answer
    if state == 'new':
        assert not answer


@given(LABELS, st.booleans(), st.booleans(), st.sampled_from(['fill','click','press']))
def test_plan_only_discloses_stalled_method_on_same_live_target(label, reverse, changed, method):
    import json
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationPlanner, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    offers = []
    class Model:
        action_tool = 'browser_control_action'
        performance = {}

        async def choose(self, messages, system, *, actions):
            payload = messages[1]['content'].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)[1].strip()
            rows = json.JSONDecoder().raw_decode(payload)[0]
            assert 'private input' not in payload
            offers.append({actions.offered[row['target']]: row for row in rows})
            return 'done', None

    planner = NavigationPlanner()
    window = [{'target': key, 'kind': 'input', 'editable': True, 'empty': True, 'name': label} for key in ('x','y')]
    asyncio.run(planner.plan(Model(), label, window))
    stalled = {('x', method, ('private input',)), ('select', 0, 1, 'private input')}
    asyncio.run(planner.plan(Model(), label, window[::-1] if reverse else window, stalled_actions=() if changed else stalled))
    assert offers[0]['x']['target'] == offers[1]['x']['target']
    assert 'stalled_methods' not in offers[0]['x'] and 'stalled_methods' not in offers[1]['y']
    assert offers[1]['x'].get('stalled_methods') == (None if changed else [method])
    assert 'stalled_methods' not in window[0]


@settings(deadline=None)
@given(LABELS, st.booleans(), st.sampled_from(['body', 'ambiguous', 'missing', 'linked', 'collection']))
def test_body_preview_uses_only_exact_section_offsets_in_each_capture(label, reverse, mode):
    from nullion.source_context_projection import _article_body_spans, compact_native_document_evidence

    def capture(key):
        prose = f'{label} {key} 37 min.'
        filler = '説明。 ' * 600
        text = (label + ' ') * 50 + '\n\n' + filler + '\n\n' + prose + '\n\n' + filler
        if mode == 'ambiguous':
            text += '\n\n' + prose
        return {'url': SITE, 'capture_id': key, 'text': text, 'atomic_text_capture': True,
                'publisher_article': True, 'publisher_collection': mode == 'collection',
                'section_records': [{'title': label, 'detail': '別の欄' if mode == 'missing' else prose,
                                     'page_section': mode != 'linked'}]}

    docs = [capture('α'), capture('β')]
    if reverse:
        docs.reverse()
    output = dict(result_kind='browser_page_collection', documents=docs)
    view = compact_native_document_evidence(output, max_chars=1950, include_guidance=False, focus_terms=(label,))
    assert len(view['document_evidence']) == len(docs)
    for i, (doc, row) in enumerate(zip(docs, view['document_evidence'], strict=True)):
        windows = row['text_windows']
        assert windows
        for excerpt in windows:
            assert excerpt['json_pointer'] == f'/documents/{i}/text'
            start = excerpt['offset']
            assert doc['text'][start:start + excerpt['length']] == excerpt['value']
        if mode == 'body':
            assert any(doc['section_records'][0]['detail'] in w['value'] for w in windows)
        else:
            assert not tuple(_article_body_spans(doc))


@settings(deadline=None)
@example("谷間", False, False, 1, False)
@given(LABELS, st.booleans(), st.booleans(), st.integers(1, 4), st.booleans())
def test_productive_inspections_stay_available_for_live_controls(label, active, progress, count, recovery):
    from nullion.agent_turn.prepare import _assess_captured_sources, _limit_unproductive_inspections
    from nullion.agent_turn.request import _SourceContext
    from nullion.research_budget import ResearchBudget
    from nullion.retained_work_context import INSPECT_TOOL
    from nullion.search_coverage import discovery_ledger

    rows = [ToolResult("a", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "completed_pages": 1, "requested_pages": 1,
        "pages": [{"requested_url": SITE, "page_url": SITE, "read_kind": "text", "status": "completed"}],
        "documents": [{"url": SITE, "text": label * count}]})]
    rows.extend(ToolResult(str(i), INSPECT_TOOL, "completed", {
        "new_window_chars": len(label) if progress else 0,
        "windows": [{"invocation_id": "a", "json_pointer": "/documents/0/text", "offset": i * len(label),
                     "shown_chars": len(label), "value": label}]}) for i in range(count))
    checkpoint = SimpleNamespace(outcomes={})
    state = {"user_message": label, "is_request_recovery": recovery, "workflow_checkpoint": checkpoint}
    budget = ResearchBudget(active=True, attempted_sources={"browser_read_pages"}, source_names={"browser_read_pages"})
    turn = SimpleNamespace(state=state, results=rows, budget=budget, checkpoint=checkpoint)
    source = _SourceContext(scope={}, ledger=discovery_ledger(rows), inspection_available=True,
                            publish_after_controls=active and count >= 2,
                            control_handoff=SimpleNamespace(kind="controls") if active else None)
    _assess_captured_sources(turn, source, checkpoint, rows, {"a"}, set())
    _limit_unproductive_inspections(turn, source)
    assert source.inspection_available is (count < 2 or progress and (active or recovery))


@given(LABELS, st.sampled_from(["current", "closed", "recovered", "earlier", "mixed", "executed", "other",
                               "incomplete", "approval", "malformed"]))
def test_latest_unexecuted_inspection_has_its_own_reason_without_resolving_other_reads(label, state):
    from nullion.research_presentation import research_read_limits
    from nullion.retained_work_context import INSPECT_TOOL, inspection_progress

    issue = ToolResult("a", "browser_read_pages", "failed", {"pages": [{"status": "failed", "status_code": 404}]})
    errors = [{"field": "tool_names", "reason": "outside_current_scope",
               "rejected": [label if state == "other" else INSPECT_TOOL]}]
    if state == "mixed":
        errors.append({"reason": "missing"})
    if state == "malformed":
        errors[0]["rejected"] = 1
    output = {"reason": "invalid_tool_arguments", "validation_errors": errors, "operations": [],
              "executed": state == "executed", "executed_calls": 0, "terminal_user_action_required": state == "approval"}
    if state == "incomplete":
        del output["executed"]
    program = ToolResult("b", "code_mode", "failed", output)
    if state == "recovered":
        program.recovered_by = ("w",)
    issues = {"a": {}, "b": {}}
    if state == "closed":
        del issues["b"]
    checkpoint = SimpleNamespace(open_issues=issues, issues=issues)
    window = ToolResult("w", INSPECT_TOOL, "completed", {"windows": [{"text": label}], "new_window_chars": 1})
    rows = [issue, window, program]
    if state == "earlier":
        rows.append(ToolResult("r", "browser_click_id", "completed", {"session_id": label}))
    reply = research_read_limits(checkpoint, rows)
    assert ("404" in reply) == (state != "current")
    assert ("inspect the saved evidence" in reply) == (state == "current")
    assert "a" in checkpoint.open_issues
    if state == "current":
        assert inspection_progress(rows, {}).productive == 1


@given(LABELS, st.booleans(), st.booleans(), st.booleans(), st.sampled_from([
    'Agenda December 2026', 'Agenda: December 4, 2026 | 14th Edition']))
@settings(deadline=None)
def test_cited_listing_day_uses_selected_capture(label, unrelated, other_date, gap, heading):
    from nullion.request_outcomes import register_excerpt_reference

    body = 'DECEMBER 4\n' + ('Δ\n' if gap else '') + label
    page = dict(url=SITE, text=body, document_title=heading, atomic_text_capture=True)
    rows = {key: ToolResult(key, 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [page],
        'pages': [dict(page_url=SITE, status='completed', read_kind='text')]}) for key in ('a', 'b')}
    pub = PublicationEvidence()
    identity = register_excerpt_reference(rows['a'], '/documents/0/text', 0, body, publication=pub)
    title = dict(invocation_id='b' if unrelated else 'a', json_pointer='/documents/0/text',
                 offset=body.index(label), value=label)
    proof = pub.listing_date_proof(title, identity, 'DECEMBER 5' if other_date else 'DECEMBER 4', rows)
    assert bool(proof) is (not (unrelated or other_date or gap))
    if proof:
        assert proof[0]['invocation_id'] == 'a' and proof[0]['offset'] == 0


@given(LABELS, st.booleans(), st.booleans())
def test_control_progress_excludes_focus_only(label, focused, changed):
    from nullion.plugins.browser_plugin.adaptive_browser import _action_progress

    before = dict(actions=[dict(target='a', name=label)], controls=[dict(value='')])
    after = dict(actions=[dict(target='a', name=label, focused=focused)], controls=[dict(value=label if changed else '')])
    assert _action_progress(before, after) is changed


@given(st.booleans(), st.booleans(), st.booleans(), LABELS)
@settings(deadline=None)
def test_snapshot_never_promotes_a_stale_or_absent_landmark(available, stale, matched, label):
    from nullion.plugins.browser_plugin.browser_observation import ActionNetworkObservation

    async def exercise():
        old = [1, label] if stale else None
        now = [1, label] if matched else None
        states = iter([[[old] if available else None, [1, "/", 10]],
                       {"_action_landmarks": [now], "result": label}])

        async def evaluate(script):
            return next(states)

        observation = ActionNetworkObservation(SimpleNamespace(evaluate=evaluate), SITE)
        conditions = [{"ready_selector": "h2"}]
        await observation.read_baseline(conditions)
        snapshot, condition = await observation.evaluate_snapshot("({})", conditions)
        assert snapshot == {"result": label}
        assert condition == (conditions[0] if available and matched and not stale else None)

    asyncio.run(exercise())


@given(st.integers(0, 8000), st.booleans())
@settings(deadline=None, max_examples=24)
def test_unknown_view_wait_respects_action_budget(milliseconds, times_out):
    from nullion.plugins.browser_plugin.browser_observation import ActionNetworkObservation, DOCUMENT_READY_SECONDS

    async def exercise():
        waits = []

        async def wait_for_function(predicate, *, timeout):
            waits.append(timeout)
            if times_out:
                raise TimeoutError

        page = SimpleNamespace(url=SITE, evaluate=None, wait_for_function=wait_for_function)
        observer = ActionNetworkObservation(page, SITE)
        await observer.wait_for_snapshot(milliseconds / 1000)
        if milliseconds:
            assert len(waits) == 1 and 0 < waits[0] <= min(milliseconds, DOCUMENT_READY_SECONDS * 1000)
        else:
            assert not waits

    asyncio.run(exercise())


@settings(deadline=None)
@given(st.booleans(), st.sampled_from(["none", "local", "active", "recent", "settled", "complete", "failed"]), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["ready_text", "ready_url", "ready_value", "ready_selector"]))
def test_landmark_preview_only_for_rendered_route_after_network_settles(preview, request, moved, loaded, changed, key):
    import asyncio
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.browser_observation import ActionNetworkObservation, DOCUMENT_READY_SECONDS

    async def exercise():
        waits = []
        async def wait_for_function(script, *, timeout):
            waits.append(timeout)
            raise TimeoutError

        async def evaluate(script):
            return loaded and [1, "/次" if moved else "/", 20 if changed else 10, [], [[4, "空"]]]

        obs = ActionNetworkObservation(SimpleNamespace(evaluate=evaluate, wait_for_function=wait_for_function),
                                       "https://example.test/")
        obs._baseline, obs._view = [None], [1, "/", 10, [], [[4, "空"]]]
        obs.attach(None)
        obs.arm()
        if request in {"local", "complete", "failed"}:
            obs.request(1, "https://example.test/2", "xhr")
            if request != "local":
                obs.response(1, 200)
                obs.finished(1, failed=request == "failed")
                obs._last_finish -= 2
        elif request != "none":
            obs.request(2, "https://remote.test/", "fetch")
            if request != "active":
                obs.finished(2)
                if request == "settled":
                    obs._last_finish -= 2
        try:
            await obs.wait_for_landmark([{key: "雨"}], 18, allow_preview=preview)
        except TimeoutError:
            pass
        # Changed text counts on the same route too. Otherwise the full wait remains.
        expected = preview and request in {"none", "settled", "complete"} and loaded and changed and key in {"ready_selector", "ready_text"}
        assert (sum(waits) <= 2 * DOCUMENT_READY_SECONDS * 1000) == expected

    asyncio.run(exercise())


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), LABELS)
@example(True, False, True, False, "A vs B")
def test_summary_line_belongs_to_whole_page_only(same, full, complete, qualify, title):
    from nullion.research_evidence_nodes import RecordOwner
    from nullion.retained_work_context import _snapshot_view

    native = {k: _native_status(k, "別の項目 35 EUR") for k in ("a", "b")}
    for result in native.values():
        result.output["snapshot"]["title"] = title + " 画面"
    p = PublicationEvidence()
    views = {k: _snapshot_view(v, budget=5400, publication=p) for k, v in native.items()}
    head = {"evidence_ref": views["a"]["title_evidence_ref"]}
    if not full:
        head["quote"] = title
    (ref, meta), _ = p.resolve(head, native, item_title=True)
    owner = RecordOwner(meta["source"], meta["scope"], ref, meta.get("capture_parent"), None, False)
    line = views["a" if same else "b"]["inspected_evidence_blocks"][0]
    (proof, metadata), _ = p.resolve({"evidence_ref": line["evidence_ref"],
        "quote": line["text"] if complete else "35 EUR"}, native)
    definition = {"qualifies_item": qualify}
    assert owner.summary_line(proof, metadata, definition, native) == (same and full and complete)
    definition["presentation"] = "synthesis"
    assert owner.summary_line(proof, metadata, definition, native) == (same and full and complete and not qualify)


@settings(deadline=None, max_examples=30)
@given(st.booleans(), st.booleans(), st.integers(1, 23), st.integers(1, 27))
def test_observation_schedule_only_uses_linked_date(same, linked, hour, day):
    from nullion.research_evidence_nodes import RecordOwner, CapturedRecord
    from datetime import datetime
    p = PublicationEvidence()
    scope = ("observation", "a", "/observations/0")
    owner = RecordOwner(SITE, scope, {}, "a:/observations/0", None, True)
    ref = {"invocation_id": "a", "value": f"{hour:02d}:15\n内"}
    meta = {"scope": scope}
    context = ({"invocation_id": "a" if same else "b", "value": f"2026-12-{day:02d}"},
               {"scope": ("observation", "a", "/observations/1"), "capture_id": "day"})
    if linked:
        p._relations.add_edge(CapturedRecord(owner.parent, scope), "day")
    ref["json_pointer"] = "/observations/0/value"
    context[0]["json_pointer"] = "/observations/1/value"
    rows = [{"value": ref["value"]}, {"value": context[0]["value"]}]
    native = {"a": ToolResult("a", "browser_run_task", "completed", {"observations": rows})}
    expected = (datetime(2026, 12, day, hour, 15),) if same and linked else ()
    assert p.observation_schedule(owner, ref, meta, context, native) == expected
    assert not p.observation_schedule(owner, ref, {"scope": ()}, context, native)
    rows[0]["value"] = "2026-12-28\n" + ref["value"]
    assert not p.observation_schedule(owner, ref, meta, context, native)
    rows[0]["value"] = ref["value"]
    rows[1]["value"] = ""
    assert not p.observation_schedule(owner, ref, meta, context, native)


@settings(deadline=None)
@given(LABELS, st.sampled_from([None, True, 1, 2]), st.booleans(), st.booleans(), st.sampled_from([0, 181, 900]))
@example("谷間", 1, True, False, 900)
def test_grounded_context_uses_resolved_capture(label, current, indexed, control, length):
    from nullion.research_presentation import research_read_limits
    source = dict(source_id=1, source_url=SITE, captured_at=3.)
    message = "表示\n" + "長" * length + "\n" + label
    row = dict(value=message, quote=message, semantic_role="context", evidence_kind="source_blocker")
    if control:
        row["control_state"] = {"value": label}
    out = dict(result_kind="source_observations", goal_status="blocked", report_status="blocked",
               page_url=SITE, current_source_id=current, observations=[row, row], next_action="report", blocker="private")
    if indexed:
        row["source_index"] = 0
        out["sources"] = [source]
    else:
        row.update(source)
    answer = research_read_limits(None, [ToolResult("r", "browser_run_task", "completed", out)])
    assert answer.count("表示") == answer.count(label) == int(type(current) is int and current == 1 and not control)
    assert "長" not in answer
    assert "private" not in answer


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans(), st.booleans())
def test_displayed_choice_is_context_only(label, same, qualify, synthesis):
    from nullion.retained_work_context import _snapshot_view
    from nullion.research_evidence_nodes import RecordOwner
    native = {k: _native_status(k, "") for k in ("a", "b")}
    pub = PublicationEvidence()
    for row in native.values():
        row.output["snapshot"]["elements"] = [dict(role="button", text=label, visible=True, disabled=False)]
    views = {k: _snapshot_view(v, budget=2400, publication=pub) for k, v in native.items()}
    (head, info), _ = pub.resolve(dict(evidence_ref=views["a"]["title_evidence_ref"]), native, item_title=True)
    owner = RecordOwner(info["source"], info["scope"], head, None, None, False)
    choice = views["a" if same else "b"]["displayed_actions"][0]
    (proof, meta), _ = pub.resolve(dict(evidence_ref=choice["evidence_ref"]), native)
    field = dict(qualifies_item=qualify, presentation="synthesis" if synthesis else "scalar")
    assert owner.summary_line(proof, meta, field, native) == (same and not qualify and not synthesis)


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans())
def test_companion_link_requires_its_own_title(label, same, crossed):
    from nullion.request_outcomes import register_field_reference, _project_itemized_research
    docs = [dict(url=url, document_title=name, atomic_text_capture=True)
            for url, name in [(SITE, label), ("https://media.test/1", label if same else "別件")]]
    read = ToolResult("r", "browser_read_pages", "completed", dict(result_kind="browser_page_collection",
        documents=docs, pages=[dict(status="completed", read_kind="text", page_url=d["url"]) for d in docs]))
    pub = PublicationEvidence()
    titles = [register_field_reference(read, f"/documents/{i}/document_title", d["document_title"], publication=pub)
              for i, d in enumerate(docs)]
    url = register_field_reference(read, "/documents/1/url", docs[1]["url"], publication=pub)
    pub.admit([*titles, url])
    plan = dict(fields=[dict(id="media", kind="source_link", label="映像", required=True)])
    item = dict(outcome="x", title=dict(evidence_ref=titles[0]), fields=[
        dict(id="media", publication_status="supported", source_title_ref=titles[int(not crossed)],
             evidence=dict(evidence_ref=url))])
    result, = _project_itemized_research([item], {"x": {"itemized": plan}}, {"r": read}, publication=pub)
    assert result.presentation.fields[0].value == (docs[1]["url"] if same and not crossed else None)


@settings(deadline=None, max_examples=25)
@given(st.lists(st.sampled_from(["", "入口", "出口", "خيارات"]), min_size=1, max_size=9))
@example(["入口", "入口", "入口", "出口", "出口"])
def test_repeated_view_preserves_current_capture_and_controls(labels):
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, _browser_decision_page_view

    async def run():
        state = SimpleNamespace(url=SITE, title="施設", screenshot="", dom_state=None)
        evidence = PageEvidence("x", SimpleNamespace(is_allowed=lambda _: True))
        try:
            for i, label in enumerate(labels):
                async def read():
                    return dict(url=SITE, text=label, controls=[dict(label=str(i), visible=True)])
                evidence.text_capture = read
                await evidence.capture(state)
                view = _browser_decision_page_view(evidence.page_state())
                assert view["source_id"] == i and view["controls"][0]["label"] == str(i)
                start = i
                while start and label and labels[start - 1] == label:
                    start -= 1
                assert view.get("same_text_since_source_id") == (start if start != i else None)
        finally:
            evidence.close()
    asyncio.run(run())


@settings(deadline=None, max_examples=35)
@given(LABELS, st.booleans(), st.booleans(), st.booleans(), st.integers(1, 16))
@example("谷間", True, False, False, 16)
def test_interrupted_capture_keeps_only_quoted_siblings(title, same, corrupt, private, count):
    from nullion.research_presentation import retained_capture_findings
    def row(value, key, **kw):
        return dict(value=value, quote=value, source_id=key, source_url=SITE, captured_at=10, **kw)
    rows = [row(title, 0, semantic_role="entity")]
    for i in range(count):
        rows.append(row(f"選択{i} " + "字" * 100, int(not same), semantic_role="attribute", native_entity_index=0))
        if corrupt:
            rows[-1]["quote"] = "別"
        if private:
            rows[-1].update(control_index=i, control_state={"observed_property": "value"})
    rows.append(row("秘密", 0, semantic_role="attribute", native_entity_index=1))
    result = ToolResult("r", "browser_run_task", "completed",
        dict(result_kind="source_observations", observations=rows, report_status="completed", goal_status="answered"))
    reply = " ".join(retained_capture_findings(result, {}))
    assert ("選択0" in reply) == (same and not corrupt and not private)
    assert "秘密" not in reply and len(reply) < 850


@settings(deadline=None)
@given(LABELS, st.booleans(), st.booleans())
def test_native_qualification_excerpt_never_confirms_an_attribute(label, same, qualifies):
    from nullion.retained_work_context import _snapshot_view
    from nullion.request_outcomes import _project_itemized_research
    native = {k: _native_status(k, label) for k in ("a", "b")}
    pub = PublicationEvidence()
    views = {k: _snapshot_view(v, budget=2400, publication=pub) for k, v in native.items()}
    ref = views["a" if same else "b"]["inspected_evidence_blocks"][0]["evidence_ref"]
    plan = dict(fields=[dict(id="f", kind="fact", label="場所", required=True, qualifies_item=qualifies)])
    item = dict(outcome="x", title=dict(evidence_ref=views["a"]["title_evidence_ref"]), fields=[
        dict(id="f", publication_status="supported", evidence=dict(evidence_ref=ref, quote=label))])
    results = _project_itemized_research([item], {"x": {"itemized": plan}}, native, publication=pub)
    if same:
        assert results and results[0].presentation.fields[0].statement == label
    assert all(not result.presentation.fields[0].confirmed and not result.complete for result in results)
    if not same:
        assert not any(result.presentation.fields[0].statement for result in results)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.integers(1, 27))
def test_interrupted_window_requires_unambiguous_outcome(mixed, reverse, day):
    from nullion.request_outcomes import interrupted_source_groups
    def row(value, role, **extra):
        return dict(value=value, quote=value, semantic_role=role, source_url=SITE, source_id=4,
                    captured_at=10, **extra)
    date = f"2026-12-{day:02d}"
    rows = [row("山", "entity"), row(date, "context", native_entity_indices=[0]),
            row("18:15\n内", "attribute", native_entity_index=0), row("19:30\n外", "attribute", native_entity_index=0)]
    result = ToolResult("r", "browser_run_task", "completed", dict(observations=rows))
    field = dict(id="x", kind="fact", date_window=dict(match="schedule", start=date, end=date,
                 start_time="18:00", end_time="19:00", timezone="Asia/Tokyo"))
    outcomes = {"a": {"itemized": {"fields": [field]}}}
    if mixed:
        outcomes["b"] = {"kind": "fact"}
    if reverse:
        outcomes = dict(reversed(outcomes.items()))
    (_, shown, _), = interrupted_source_groups(result, outcomes)
    assert date in shown and rows[2]["value"] in shown
    assert (rows[3]["value"] in shown) == mixed


@given(LABELS, st.booleans(), st.booleans())
def test_frame_metadata_does_not_reset_top_document_stalls(label, changed, reordered):
    from nullion.plugins.browser_plugin.adaptive_browser import _action_progress

    before = dict(actions=[dict(target="a", name=label)], controls=[], frames=[{"name": "x"}])
    after = dict(before, actions=[dict(target="b" if changed else "a", name=label)],
                 frames=[] if reordered else [{"name": "y"}])
    assert _action_progress(before, after) is changed


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_same_document_preview_requires_stable_changed_controls(changed, stable, busy, preview, panel):
    import asyncio
    import itertools
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.browser_observation import ActionNetworkObservation, DOCUMENT_READY_SECONDS, REQUEST_START_GRACE_SECONDS

    async def exercise():
        waits = []
        # An unstable page differs on every look, however many looks there are.
        states = itertools.count(2) if changed and not stable else itertools.repeat(2 if changed else 1)
        async def wait_for_function(script, *, timeout):
            waits.append(timeout)
            raise TimeoutError
        def view(state):
            return [1, "/", 11, [1], [[4, str(state)]]] if panel else [1, "/", 11, [state], []]

        async def evaluate(script):
            return False if busy else view(next(states))
        obs = ActionNetworkObservation(SimpleNamespace(evaluate=evaluate, wait_for_function=wait_for_function),
                                       "https://example.test/")
        obs._baseline, obs._view = [None], view(1)
        obs.attach(None)
        obs.arm()
        try:
            await obs.wait_for_landmark([{"ready_text": "雨"}], 18, allow_preview=preview)
        except TimeoutError:
            pass
        expected = changed and stable and not busy and preview
        assert (sum(waits) < 18000 - 500) == expected
        if expected:
            interval = REQUEST_START_GRACE_SECONDS if panel else DOCUMENT_READY_SECONDS
            assert waits == [DOCUMENT_READY_SECONDS * 1000, interval * 1000]
    asyncio.run(exercise())


@given(LABELS, st.sampled_from(["text", "label", "value"]), st.booleans(), st.booleans(), st.booleans())
def test_button_blocker_identifies_only_the_current_visible_control(label, prop, visible, same, compact):
    from nullion.research_presentation import research_read_limits
    from nullion.source_observation_contract import compact_source_observations

    source = dict(source_id=1, source_url=SITE, captured_at=3., evidence_kind="source_blocker")
    button = dict(source, semantic_role="interface_control", quote=label, value=label, control_index=1,
                  control_state={"observed_property": prop, prop: label, "tag": "BUTTON",
                                 "disabled": False, "visible": visible})
    context = dict(source, semantic_role="context", value="補足", quote="補足")
    output = dict(result_kind="source_observations", report_status="blocked", page_url=SITE,
                  current_source_id=1 if same else 2, observations=[context, button])
    if compact:
        output = compact_source_observations(output)
    text = research_read_limits(None, [ToolResult("実行", "browser_run_task", "completed", output)])
    assert (label in text) == (prop != "value" and visible and same)
    assert ("補足" in text) == same


@settings(deadline=None)
@given(LABELS, st.booleans())
def test_page_summary_prose_preserves_a_source_status_without_suggesting_its_opposite(label, partial):
    from nullion.retained_work_context import _snapshot_view
    from nullion.request_outcomes import _project_itemized_research
    from nullion.research_presentation import render_research_items

    result = _native_status("a", "本日休業")
    result.output["snapshot"]["title"] = "美術館"
    p = PublicationEvidence()
    view = _snapshot_view(result, budget=5400, publication=p)
    block = view["inspected_evidence_blocks"][0]
    item = dict(outcome="x", title=dict(evidence_ref=view["title_evidence_ref"]), fields=[
        dict(id="a", publication_status="partial" if partial else "supported",
             evidence=dict(evidence_ref=block["evidence_ref"], quote=block["text"]))])
    field = dict(id="a", label=label, kind="fact", presentation="synthesis", required=True)
    outcome = dict(id="x", kind="fact", required=True, itemized={"fields":[field]})
    found, = _project_itemized_research([item], {"x":outcome}, {"a":result}, publication=p)
    text = render_research_items((found.presentation,))
    assert "本日休業" in text and f"{label} — 本日休業" not in text
    assert found.presentation.fields[0].confirmed is not partial


@settings(max_examples=9, deadline=None)
@given(LABELS, st.booleans())
def test_packet_fits_short_native_records_by_size_not_page_count(label, reverse):
    import json
    from nullion.retained_work_context import research_document_context

    rows = []
    for i, count in enumerate((2, 10, 6)):
        docs = [dict(url=f"{SITE}/{i}/{j}", document_title=f"{label} {j}",
                     text=f"{label} · {i} · {j} · 2026-12-22T19:00:00+02:00", atomic_text_capture=True)
                for j in range(count)]
        rows.append(ToolResult(f"batch-{i}", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection", "documents": docs,
            "pages": [dict(page_url=d["url"], status="completed", read_kind="text") for d in docs]}))
    if reverse:
        rows.reverse()
    stats = {}
    packet = research_document_context(rows, lambda _: True, max_chars=25046,
        publication=PublicationEvidence(), include_inspected_text=True, allow_partial_documents=True,
        destination_focus_terms={label}, diagnostics=stats)
    body = packet["content"][0]["text"]
    assert len(body) <= 25046
    docs = [d for r in json.loads(body.splitlines()[-2]) for d in r.get("documents", ())]
    assert {d["source_url"]: d["text_windows"][0]["value"] for d in docs} == {
        d["url"]: d["text"] for row in rows for d in row.output["documents"]}
    assert stats["projected_document_count"] == stats["document_count"]
