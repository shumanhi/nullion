"""The request text alone cannot promote a read into a final reply."""
from functools import cache

import pytest

from tests.research_review_fixtures import prior_review
from hypothesis import example, given, settings, strategies as st

from nullion import llama_research_writer  # noqa: F401 - load the schema dependency outside timed examples
from nullion.agent_turn.discovery import _itemized_gap_tool
from nullion.agent_turn.state import preference_plan_id
from nullion.agent_turn.native import _complete_native_read_presentation
from nullion.agent_turn.listings import _planned_native_listing
from nullion.tools import ToolResult


@given(
    text=st.text(alphabet=st.characters(categories=('Lo', 'Lu', 'Ll', 'Nd')), max_size=60),
    urls=st.lists(st.sampled_from(['https://a.test/', 'https://b.test/']), max_size=6),
    count=st.integers(-2, 15),
    snapshot=st.booleans(),
)
def test_title_projection_requires_a_matching_explicit_target(text, urls, count, snapshot):
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {
        'capabilities': ['web'], 'required_tool_names': ['browser_read_pages'],
        **({'listing_snapshot': {'url': 'https://a.test/', 'max_items': count}} if snapshot else {}),
    })
    state = {'user_message': ' '.join([text, *urls]), 'tool_results': [scope]}
    action = _planned_native_listing(state, [scope], None)
    assert (action is not None) == (snapshot and set(urls) == {'https://a.test/'} and 1 <= count <= 12)


@given(names=st.lists(st.text(min_size=1, max_size=50), min_size=1, max_size=16),
       direct=st.booleans(), table=st.sampled_from([None, False]), complete=st.booleans())
def test_calendar_content_cannot_bypass_agenda_writer(names, direct, table, complete):
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {
        'direct_read_complete_request': direct, 'required_tool_names': ['calendar_list'],
        'inline_source_table': table,
    })
    events = ToolResult('events', 'calendar_list', 'completed', {
        'window_complete': complete, 'results': [{'summary': name} for name in names]})
    state = {'tool_registry': None, 'tool_results': [scope, events]}
    assert _complete_native_read_presentation(state, None) is None


@given(gaps=st.lists(st.uuids().map(str), min_size=1, max_size=12, unique=True),
       browser_only=st.booleans(), review=st.booleans())
def test_gap_plan_preserves_destination_checks_and_only_offers_available_search(gaps, browser_only, review):

    fields = {'items': {'type': 'array'}, 'destination_checks': {'type': 'array'},
              'search_queries': {'items': {'properties': {'query': {'type': 'string'}}}}}
    tool = {'name': 'present_research_answer', 'input_schema': {'properties': fields}}
    plan = _itemized_gap_tool(tool, [{'gap_id': key} for key in gaps],
                              browser_only=browser_only, review_captured_alternatives=review)
    offered = plan['input_schema']['properties']
    assert offered['destination_checks'] == fields['destination_checks']
    assert (offered['items'].get('maxItems') == 0) == (not review)
    assert ('search_queries' in offered) == (not browser_only)
    if not browser_only:
        assert offered['search_queries']['items']['properties']['gap_id']['enum'] == gaps


@given(minimum=st.integers(1, 12), optional=st.booleans(), name=st.sampled_from(['概要', 'Résumé', 'موجز']))
def test_planner_keeps_synthesis_when_optional_fields_change(minimum, optional, name):
    from nullion.request_outcomes import apply_scope

    plan = {'allow_alternative_items': True, 'minimum': minimum,
            'answer': {'id': 'detail', 'label': name, 'presentation': 'synthesis'},
            'fields': [{'id': 'extra', 'label': '日付', 'role': 'optional_if_available'}] if optional else []}
    state = apply_scope({}, {'required_outcomes': [{'id': 'brief', 'description': name, 'itemized': plan}]},
                        [], user_message=name)
    required = [f for f in state['brief']['itemized']['fields'] if f['required']]
    assert [(f['id'], f.get('presentation')) for f in required] == [('detail', 'synthesis')]


# A cold writer imports the schema and synthesis libraries on the first call.
@settings(deadline=None)
@example(indices=[1], mixed=False)
@given(indices=st.lists(st.integers(1, 999), min_size=1, max_size=6, unique=True),
       mixed=st.booleans())
def test_writer_keeps_selected_page_ids_across_both_tool_sets(indices, mixed):
    from types import SimpleNamespace
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition

    outcomes = {'brief': {'kind': 'fact', 'itemized': {
        'allow_alternative_items': True, 'fields': [{'id': 'story'}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    candidates = {f'E{i:016x}': {'evidence_ref': f'E{i:016x}', 'page_title': f'報道 {i}'} for i in indices}
    options = {'tools': [tool, {'name': 'browser_read_pages'}] if mixed else [tool]}

    def create(**kwargs):
        assert 'title_evidence_ref as candidate_id' in kwargs['system']
        assert 'use browser_read_pages' not in kwargs['system']
        assert {'destination_checks', 'search_queries'}.isdisjoint(kwargs['tools'][0]['input_schema']['properties'])
        items = [{'outcome': 'brief', 'candidate_id': key, 'fields': {}} for key in candidates]
        items[:0] = [{'candidate_id': [], 'fields': {}}, {'title': {'evidence_ref': {}}, 'fields': {}}]
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': tool['name'], 'input': {'items': items}}]}

    result = write_research(create, options, tool, outcomes=outcomes, candidates=candidates)
    assert [item['title']['evidence_ref'] for item in result['content'][0]['input']['items']] == list(candidates)


@given(st.booleans(), st.booleans(), st.sampled_from(['今日の報道', 'Actualités', 'أخبار اليوم']))
def test_only_article_requests_can_select_story_titles(articles, collection, name):
    from nullion.request_outcomes import apply_scope
    from nullion.retained_work_context import displayed_page_candidate

    plan = {'allow_alternative_items': True, 'articles_as_items': articles,
            'answer': {'id': 'detail', 'label': name, 'presentation': 'synthesis'}, 'fields': []}
    scope = {'required_outcomes': [{'id': 'brief', 'description': name, 'itemized': plan}]}
    state = apply_scope({}, scope, [], user_message=name)
    ref = 'E0000000000000001'
    doc = {'publisher_article': True, 'publisher_collection': collection, 'title': name,
           'title_evidence_ref': ref, 'url': 'https://example.test/article'}
    candidates = displayed_page_candidate(doc, articles_as_items=state['brief']['itemized'].get('articles_as_items', False))
    assert (ref in candidates) == (articles and not collection)


@settings(deadline=None, max_examples=20)
@example(articles=True, number=1, linked=False)
@given(articles=st.booleans(), number=st.integers(1, 999), linked=st.booleans())
def test_article_packet_keeps_body_separate_from_neighboring_cards(articles, number, linked):
    import json
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.retained_work_context import research_document_context

    url = 'https://news.test/report'
    body = f'市内で新たに{number}件が報告されました。'
    card = {'title': '別の記事', 'detail': '隣の話題について報告します。'}
    if linked:
        card['url'] = 'https://news.test/other'
    doc = {'url': url, 'document_title': '地域の報道', 'publisher_article': True,
           'atomic_text_capture': True, 'text': body, 'section_records': [card]}
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [doc],
        'pages': [{'page_url': url, 'read_kind': 'text', 'status': 'completed'}]})
    packet = research_document_context([read], lambda _: True, max_chars=12000,
        include_inspected_text=True, prefer_table_records=True, preserve_synthesis_passages=True,
        publication=PublicationEvidence(), articles_as_items=articles)
    [page] = [d for entry in json.loads(packet['content'][0]['text'].splitlines()[-2])
              for d in entry.get('documents', [])]
    if articles:
        assert any(body in w['value'] for w in page['text_windows'])
        assert not page.get('section_records')
    else:
        assert page['section_records'][0]['detail'] == card['detail']


@settings(max_examples=15, deadline=None)
@given(st.lists(st.integers(1, 10000), min_size=1, max_size=5, unique=True))
def test_briefing_writer_receives_exact_opened_link_ids(ids):
    from types import SimpleNamespace
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition

    outcomes = {'news': {'kind': 'fact', 'itemized': {'articles_as_items': True, 'fields': [
        {'id': 'source', 'kind': 'source_link', 'link_authority': 'supporting_source'}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    candidates = {f'E{i:016x}': {'evidence_ref': f'E{i:016x}', 'page_title': f'報道 {i}',
                                'opened_source_evidence_ref': f'E{i+10000:016x}'} for i in ids}
    opened = [entry['opened_source_evidence_ref'] for entry in candidates.values()]

    def create(**kwargs):
        fields = kwargs['tools'][0]['input_schema']['properties']['items']['items']['properties']
        for title, url in zip(candidates, opened, strict=True):
            assert f'{title} -> {url}' in fields['candidate_id']['description']
        return {'stop_reason': 'end_turn', 'content': []}

    write_research(create, {'tools': [tool]}, tool, outcomes=outcomes, candidates=candidates, opened_refs=opened)


@given(st.sampled_from(['#資料', '#info', '#/route', '#!page', '?id=1#info', '/child#info', '']))
def test_listing_skips_only_same_document_jumps(suffix):
    from nullion.agent_turn.destinations import _new_gap_destinations, _observed_read_targets

    url = 'https://example.test/page'
    page = {'page_url': url, 'status': 'completed'}
    for original in (None, '', False, url + '/redirect'):
        receipt = {'result_kind': 'browser_page_collection', 'pages': [{**page, 'requested_url': original}, page]}
        observed = set(_observed_read_targets(receipt, {url}))
        assert observed == ({url, original} if original else {url})
        assert not _new_gap_destinations({url + '#資料'}, observed)
    child = url + suffix
    assert _new_gap_destinations({child} - {url}, {url}) == (
        set() if suffix in {'#資料', '#info', ''} else {child})


@given(st.sets(st.sampled_from(['browser_discover_urls', 'browser_run_task', 'browser_read_pages', 'web_search'])),
       st.sampled_from([None, 'listed_items', 'supplied_only']), st.booleans(), st.booleans(), st.booleans())
@example({'browser_discover_urls', 'browser_read_pages'}, None, False, True, False)
def test_discovery_and_publication_share_lookup_scope(tools, policy, explicit, available, stalled):
    from nullion.agent_turn.discovery import _itemized_lookup_route

    scope = {'selected_tool_names': sorted(tools), 'public_source_scope': policy}
    route = _itemized_lookup_route(scope, explicit_targets=explicit, browser_available=available, stalled=stalled)
    if policy == 'supplied_only' or (explicit and policy is None) or 'browser_read_pages' not in tools:
        assert route is None
    elif 'web_search' in tools:
        assert route == 'search'
    else:
        assert route == ('browser' if available and not stalled else None)


@settings(deadline=None)
@given(st.lists(st.sampled_from(['cached', 'fresh', 'partial', 'failure', 'missing', 'invalid']),
                min_size=1, max_size=6), st.booleans())
@example(['cached'], True)
@example(['cached', 'fresh'], False)
def test_first_cached_browser_round_preserves_live_reads(modes, wrapped):
    from nullion.retained_work_context import repeated_browser_batch

    rows = []
    for index, mode in enumerate(modes):
        receipt = {'same_request': True, 'external_read_executed': mode in ('fresh', 'partial')}
        if mode == 'missing':
            receipt.pop('external_read_executed')
        rows.append(ToolResult(str(index), 'browser_read_pages', 'failed' if mode == 'failure' else 'completed',
                               {'reused_pages': 1}, response_requirements={
                                   '_native_reused_observation': True if mode == 'invalid' else receipt}))
    if wrapped:
        rows.append(ToolResult('wrapper', 'code_mode', 'completed', {}))
    metadata = {row.invocation_id: {'model_iteration': 2} for row in rows}
    expected = set(modes) == {'cached'}
    assert repeated_browser_batch(rows, metadata) == expected
    prior = ToolResult('prior', 'browser_read_pages', 'failed', {'pages': [{'status': 'failed'}]})
    metadata['prior'] = {'model_iteration': 1}
    assert repeated_browser_batch([prior, *rows], metadata) == expected


@settings(deadline=None, max_examples=30)
@given(st.sampled_from(['browser', 'search', None]), st.booleans(), st.booleans(), st.booleans())
def test_replan_never_repeats_browser_or_overrides_selected_work(route, read, selected, available):
    from nullion.agent_turn.discovery import _ItemizedPublicationDecision, _publication_route
    from nullion.research_budget import research_context

    gap = {'gap_id': '項目', 'subject': '東館'}
    decision = _ItemizedPublicationDecision((gap,), (), False, False, available,
                                             {'itemized_fact_read_ids': ('a',) if read else ()}, route)
    with research_context() as budget:
        result = _publication_route({'publication': decision, 'budget': budget,
                                     'selected': ({}, {}) if selected else None})
    assert (result == 'replan') == (available and not selected and bool(route))
    # A previous automatic read alone is not a plan for this ID.
    if route == 'browser':
        from dataclasses import replace
        with research_context() as budget:
            assert _publication_route({'publication': replace(decision, presented_gaps=(gap,)),
                                       'budget': budget, 'selected': None}) == 'stop'


@settings(deadline=None, max_examples=25)
@given(st.integers(0, 480), st.sampled_from(['東館', 'réservation', 'متحف', '']), st.booleans())
def test_compaction_preserves_parent_offsets_and_prioritizes_matching_sections(budget, term, prose):
    from nullion.llama_research import select_source_sections

    sections = [(0, '北', '北' * 30), (1, '南', term + ' ' + '南' * 30)]
    selected, _ = select_source_sections('https://a.test/', sections, [], budget=budget,
                                         focus_terms=(term,), preserve_prose=prose)
    assert len({row[0] for row in selected}) == len(selected)
    for index, title, text, offset in selected:
        assert title == sections[index][1] and sections[index][2][offset:offset + len(text)] == text
    if term and 200 <= budget < 250:
        assert selected[0][0] == 1


@settings(deadline=None, max_examples=32)
@given(st.sampled_from(['桜堂', 'Musée Est', 'مكتبة']), st.booleans(), st.booleans(), st.booleans())
def test_url_and_detail_are_owned_by_their_captured_parents(name, other_url, other_title, article):
    from nullion.request_outcomes import register_field_reference, _project_itemized_research
    from nullion.research_evidence_nodes import PublicationEvidence

    pub = PublicationEvidence()
    docs = [{'url': f'https://a.test/{i}', 'atomic_text_capture': True, 'document_title': name,
             'primary_heading': name, 'headings': [{'level': 1, 'text': name}],
             'publisher_article': article and i == 0, 'text': name + ' 時間 17:30',
             'section_records': [{'page_section': True, 'title': '時間', 'detail': '17:30'}]} for i in range(2)]
    read = ToolResult('read', 'browser_read_pages', 'completed',
                      {'result_kind': 'browser_page_collection', 'documents': docs,
                       'pages': [{'status': 'completed', 'page_url': doc['url'], 'read_kind': 'text'} for doc in docs]})

    def ref(i, key, value):
        return register_field_reference(read, f'/documents/{i}/{key}', value, publication=pub)

    titles = [ref(i, 'document_title', name) for i in range(2)]
    ref(0, 'primary_heading', name)
    url = ref(int(other_url), 'url', docs[int(other_url)]['url'])
    detail = ref(1, 'section_records/0/detail', '17:30')
    plan = {'x': {'itemized': {'requested_subjects': [{'name': name, 'evidence_name': name}], 'fields': [
        {'id': 'link', 'kind': 'source_link', 'label': '店舗', 'link_authority': 'item_page'},
        {'id': 'time', 'kind': 'fact', 'label': '閉館'}]}}}
    diagnostics = {}
    items = _project_itemized_research([{'outcome': 'x', 'title': {'evidence_ref': titles[0]}, 'fields': [
        {'id': 'link', 'publication_status': 'supported', 'evidence': {'evidence_ref': url}},
        {'id': 'time', 'source_title_ref': titles[int(not other_title)], 'evidence': {'evidence_ref': detail}},
    ]}], plan, {'read': read}, publication=pub, diagnostics=diagnostics)
    assert items, (diagnostics, titles)
    item, = items
    link, time = item.presentation.fields
    assert link.value == (None if other_url or article else docs[0]['url'])
    assert time.value == (None if other_title else '17:30')


@settings(deadline=None, max_examples=12)
@given(st.booleans(), st.sampled_from(['北館', 'Musée', 'معرض']), st.integers(11, 19))
def test_partial_answer_keeps_only_selected_listing_rows(alternatives, name, hour):
    from nullion.request_outcomes import apply_scope, apply_research_answer, register_field_reference
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.workflow_recovery import WorkflowCheckpoint

    url = 'https://museum.test/visit'
    time = f'{hour}:00'
    doc = {'url': url, 'document_title': name, 'text': time, 'atomic_text_capture': True,
           'table_headers': [{'columns': ['名前', '時間'], 'offset': 0}], 'table_text': '名前\t時間\n別館\t08:00\n本館\t09:00'}
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [doc],
        'pages': [{'status': 'completed', 'page_url': url, 'read_kind': 'text'}]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', name, publication=pub)
    detail = register_field_reference(read, '/documents/0/text', time, publication=pub)
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal', outcomes=apply_scope({}, {
        'required_outcomes': [{'id': 'x', 'description': '展覧会', 'itemized': {
            'minimum': 2, 'allow_alternative_items': alternatives,
            'fields': [{'id': 'time', 'label': '閉館'}]}}]}, []))
    reply = apply_research_answer({'items': [{'outcome': 'x', 'title': {'evidence_ref': title},
        'fields': [{'id': 'time', 'evidence': {'evidence_ref': detail}}]}],
        'search_queries': [{'query': '展覧会'}]}, checkpoint, [read], None, lambda _: True, publication=pub)
    assert name in reply and time in reply
    assert '別館' not in reply and '本館' not in reply


@settings(deadline=None)
@example(False, False, False, '土曜', False, 'page')
@example(True, True, False, '土曜', True, 'page')
@example(False, False, False, '土曜', False, 'child')
@example(False, False, False, '土曜', False, 'repeated_child')
@example(False, False, False, '土曜', False, 'both')
@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['土曜', 'sábado', 'السبت']), st.booleans(),
       st.sampled_from(['page', 'child', 'both', 'repeated_child']))
def test_selected_row_describes_its_own_detail_page(crossed, directory, entire, day, synthesis, title_owner):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, register_excerpt_reference, _project_itemized_research

    table = f'日\t時間\n月曜\t08:00\n{day}\t10:30'
    docs = [{'url': f'https://example.test/{i}', 'document_title': name, 'text': name,
             'atomic_text_capture': True, 'publisher_collection': directory, 'table_text': table,
             'table_headers': [{'columns': ['日', '時間'], 'offset': 0}]} for i, name in enumerate(['東館', '西館'])]
    for doc in docs:
        name = doc['document_title']
        labels = ('展示' if title_owner == 'page' else name, '講座')
        doc['text'] = '\n'.join(labels if title_owner == 'child' else (name, *labels))
        doc['links'] = [{'text': label, 'url': doc['url'] + '/' + str(i), 'listing_heading_link': True}
                        for i, label in enumerate(labels)]
        if title_owner == 'repeated_child':
            doc['links'].insert(0, doc['links'][0].copy())
        doc['document_title'] += ' | 本部'
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', docs[0]['document_title'], publication=pub)
    proof = register_excerpt_reference(read, f'/documents/{int(crossed)}/table_text', 0, table, publication=pub)
    plan = {'x': {'itemized': {'allow_alternative_items': True, 'fields': [
        {'id': 'when', 'label': day, 'kind': 'fact', 'presentation': 'synthesis'}]}}}
    field = {'id': 'when', 'publication_status': 'supported', 'statement': f'{day} 10:30',
             'evidence': {'evidence_ref': proof, **({} if entire else {'quote': f'{day}\t10:30'})}}
    if not synthesis:
        plan['x']['itemized']['fields'][0].pop('presentation')
        field.pop('statement')
    item, = _project_itemized_research([{'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [field]}],
                                       plan, {'r': read}, publication=pub)
    assert bool(item.presentation.fields[0].value) == (not crossed and not directory and not entire and title_owner in {'page', 'both'})


@settings(deadline=None)
@given(st.sampled_from(['A17', 'GR IIIx', 'X100VI', '東館']), st.booleans(), st.booleans(), st.booleans())
def test_model_destination_uses_one_displayed_subject(name, article, multiple, conflict):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, _project_itemized_research

    titles = [name, name.replace(' ', '') + (' / B20' if multiple else '')]
    docs = [{'url': f'https://publisher.test/{i}', 'document_title': title, 'text': title,
             'atomic_text_capture': True, 'captured_subject_id': f'https://publisher.test/{i}#subject',
             'publisher_article': article and i == 1,
             'structured_metadata': [{'label': 'GTIN', 'value': str(1111 + int(conflict and i == 1))}]}
            for i, title in enumerate(titles)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    ids = [register_field_reference(read, f'/documents/{i}/document_title', title, publication=pub)
           for i, title in enumerate(titles)]
    dest = register_field_reference(read, '/documents/1/url', docs[1]['url'], publication=pub)
    pub.admit([*ids, dest])
    plan = {'x': {'itemized': {'requested_subjects': [{'name': '製品 ' + n, 'evidence_name': n} for n in (name, 'B20')],
        'fields': [{'id': 'link', 'label': '商品', 'kind': 'source_link', 'link_authority': 'item_page'}]}}}
    field = {'id': 'link', 'publication_status': 'supported', 'evidence': {'evidence_ref': dest}}
    item, = _project_itemized_research([{'outcome': 'x', 'title': {'evidence_ref': ids[0]}, 'fields': [field]}],
                                       plan, {'r': read}, publication=pub)
    assert item.presentation.fields[0].value == (None if article or multiple or conflict else docs[1]['url'])


@settings(deadline=None)
@given(st.sampled_from(['東館', 'Museo Norte', 'مكتبة']), st.booleans(), st.booleans(), st.booleans())
def test_writer_and_projection_share_the_displayed_parent(name, mixed, crossed, hidden):
    from types import SimpleNamespace
    from jsonschema import Draft202012Validator
    from tests.writer_rounds import write_research
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import (_project_itemized_research, register_field_reference,
                                          research_answer_definition)

    docs = [{'url': f'https://publisher.test/{i}', 'atomic_text_capture': True,
             'document_title': name, 'text': name, 'section_records': [
                 {'title': '時間', 'detail': '18:30', 'page_section': True}]} for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main, detail = [register_field_reference(read, f'/documents/{i}/document_title', name, publication=pub)
                    for i in range(2)]
    proof = register_field_reference(read, '/documents/1/section_records/0/detail', '18:30', publication=pub)
    pub.admit([main, proof] if hidden else [main, detail, proof])
    outcomes = {'x': {'kind': 'fact', 'itemized': {'allow_alternative_items': True,
        'fields': [{'id': 'time', 'label': '閉館', 'kind': 'fact'}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    value = {'status': 'supported', 'statement': '18:30',
             'evidence': {'evidence_ref': proof}}
    from nullion.research_presentation import RESEARCH_LABELS
    arguments = {'items': [{'outcome': 'x', 'candidate_id': main, 'fields': {'time': value}}],
                 'follow_up': 'user_opt_out', 'captions': dict(RESEARCH_LABELS)}

    def create(**options):
        Draft202012Validator(options['tools'][0]['input_schema']).validate(arguments)
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'name': tool['name'],
                                                        'id': 'write', 'input': arguments}]}

    response = write_research(create, {'tools': [tool, {'name': 'browser_read_pages'}] if mixed else [tool]},
                              tool, outcomes=outcomes, candidates={main: {'evidence_ref': main, 'page_title': name}})
    submitted = response['content'][0]['input']['items']
    if crossed:
        submitted[0]['fields'][0]['source_title_ref'] = main
    item, = _project_itemized_research(submitted, outcomes, {'r': read}, publication=pub)
    assert item.presentation.fields[0].value == (None if hidden else '18:30')


@settings(deadline=None)
@given(st.sampled_from(['AX 10', 'GR IIIx', '東 12']), st.booleans(), st.booleans())
def test_compact_alias_requires_whole_requested_identifier(code, variant, uppercase):
    from nullion.evidence_alignment import requested_names
    item = {'name': '製品 ' + code, 'evidence_name': code}
    value = code.replace(' ', '') + ('Z' if variant else '')
    assert requested_names([item], value.upper() if uppercase else value) == ([] if variant else [item['name']])


@settings(deadline=None)
@given(st.sampled_from(['MoMA', 'Musée', '東京']), st.booleans())
def test_named_plan_preserves_normalized_names_without_inventing_subjects(name, absent):
    from nullion.request_outcomes import apply_scope
    subjects = [{'name': s, 'evidence_name': s} for s in (name, '南館')]
    scope = {'required_outcomes': [{'id': 'x', 'description': '比較', 'itemized': {
        'requested_subjects': subjects, 'fields': [{'id': 'time', 'label': '時間'}]}}]}
    request = ('西館' if absent else name.upper()) + ' / 南館'
    plan = apply_scope({}, scope, [], user_message=request)['x']['itemized']
    assert plan.get('requested_subjects') == (None if absent else subjects)


@settings(deadline=None)
@given(st.sampled_from(['北館', 'Norte']), st.booleans(), st.booleans())
def test_incomplete_title_assignments_keep_other_opened_pages(name, missing_title, missing_url):
    from types import SimpleNamespace
    from jsonschema import Draft202012Validator
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition

    a, b, first, second = [f'E{i:016x}' for i in range(4)]
    plan = {'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')],
            'fields': [{'id': 'link', 'label': '資料', 'kind': 'source_link', 'link_authority': 'publisher'}]}
    outcomes = {'x': {'kind': 'fact', 'itemized': plan}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    candidates = {a: {'page_title': name, 'page_url': 'https://example.org/a', 'opened_source_evidence_ref': first},
                  b: {'page_title': '資料' if missing_title else '南館', 'page_url': 'https://example.org/b'}}
    generic = 'E0000000000000009'
    candidates[generic] = {'page_title': '仕様', 'page_url': 'https://example.org/other'}
    if not missing_url:
        candidates[b]['opened_source_evidence_ref'] = second

    def create(**options):
        ids = options['tools'][0]['input_schema']['properties']['items']['items']['properties']['candidate_id']['enum']
        assert (generic in ids) == (missing_title or missing_url)
        field = {'status': 'supported', 'evidence': {'evidence_ref': second}}
        args = {'items': [{'outcome': 'x', 'candidate_id': b, 'fields': {'link': field}}]}
        Draft202012Validator(options['tools'][0]['input_schema']).validate(args)
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'name': tool['name'],
                                                        'id': 'write', 'input': args}]}

    write_research(create, {'tools': [tool]}, tool, outcomes=outcomes, candidates=candidates,
                   opened_refs=(first, second))


@settings(deadline=None)
@given(st.sampled_from(['東館', 'Museo']), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_named_citation_from_secondary_page(subject, other, table, independent, title_selected):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, register_excerpt_reference, _project_itemized_research

    selected = '西館' if other else subject
    text = f'{selected} 18:00'
    grid = '日\t時間\n土曜\t18:00'
    docs = [{'document_title': subject, 'text': subject},
            {'document_title': selected + ' | 時間' if table else '時間', 'text': text,
             'table_text': grid, 'table_headers': [{'columns': ['日', '時間'], 'offset': 0}]}]
    for i, doc in enumerate(docs):
        host = 'other.test' if i and independent else 'example.test'
        doc.update(url=f'https://{host}/{i}', atomic_text_capture=True)
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main, detail = [register_field_reference(read, f'/documents/{i}/document_title', d['document_title'], publication=pub)
                    for i, d in enumerate(docs)]
    key = 'table_text' if table else 'text'
    proof = register_excerpt_reference(read, '/documents/1/' + key, 0, docs[1][key], publication=pub)
    plan = {'x': {'itemized': {'requested_subjects': [{'name': n, 'evidence_name': n} for n in (subject, '西館')],
                               'fields': [{'id': 'time', 'label': '時間', 'kind': 'fact'}]}}}
    field = {'id': 'time', 'publication_status': 'supported', 'statement': '18:00', 'evidence': {'evidence_ref': proof}}
    if table:
        if title_selected:
            field.update(source_title_ref=detail)
        field['evidence']['quote'] = '土曜\t18:00'
    item, = _project_itemized_research([{'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [field]}],
                                      plan, {'r': read}, publication=pub)
    assert bool(item.presentation.fields[0].value) == (not other)


@settings(deadline=None)
@given(st.integers(0, 22), st.booleans(), st.booleans())
def test_gap_navigation_ranks_observed_children_without_reusing_closed_sources(count, attempted, failed):
    from nullion.agent_turn.discovery import _captured_item_gap_links

    origin = 'https://museum.test/館/'
    child = origin + '詳情'
    links = [{'url': f'https://museum.test/{i}', 'text': f'案内 {i}'} for i in range(count)]
    links.extend([{'url': 'https://another.test/館/詳情', 'text': '別館'},
                  {'url': origin + '#fragment', 'text': '上'}, {'url': child, 'text': '詳情'}])
    read = ToolResult('r', 'browser_read_pages', 'failed' if failed else 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': origin}],
        'documents': [{'url': origin, 'text': '案内', 'atomic_text_capture': True, 'links': links}]})
    unopened = {row['url'] for row in links} - ({child} if attempted else set())
    links_by_source, _ = _captured_item_gap_links([read], {('x', origin)}, unopened)
    result = links_by_source.get(origin, {})
    assert (child in result) == (not attempted and not failed)
    if child in result:
        assert next(iter(result)) == child
    assert all(url.startswith('https://museum.test/') and '#' not in url for url in result)


@settings(deadline=None)
@given(st.sampled_from(['南館', 'Museo', 'مكتبة']), st.booleans(), st.booleans(),
       st.sampled_from(['text', 'section', 'table', 'row_only']), st.booleans())
def test_cited_node_does_not_require_repeated_subject_or_publisher(name, same_site, named, kind, displayed):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, register_excerpt_reference, _project_itemized_research

    site = 'https://a.test/' if same_site else 'https://b.test/'
    value = '土曜\t18:00'
    docs = [{'url': 'https://a.test/shop', 'document_title': name, 'text': name, 'atomic_text_capture': True},
            {'url': site + 'hours', 'document_title': '時間', 'text': value, 'atomic_text_capture': True,
             'section_records': [{'title': '日程', 'detail': value, 'page_section': True}],
             'table_text': '日\t時刻\n' + value, 'table_headers': [{'columns': ['日', '時刻'], 'offset': 0}]}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main, detail = [register_field_reference(read, f'/documents/{i}/document_title', d['document_title'], publication=pub)
                    for i, d in enumerate(docs)]
    if kind in {'table', 'row_only'}:
        if kind == 'table':
            register_excerpt_reference(read, '/documents/1/table_text', 0, docs[1]['table_text'], publication=pub)
        proof = register_excerpt_reference(read, '/documents/1/table_text', len('日\t時刻\n'), value, publication=pub)
    else:
        path = 'text' if kind == 'text' else 'section_records/0/detail'
        proof = register_field_reference(read, '/documents/1/' + path, value, publication=pub)
    pub.admit([main, detail, proof] if displayed else [main, detail])
    plan = {'fields': [{'id': 'hours', 'label': '閉館', 'kind': 'fact'}]}
    if named:
        plan['requested_subjects'] = [{'name': n, 'evidence_name': n} for n in (name, '西館')]
    else:
        plan['allow_alternative_items'] = True
    item = {'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [
        {'id': 'hours', 'publication_status': 'supported', 'statement': '18:00',
         'source_title_ref': detail, 'evidence': {'evidence_ref': proof}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    field, = result.presentation.fields
    assert (field.value, field.source_url) == (('18:00', docs[1]['url']) if displayed else (None, None))


@settings(deadline=None)
@given(st.dates(), st.integers(0, 23), st.booleans())
def test_research_date_bounds_share_only_identical_plans(day, hour, daily):
    from nullion.request_outcomes import _research_window

    args = dict(start=day.isoformat(), end=day.isoformat())
    assert _research_window(**args) == (day, day, None)
    if daily:
        args.update(time_match='daily')
    bounds = dict(args, start_time=f'{hour:02}:00', end_time='23:59', timezone='UTC')
    first, last, interval = _research_window(**bounds)
    assert first == last == day
    assert interval[0].hour == hour and interval[-1] == daily
    assert _research_window(**bounds)[2] == interval
    import pytest
    del bounds['timezone']
    with pytest.raises(ValueError):
        _research_window(**bounds)


@settings(deadline=None)
@given(st.sampled_from(['南館', 'Museo', 'مكتبة']), st.sampled_from(['visible', 'hidden', 'other', 'collection', 'crossed']),
       st.sampled_from(['publisher', 'item_page']))
def test_opened_detail_link_uses_visible_subject_across_pages(name, mode, authority):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, _project_itemized_research

    docs = [{'url': 'https://review.test/a', 'document_title': name, 'atomic_text_capture': True},
            {'url': 'https://a.test/b', 'document_title': '西館' if mode == 'other' else name,
             'atomic_text_capture': True, 'publisher_collection': mode == 'collection'}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main, detail, link = [register_field_reference(read, f'/documents/{i}/{key}', docs[i][key], publication=pub)
                          for i, key in [(0, 'document_title'), (1, 'document_title'), (1, 'url')]]
    pub.admit([main, link] if mode == 'hidden' else [main, link, detail])
    plan = {'fields': [{'id': 'url', 'label': '頁', 'kind': 'source_link', 'link_authority': authority}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '西館')]}
    item = {'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [
        {'id': 'url', 'publication_status': 'supported', 'source_title_ref': main if mode == 'crossed' else detail,
         'evidence': {'evidence_ref': link}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert result.presentation.fields[0].value == (docs[1]['url'] if mode == 'visible' else None)


@settings(deadline=None)
@given(st.sampled_from(['西館', 'Museo', 'معرض']), st.sampled_from(['selected', 'other', 'collection', 'article']))
def test_named_body_quote_can_use_its_opened_detail_page(name, mode):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, register_excerpt_reference, _project_itemized_research

    url = 'https://example.test/detail'
    heading = '南館' if mode == 'other' else name
    doc = {'document_title': heading + ' | 本部', 'url': url, 'atomic_text_capture': True,
           'text': name + ' 17:30', 'publisher_article': mode == 'article', 'publisher_collection': mode == 'collection'}
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [doc], 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}]})
    pub = PublicationEvidence()
    title, link = [register_field_reference(read, '/documents/0/' + key, doc[key], publication=pub)
                   for key in ('document_title', 'url')]
    main = register_excerpt_reference(read, '/documents/0/text', 0, name, publication=pub)
    detail = register_excerpt_reference(read, '/documents/0/text', len(name)+1, '17:30', publication=pub)
    pub.admit([title, link, main, detail])
    plan = {'fields': [{'id': 'url', 'label': '頁', 'kind': 'source_link', 'link_authority': 'item_page'},
                       {'id': 'time', 'label': '閉館', 'kind': 'fact'}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')]}
    item = {'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [
        {'id': 'url', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}},
        {'id': 'time', 'publication_status': 'supported', 'statement': '17:30', 'evidence': {'evidence_ref': detail}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert result.presentation.fields[0].value == (url if mode == 'selected' else None)


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(['東館', 'Museo', 'مكتبة']), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(['item_page', 'publisher']))
def test_writer_reuses_opened_destination_identity(name, wrong, hidden, mixed, authority):
    from types import SimpleNamespace
    from tests.writer_rounds import write_research
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, research_answer_definition, _project_itemized_research

    docs = [{'url': 'https://a.test/review', 'document_title': name, 'atomic_text_capture': True},
            {'url': 'https://b.test/visit', 'document_title': ('南館' if wrong else name) + ' | 本部',
             'atomic_text_capture': True}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main, detail, url = [register_field_reference(read, f'/documents/{i}/{key}', docs[i][key], publication=pub)
                         for i, key in [(0, 'document_title'), (1, 'document_title'), (1, 'url')]]
    pub.admit([main, url] if hidden else [main, detail, url])
    outcomes = {'x': {'kind': 'fact', 'itemized': {'fields': [
        {'id': 'page', 'kind': 'source_link', 'label': '頁', 'link_authority': authority}],
        'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    candidates = {main: {'evidence_ref': main, 'page_title': name, 'page_url': docs[0]['url']}}
    if not hidden:
        candidates[detail] = {'evidence_ref': detail, 'page_title': docs[1]['document_title'],
                              'page_url': docs[1]['url'], 'opened_source_evidence_ref': url}
    def create(**options):
        args = {'items': [{'outcome': 'x', 'candidate_id': main, 'fields': {
            'page': {'status': 'supported', 'evidence': {'evidence_ref': url}}}}]}
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'p',
                'name': tool['name'], 'input': args}]}
    response = write_research(create, {'tools': [tool, {'name': 'browser_read_pages'}] if mixed else [tool]},
        tool, outcomes=outcomes, candidates=candidates, opened_refs=(url,))
    item, = _project_itemized_research(response['content'][0]['input']['items'], outcomes, {'r': read}, publication=pub)
    assert item.presentation.fields[0].value == (None if wrong or hidden or authority == 'publisher' else docs[1]['url'])


@settings(deadline=None, max_examples=16)
@given(st.booleans(), st.booleans(), st.booleans())
def test_overlap_keeps_only_a_grounded_endpoint(in_range, forged, shown):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference, _project_itemized_research
    start = '2026-01-01' if in_range else '2026-10-01'
    end = '2026-12-31'
    period = f'{start} – {end}'
    doc = {'url': 'https://a.test/x', 'document_title': '祭', 'text': period, 'atomic_text_capture': True}
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [doc], 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': doc['url']}]})
    pub = PublicationEvidence()
    title, ref = [register_field_reference(read, '/documents/0/' + key, doc[key], publication=pub)
                  for key in ('document_title', 'text')]
    pub.admit([title, ref] if shown else [title])
    window = {'start': '2026-05-01', 'end': '2026-05-07', 'match': 'overlap'}
    plan = {'fields': [{'id': 'end', 'label': '終了', 'kind': 'fact', 'date_window': window}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'end', 'publication_status': 'supported', 'evidence': {'evidence_ref': ref, 'quote': end,
         'context': '2025-01-01 – ' + end if forged else period}}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert row.presentation.fields[0].value == (end if in_range and shown and not forged else None)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from([401, 404, 503]))
def test_failed_shortlist_read_uses_unopened_search_results(failed, spent, status):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _remaining_shortlist_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    attempted = 'https://a.test/1'
    results = [ToolResult(host, 'web_search', 'completed', {'result_kind': 'public_search_results',
        'query': host, 'results': [{'url': attempted, 'title': '済'}, {'url': f'https://{host}.test/2', 'title': '新'}]})
        for host in ('b', 'a')]
    results.append(ToolResult('read', 'browser_read_pages', 'completed', {'pages': [{
        'requested_url': attempted, 'status': 'failed' if failed else 'completed',
        'failure_reason': 'source_error' if failed else None, 'status_code': status if failed else 200}]}))
    outcomes = {'x': {'required': True, 'status': 'pending',
        'itemized': {'minimum': 2, 'fields': [], 'allow_alternative_items': True}}}
    turn = {'tool_results': results, 'tool_registry': tools, 'itemized_alternate_read_attempted': spent,
            'invocation_metadata': {'read': {'arguments': {'pages': [{'url': attempted}]}}}}
    with research_context():
        call = _remaining_shortlist_read(turn, results, SimpleNamespace(outcomes=outcomes), (), outcomes)
    if spent:
        assert call is None
    else:
        assert [p['url'] for p in call['input']['pages']] == ['https://b.test/2' if failed else 'https://a.test/2']


@settings(deadline=None)
@given(required=st.booleans(), found=st.booleans(), targeted=st.sampled_from(['named', 'broad', None]), spent=st.booleans(), eligible=st.booleans())
def test_publication_uses_unopened_hit_only_for_an_unresolved_requirement(required, found, targeted, spent, eligible):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _ItemizedPublicationDecision, _itemized_publication_node
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_budget import research_context
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    source, next_url = 'https://a.test/list', 'https://a.test/detail'
    results = [ToolResult('s', 'web_search', 'completed', {'result_kind': 'public_search_results',
        'query': '本', 'results': [{'url': source, 'title': '済'}, {'url': next_url, 'title': '北'}]}),
        ToolResult('r', 'browser_read_pages', 'completed', {'pages': [
            {'status': 'completed', 'page_url': source, 'requested_url': source}]})]
    outcomes = {'x': {'required': True, 'status': 'pending', 'itemized': {'minimum': 1,
        'fields': [{'id': 'url', 'label': '詳細', 'kind': 'source_link', 'required': required,
                    'link_authority': 'item_page'}], 'allow_alternative_items': True}}}
    turn = {'workflow_checkpoint': SimpleNamespace(outcomes=outcomes), 'tool_results': results,
            'tool_registry': tools, 'itemized_alternate_read_attempted': spent,
            'invocation_metadata': {'r': {'arguments': {'pages': [{'url': source}]}}}}
    field = ResearchItemField('詳細', 'source_link', next_url if found else None)
    # Missing optional details never remove a supported pick. Only a real
    # shortage of eligible picks can justify opening independent results.
    supported = eligible or found or not required
    item = _VerifiedResearchItem(ResearchItem('北', source, (field,), ''), 'x', {}, prior_review(supported), ('x', source, ()))
    decision = _ItemizedPublicationDecision((), (), False, False, False, turn)
    with research_context() as budget:
        change = _itemized_publication_node({'publication': decision, 'budget': budget,
            'selected': ({'name': 'web_search'}, {'query': '北' if targeted == 'named' else None}) if targeted else None,
            'results': results, 'verified_items': (item,), 'outcomes': outcomes})
        for targets in ({'本': 'named'}, {'本': None}, {'本': 'named', 'another': None}):
            turn.update(itemized_fact_search_id='unrelated', itemized_fact_search_targets=targets)
            assert not _itemized_publication_node({'publication': decision, 'budget': budget,
                'selected': None, 'exhausted': True, 'results': results, 'verified_items': (item,), 'outcomes': outcomes})
    if not (supported or spent or targeted):
        assert [p['url'] for p in change['selected'][0]['input']['pages']] == [next_url]
    else:
        assert change == {}


@given(st.sampled_from(['source_empty', 'source_error', 'source_timeout', 'source_scope_missing', None]),
       st.booleans(), st.booleans(), st.sampled_from(["browser_read_pages", "browser_run_task"]),
       st.sampled_from([{}, {"goal_status": "blocked"}, {"terminal_user_action_required": True}]))
def test_destination_recovery_excludes_reused_and_unauthorized_pages(reason, reused, completed, reader, flags):
    from nullion.agent_turn.destinations import _empty_destination_batch
    page = {'status': 'completed' if completed else 'failed', 'failure_reason': reason,
            'reused_from': 'prior' if reused else None}
    read = ToolResult('r', reader, 'failed', {'result_kind': 'browser_page_collection',
        'pages': [page], 'documents': [], **flags})
    assert _empty_destination_batch(read) == (not flags and not reused and not completed and reason in {
        'source_empty', 'source_error', 'source_timeout'})


@settings(deadline=None, max_examples=18)
@given(st.lists(st.sampled_from([None, "開く", "Lire", "شاهد"]), min_size=2, max_size=5), st.booleans())
def test_batch_accepts_mixed_link_reads_only_with_explicit_urls(labels, missing):
    from jsonschema import Draft202012Validator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    pages = [{"url": f"https://example.org/{i}", **({"follow_link_text": label} if label else {})}
             for i, label in enumerate(labels)]
    if missing:
        del pages[-1]["url"]
    assert Draft202012Validator(page_read_batch_schema()).is_valid({"pages": pages}) is not missing


@settings(deadline=None, max_examples=24)
@given(st.lists(st.sampled_from(["開く", "Lire", "شاهد"]), min_size=2, max_size=3),
       st.sampled_from(["fresh", "supplied_only", "blocked", "dependent"]))
def test_parallel_follow_plans_preserve_permissions_and_each_label(labels, mode):
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tool_batching import coalesce_independent_reads
    from nullion.tools import ToolRegistry

    registry = ToolRegistry()
    policy = BrowserPolicy()
    policy.block_private = False
    policy.allowed_domains = frozenset({"example.org"})
    register_browser_tools(registry, policy=policy)
    if mode == "supplied_only":
        registry.turn_tool_scope_decision = SimpleNamespace(public_source_scope=mode)
    pages = [dict(url=f"https://example.org/{i}", follow_link_text=label, read_kind="text")
             for i, label in enumerate(labels)]
    if mode == "blocked":
        pages[1]["url"] = "https://blocked.test/path"
    calls = [dict(id=str(i), name="browser_read_pages", type="tool_use",
                  input=dict(pages=[page], independent_pages=mode != "dependent"))
             for i, page in enumerate(pages)]
    combined, plans = coalesce_independent_reads(calls, registry, principal_id="web:research")
    if mode == "fresh":
        assert len(combined) == len(plans) == 1
        assert combined[0]["input"]["pages"] == pages
    else:
        assert combined == calls and not plans


@settings(deadline=None)
@given(st.booleans(), st.sampled_from(["展示", "تجربة", "Édition"]))
def test_displayed_table_heading_must_be_unique_even_outside_writer_window(duplicate, title):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_excerpt_reference

    header = "名\t数\n"
    first = title + "\t10"
    doc = {"url": "https://example.org/table", "table_text": header + first + "\n" +
           (title if duplicate else "南館") + "\t15", "table_headers": [{"columns": ["名", "数"], "offset": 0}]}
    read = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "documents": [doc], "pages": [{"status": "completed", "read_kind": "text", "page_url": doc["url"]}]})
    pub = PublicationEvidence()
    pointer = "/documents/0/table_text"
    proof = register_excerpt_reference(read, pointer, len(header), first, publication=pub)
    pub.admit([proof])
    assert pub.unique_heading(title, (("r", pointer, len(header)), {}), native={"r": read}) is not duplicate


@settings(deadline=None, max_examples=32)
@given(st.lists(st.integers(400, 599), min_size=1, max_size=4), st.booleans())
def test_http_status_does_not_retire_the_reader(statuses, disconnected):
    from urllib.error import HTTPError
    from nullion.agent_turn.recovery import _should_block_failed_tool_during_recovery
    from nullion.agent_turn.policy import _tool_source_failure_urls
    from nullion.plugins.browser_plugin.browser_tools import _browser_failure_output

    urls = [f'https://publisher.test/{i}' for i in range(len(statuses))]
    pages = [dict(status='failed', requested_url=url,
                  **_browser_failure_output(HTTPError(url, code, '失敗', {}, None)))
             for url, code in zip(urls, statuses, strict=True)]
    if disconnected:
        pages.append(dict(status='failed', requested_url='https://publisher.test/x',
                          **_browser_failure_output(ConnectionError())))
    read = ToolResult('r', 'browser_read_pages', 'failed',
                      {'result_kind': 'browser_page_collection', 'documents': [], 'pages': pages})
    assert _tool_source_failure_urls(read) == (() if disconnected else tuple(urls))
    assert _should_block_failed_tool_during_recovery(read) is disconnected


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(['版画', 'موسيقى', '雙面列印']), st.integers(1, 4), st.booleans(), st.booleans())
@example('版画', 2, True, True)
@example('版画', 3, False, True)
def test_item_page_selection_preserves_provider_hit(topic, count, opened, named):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    query = topic if named else 'site:example.org ' + topic
    urls = [f'https://www.example.org/{i}' for i in range(5)] + ['https://forum.example.org/post']
    search = ToolResult('s', 'web_search', 'completed', {'result_kind': 'public_search_results',
        'query': query, 'results': [{'url': url, 'title': topic if url == urls[-1] else '作品'} for url in urls]})
    results = [search]
    if opened:
        results.append(ToolResult('r', 'browser_read_pages', 'completed',
                                  {'pages': [{'requested_url': urls[0], 'status': 'completed'}]}))
    turn = {'tool_results': results, 'tool_registry': tools,
            'invocation_metadata': {'r': {'arguments': {'pages': [{'url': urls[0]}]}}}}
    plan = {'minimum': count, 'allow_alternative_items': True, 'fields': [
        {'kind': 'fact', 'label': topic, 'required': True},
        {'kind': 'source_link', 'link_authority': 'item_page', 'required': True}]}
    workflow = SimpleNamespace(outcomes={'x': {'required': True, 'status': 'pending', 'itemized': plan}})
    with research_context():
        call = _itemized_search_result_read(turn, search, {query: topic if named else None}, workflow, page_limit=count)
    actual = [p['url'] for p in call['input']['pages']]
    # A better-looking title never moves a result ahead of the provider's order.
    assert actual == urls[int(opened):int(opened)+count]


@settings(deadline=None, max_examples=16)
@example(False, True, None, False)
@given(st.booleans(), st.booleans(), st.sampled_from(['browser', 'search', None]), st.booleans())
def test_continuation_graph_computes_gaps_once(started, available, route, listed):
    from unittest.mock import patch
    import nullion.agent_turn.discovery as turn_discovery
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry

    outcomes = {'店': {'description': '書店', 'status': 'pending', 'required': True, 'itemized': {
        'minimum': 2, 'allow_alternative_items': True,
        'fields': [{'id': '住所', 'kind': 'fact', 'label': '住所', 'required': True}]}}}
    turn = {'itemized_follow_up_started': started, 'itemized_preference_plan': preference_plan_id(outcomes)}
    scope = {'public_source_scope': 'listed_items' if listed else 'open'}
    continuation = turn_discovery._ItemizedContinuation(turn, False, route, available)
    with research_context() as budget, patch.object(turn_discovery, '_missing_itemized_search_plan',
            wraps=turn_discovery._missing_itemized_search_plan) as gaps:
        result = turn_discovery._decide_itemized_follow_up({}, set(), outcomes, ToolRegistry(), budget, [], scope,
            request='図書館', continuation=continuation)
    assert gaps.call_count == 1
    assert result['search_options']['gaps'] == result['publication'].gaps
    assert result['selected'] is None
    assert result['publication'].can_replan == (available and not started)
    assert result["search_options"]["allow_search"] is (route == "search" and not started)
    assert bool(result.get('replan')) == bool(route and not started and available and result['publication'].gaps)


@settings(deadline=None)
@given(st.sampled_from(['北店', 'Cámara', 'معرض']), st.booleans(), st.booleans())
def test_comparison_preserves_first_unopened_publisher_candidate(name, sibling, required):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    other = '南館'
    urls = ['https://maker.test/catalogue', 'https://a.test/1', 'https://b.test/2']
    search = ToolResult('s', 'web_search', 'completed', {'result_kind': 'public_search_results',
        'query': name, 'results': [{'url': url, 'title': label} for url, label in
                                   zip(urls, [other if sibling else '資料', name, name], strict=True)]})
    plan = {'requested_subjects': [{'name': x, 'evidence_name': x} for x in (name, other)],
            'fields': [{'kind': 'source_link', 'link_authority': 'publisher', 'required': required}]}
    workflow = SimpleNamespace(outcomes={'x': {'required': True, 'status': 'pending', 'itemized': plan}})
    with research_context():
        call = _itemized_search_result_read(
            {'tool_results': [search], 'tool_registry': tools,
             'itemized_dispatched_gaps': [{'gap_id': 'g', 'outcome': 'x', 'subject': name}]},
            search, {name: 'g'}, workflow)
    picked = [p['url'] for p in call['input']['pages']]
    assert len(picked) == 2 and urls[1] in picked
    # The provider's order stays, except for a result that names another requested subject.
    assert (urls[0] in picked) == (not sibling)


@given(st.text(alphabet=" \t\n\r\u00a0\u3000", max_size=40), st.booleans(), st.booleans())
def test_whitespace_capture_requires_real_content(space, linked, populated):
    from nullion.source_context_projection import empty_atomic_text_capture
    text = space + ('営業時間' if populated else '')
    doc = {'atomic_text_capture': True, 'text': text, 'text_length': len(text), 'truncated': False,
           'links': [{'text': '詳細', 'url': 'https://example.org/details'}] if linked else []}
    assert empty_atomic_text_capture(doc) is (not linked and not populated)
    assert not empty_atomic_text_capture(dict(doc, truncated=True))
    assert not empty_atomic_text_capture(dict(doc, structured_metadata={'name': '駅'}))


@settings(deadline=None)
@example('browser', True, 2, None, False)
@example('search', False, 4, 'leftover', False)
@example('search', True, 4, 'read', True)
@given(st.sampled_from(['browser', 'search']), st.booleans(), st.integers(2, 8),
       st.sampled_from(['search', 'read', 'leftover', None]), st.booleans())
def test_repeated_shortlist_review_finishes_with_retained_picks(route, reviewing, minimum, action, proposed):
    looked_up = action in {'search', 'read'}
    import nullion.agent_turn.discovery as turn_discovery
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_budget import research_context
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry

    outcomes = {'店': {'description': '書店', 'status': 'pending', 'required': True, 'itemized': {
        'minimum': minimum, 'allow_alternative_items': True,
        'fields': [{'id': '住所', 'kind': 'fact', 'label': '住所', 'required': True}]}}}
    pick = ResearchItem('北', 'https://a.test/item', (ResearchItemField('住所', 'fact', '京都'),), '')
    items = (_VerifiedResearchItem(pick, '店', {}, prior_review(True), ('店', pick.source_url, ())),)
    turn = {'retained_itemized_results': items, 'itemized_follow_up_started': True,
            'itemized_fact_search_targets': {'gap': '北'} if action == 'search' else {},
            'itemized_fact_read_ids': ('fetched',) if action in {'read', 'leftover'} else (),
            'itemized_alternate_read_attempted': action == 'leftover',
            'itemized_search_plan': () if action == 'leftover' else turn_discovery._missing_itemized_search_plan(items, outcomes)}
    with research_context() as budget:
        submission = {'search_queries': [{'query': '書店'}]} if proposed and looked_up else {}
        result = turn_discovery._decide_itemized_follow_up(submission, set(), outcomes, ToolRegistry(), budget, [], {},
            verified_items=items, request='書店', continuation=turn_discovery._ItemizedContinuation(turn, reviewing, route, True))
    assert result['exhausted'] is looked_up
    assert result['selected'] is None
    if route == 'browser':
        assert bool(result.get('replan')) == (action == 'leftover')
        if action == 'leftover':
            assert result['search_only']
    else:
        assert bool(result.get('replan')) == ((reviewing or action == 'leftover') and not looked_up and route == 'search')
    assert result['verified_items'] == items

    if action in {'leftover', 'read'} and route == 'search':
        from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass

        tools = ToolRegistry()
        tools.register(ToolSpec('web_search', '検索', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 5), lambda _: None)
        tools.register(ToolSpec('browser_read_pages', '閲覧', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
        scope = {'selected_tool_names': ['web_search', 'browser_read_pages']}
        gaps = result['publication'].gaps
        turn['itemized_search_plan'] = gaps
        turn['itemized_stalled_gaps'] = result['stalled_gaps']
        proposal = {'search_queries': [{'query': '新刊 京都', 'gap_id': gaps[0]['gap_id']}]}
        with research_context() as budget:
            receipts = []
            def review():
                return turn_discovery._decide_itemized_follow_up(proposal, set(), outcomes, tools,
                    budget, receipts, scope, verified_items=items, request='書店',
                    continuation=turn_discovery._ItemizedContinuation(turn, False, route, True))

            planned = review()
            call, targets = planned['selected']
            assert call['name'] == 'web_search' and targets
            assert planned['verified_items'] == items
            turn.update(turn_discovery._research_transition(turn, decision=planned))
            assert turn['itemized_search_plan'] == gaps
            assert turn['itemized_fact_search_targets'] == targets
            turn.update(turn_discovery._settle_lookup(turn, read_id='fetched'))
            assert turn['itemized_search_plan'] == ()
            receipts.append(ToolResult('s', 'web_search', 'completed', {'query': '新刊 京都'}))
            repeated = review()
            assert not repeated['selected'] and not repeated.get('replan')
            assert repeated['verified_items'] == items
            proposal['search_queries'] = [{'outcome': '店', 'query': '新刊 京都'}]
            assert not review()['selected']
            proposal['search_queries'].append({'outcome': '店', 'query': '書店 京都駅'})
            fresh = review()
            assert fresh['selected'][0]['input'] == {'query': '書店 京都駅'}
            assert fresh['verified_items'] == items
            turn.update(itemized_fact_search_targets={}, itemized_search_plan=gaps)
            proposal['search_queries'] = [{'gap_id': gaps[0]['gap_id'], 'query': '新刊 京都'}]
            assert not review()['selected']


@settings(deadline=None)
@given(st.booleans(), st.integers(min_value=0, max_value=200_000))
@example(True, 34_820)
def test_publication_keeps_source_space_independent_of_linked_history(batch, size):
    from nullion.retained_work_context import publication_evidence_chars, RESEARCH_EVIDENCE_CHARS

    standard = publication_evidence_chars(0, batch=False)
    space = publication_evidence_chars(size, batch=batch)
    assert 0 < standard <= space <= RESEARCH_EVIDENCE_CHARS
    if not batch or size >= RESEARCH_EVIDENCE_CHARS:
        assert space == standard
    elif space > standard:
        assert size + space == RESEARCH_EVIDENCE_CHARS



@settings(deadline=None)
@given(st.integers(2, 8), st.booleans())
def test_open_recommendations_do_not_dump_unselected_calendar_rows(count, empty_search):
    from nullion.request_outcomes import apply_research_answer, apply_scope
    from nullion.workflow_recovery import WorkflowCheckpoint

    url = 'https://museum.test/events'
    rows = [{'title': f'展示 {day}', 'detail': f'2026-12-{day} 19:00'} for day in range(15, 15 + count)]
    receipt = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}],
        'documents': [{'url': url, 'atomic_text_capture': True, 'section_records': rows,
                       'text': '\n'.join(row['title'] + ' ' + row['detail'] for row in rows)}]})
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal', outcomes=apply_scope({}, {
        'required_outcomes': [{'id': 'events', 'description': '今晩の展示', 'itemized': {
            'allow_alternative_items': True, 'fields': [{'id': 'fit', 'label': '内容', 'presentation': 'synthesis'}]}}],
    }, []))
    submission = {'items': []} if empty_search else {'items': [], 'search_queries': [{'query': '展示'}]}
    reply = apply_research_answer(submission,
        checkpoint, [receipt], None, lambda row: row.status == 'completed')
    assert url in reply and all(row['detail'] not in reply for row in rows)
    assert checkpoint.outcomes['events']['status'] == 'pending'


@given(st.lists(st.text(alphabet='森川駅市湖丘', min_size=1, max_size=12), min_size=1, max_size=12))
def test_withheld_draft_keeps_all_requested_source_rows(titles):
    from nullion.request_outcomes import missing_captured_research_sections

    rows = [{'title': title, 'detail': '駅'} for title in titles]
    missing, authored = missing_captured_research_sections('', {'sections': rows})
    assert missing == rows and not authored


@given(st.booleans(), st.one_of(st.none(), st.sampled_from(['', '候補', '例' * 180, '例' * 181])))
def test_only_reviewed_content_opens_complete_and_partial_replies(complete, opening):
    from unittest.mock import patch
    import nullion.agent_turn.completion as turn_completion
    from nullion.tools import ToolRegistry

    state = {'tool_results': [], 'workflow_checkpoint': None, 'tool_registry': ToolRegistry()}
    with patch('nullion.request_outcomes.research_outcomes_supported', return_value=complete), \
         patch.object(turn_completion, '_complete_agent_turn', side_effect=lambda state, **values: values):
        result = turn_completion._finish_itemized_research({**state, 'itemized_layout': {'opening': opening}},
            lambda _: True, reply='甲\n乙', submitted=True)
    if not complete:
        assert result['completion_failure_reply'] == result['final_text'] == '甲\n乙'
    assert result['final_text'] == '甲\n乙'


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_partial_clock_fields_preserve_calendar_scope(start, end, zone, relative):
    from nullion.request_outcomes import apply_scope

    window = {'start': '2026-12-15', 'end': '2026-12-15'}
    if start:
        window['start_time'] = '18:00'
    if end:
        window['end_time'] = '22:00'
    if zone:
        window['timezone'] = 'America/New_York'
    if relative:
        window['start_at_request_time'] = True
    declaration = {'required_outcomes': [{'id': 'a', 'description': '今晩', 'itemized': {
        'fields': [{'id': 'date', 'label': '開始', 'date_window': window}]}}]}
    result = apply_scope({}, declaration, [], request_time_context={
        'accepted_at_utc': '2026-12-15T21:15:00+00:00', 'timezone': 'UTC'})
    stored = result['a']['itemized']['fields'][0]['date_window']
    assert stored['start'] == stored['end'] == '2026-12-15'
    if start or end or relative:
        assert stored['timezone'] == ('America/New_York' if zone else 'UTC')
        lower = '18:00' if start else '00:00'
        assert stored['start_time'] == (max(lower, '16:15' if zone else '21:15') if relative else lower)
        assert stored['end_time'] == ('22:00' if end else '23:59')
    else:
        assert 'start_time' not in stored and 'end_time' not in stored


@settings(deadline=None, max_examples=32)
@given(st.sampled_from(["保管", "بيانات", "Données"]), st.sampled_from(["verified", "pending"]),
       st.booleans(), st.booleans(), st.booleans())
def test_selecting_visible_rows_retains_existing_source_receipts(label, status, matches, planned, complete):
    from types import SimpleNamespace
    from nullion.agent_turn.listings import _focused_listing_outcome_ids

    url = "https://a.test/index"
    scope = ToolResult("scope", "request_tool_scope", "completed", {
        "capabilities": ["web"], "required_tool_names": ["browser_read_pages"], "research_effort": "focused",
        **({"listing_snapshot": {"url": url, "max_items": 3}} if planned else {})})
    outcomes = {
        "title": {"required": True, "kind": "fact", "status": "verified" if complete else "pending"},
        "source": {"required": True, "kind": "source_link", "status": status,
                   "evidence": [{"value": url if matches else "https://a.test/other"}]}}
    state = {"user_message": f"{label} {url}", "workflow_checkpoint": SimpleNamespace(outcomes=outcomes)}
    result = _focused_listing_outcome_ids(state, [scope])
    if not planned or complete or status == "verified" and not matches:
        assert result is None
    else:
        assert result == (["title", "source"] if status == "pending" else ["title"])


@given(st.sampled_from(['資料', 'Évaluation', 'תוצאות']), st.integers(1, 12), st.booleans())
def test_title_snapshot_never_supplants_requested_item_details(prompt, count, itemized):
    from types import SimpleNamespace
    url = 'https://a.test/review'
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {
        'capabilities': ['web'], 'required_tool_names': ['browser_read_pages'],
        'listing_snapshot': {'url': url, 'max_items': count}})
    checkpoint = SimpleNamespace(outcomes={'want': {'kind': 'fact', 'status': 'pending', 'required': True,
        **({'itemized': {'fields': [{'id': 'date', 'kind': 'fact', 'label': prompt}]}} if itemized else {})}})
    action = _planned_native_listing({'user_message': f'{prompt} {url}', 'tool_results': [scope]}, [scope], checkpoint)
    assert (action is None) is itemized


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.integers(2, 12), st.booleans())
def test_multi_source_review_does_not_reopen_discovery(multi, prose, browser_only, pages, links):
    from nullion.agent_turn.request import (_ModelRequest, _SourceContext, _ModelPrompt, _WriterPlan,
        _ModelProvider, _PreparedModel, _ModelAttempt, _WriterEvidence)
    from nullion.agent_turn.research_workflow import _route_research
    from nullion.research_evidence_nodes import PublicationEvidence

    reader, writer = {"name": "browser_read_pages"}, {"name": "present_research_answer"}
    packet = _WriterEvidence(compact=True, publication=PublicationEvidence(), metrics={
        "projected_document_count": pages, "projected_discovery_links": 4 if links else 0,
        "projected_prose_documents": pages if prose else 0})
    plan = _PreparedModel(_ModelRequest({}, None, None, None, None, 3, None),
        _SourceContext(multi_source_handoff=multi, item_pending=True), _ModelPrompt(reader=reader),
        _WriterPlan(tool=writer, items=[{"allow_alternative_items": True, "minimum": 4}],
            open_shortlist=True, listing=True, discovery_allowed=True, itemized=True,
            browser_discovery=browser_only), _ModelProvider())
    attempt = _ModelAttempt(evidence=packet, phase="research", options={"tools": [reader], "system": ""})
    assert _route_research(plan, attempt, 1) is None
    assert attempt.publish_items
    reader_needed = (browser_only or links) and not (prose and multi and links)
    assert attempt.options["tools"] == ([reader, writer] if reader_needed else [writer])


@settings(deadline=None)
@given(st.sampled_from(["#here", "#情報", "#!info", "#/route", "/child", "?tab=2"]), st.booleans())
def test_automatic_link_read_skips_exhaustion_and_already_read_anchors(suffix, exhausted):
    from nullion.agent_turn.discovery import _select_itemized_action
    from nullion.research_presentation import ResearchItem
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    url="https://a.test/topic"
    target=url+suffix
    tools=ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "ページ", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, independent_batch=("pages","independent_pages")),lambda _:None)
    item=_VerifiedResearchItem(ResearchItem("北",url,(),""),"x",{},prior_review(False),("x",url,()),linked_destinations=(target,))
    outcomes={"x":{"required":True,"status":"pending","itemized":{"minimum":2,"fields":[],"allow_alternative_items":True}}}
    receipt=ToolResult("r","browser_read_pages","completed",{"result_kind":"browser_page_collection",
        "pages":[{"page_url":url,"requested_url":url,"status":"completed","read_kind":"text"}]})
    with research_context() as budget:
        response=_select_itemized_action({"verified_items":(item,), "unopened_links":{target},"registry":tools,
            "results":[receipt],"outcomes":outcomes,"budget":budget,"exhausted":exhausted,"submission":{}})
        tools.register(ToolSpec("web_search", "検索", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
            False, 5), lambda _: None)
        gap = {"outcome":"x", "subject":None, "gap_id":"count", "remaining_items":2}
        search = _select_itemized_action({"verified_items":(item,), "unopened_links":{target},"registry":tools,
            "results":[receipt],"outcomes":outcomes,"budget":budget,"exhausted":exhausted,
            "scope":{"selected_tool_names":["web_search","browser_read_pages"]},
            "search_options":{"allow_search":True, "gaps":(gap,), "presented_gaps":(gap,)},
            "submission":{"search_queries":[{"query":"図録","gap_id":"count"}]}})
        assert search["selected"][0]["name"] == "web_search"
        from nullion.agent_turn.discovery import _ItemizedPublicationDecision, _publication_route

        review = _ItemizedPublicationDecision((gap,), (gap,), False, False, True,
                                               {"itemized_fact_read_ids": ("r",)}, "browser")
        assert _publication_route({**response, "exhausted": exhausted, "stalled_gaps": ("count",),
                                   "publication": review, "budget": budget}) == "stop"
    call=response["selected"]
    if exhausted or suffix in {"#here","#情報"}:
        assert call is None
    else:
        assert [p["url"] for p in call[0]["input"]["pages"]]==[target]


@settings(deadline=None)
@given(st.sampled_from(['browser', 'search']), st.integers(2, 6), st.booleans())
def test_repeated_unresolved_reviews_stop_before_another_read(route, minimum, improved):
    from nullion.agent_turn import discovery
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_budget import research_context
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry

    plan = dict(minimum=minimum, allow_alternative_items=True, fields=[
        dict(id='v', kind='fact', label='日付', required=True, qualifies_item=True)])
    outcomes = {'x': dict(itemized=plan, description='催し', status='pending', required=True)}

    def item(title, value=None):
        fields = (ResearchItemField('日付', 'fact', value),)
        return _VerifiedResearchItem(ResearchItem(title, 'https://a.test/x', fields, ''), 'x', {},
            _FieldReview.assess(plan, fields, None), ('x', 'https://a.test/x', ()))

    turn = dict(retained_itemized_results=(item('甲'),), itemized_follow_up_started=True,
                itemized_fact_read_ids=('r',))
    with research_context() as budget:
        from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass
        tools = ToolRegistry()
        tools.register(ToolSpec("browser_read_pages", "ページ", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
            False, 5, independent_batch=("pages", "independent_pages")), lambda _: None)
        url = 'https://a.test/other'
        def review(row, fresh=False):
            submission = {'destination_checks': [{'outcome': 'x', 'url': url}]}
            return discovery._decide_itemized_follow_up(submission, {url} if fresh else set(), outcomes, tools, budget, [], {},
                verified_items=(row,), request='催し', continuation=discovery._ItemizedContinuation(
                    turn, True, route, True))
        first = review(item('乙'))
        assert first['stalled_gaps']
        turn['itemized_stalled_gaps'] = tuple(reversed(first['stalled_gaps']))
        final = review(item('丙', '2026-12-15' if improved else None))
        assert bool(final['stalled_gaps']) != improved
        assert final['publication'].progressed == improved
        if not improved:
            assert not final.get('replan') and not final['selected'] and final['verified_items']
            assert not review(item('丙'), fresh=True)['selected']
        else:
            assert review(item('丙', '2026-12-15'), fresh=True)['selected'][0]['name'] == 'browser_read_pages'


@settings(deadline=None, max_examples=8)
@given(st.booleans(), st.sampled_from(['夜', 'Concierto', 'معرض']), st.booleans())
def test_dated_shortlist_compares_singletons_across_searches(reverse, topic, limited):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    queries = [topic, topic + ' 2026-12-16']
    good, other = 'https://first.test/2025-01-02', 'https://second.test/b'
    rows = [{'title': topic, 'snippet': '2027-10-16', 'url': other},
            {'title': topic, 'snippet': '2026-12-16', 'url': good}]
    if reverse:
        rows.reverse()
    search = ToolResult('s', 'web_search', 'completed', {'result_kind': 'public_search_results',
        'queries': queries, 'results': [dict(row, query_index=i) for i, row in enumerate(rows)]})
    plan = {'minimum': 2, 'allow_alternative_items': True, 'fields': [
        {'kind': 'fact', 'label': topic, 'required': True,
         'date_window': {'start': '2026-12-16', 'end': '2026-12-16'}}]}
    workflow = SimpleNamespace(outcomes={'x': {'required': True, 'status': 'pending', 'itemized': plan}})
    with research_context():
        call = _itemized_search_result_read({'tool_results': [search], 'tool_registry': registry},
            search, dict.fromkeys(queries), workflow, page_limit=1 if limited else 2)
    # A date in a snippet can describe another record, so it never changes the order.
    listed = [row['url'] for row in rows]
    assert [p['url'] for p in call['input']['pages']] == (listed[:1] if limited else listed)
    second = 'https://first.test/b'
    search.output['results'] = [dict(row, query_index=0) for row in rows] + [
        {'url': second, 'title': topic, 'snippet': '2026-12-16', 'query_index': 0}]
    with research_context():
        call = _itemized_search_result_read({'tool_results': [search], 'tool_registry': registry},
            search, dict.fromkeys(queries), workflow, page_limit=2)
    assert [p['url'] for p in call['input']['pages']] == listed


@settings(deadline=None)
@given(st.sampled_from(['#資料', '#info', '#/route', '#!page', '?id=1#info', '/child#info']),
       st.sampled_from(['completed', 'failed']), st.booleans(), st.sampled_from(['', '#上']))
@example('#資料', 'completed', True, '')
@example('#info', 'completed', True, '#上')
def test_writer_jump_cannot_displace_shortlist_search(suffix, status, propose, origin):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    for name, batch in [('web_search', None), ('browser_read_pages', ('pages', 'independent_pages'))]:
        tools.register(ToolSpec(name, '検索', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                                False, 5, independent_batch=batch), lambda _: None)
    url = 'https://example.test/list'
    page = ToolResult('r', 'browser_read_pages', status, {'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url + origin, 'read_kind': 'text', 'status': status}]})
    outcomes = {'x': {'description': '候補', 'required': True, 'status': 'pending', 'kind': 'fact',
        'itemized': {'minimum': 4, 'allow_alternative_items': True,
                     'fields': [{'id': 'name', 'label': '名前', 'kind': 'fact', 'required': True}]}}}
    proposal = {'destination_checks': [{'outcome': 'x', 'url': url + suffix}]}
    if propose:
        proposal['search_queries'] = [{'outcome': 'x', 'query': '催し'}]
    with research_context() as budget:
        decision = _decide_itemized_follow_up(proposal, {url + suffix}, outcomes, tools, budget, [page],
            {'selected_tool_names': ['web_search', 'browser_read_pages']}, allow_search=True, request='一覧')
    selected = decision['selected']
    if status == 'completed' and suffix in {'#資料', '#info'}:
        assert (selected[0]['name'] if selected else None) == ('web_search' if propose else None)
        if propose:
            assert selected[0]['input'] == {'query': '催し'}
    else:
        assert selected[0]['input']['pages'] == [{'url': url + suffix, 'read_kind': 'text'}]


@given(st.booleans(), st.booleans(), st.booleans())
def test_browser_dispatch_never_consumes_a_search_plan(valid, pages, identifier):
    from nullion.agent_turn.discovery import _research_transition

    block = {'type': 'tool_use', 'name': 'browser_read_pages', 'input_error': not valid,
             'id': 'r' if identifier else '', 'input': {'pages': [{'url': 'https://a.test'}] if pages else []}}
    update = _research_transition({}, browser_calls=[block])
    assert 'itemized_search_plan' not in update and not update.get('itemized_dispatched_gaps')
    assert bool(update.get('itemized_fact_read_ids')) == (valid and pages and identifier)


@cache
def _lookup_channel_graph():
    from langgraph.graph import START, END, StateGraph
    from nullion.agent_turn.state import _AgentTurnGraphState
    from nullion.agent_turn.discovery import _research_transition

    graph = StateGraph(_AgentTurnGraphState)
    graph.add_node("dispatch", lambda s: _research_transition(s, browser_calls=s["content"]))
    graph.add_node("publish", lambda _: {"completion_recovery_pending": True, "publication_after_controls": {"invocation_id": "page"}})
    graph.add_edge(START, "dispatch")
    graph.add_edge("dispatch", "publish")
    graph.add_edge("publish", END)
    return graph.compile()


@settings(deadline=None)
@given(st.lists(st.tuples(st.sampled_from(["東", "ί", "α", "β"]), st.booleans()), max_size=12),
       st.booleans(), st.booleans())
def test_lookup_request_lasts_one_model_step_and_tracks_all_read_ids(calls, replan, pending):
    from nullion.agent_turn.request import _ModelRequest

    gaps = ({"gap_id": "場所", "kind": "fact"},) if pending else ()
    blocks = [{"type": "tool_use", "id": key, "name": "browser_read_pages", "input_error": not valid,
               "input": {"pages": [{"url": "https://example.test/", "read_kind": "text"}]}}
              for key, valid in calls]
    state = {"itemized_search_plan": gaps, "itemized_lookup_requested": replan}
    turn = _ModelRequest(state, None, None, None, None, 1, 12)
    assert turn.lookup_plan == (gaps if replan else ())
    after = _lookup_channel_graph().invoke({**state, "content": blocks})
    assert after.get("itemized_fact_read_ids", ()) == tuple(dict.fromkeys(k for k, valid in calls if valid))
    later = _ModelRequest(after, None, None, None, None, 2, 12)
    assert later.state["itemized_search_plan"] == gaps and not later.lookup_plan
    assert not later.state.get("itemized_dispatched_gaps")
    renewed = _ModelRequest({**later.state, "itemized_lookup_requested": True}, None, None, None, None, 3, 12)
    assert renewed.lookup_plan == gaps


@given(st.sampled_from(['京都', 'Lima', '東京']), st.booleans(), st.integers(1, 2))
def test_comparison_queries_keep_the_requested_fields(city, reverse, capacity):
    from nullion.agent_turn.discovery import _plan_itemized_gap_search
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', '検索', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    outcomes = {'x': {'required': True, 'status': 'pending', 'itemized': {
        'requested_subjects': [{'name': city}, {'name': 'Oslo'}], 'fields': []}}}
    gaps = tuple(dict(outcome='x', subject=name, gap_id=key, kind='fact', field=field,
                      slot=slot, evidence_needed=field)
                 for key, field, slot, name in [('a', '面積', 0, city), ('b', '人口', 0, city),
                                               ('c', '面積', 1, 'Oslo')])
    requested = gaps[:2][::-1] if reverse else gaps[:2]
    queries = [{'gap_id': g['gap_id'], 'query': city + ' ' + g['field']} for g in requested]
    result = _plan_itemized_gap_search({'search_queries': queries}, outcomes, registry, [],
        {'selected_tool_names': ['web_search']}, allow_search=True, capacity=capacity,
        gaps=gaps, presented_gaps=gaps)
    from nullion.agent_turn.discovery import _pending_lookup_gaps

    assert result['dispatched'] == requested[:capacity]
    pending = _pending_lookup_gaps([{**g, 'source_url': 'https://a.test'} for g in requested],
                                   {g['gap_id'] for g in result['dispatched']})
    assert [g['gap_id'] for g in pending] == [g['gap_id'] for g in requested[capacity:]]
    assert result['selected'][1] == {q['query']: q['gap_id'] for q in queries[:capacity]}


@given(st.sampled_from(['東京', 'Bogotá', 'القاهرة']), st.booleans(), st.booleans(), st.booleans())
def test_empty_query_deduplicates_the_attempt_only(city, batch, failed, reused):
    from nullion.agent_turn.discovery import _pending_lookup_gaps, _plan_itemized_gap_search
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', '検索', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5), lambda _: None)
    outcomes = {'x': {'required': True, 'status': 'pending', 'itemized': {'minimum': 4}}}
    gaps = ({'outcome': 'x', 'subject': None, 'gap_id': 'count', 'remaining_items': 3},)
    assert _pending_lookup_gaps(gaps, {'count'}) == gaps
    receipt = ToolResult('s', 'web_search', 'failed' if failed else 'completed', {'result_kind': 'public_search_results',
        'results': [], **({'queries': [city]} if batch else {'query': city})},
        response_requirements={'_native_reused_observation': reused})
    proposal = {'search_queries': [{'gap_id': 'count', 'query': q} for q in (city, city + ' 催し')]}
    result = _plan_itemized_gap_search(proposal, outcomes, registry, [receipt],
        {'selected_tool_names': ['web_search']}, allow_search=True, capacity=1,
        gaps=gaps, presented_gaps=gaps)
    assert result['selected'][0]['input'] == {'query': city if reused else city + ' 催し'}
    scoped = 'site:museum.test/calendar ' + city
    previous = ToolResult('s', 'web_search', 'completed', {'query': scoped})
    normalized = _plan_itemized_gap_search({'search_queries': [{'gap_id': 'count', 'query': scoped}]},
        outcomes, registry, [previous], {'selected_tool_names': ['web_search']},
        allow_search=True, capacity=1, request=city, gaps=gaps, presented_gaps=gaps)
    assert normalized['selected'][0]['input'] == {'query': 'site:museum.test ' + city}
    day = '2026-10-09'
    dated = ({**gaps[0], 'date_window': {'start': day, 'end': day}},)
    retry = _plan_itemized_gap_search(proposal, outcomes, registry, [receipt],
        {'selected_tool_names': ['web_search']}, allow_search=True, capacity=1, request=city,
        gaps=dated, presented_gaps=dated)
    assert retry['selected'][0]['input'] == {'query': (city if reused else city + ' 催し') + ' ' + day}
    previous = ToolResult('s', 'web_search', 'completed', {'query': 'site:museum.test ' + day})
    assert _plan_itemized_gap_search(
        {'search_queries': [{'gap_id': 'count', 'query': 'site:museum.test/calendar'}]},
        outcomes, registry, [previous], {'selected_tool_names': ['web_search']},
        allow_search=True, capacity=1, request=city, gaps=dated, presented_gaps=dated) is None


@given(st.permutations(['#原文', '#別項', '#/区', '#!文', '?n=1']))
def test_same_batch_anchors_share_one_read(suffixes):
    from nullion.agent_turn.destinations import _public_destination_batch
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', '閲覧', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    urls = ['https://a.test/item' + suffix for suffix in suffixes]
    with research_context() as budget:
        batch = _public_destination_batch(urls, registry, budget, max_pages=5)
    anchors = [url for url in urls if url.endswith(('#原文', '#別項'))]
    expected = [url for url in urls if url != anchors[1]]
    assert [page['url'] for page in batch['input']['pages']] == expected


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_replay_and_writer_use_the_same_capture_options(schedule, exact, ranked, synthesis, links):
    from nullion.agent_turn.writer import _record_projection_options

    field = {'id': '時刻'}
    if schedule:
        field['date_window'] = {'match': 'schedule'}
    if ranked:
        field['order_by_date'] = 'newest_first'
    if synthesis:
        field['presentation'] = 'synthesis'
    if links:
        field.update(kind='source_link', link_authority='item_page')
    plan = [{'required': True, 'description': '展示', 'itemized': {'fields': [{**field, 'label': '時刻'}]}}]
    assert _record_projection_options(plan, ('https://a.test',) if exact else ()) == {
        'passage_terms': '展示 時刻', 'direct_sources': ('https://a.test',) if exact and not links else (), 'prefer_item_links': links,
        'prefer_table_records': not exact, 'include_schedule': schedule,
        'include_table_date_context': ranked, 'preserve_synthesis_passages': synthesis, 'include_page_lead': False,
        'date_order': 'newest_first' if ranked and not schedule else None}


@settings(deadline=None)
@given(st.sampled_from(['京都', 'Bogotá', 'القاهرة']), st.booleans(), st.booleans(), st.booleans())
def test_final_query_pair_preserves_scope_and_gap_order(city, scoped, attempted, failed):
    from nullion.agent_turn.discovery import _plan_itemized_gap_search
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', '検索', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    gaps = tuple(dict(outcome=key, subject=None, gap_id=key) for key in ('甲', '乙'))
    outcomes = {key: {'required': True, 'status': 'pending', 'itemized': {'minimum': 2}} for key in ('甲', '乙')}
    raw = ['site:a.test/x 展示', 'site:b.test/y ' + city + ' 日程']
    proposal = {'search_queries': [{'query': query, 'gap_id': gap['gap_id']}
                                   for query, gap in zip(raw, gaps, strict=True)]}
    receipts = [ToolResult('s', 'web_search', 'failed' if failed else 'completed',
                           {'queries': [city.upper() + '   日程']})] if attempted else []

    def select():
        return _plan_itemized_gap_search(proposal, outcomes, registry, receipts,
            {'selected_tool_names': ['web_search']}, allow_search=True, capacity=2,
            request='site:a.test ' + city if scoped else city, gaps=gaps, presented_gaps=gaps)

    result = select()
    call, targets = result['selected']
    expected = raw if scoped else ['site:a.test 展示', ('site:b.test ' if attempted else '') + city + ' 日程']
    assert call['input'] == {'queries': expected, 'independent_queries': True}
    assert list(targets) == expected and result['dispatched'] == gaps
    receipts.append(ToolResult('sent', 'web_search', 'completed', call['input']))
    retry = select()
    if scoped or attempted:
        assert retry is None
    else:
        # Only the original scoped query is still distinct from both receipts.
        assert retry['selected'][0]['input'] == {'query': 'site:b.test ' + city + ' 日程'}
        assert retry['dispatched'] == gaps[1:]


@given(st.permutations(['京都', 'القاهرة', None]), st.booleans(), st.booleans())
def test_lookup_transition_restores_only_denied_targets(subjects, permitted, found):
    from nullion.agent_turn.discovery import _settle_lookup, _ItemizedPublicationDecision, _research_transition

    gaps = tuple({'outcome': 'x', 'gap_id': str(i), 'subject': name, 'kind': 'fact'} for i, name in enumerate(subjects))
    scope = {'capabilities': ['web'], 'selected_tool_names': ['web_search', 'browser_read_pages'],
             'evidence_policy': 'fresh' if permitted else 'retained'}
    turn = {'tool_results': [ToolResult('s', 'request_tool_scope', 'completed', scope)],
            'itemized_dispatched_gaps': ({'gap_id': '旧', 'kind': 'source_link'},),
            'itemized_fact_search_id': 'old', 'itemized_fact_search_targets': {'旧': '旧'}}
    review = _ItemizedPublicationDecision(gaps, (), True, False, True, turn)
    decision = {'publication': review, 'outcomes': {'x': {'required': True, 'status': 'pending', 'itemized': {}}},
                'replan': True, 'dispatched': (), 'selected': None}
    turn.update(_research_transition(turn, decision=decision))
    assert turn['itemized_search_plan'] == gaps and turn["itemized_lookup_requested"]
    assert turn['itemized_dispatched_gaps'] == ()
    assert turn['itemized_fact_search_id'] is None and turn['itemized_fact_search_targets'] == {}
    named = tuple(g for g in gaps if g['subject'])
    count = tuple(g for g in gaps if not g['subject'])
    decision.update(replan=False, dispatched=named, stalled_gaps=(), search_options={'considered_gaps': ()},
                    selected=({'name': 'web_search', 'id': 'search'}, {'a': named[0]['gap_id'], 'b': named[1]['gap_id']}))
    turn.update(_research_transition(turn, decision=decision))
    assert turn['itemized_search_plan'] == count
    assert turn['itemized_dispatched_gaps'] == named
    assert _research_transition(turn) == {}
    update = _settle_lookup(turn, read_id='read' if found else None, denied=frozenset({1}))
    assert (turn | update)['itemized_search_plan'] == (named[1:] + count if permitted else count)
    assert bool(update.get('completion_recovery_pending')) == permitted
    assert bool(update.get("itemized_lookup_requested")) == (permitted and not found)
    assert turn['itemized_search_plan'] == count


@given(st.sampled_from(["empty", "settled", "old_empty", "unrelated", "failed", "blocked", "missing", "other",
                        "retained", "cached", "error"]),
       st.booleans(), st.booleans())
def test_only_an_owned_empty_search_reoffers_pending_gaps(mode, pending, page_selected):
    from nullion.agent_turn.discovery import _settle_lookup, _itemized_search_batch

    state = {"itemized_search_plan": ({"gap_id": "残"},) if pending else (),
             "itemized_fact_search_id": "検索", "invocation_metadata": {"a": {"tool_use_id": "検索"}}}
    result = ToolResult("b" if mode == "unrelated" else "a", "web_search" if mode != "other" else "browser_read_pages",
                        "failed" if mode in {"blocked", "failed"} else "completed",
                        {"result_kind": "public_search_results", "results": [],
                         "status_code": 403 if mode == "blocked" else 200},
                        error="失敗" if mode == "error" else None,
                        response_requirements={"_retained_observation": mode == "retained",
                                               "_native_reused_observation": mode == "cached"})
    if mode in {"settled", "old_empty"}:
        result = ToolResult("a", "web_search", "failed", {"reason": "no_usable_search_results",
            "query": "場所", "failure_scope": "invocation", "result_count": 0, "candidates": []},
            response_requirements={"_native_reused_observation": mode == "old_empty"})
    batch = _itemized_search_batch(state, [] if mode == "missing" else [result])
    assert batch.matched == (mode not in {"unrelated", "missing", "other"})
    assert bool(batch.denied) == (mode == "blocked")
    update = _settle_lookup(state, settled_search=batch.settled,
                                        read_id="r" if page_selected else None)
    assert bool(update.get("itemized_lookup_requested")) == (mode in {"empty", "settled"} and pending and not page_selected)


@given(st.booleans(), st.booleans(), st.booleans())
def test_restored_gap_follows_the_alternate_read_once(denied, replace, matches):
    from types import SimpleNamespace
    from unittest.mock import patch
    from nullion.agent_turn import discovery

    scope = {"selected_tool_names": ["browser_read_pages", "web_search"], "capabilities": ["web"],
             "evidence_policy": "fresh"}
    gap = {"gap_id": "甲", "subject": "日本", "kind": "fact"}
    state = {"tool_results": [ToolResult("s", "request_tool_scope", "completed", scope)],
             "itemized_search_plan": () if denied else (gap,), "itemized_dispatched_gaps": (gap,) if denied else (),
             "invocation_metadata": {"a": {"tool_use_id": "読"}, "b": {"tool_use_id": "替"}}}
    workflow = SimpleNamespace(outcomes={})
    with patch.object(discovery, "_remaining_shortlist_read", return_value={"id": "読"}):
        update = discovery._settle_lookup(
            state, read_id=None if denied else "読", denied={0} if denied else (), recovery_workflow=workflow)
    state.update(update)
    assert state["itemized_search_plan"] == (gap,) and state["itemized_review_after_read"]
    assert not update.get("itemized_lookup_requested")
    if replace:
        empty = ToolResult("a", "browser_read_pages", "failed",
                           {"pages": [{"status": "failed", "failure_reason": "source_empty"}]})
        if denied:
            from nullion.agent_turn import destinations

            url = "https://a.test/1"
            empty.output["pages"][0]["requested_url"] = url
            state["tool_results"].append(ToolResult("q", "web_search", "completed", {
                "queries": ["東京", "京都"], "results": [{"query_index": 0, "url": url}]}))
            workflow.outcomes = {"x": {"required": True, "status": "pending", "itemized": {"minimum": 2}}}
            assert state["itemized_alternate_read_attempted"]
            with patch.object(destinations, "_itemized_search_result_read", return_value={"id": "替"}) as select:
                update = discovery._research_transition(state, receipts=[empty], recovery_workflow=workflow)
                assert update == {"itemized_lookup_requested": True}
                select.assert_not_called()
                state["itemized_alternate_read_attempted"] = False
                other = discovery._research_transition(state, receipts=[empty], recovery_workflow=workflow)
                assert other["itemized_fact_read_ids"] == ("替",)
                select.assert_called_once()
            return
        with patch.object(discovery, "_planned_empty_comparison_source_read", return_value={"id": "替"}):
            update = discovery._research_transition(state, receipts=[empty], recovery_workflow=workflow)
        assert update["itemized_fact_read_ids"] == ("替",) and update["itemized_review_after_read"]
        assert not update.get("itemized_lookup_requested")
        state.update(update)
    receipt = ToolResult("b" if replace == matches else "a", "browser_read_pages", "completed", {"pages": [{}]})
    update = discovery._research_transition(state, receipts=[receipt])
    assert bool(update.get("itemized_lookup_requested")) == matches
    assert "itemized_review_after_read" not in update


@given(st.sampled_from(["read", "missing", "other", "error", "blocked", "reused", "wrong_tool", "failed"]),
       st.booleans(), st.booleans(), st.booleans())
def test_only_selected_page_receipt_carries_untouched_gaps(mode, has_gap, direct, reverse):
    from nullion.agent_turn.discovery import _settle_lookup, _research_transition

    state = {"itemized_search_plan": ({"gap_id": "残"},) if has_gap else (),
             "invocation_metadata": {"一": {"tool_use_id": "読"}, "二": {"tool_use_id": "別"}}}
    if direct:
        state.update(_research_transition(state, browser_calls=[{
            "type": "tool_use", "id": "読", "name": "browser_read_pages", "input": {"pages": [{}]}}]))
    else:
        state.update(_settle_lookup(state, read_id="読", settled_search=True))
    rows = [ToolResult("二", "browser_read_pages", "completed", {"pages": [{"url": "https://a.test/"}]})]
    if mode != "missing":
        rows.append(ToolResult("二" if mode == "other" else "一",
                               "web_search" if mode == "wrong_tool" else "browser_read_pages",
                               "failed" if mode == "failed" else "completed",
                               {"pages": [{"url": "https://a.test/"}], "terminal_user_action_required": mode == "blocked"},
                               error="失敗" if mode == "error" else None,
                               response_requirements={"_native_reused_observation": mode == "reused"}))
    update = _research_transition(state, receipts=rows[::-1] if reverse else rows)
    assert bool(update.get("itemized_lookup_requested")) == (has_gap and not direct and mode in {"read", "failed"})
    assert "itemized_search_plan" not in update


@settings(deadline=None)
@given(st.sampled_from(['京都', 'Bogotá', 'القاهرة']), st.booleans(), st.booleans())
def test_colliding_provider_queries_keep_explicit_paths(city, scoped, reverse):
    from nullion.research_ranking import discovery_arguments, independent_discovery_queries

    queries = ['site:museum.test/a ' + city, 'site:museum.test/b ' + city]
    if reverse:
        queries.reverse()
    request = 'https://museum.test/ ' + city if scoped else city
    expected = queries.copy() if scoped else ['site:museum.test ' + city]
    arguments = {'queries': queries.copy(), 'independent_queries': True}
    assert discovery_arguments(arguments, request) == {**arguments, 'queries': expected}
    assert independent_discovery_queries(queries, request) == expected
    assert arguments['queries'] == queries


@given(st.sampled_from(['京都', 'Bogotá', 'القاهرة']), st.sampled_from([' ', '  ', '\t']))
def test_direct_and_initial_search_use_the_same_identity(city, space):
    from nullion.research_ranking import discovery_arguments, independent_discovery_queries

    queries = [city + ' A', city + space + 'a', 'site:m.test/A', 'site:m.test/a']
    request = 'https://m.test/ ' + city
    expected = [queries[0], *queries[2:]]
    assert discovery_arguments({'queries': queries}, request)['queries'] == expected
    assert independent_discovery_queries(queries, request) == expected


@given(st.booleans(), st.booleans(), st.sampled_from(['確認済みの3件です', 'Tres opciones']))
def test_reviewed_matches_own_the_follow_up_menu(recovery, eligible, question):
    from types import SimpleNamespace
    from unittest.mock import patch
    import nullion.agent_turn.completion as completion
    from nullion.tools import ToolRegistry

    items = [SimpleNamespace(supports_follow_up=eligible)]
    state = dict(tool_results=[], tool_registry=ToolRegistry(), workflow_checkpoint=SimpleNamespace(outcomes={}),
                 retained_itemized_results=items if recovery else [SimpleNamespace(supports_follow_up=not eligible)],
                 itemized_layout={'follow_up': {'question': question, 'options': ['甲', '乙']}})
    with patch.object(completion, 'research_answer_complete', return_value=False), \
         patch.object(completion, '_complete_agent_turn', side_effect=lambda state, **values: values):
        result = completion._finish_itemized_research(state, False, reply='候補', submitted=not recovery,
                                                     reviewed_items=None if recovery else items)
    assert (question in result['final_text']) == eligible


@pytest.mark.parametrize('waiting', [True, False])
def test_a_question_that_needs_an_answer_comes_before_optional_suggestions(waiting):
    from types import SimpleNamespace
    from unittest.mock import patch
    import nullion.agent_turn.completion as completion
    from nullion.tools import ToolRegistry

    results = [ToolResult('範囲', 'request_tool_scope', 'completed', {'tracking_question_deferred': waiting})]
    menu = {'question': '次は？', 'options': ['甲', '乙']}
    assert completion.offer_next_questions('1. 候補', menu, results)[1] == (() if waiting else ('甲', '乙'))
    state = dict(tool_results=results, tool_registry=ToolRegistry(), workflow_checkpoint=SimpleNamespace(outcomes={}),
                 itemized_layout={'follow_up': menu})
    with patch.object(completion, 'research_answer_complete', return_value=True), \
         patch.object(completion, '_complete_agent_turn', side_effect=lambda state, **values: {**state, **values}):
        result = completion._finish_itemized_research(state, lambda row: True, reply='候補', submitted=True,
                                                     reviewed_items=[SimpleNamespace(supports_follow_up=True)])
    assert ('次は？' in result['final_text']) is ('numbered_choices' in (result.get('response_presentation') or {})) is (not waiting)


@given(keys=st.lists(st.uuids().map(str), min_size=1, max_size=8, unique=True), reverse=st.booleans())
def test_shared_lookup_lead_keeps_every_gap_without_claiming_first_subject(keys, reverse):
    from nullion.agent_turn.discovery import _lookup_link_candidates

    if reverse:
        keys.reverse()
    gaps = [{'gap_id': key, 'subject': '同じ名前'} for key in keys]
    origin, shared = 'https://example.org/', 'https://example.org/共同'
    origins = {key: (origin, origin + '2') for key in keys}
    links = _lookup_link_candidates(gaps, origins, {origin: {shared: '一覧'}},
                                    {keys[-1]: {origin + '3': '個別'}}, {}, {shared, origin + '3'})
    assert links[shared] == {'url': shared, 'label': '一覧', 'gap_ids': keys}
    assert links[origin + '3']['gap_ids'] == [keys[-1]]
    assert links[origin + '3']['subject_hint_ids'] == [keys[-1]]


@given(retained=st.booleans(), failed=st.booleans(), directory=st.booleans())
def test_lookup_history_includes_current_searches_without_blocking_browser_retries(retained, failed, directory):
    from nullion.agent_turn.discovery import _lookup_query_history, _attempted_item_queries

    queries = [f'公演 {i}' for i in range(6)]
    api = ToolResult('a', 'web_search', 'completed', {'queries': queries})
    url = 'https://www.google.com/search?q=opera'
    page = ToolResult('b', 'browser_read_pages', 'failed' if failed else 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}],
        'documents': [{'url': url, 'document_title': 'opera', 'text': 'opera',
                       'publisher_collection': not directory, 'atomic_text_capture': True}],
    }, response_requirements={'_retained_observation': retained})
    results = [api, page, page]
    assert _lookup_query_history(results) == queries + ([] if retained or failed or directory else ['opera'])
    assert _attempted_item_queries(results) == _attempted_item_queries([api])


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(['single', 'lookup', 'review', 'mixed', 'links']))
def test_destination_offer_and_dispatch_use_current_planner_ids(reverse, pending, optional, space, route):
    from types import SimpleNamespace
    from jsonschema import Draft202012Validator
    from nullion.agent_turn.destinations import _selected_public_destination_checks
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    url = 'https://source.test/é'
    other = 'https://source.test/文'
    rows = {
        '選択': {'kind': 'source_link' if route == 'links' else 'fact', 'status': 'pending' if pending else 'verified',
                'required': True, 'description': '同じ'},
        'عنوان': {'kind': 'source_link', 'required': not optional, 'status': 'pending', 'description': '同じ'},
        'fact': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': '同じ'}}
    if route != 'links':
        rows['選択']['itemized'] = {'fields': [{'id': 'f', 'kind': 'fact', 'label': '例', 'required': True}]}
    if reverse:
        rows = dict(reversed(rows.items()))
    expected = {key for key, include in [('選択', pending), ('عنوان', not optional)] if include}
    definition = research_answer_definition(SimpleNamespace(outcomes=rows))
    offered = definition
    if route in ('lookup', 'review'):
        offered = _itemized_gap_tool(definition, [{'gap_id': 'G' + '0' * 24}],
                                     review_captured_alternatives=route == 'review')
    proposals = [{'outcome': '同じ', 'url': other}, {'outcome': 'fact', 'url': other},
                 {'outcome': '選択', 'url': url}, {'outcome': 'عنوان', 'url': url}]
    offered_ids = expected if route in ('lookup', 'review') else set()
    seen = []
    def provider(**options):
        check = options['tools'][0]['input_schema']['properties'].get('destination_checks')
        seen.append(set(check['items']['properties']['outcome']['enum']) if check else set())
        assert ('destination_checks' in options['system']) == bool(offered_ids)
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'name': definition['name'], 'id': 'a',
            'input': {'items': [], 'destination_checks': proposals} if route != 'links' else
                     {'answer': '確認', 'destination_checks': proposals, 'outcome_updates': []}}]}
    tools = [offered, {'name': 'browser_read_pages'}] if route == 'mixed' else [offered]
    write_research(provider, {'tools': tools, 'system': '必要な情報を調べる'}, definition, outcomes=rows,
                   search_plan_only=route == 'lookup', review_captured_alternatives=route == 'review')
    assert seen == [offered_ids]
    receiver = definition['input_schema']['properties']['destination_checks']
    assert Draft202012Validator(receiver).is_valid(proposals)
    assert 'enum' not in receiver['items']['properties']['outcome']
    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Lire', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), lambda _: None)
    budget = SimpleNamespace(native_calls=int(not space), limits=lambda: {'native_calls': 1}, source_reservation=lambda _: ())
    action = _selected_public_destination_checks({'destination_checks': proposals}, {url, other}, rows, registry, budget)
    assert bool(action) == (bool(expected) and space)
    if action:
        assert [p['url'] for p in action['input']['pages']] == [url]


@settings(deadline=None)
@given(st.sampled_from(["عرض", "展覧会", "actualité"]), st.integers(1, 4),
       st.sampled_from(["listing_content_link", "listing_heading_link", "navigation"]),
       st.booleans(), st.booleans(), st.booleans())
def test_discovery_uses_current_listing_records_without_writer_navigation(label, count, role, scoped, restricted, started):
    from nullion.agent_turn.discovery import _select_itemized_action, _ItemizedPublicationDecision
    from nullion.agent_turn.destinations import _unattempted_public_listing_links
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    home = "https://example.test/index"
    links = [{"url": f"https://example.test/{i}", "text": label, role: True} for i in range(count)]
    doc = {"url": home, "text": label, "links": [*links, {"url": home, role: True}]}
    receipt = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "documents": [doc], "pages": [{"page_url": home, "requested_url": home, "status": "completed", "read_kind": "text"}]})
    candidates = []
    unopened = _unattempted_public_listing_links([receipt], {}, listing_candidates=candidates)
    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", label, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, independent_batch=("pages", "independent_pages")), lambda _: None)
    outcomes = {"x": {"required": True, "status": "pending", "itemized": {
        "minimum": count, "allow_alternative_items": True, "fields": []}}}
    with research_context() as budget:
        step = _select_itemized_action(dict(submission={}, results=[receipt], registry=registry, budget=budget,
            publication=_ItemizedPublicationDecision(({"gap_id": "x"},), (), False, False, True,
                {"itemized_follow_up_started": started}, "browser"),
            scope={"selected_tool_names": ["browser_read_pages"] if scoped else [],
                   "public_source_scope": "supplied_only" if restricted else None},
            verified_items=(), listing_candidates=candidates, outcomes=outcomes, unopened_links=unopened))
    if role != "navigation" and scoped and not restricted and not started:
        assert [page["url"] for page in step["selected"][0]["input"]["pages"]] == [r["url"] for r in links]
    else:
        assert not step["selected"]
