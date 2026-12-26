"""Keep scoped IDs authoritative across replay, compaction and presentation."""
from types import SimpleNamespace

from hypothesis import given, strategies as st

from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
from nullion.tools import ToolResult
from nullion.chat_operator import _direct_required_source_resource_retry
from nullion.live_tracking import _semantic_match_keys, _match_key
from nullion.plugins.browser_plugin import crawl4ai_records as capture
from nullion.request_outcomes import _normalize_itemized_fields
from nullion.request_outcomes import _research_presentations_by_subject
from nullion.research_item_review import _VerifiedResearchItem
from nullion.response_sanitizer import _browser_records_prefer_latest
from nullion.scheduler_context_compaction import _dedupe_cron_rows
from nullion.source_observation_contract import source_capture_review_records

PAGE = 'https://example.org/catalog'


@given(st.permutations(['甲', '乙', '丙']), st.sampled_from(['甲', '丁', '']), st.booleans())
def test_direct_retry_respects_selected_id_and_provider(order, requested, conflict):
    reads = []

    def invoke(request):
        reads.append(request.arguments)
        return ToolResult(request.invocation_id, 'read', 'failed', {})

    registry = SimpleNamespace(invoke=invoke, get_spec=lambda _: SimpleNamespace(
        requires_approval=False, side_effect_class='read', input_schema={'properties': {'id': {}}}))
    rows = [{'id': key, 'provider_id': 'b' if conflict else 'a'} for key in order]
    results = [ToolResult('s', 'lookup', 'completed', {'provider_id': 'a', 'results': rows}),
               ToolResult('r', 'read', 'failed', {'id': requested, 'reason': 'invalid_record_id',
                                                   'required_source_tool': 'lookup'})]
    _direct_required_source_resource_retry(initial_result=SimpleNamespace(tool_results=results),
        registry=registry, principal_id='p', turn_id='t')
    assert reads == ([{'id': requested, 'provider_id': 'a'}] if requested in order and not conflict else [])


@given(st.sampled_from(['linked_listing', 'observation', 'listing_item', 'section', 'control', 'event']),
       st.integers(1, 100), st.booleans())
def test_research_record_scope_survives_display_and_tracking(kind, number, reverse):

    def item(i, url):
        return _VerifiedResearchItem(ResearchItem('同名', PAGE, (), ''), 'o', {}, SimpleNamespace(slot=None),
            ('o', PAGE, (kind, 'call', f'/items/{i}')), candidate_destination=url)

    other = PAGE + '?q=2'
    first, second = item(0, PAGE), item(number, PAGE)
    assert first.identity == item(0, other).identity != second.identity
    assert len(_research_presentations_by_subject([first, second])) == 2
    rows = [dict(id=i, title='同名', provider_id='p', url=PAGE, evidence_ref=str(i)) for i in (0, number)]
    if reverse:
        rows.reverse()
    assert len(displayed_destinations({'links': rows})) == 2
    assert len(_browser_records_prefer_latest(rows)) == 2
    assert len(_browser_records_prefer_latest([rows[0], dict(rows[0], url=other)])) == 1
    output = dict(result_kind='browser_item_collection', items=rows, source_record_collections=[
        dict(path=['items'], identity_fields=['id'], change_identity_fields=['id'])])

    def key(i):
        return _semantic_match_keys([dict(step=0, pointer=f'/items/{i}/title', value='同名')], [output])

    original = key(0)
    assert original != key(1)
    rows.reverse()
    rows[1]['url'] = other
    assert key(1) == original
    rows.append(rows[0].copy())
    receipts, _ = source_capture_review_records([ToolResult('call', 'read', 'completed', output)])
    assert len({row.invocation_id for row in receipts}) == 3


@given(st.sampled_from(['東京', 'Ñ', 'Ελλάδα']), st.booleans())
def test_citation_display_preserves_item_authority_and_unrelated_links(label, supported):
    rows = [{'id': 'a', 'name': label}, {'id': 'a', 'name': label + '2'}, {'id': 'A', 'name': label}]
    assert _dedupe_cron_rows(rows) == [rows[0], rows[2]]
    url = 'https://www.google.com/search?q=abc'
    field = ResearchItemField(label, 'source_link', url, source_url=url, link_authority='item_page')
    item = ResearchItem(label, PAGE, (field,) if supported else (), '', listed_url=PAGE + '/2',
                        source_is_supporting=True)
    reply = render_research_items((item,))
    if supported:
        assert url in reply and 'Search results' not in reply and item.listed_url not in reply
    else:
        assert item.listed_url in reply and url not in reply


@given(st.integers(0, 3), st.booleans())
def test_link_role_has_one_owner(count, explicit):
    fields = [dict(id='f', label='説明', kind='fact', link_authority='item_page')]
    for i in range(count):
        fields.append(dict(id=f'l{i}', label='資料', kind='source_link'))
    if explicit and count:
        fields[1]['link_authority'] = 'supporting_source'
    expected = [field.get('link_authority') for field in fields[1:]]
    result = _normalize_itemized_fields(fields)
    assert 'link_authority' not in result[0]
    assert [f.get('link_authority') for f in result[1:]] == expected


@given(st.sampled_from(['url', 'canonical_url']), st.integers(1, 2000))
def test_old_browser_match_keys_survive_upgrade(field, n):
    url = f'{PAGE}/{n}'
    rows = [dict(step=0, pointer='/items/0/title', value='入荷')]
    source = dict(result_kind='browser_item_collection', items=[{field:url,'title':'入荷'}])
    key = _match_key({'step': 0, 'url': url})
    assert _semantic_match_keys(rows, [source]) == (key,)
    source['source_record_collections'] = [dict(path=['items'], change_identity_fields=[field])]
    assert _semantic_match_keys(rows, [source]) == (key,)


@given(st.lists(st.integers(1, 12), min_size=1, max_size=12), st.integers(1, 10))
def test_virtual_capture_keeps_siblings_and_limits_distinct_ids(ids, limit):
    from unittest.mock import patch

    windows = [{'recordIds': [i], 'url': PAGE, 'coverage': {'scope_found': True},
                'items': [{'source_index': 0, 'title': '同名', 'url': PAGE}]} for i in ids]
    with patch.object(capture, 'extract_item_schema', side_effect=windows):
        result = capture.extract_virtual_items({'snapshots': windows, 'at_end': True}, None, limit)
    expected = list(dict.fromkeys(ids))
    assert [row['capture_row_id'] for row in result['items']] == [f'capture:{i}' for i in expected[:limit]]
    assert result['coverage']['truncated'] is (len(expected) > limit)


@given(st.sampled_from(['completed', 'failed', 'error', 'denied']), st.booleans(), st.booleans(),
       st.sampled_from(['email_batch_incomplete', 'source_timeout', 'invalid_message_id']))
def test_graph_and_chat_share_read_prerequisites(status, stored, explicit, reason):
    from nullion.chat_operator import _turn_result_required_source_tool_names
    from nullion.recovery_contract import required_read_source
    data = {'reason': reason}
    if explicit:
        data['required_source_tool'] = 'listed_records'
    row = ToolResult('r', 'email_read', status, data)
    saved = dict(status=status, tool_name='email_read', output=data) if stored else row
    expected = ''
    if status != 'denied' and explicit:
        expected = 'listed_records'
    elif status in ('failed', 'error') and reason == 'invalid_message_id':
        expected = 'email_search'
    assert required_read_source(row) == expected
    assert _turn_result_required_source_tool_names(SimpleNamespace(tool_results=[saved, row])) == (
        (expected,) if expected else ())


@given(st.sampled_from(['北', 'é', 'شمال']), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_page_id_survives_link_changes_and_does_not_steal_a_sibling(label, reverse, same, explicit, missing):
    from dataclasses import replace
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import (_merge_reviewed_items, _project_itemized_research,
                                          register_field_reference, register_excerpt_reference)

    plan = {'o': {'itemized': {'fields': [{'id': 'a', 'label': '甲', 'kind': 'fact'},
                                         {'id': 'b', 'label': '乙', 'kind': 'fact'}]}}}
    pub = PublicationEvidence()
    directory = PAGE + 'index'
    listing = ToolResult('menu', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'url': directory,
        'links': [{'text': label, 'url': PAGE, 'listing_content_link': True}]}],
        'pages': [{'page_url': directory, 'status': 'completed', 'read_kind': 'text'}]})
    native = {'menu': listing}
    register_field_reference(listing, '/documents/0/links/0/text', label, publication=pub)
    items = []
    for i, (field, value) in enumerate((('a', '一'), ('b', '二'))):
        key = f'capture{i}'
        page = PAGE + str(i) if explicit and same else PAGE
        document = {'url': page, 'atomic_text_capture': True, 'document_title': label, 'text': value}
        if explicit:
            document['captured_subject_id'] = 'https://ids.test/entry/' + str(0 if same else i)
        result = ToolResult(key, 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [document],
            'pages': [{'page_url': page, 'requested_url': page, 'status': 'completed', 'read_kind': 'text'}]})
        native[key] = result
        title = register_field_reference(result, '/documents/0/document_title', label, publication=pub)
        proof = register_excerpt_reference(result, '/documents/0/text', 0, value, publication=pub)
        row, = _project_itemized_research([{'outcome': 'o', 'title': {'evidence_ref': title},
            'fields': [{'id': field, 'evidence': {'evidence_ref': proof}}]}], plan, native, publication=pub)
        assert row.identity == replace(row, candidate_destination=PAGE + 'moved').identity
        items.append(replace(row, candidate_destination=None if missing else PAGE))
    if reverse:
        items.reverse()
    a, b = items
    combines = explicit and same
    assert (a.identity == b.identity) == combines
    assert (a.search_gap_id('a') == b.search_gap_id('a')) == combines
    rows = _merge_reviewed_items([a], [b], plan)
    assert len(rows) == (1 if combines else 2)
    assert len(_research_presentations_by_subject(rows)) == len(rows)
    assert sum(r.complete for r in rows) == int(combines)
    assert {k: ref['invocation_id'] for r in rows for k, ref in r.field_evidence.items()} == {
        'a': 'capture0', 'b': 'capture1'}


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_listing_autofill_uses_one_native_owner_and_one_opened_id(reverse, repeat, duplicate, explicit):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference

    pub = PublicationEvidence()
    source = PAGE + 'index'
    links = [{'url': PAGE, 'text': '映画', 'listing_content_link': True} for _ in range(1 + int(duplicate))]
    guide = ToolResult('menu', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'url': source, 'links': links}],
        'pages': [{'page_url': source, 'status': 'completed', 'read_kind': 'text'}]})
    native = {'menu': guide}
    titles = [register_field_reference(guide, f'/documents/0/links/{i}/text', link['text'], publication=pub)
              for i, link in enumerate(links)]
    opened = []
    for i in range(1 + int(repeat)):
        key = f'open{i}'
        doc = {'url': PAGE, 'atomic_text_capture': True, 'document_title': '映画', 'text': '本編'}
        if explicit:
            doc['captured_subject_id'] = f'https://ids.test/{i}'
        native[key] = ToolResult(key, 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [doc], 'pages': [
                {'page_url': PAGE, 'requested_url': PAGE, 'status': 'completed', 'read_kind': 'text'}]})
        ref = register_field_reference(native[key], '/documents/0/url', PAGE, publication=pub)
        opened.append({'opened_source_evidence_ref': ref})
    pub.admit(titles, opened[::-1] if reverse else opened)
    result = pub.opened_item_landings(native)
    assert (source, PAGE) in result.addresses
    if repeat or duplicate:
        assert result.by_record == {} and result.publisher_subjects == {}
    else:
        receipt = result.by_record[('linked_listing', 'menu', '/documents/0/links/0/text')]
        assert receipt['invocation_id'] == 'open0'
        assert bool(result.publisher_subjects) == explicit
        if explicit:
            from nullion.request_outcomes import _project_itemized_research, _review_retained_items
            plan = {'o': {'itemized': {'fields': []}}}
            item, = _project_itemized_research([{'outcome': 'o', 'title': {'evidence_ref': titles[0]},
                                                 'fields': []}], plan, native, publication=pub)
            assert item.linked_publisher == ('https://ids.test/0', receipt)
            kept, = _review_retained_items([item], native, plan)
            assert kept.linked_publisher == item.linked_publisher
            independent, = _review_retained_items([kept], {'menu': guide}, plan)
            assert independent.linked_publisher is None and independent.identity != item.identity
    for i, row in enumerate(opened):
        proof, _ = pub.read({'evidence_ref': row['opened_source_evidence_ref']}, native)
        assert proof['invocation_id'] == f'open{i}'


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(['eligible', 'unverified', 'condition']))
def test_link_companion_retires_only_its_own_selected_citation(reverse, shared, fact, other_field, status):
    from nullion.research_item_review import _FieldReview
    from nullion.request_outcomes import _merge_reviewed_items

    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'a', 'label': '公開', 'kind': 'fact', 'required': True},
        {'id': 'b', 'label': '予約', 'kind': 'source_link', 'required': False},
        {'id': 'c', 'label': '予約', 'kind': 'source_link', 'required': False},
        {'id': 'd', 'label': '適合', 'kind': 'fact', 'required': True, 'qualifies_item': status == 'condition'}]}
    rows = []
    for i in range(2):
        second_link = bool(i and other_field)
        fields = (ResearchItemField('公開', 'fact', '二' if fact else None) if i else
                  ResearchItemField('公開', 'fact', '一'),
                  ResearchItemField('予約', 'source_link', None if second_link else PAGE),
                  ResearchItemField('予約', 'source_link', PAGE if second_link else None),
                  ResearchItemField('適合', 'fact', None))
        link = {'invocation_id': 'A' if shared or not i else 'B', 'json_pointer': '/documents/0/url'}
        rows.append(_VerifiedResearchItem(ResearchItem('名称', PAGE if i else PAGE + '/list', fields, ''),
            'o', {}, _FieldReview.assess(plan, fields, None), ('o', f'doc{i}', ()), document_title=bool(i),
            unverified_discovery_lead=status == 'unverified' and not i,
            field_evidence={'c' if second_link else 'b': link}))
    result = _merge_reviewed_items((), rows[::-1] if reverse else rows, {'o': {'itemized': plan}})
    assert rows[0].publishable == (status != 'unverified')
    assert rows[0].eligible == (status == 'eligible')
    assert len(result) == (1 if shared and status == 'eligible' and not other_field and not fact else 2)
    assert rows[0] in result
