"""Record and landing identities must survive renaming, ordering and projection."""

from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import register_field_reference
from nullion.research_evidence_nodes import PublicationEvidence
from nullion.tools import ToolResult


def _read(document, destination, requested):
    return ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [document, {'url': destination, 'document_title': '公演一覧', 'atomic_text_capture': True}],
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url, 'requested_url': request}
                  for url, request in [(document['url'], document['url']), (destination, requested)]]})


@settings(deadline=None)
@given(st.permutations(range(3)), st.integers(0, 2), st.booleans(), st.booleans())
def test_selected_and_inferred_content_links_bind_to_their_exact_record(order, selected, hidden, shared):
    target = 'https://arts.test/program'
    links = [{'text': '同名', 'url': target if i == selected or shared else f'{target}/{i}',
              'listing_content_link': True} for i in order]
    read = _read({'url': 'https://arts.test/list', 'links': links, 'atomic_text_capture': True}, target, target)
    pub = PublicationEvidence()
    native = {'r': read}
    refs = {field: [register_field_reference(read, f'/documents/0/links/{i}/{field}', card[field], publication=pub)
                    for i, card in enumerate(links)] for field in ('text', 'url')}
    pos = order.index(selected)
    link = refs['url'][pos]
    pub.admit(refs['text'], [] if hidden else [link])
    explicit = pub.linked_page({'evidence_ref': link}, target, native)
    assert bool(explicit) is not hidden
    for i, text in enumerate(refs['text']):
        expected = i == pos and not hidden
        assert pub.record_fields(text, refs['url'] * 2) == ((link,) if expected else ())
        anchor, metadata = pub.read({'evidence_ref': text}, native)
        for infer in (True, False):
            assert pub.linked_fact(anchor, metadata, target, native, selected=None if infer else explicit,
                                   infer=infer, page_heading=True, item_page=True) == (expected, False)


@settings(deadline=None)
@given(st.sampled_from(['夜の部', 'موعد', 'Mañana']), st.booleans(), st.booleans(),
       st.sampled_from(['direct', 'redirect', 'followed']))
def test_renamed_detail_requires_a_single_displayed_occurrence(name, shared, reverse, route):
    target = 'https://arts.test/show'
    landed = target if route == 'direct' else target + '/final'
    entries = [(name, 15, target), ('別公演', 16, target if shared else target + '/other')]
    if reverse:
        entries.reverse()
    doc = {'url': 'https://arts.test/list', 'atomic_text_capture': True, 'links': [], 'text': ''}
    for label, day, url in entries:
        start = len(doc['text'])
        doc['text'] += f'2026-12-{day}\n18:00\n{label}\n'
        doc['links'].append({'text': label, 'url': url, 'listing_content_link': True,
                             'listing_spans': {'text': [start, len(doc['text']) - 1]}})
    read = _read(doc, landed, target)
    if route == 'followed':
        read.output['pages'][1]['followed_link'] = {'source_url': doc['url'], 'destination_url': target}
    native = {'r': read}
    pub = PublicationEvidence()
    heading = register_field_reference(read, '/documents/1/document_title', '公演一覧', publication=pub)
    label = register_field_reference(read, f'/documents/0/links/{int(reverse)}/text', name, publication=pub)
    pub.admit(heading, label)
    anchor, _ = pub.read({'evidence_ref': heading}, native)
    result = pub.item_schedules(anchor, landed, native, detail=True)
    if shared:
        assert result is None
    else:
        assert result[0][0].isoformat() == '2026-12-15T18:00:00'
    pub.admit(heading)
    assert pub.item_schedules(anchor, landed, native, detail=True) is None


@given(st.integers(0, 1), st.sampled_from([None, 0, 1]), st.sampled_from(['撮影', 'تاريخ', 'Fecha']), st.booleans())
def test_section_destination_with_repeated_navigation_respects_explicit_owner(selected, owner, label, scoped):
    target = 'https://arts.test/program'
    section = {'title': label, 'url': target, 'detail': '2026-12-16'}
    if owner is not None:
        section['listing_link_indices'] = [owner]
    read = _read({'url': 'https://arts.test/list', 'atomic_text_capture': True,
                  'section_records': [section], 'links': [
                      {'text': text, 'url': target, 'listing_content_link': True}
                      for text in ('公演', '情報')]}, target, target)
    if scoped:
        for i, link in enumerate(read.output['documents'][0]['links']):
            link['listing_spans'] = {'text': [3 * i, 3 * i + 2]}
    pub = PublicationEvidence()
    native = {'r': read}
    link = register_field_reference(read, f'/documents/0/links/{selected}/url', target, publication=pub)
    fact = register_field_reference(read, '/documents/0/section_records/0/detail', section['detail'], publication=pub)
    pub.admit(link, fact)
    selected_link = pub.linked_page({'evidence_ref': link}, target, native)
    assert selected_link
    anchor, metadata = pub.read({'evidence_ref': fact}, native)
    assert pub.linked_fact(anchor, metadata, target, native, selected=selected_link, infer=False,
                           page_heading=True, item_page=True) == (owner == selected or owner is None and not scoped, False)


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(['夜の展示', 'Sesión de música', 'سهرة']), st.booleans(), st.booleans(),
       st.integers(13, 19))
def test_grouped_showtimes_survive_projection_and_bind_across_pages(title, section, changed, first):
    import json

    from nullion.retained_work_context import research_document_context

    target = 'https://arts.test/ticket'

    def calendar(index, second):
        text = f'2026-12-17\n{title}\n{second}:00\n{first}:00\n会館'
        doc = {'url': f'https://arts.test/list/{index}', 'document_title': '日程', 'text': text,
               'atomic_text_capture': True, 'links': [
                   {'text': title, 'url': target, 'listing_content_link': True,
                    'listing_spans': {'text': [text.index(title), len(text)]}}]}
        if section:
            doc['section_records'] = [{'title': title, 'detail': '会館', 'url': target,
                                       'listing_link_indices': [0]}]
        return doc

    doc = calendar(0, 20)
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [doc],
        'pages': [{'page_url': doc['url'], 'status': 'completed', 'read_kind': 'text'}]})
    pub = PublicationEvidence()
    metrics, candidates = {}, {}
    packet = research_document_context([read], lambda _: True, include_inspected_text=True, displayed_candidate_titles=candidates,
        prefer_table_records=True, include_schedule=True, publication=pub, diagnostics=metrics, max_chars=9000)
    view = json.loads(packet['content'][0]['text'].splitlines()[-2])[0]['documents'][0]
    row, = view['section_records' if section else 'linked_listing_records']
    assert row['listed_schedule'] == f'2026-12-17 · {first}:00, 20:00'
    assert metrics['projected_scheduled_records'] == 1
    ref = row.get('title_evidence_ref') or row['record_evidence_ref']
    selected = candidates[ref if section else ref + ':1']
    assert selected['listed_schedule'] and 'event_date_ref' not in selected

    other = calendar(1, 21 if changed else 20)
    second = ToolResult('s', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [other]})
    scope = (('section', '/documents/0/section_records/0') if section
             else ('linked_listing', '/documents/0/links/0/text'))
    for scheduled in (True, False):
        assert pub.shared_listing_record((scope[0], 'r', scope[1]), (scope[0], 's', scope[1]),
                                         target, {'r': read, 's': second}, scheduled=scheduled) is not changed

    from nullion.research_evidence_nodes import RecordOwner

    owner = RecordOwner(doc["url"], (scope[0], "r", scope[1]), {}, "r:/documents/0", target, True)
    metadata = dict(scope=(scope[0], "s", scope[1]), source=other["url"], candidate_destination=target,
                    listed_url=target, independent_record=False)
    definition = dict(kind="fact", required=True, qualifies_item=True)
    for match in ("schedule", "opening_hours", None):
        field = {**definition, **({"date_window": {"match": match}} if match else {})}
        assert pub.owns_record(owner, {}, metadata, {"r": read, "s": second}, field, listed_url=target,
                               assigned=False, authored=False, cited=False, requested=None, name=title) == (
                                   match == "schedule" and not changed)


@settings(deadline=None)
@given(st.sampled_from(['Lumière', 'Boucherie', 'Galería']), st.booleans(), st.booleans())
def test_ranked_section_date_stays_with_its_cited_sentence(name, different, external):
    from nullion.request_outcomes import _project_itemized_research

    source = 'https://guide.test/list'
    target = 'https://review.test/notes'
    day = '2026-11-06'
    text = f"{'Otra' if different else name} · {day}."
    doc = {'url': source, 'atomic_text_capture': True,
           'section_records': [{'title': name, 'detail': 'Cuisine française'}],
           'text': 'Cuisine française' if external else text}
    read = _read(doc, target, target)
    read.output['documents'][1]['text'] = text
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/section_records/0/title', name, publication=pub)
    proof = register_field_reference(read, f'/documents/{int(external)}/text', text, publication=pub)
    pub.admit([title, proof])
    row = {'outcome': 'a', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'opening', 'publication_status': 'supported',
         'evidence': {'evidence_ref': proof, 'quote': day, 'context': text}}]}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'opening', 'kind': 'fact', 'label': 'Ouverture', 'required': False,
         'event': 'opening', 'order_by_date': 'newest_first'}]}
    item, = _project_itemized_research([row], {'a': {'itemized': plan}}, {'r': read}, publication=pub)
    assert item.presentation.fields[0].value == (None if different else day)


@settings(deadline=None, max_examples=8)
@given(st.integers(12, 34), st.sampled_from(['映画', 'Séance', 'موعد']))
def test_schedule_keeps_its_record_when_later_sources_fill_the_packet(count, title):
    from nullion.retained_work_context import research_document_context

    reads = []
    for i in range(count):
        url = f'https://arts.test/{i}?day=2026-12-18'
        doc = dict(url=url, text='詳細 ' * 800, atomic_text_capture=True, links=[])
        if i == 0:
            doc.update(text=title + '\n4:00', links=[
                dict(text=title, url='https://arts.test/item', table_row='0', table_cell='0'),
                dict(text='4:00', url='https://arts.test/?at=2026-12-18+16:00', table_row='0', table_cell='1')])
        reads.append(ToolResult(str(i), 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [doc],
            'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'}]}))
    candidates = {}
    research_document_context(reads, lambda _: True, include_inspected_text=True,
        prefer_table_records=True, include_schedule=True, publication=PublicationEvidence(),
        max_chars=23000, displayed_candidate_titles=candidates, allow_partial_documents=True)
    assert any(row.get('listed_schedule') and row.get('quote') == title for row in candidates.values())


@given(st.sampled_from(['展覧会', 'موعد', 'Cinéma']), st.booleans(), st.booleans(),
       st.sampled_from(['observed_title', 'title', 'document_title']))
@settings(deadline=None)
def test_discovery_query_is_not_a_publishable_item(label, for_items, search, alias):
    from urllib.parse import quote
    from nullion.source_context_projection import compact_native_document_evidence

    url = ('https://www.google.com/search?q=' if search else 'https://example.org/?q=') + quote(label)
    document = dict(url=url, text=label + '\n詳細', publisher_collection=True,
                    atomic_text_capture=True, links=[dict(text='作品', url='https://gallery.test/a')])
    document[alias] = label
    result = compact_native_document_evidence(dict(result_kind='browser_page_collection',
        documents=[document], pages=[dict(page_url=url, status='completed', read_kind='text')]),
        prefer_table_records=for_items)
    row, = result['document_evidence']
    assert ('title_pointer' in row) == (not for_items or not search)
    assert row['text_windows'] and row['links']
