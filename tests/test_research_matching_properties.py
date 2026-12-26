"""Evidence ownership must survive changes to unrelated items and reading order."""
from tests.research_review_fixtures import prior_review
from datetime import date

from hypothesis import example, given, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, rule

from nullion.agent_turn.discovery import _ItemizedPublicationDecision, _itemized_replan_node
from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.tools import ToolResult


def project(documents, title_path, proof_path, quote, *, title_quote=None, shown_links=(), shown_destinations=(), articles=False, navigation=None, show_heading=False, cards=()):
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': documents,
        'pages': [{'status': 'completed', 'page_url': doc['url'], 'requested_url': doc['url'] + ('/redirect' if navigation == 'redirect' else ''),
                   'read_kind': 'text'} for doc in documents if navigation != "missing"]})
    if navigation == 'unattributed':
        read.output['pages'][-1].pop('requested_url')
    if cards:
        read.output['items'] = cards
        read.output['pages'].append({'page_url': cards[0]['source_page_url'], 'status': 'completed',
                                     'read_kind': 'items', 'atomic_item_capture': True})
    store = PublicationEvidence()
    pointer, title = title_path
    name = register_field_reference(read, pointer, title, publication=store)
    pointer, body = proof_path
    proof = register_excerpt_reference(read, pointer, 0, body, publication=store)
    links = [register_field_reference(read, f'/documents/0/links/{i}/text', documents[0]['links'][i]['text'],
                                      publication=store) for i in shown_links]
    destinations = [register_field_reference(read, f'/documents/0/links/{i}/url', documents[0]['links'][i]['url'],
                                             publication=store) for i in range(len(documents[0].get('links', ())))]
    for i, card in enumerate(cards):
        links.append(register_field_reference(read, f'/items/{i}/title', card['title'], publication=store))
    if show_heading:
        links.append(register_field_reference(read, '/documents/1/document_title',
                                              documents[1]['document_title'], publication=store))
    if navigation in ('paired', 'ambiguous_pair'):
        for i, section in enumerate(documents[0]['section_records']):
            links.append(register_field_reference(read, f'/documents/0/section_records/{i}/title',
                                                  section['title'], publication=store))
    if navigation == "shared" and documents[0].get("section_records"):
        links.append(register_field_reference(read, '/documents/0/section_records/1/title', '別', publication=store))
    store.admit([name, proof, *links, *(destinations[i] for i in shown_destinations)])
    item = {'outcome': 'x', 'title': {'evidence_ref': name},
            'fields': [{'id': 'v', 'evidence': {'evidence_ref': proof, 'quote': quote}}]}
    if title_quote:
        item['title']['quote'] = title_quote
    plan = {'x': {'itemized': {'articles_as_items': articles, 'fields': [{'id': 'v', 'kind': 'fact', 'label': '項目'}]}}}
    result, = _project_itemized_research([item], plan, {'r': read}, publication=store)
    return result.presentation.fields[0]


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(4)), st.integers(0, 3), st.integers(1, 9999),
       st.sampled_from(['桜', 'مركز', 'École', 'Σπίτι']), st.booleans())
def test_repeated_field_belongs_only_to_selected_section(order, selected, number, name, shared):
    values = [f'{number} mm' if shared else f'{number + i} mm' for i in range(4)]
    rows = [{'title': f'{name} {i}', 'detail': f'{name} {i} — {values[i]}'} for i in order]
    body = '\n'.join([row['detail'] for row in rows] + [values[selected]])
    doc = {'url': 'https://example.test/a', 'text': body, 'atomic_text_capture': True, 'section_records': rows}
    title = (f'/documents/0/section_records/{order.index(selected)}/title', f'{name} {selected}')
    proof = ('/documents/0/text', body)
    assert project([doc], title, proof, values[selected]).value == values[selected]
    if not shared:
        assert project([doc], title, proof, values[(selected + 1) % 4]).value is None


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(3)), st.integers(1, 9999), st.booleans(), st.booleans())
def test_cross_page_identity_is_independent_of_document_order(order, number, conflict, linked):
    urls = [f'https://example.test/catalog/{i}' for i in range(3)]
    docs = [{'url': url, 'atomic_text_capture': True, 'document_title': '作品集',
             'captured_subject_id': urls[0] + '#x', 'text': f'{number+i} mm'} for i, url in enumerate(urls)]
    docs[2]['captured_subject_id'] = urls[2] + '#other'
    if conflict:
        docs[1]['captured_subject_id'] = urls[1] + '#other'
    if linked:
        docs[0]['links'] = [{'url': urls[1], 'text': '作品集'}]
    title = (f'/documents/{order.index(0)}/document_title', '作品集')
    proof = (f'/documents/{order.index(1)}/text', docs[1]['text'])
    field = project([docs[i] for i in order], title, proof, docs[1]['text'])
    assert field.value == (None if conflict else docs[1]['text'])
    if not conflict:
        assert field.source_url == urls[1]


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(5)), st.integers(1, 5), st.booleans())
def test_supported_partial_picks_survive_even_with_enough_complete_alternatives(order, minimum, alternatives):
    from types import SimpleNamespace
    from nullion.request_outcomes import _record_itemized_outcomes
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'minimum': minimum, 'allow_alternative_items': alternatives, 'fields': [
        {'id': 'a', 'kind': 'fact', 'required': True, 'label': '甲'},
        {'id': 'b', 'kind': 'fact', 'required': False, 'label': '乙'}]}
    outcomes = {'x': {'itemized': plan}}
    checkpoint = SimpleNamespace(outcomes=outcomes)
    items = []
    for i in order:
        fields = (ResearchItemField('甲', 'fact', str(i) if i < 3 else None),
                  ResearchItemField('乙', 'fact', str(i) if i == 3 else None))
        item = ResearchItem(str(i), f'https://example.test/{i}', fields, '')
        items.append(_VerifiedResearchItem(item, 'x', {'id': i}, prior_review(i != 4), ('x', item.source_url, ())).for_plan(plan))
    visible = _record_itemized_outcomes(checkpoint, outcomes, items)
    assert [item.title_evidence['id'] for item in visible] == [
        i for i in order if i != 4 or not alternatives or minimum > 3]
    assert (checkpoint.outcomes['x']['status'] == 'verified') == (minimum <= 3)


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(3)), st.integers(0, 2), st.integers(10, 999), st.booleans())
def test_linked_card_facts_use_only_the_selected_capture(order, selected, number, shared):
    names = ['北館', 'Εργαστήριο', 'المكتبة']
    values = [f'{number if shared else number+i} mm' for i in range(3)]
    cards = [{'text': f'{names[i]}\n製品情報。\n{values[i]}', 'url': f'https://shop.test/{i}',
              'listing_content_link': True, 'listing_model_item': True} for i in order]
    body = '\n'.join(card['text'] for card in cards)
    doc = {'url': 'https://shop.test/catalog', 'atomic_text_capture': True, 'links': cards, 'text': body}
    idx = order.index(selected)
    title = (f'/documents/0/links/{idx}/text', cards[idx]['text'])
    proof = ('/documents/0/text', body)
    assert project([doc], title, proof, values[selected], title_quote=names[selected]).value == values[selected]
    if not shared:
        assert project([doc], title, proof, values[(selected+1)%3], title_quote=names[selected]).value is None


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(3)), st.integers(0, 2), st.integers(10, 999), st.booleans())
def test_body_title_uses_only_its_displayed_link_destination(order, selected, number, visible):
    names = ['北館', 'Εργαστήριο', 'المكتبة']
    cards = [{'text': f'{names[i]}\n案内 {number+i}', 'url': f'https://shop.test/{i}',
              'listing_content_link': True} for i in order]
    body = '\n'.join(card['text'] for card in cards)
    listing = {'url': 'https://shop.test/catalog', 'atomic_text_capture': True, 'links': cards, 'text': body}
    for dest in [selected, (selected + 1) % 3]:
        value = f'{number + dest} mm'
        page = {'url': f'https://shop.test/{dest}', 'atomic_text_capture': True, 'text': value}
        field = project([listing, page], ('/documents/0/text', body), ('/documents/1/text', value), value,
                        title_quote=names[selected], shown_links=range(3) if visible else ())
        assert field.value == (value if visible and dest == selected else None)


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(2)), st.integers(1, 9999), st.booleans(),
       st.sampled_from(['attribute', 'card', 'link', 'collection', 'article', 'nonatomic']))
def test_cross_page_section_requires_same_publisher_subject_and_page_ownership(order, number, conflict, case):
    urls = ['https://example.test/a', 'https://example.test/b']
    detail = f'{number} mm'
    row = {'title': '仕様', 'detail': detail, 'page_section': case != 'card'}
    if case == 'link':
        row['url'] = 'https://example.test/c'
    docs = [{'url': url, 'document_title': '機種', 'atomic_text_capture': True,
             'captured_subject_id': urls[0] + '#obj'} for url in urls]
    docs[1].update(section_records=[row], publisher_article=case == 'article',
                   publisher_collection=case == 'collection', atomic_text_capture=case != 'nonatomic')
    if conflict:
        docs[1]['captured_subject_id'] = urls[1] + '#obj'
    title = (f'/documents/{order.index(0)}/document_title', '機種')
    proof = (f'/documents/{order.index(1)}/section_records/0/detail', detail)
    field = project([docs[i] for i in order], title, proof, detail)
    assert field.value == (detail if case == 'attribute' and not conflict else None)


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(3)), st.integers(0, 2), st.integers(1, 9999),
       st.sampled_from(['displayed', 'hidden', 'navigation', 'cross_origin']))
def test_opened_page_inherits_only_its_displayed_card_fact(order, selected, number, mode):
    origin = 'https://shop.test' if mode != 'cross_origin' else 'https://elsewhere.test'
    cards = [{'text': f'北館\n{number+i} 円', 'url': f'https://shop.test/{i}',
              'listing_content_link': mode != 'navigation'} for i in order]
    listing = {'url': origin + '/catalog', 'atomic_text_capture': True, 'links': cards,
               'text': '\n'.join(card['text'] for card in cards)}
    page = {'url': f'https://shop.test/{selected}', 'document_title': '北館', 'atomic_text_capture': True}
    for index in (selected, (selected+1) % 3):
        i = order.index(index)
        quote = f'{number+index} 円'
        field = project([listing, page], ('/documents/1/document_title', '北館'),
                        (f'/documents/0/links/{i}/text', cards[i]['text']), quote,
                        shown_destinations=() if mode == 'hidden' else range(3))
        assert field.value == (quote if index == selected and mode == 'displayed' else None)


@settings(max_examples=100, deadline=None)
@given(st.integers(1, 9999), st.booleans(), st.sampled_from(
    ['same', 'variant', 'duplicate', 'different', 'no-code', 'other-column',
     'spaced', 'spaced-uncited', 'spaced-wrong', 'spaced-multiple', 'spaced-suffix', 'spaced-source-suffix']))
@example(7, False, 'spaced-source-suffix')
def test_cross_table_model_key_keeps_only_unique_whole_model_facts(number, reverse, mode):
    name = '東製品' if mode == 'no-code' else f'東 AX-{number}'
    if mode == 'spaced-source-suffix':
        name += ' Plus'
    first = f'機種\t色\n{name}\t白色\n西 ZX-1\t青色'
    target = {'variant': name + ' Plus', 'different': '西 AX-' + str(number),
              'other-column': '東 BX-1'}.get(mode, name)
    rows = [f'{target}\t光沢紙', '西 ZX-1\t普通紙']
    if mode.startswith('spaced'):
        suffix = {'spaced-wrong': '0', 'spaced-suffix': ' Plus'}.get(mode, '')
        rows[0] = f'Higashi AX {number}{suffix}\t光沢紙'
        if mode == 'spaced-multiple':
            rows.append(f'Otro AX {number}\t厚紙')
    if mode == 'duplicate':
        rows.append(f'{target}\t厚紙')
    if mode == 'other-column':
        rows[0] += '\t' + name
        rows[1] += '\t別機種'
    second = '\n'.join(['機種\t用紙' + ('\t対応' if mode == 'other-column' else ''),
                        *(reversed(rows) if reverse else rows)])
    docs = [{'url': f'https://{site}.test/items', 'table_text': table,
             'table_headers': [{'offset': 0, 'columns': table.splitlines()[0].split('\t')}]}
            for site, table in [('a', first), ('b', second)]]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs,
        'pages': [{'page_url': doc['url'], 'status': 'completed', 'read_kind': 'text'} for doc in docs]})
    store = PublicationEvidence()
    left, right = [register_excerpt_reference(read, f'/documents/{i}/table_text', 0, table, publication=store)
                   for i, table in enumerate((first, second))]
    store.admit([left, right])
    item = {'outcome': 'x', 'title': {'evidence_ref': left, 'quote': name},
            'fields': [{'id': 'v', 'evidence': {'evidence_ref': right, 'quote': '光沢紙'}}]}
    if mode.startswith('spaced') and mode != 'spaced-uncited':
        item['fields'][0]['publication_status'] = 'supported'
    plan = {'x': {'itemized': {'fields': [{'id': 'v', 'kind': 'fact', 'label': '用紙'}]}}}
    result, = _project_itemized_research([item], plan, {'r': read}, publication=store)
    field = result.presentation.fields[0]
    assert field.value == ('光沢紙' if mode in ('same', 'spaced') else None)
    if mode in ('same', 'spaced'):
        assert field.source_url == docs[1]['url']


@settings(max_examples=100, deadline=None)
@given(st.integers(1, 9999), st.booleans(), st.booleans(), st.sampled_from(
    ['same', 'variant', 'duplicate', 'hidden', 'other', 'no-code']))
def test_table_and_displayed_section_use_one_model_key(number, reverse, from_section, mode):
    name = '東製品' if mode == 'no-code' else f'東 AX-{number}'
    table = f'機種\t色\n{name}\t白色\n西 ZX-1\t青色'
    target = {'variant': name + ' Plus', 'other': f'西 AX-{number}'}.get(mode, name)
    records = [{'title': target, 'detail': '普通紙'}, {'title': name if mode == 'duplicate' else '西 ZX-1', 'detail': '光沢紙'}]
    if reverse:
        records.reverse()
    docs = [{'url': 'https://a.test/items', 'table_text': table, 'table_headers': [{'offset': 0, 'columns': ['機種', '色']}]},
            {'url': 'https://b.test/items', 'section_records': records, 'atomic_text_capture': True}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs,
        'pages': [{'page_url': doc['url'], 'status': 'completed', 'read_kind': 'text'} for doc in docs]})
    store = PublicationEvidence()
    left = register_excerpt_reference(read, '/documents/0/table_text', 0, table, publication=store)
    base = f'/documents/1/section_records/{int(reverse)}'
    heading = register_field_reference(read, base + '/title', target, publication=store)
    right = register_excerpt_reference(read, base + '/detail', 0, '普通紙', publication=store)
    store.admit([left, right] if mode == 'hidden' else [left, right, heading])
    if from_section and mode != 'hidden':
        title = {'evidence_ref': heading}
        proof = {'evidence_ref': left, 'quote': '白色'}
        expected = '白色'
    else:
        title = {'evidence_ref': left, 'quote': name}
        proof = {'evidence_ref': right}
        expected = '普通紙'
    item = {'outcome': 'x', 'title': title, 'fields': [{'id': 'v', 'evidence': proof}]}
    plan = {'x': {'itemized': {'fields': [{'id': 'v', 'kind': 'fact', 'label': '仕様'}]}}}
    result, = _project_itemized_research([item], plan, {'r': read}, publication=store)
    assert result.presentation.fields[0].value == (expected if mode == 'same' else None)


@settings(max_examples=80, deadline=None)
@given(st.permutations(range(3)), st.integers(1, 9999), st.sampled_from(['東', 'Ágil', 'مطبعة', 'Δέλτα']),
       st.sampled_from(['supported', 'partial', 'hidden', 'sibling', 'restricted', 'fabricated']),
       st.booleans())
@example(order=[0, 1, 2], number=1, brand='東', mode='supported', article=False)
def test_writer_citations_keep_their_source_without_requiring_matching_headlines(order, number, brand, mode, article):
    urls = ['https://shop.test/a', 'https://review.test/b', 'https://shop.test/c']
    docs = [{'url': url, 'document_title': title, 'atomic_text_capture': True,
             'captured_subject_id': url + '#entity', 'text': f'{number+i} mm'}
            for i, (url, title) in enumerate(zip(urls, [f'{brand} A', '比較', f'{brand} B'], strict=True))]
    if article:
        docs[1].pop('captured_subject_id')
        docs[1]['publisher_article'] = True
    result = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [docs[i] for i in order]})
    store = PublicationEvidence()
    titles = [register_field_reference(result, f'/documents/{order.index(i)}/document_title',
        docs[i]['document_title'], publication=store) for i in (0, 2)]
    index = 2 if mode == 'sibling' else 1
    value = docs[index]['text']
    ref = register_excerpt_reference(result, f'/documents/{order.index(index)}/text', 0, value, publication=store)
    store.admit([*titles, *([] if mode == 'hidden' else [ref])])
    status = 'partial' if mode == 'partial' else 'supported'
    evidence = {'evidence_ref': ref, 'quote': '欠落' if mode == 'fabricated' else value}
    fields = [{'id': 'v', 'publication_status': status, 'statement': f'測定値は{value}。', 'evidence': evidence}]
    items = [{'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': fields if not i else []}
             for i, title in enumerate(titles)]
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'v', 'kind': 'fact', 'label': '寸法', 'presentation': 'synthesis'}]}
    if mode == 'restricted':
        plan['item_sources'] = [{'title': docs[0]['document_title'], 'urls': [urls[0]]}]
    rows = _project_itemized_research(items, {'x': {'itemized': plan}}, {'r': result}, publication=store)
    field = rows[0].presentation.fields[0]
    assert field.value == (value if mode == 'supported' else None)
    assert field.source_url == (urls[1] if mode in {'partial', 'supported'} else None)
    assert field.statement == (fields[0]['statement'] if mode in {'partial', 'supported'} else None)


@settings(max_examples=48, deadline=None)
@given(st.booleans(), st.sampled_from(['page', 'sibling', 'hidden', 'card', 'directory', 'linked']),
       st.sampled_from(['西店', 'Café Nord', 'مقهى', 'Δυτικά']))
def test_body_heading_and_page_section_share_only_their_displayed_parent(reverse, mode, name):
    urls = ['https://example.test/a', 'https://example.test/b']
    row = {'title': '所在地', 'detail': '西1丁目', 'page_section': mode != 'card'}
    if mode == 'linked':
        row['url'] = urls[1]
    docs = [{'url': url, 'document_title': name, 'atomic_text_capture': True,
             'publisher_collection': mode == 'directory', 'text': name + '。詳細',
             'section_records': [row]} for url in urls]
    if reverse:
        docs.reverse()
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    i = int(reverse)
    title = register_field_reference(read, f'/documents/{i}/document_title', name, publication=store)
    body = register_excerpt_reference(read, f'/documents/{i}/text', 0, docs[i]['text'], publication=store)
    j = 1 - i if mode == 'sibling' else i
    detail = register_field_reference(read, f'/documents/{j}/section_records/0/detail', row['detail'], publication=store)
    store.admit([body, detail] if mode == 'hidden' else [body, detail, title])
    item = {'outcome': 'x', 'title': {'evidence_ref': body, 'quote': name},
            'fields': [{'id': 'a', 'publication_status': 'supported', 'evidence': {'evidence_ref': detail}}]}
    plan = {'allow_alternative_items': True, 'fields': [{'id': 'a', 'kind': 'fact', 'label': '住所'}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert result.presentation.fields[0].value == (row['detail'] if mode == 'page' else None)


@settings(max_examples=48, deadline=None)
@given(st.booleans(), st.sampled_from(['visible', 'hidden', 'duplicate', 'other-page', 'variant', 'quoted']),
       st.sampled_from(['Εστία', '青空店', 'Café Sud', 'رمان']))
def test_cited_passage_uses_unique_displayed_section_on_its_parent(reverse, mode, name):
    label = name + ' XL' if mode == 'variant' else name
    docs = [{'url': 'https://guide.test/a', 'publisher_article': True,
             'text': name if mode == 'quoted' else '案内', 'section_records': [{'title': label, 'detail': '路1'}]},
            {'url': 'https://guide.test/b', 'text': '案内', 'section_records': [{'title': label, 'detail': '路2'}]}]
    if mode == 'duplicate':
        docs[0]['section_records'].append({'title': label, 'detail': '路3'})
    if reverse:
        docs.reverse()
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    i = int(reverse)
    passage = register_excerpt_reference(read, f'/documents/{i}/text', 0, docs[i]['text'], publication=store)
    j = 1 - i if mode == 'other-page' else i
    titles = [register_field_reference(read, f'/documents/{j}/section_records/{k}/title', label, publication=store)
              for k in range(len(docs[j]['section_records']))]
    store.admit([passage] if mode == 'hidden' else [passage, titles])
    title, issue = store.resolve({'evidence_ref': passage, 'quote': name}, {'r': read}, item_title=True)
    if mode in {'visible', 'quoted'}:
        assert title and title[1]['scope'][:1] == ('section',)
        assert title[0]['json_pointer'] == f'/documents/{i}/section_records/0/title'
    else:
        assert title is None and issue == 'quote_outside_capture'


@settings(max_examples=48, deadline=None)
@given(st.permutations(range(2)), st.integers(2, 99), st.sampled_from(['支持', 'مؤيد', 'Résumé']),
       st.sampled_from(['supported', 'partial', 'hidden', 'missing']), st.booleans())
def test_writer_statement_uses_displayed_node_without_matching_the_prose(order, number, summary, mode, required):
    docs = [{'url': 'https://catalog.test/a', 'document_title': '青空', 'text': '青空'},
            {'url': 'https://guide.test/b', 'publisher_article': True, 'text': f'{number} kg / {number} kg'}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [docs[i] for i in order]})
    store = PublicationEvidence()
    title = register_field_reference(read, f'/documents/{order.index(0)}/document_title', '青空', publication=store)
    passage = register_excerpt_reference(read, f'/documents/{order.index(1)}/text', 0, docs[1]['text'], publication=store)
    store.admit([title] if mode == 'hidden' else [title, passage])
    status = 'partial' if mode == 'partial' else 'supported'
    claim = {'id': 'a', 'statement': summary, 'publication_status': status,
             'evidence': {'evidence_ref': 'E0000000000000000' if mode == 'missing' else passage}}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [{'id': 'a', 'kind': 'fact', 'label': '寸法', 'qualifies_item': required}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    field, = result.presentation.fields
    assert field.statement == (summary if mode in {'supported', 'partial'} else None)
    assert field.source_url == (docs[1]['url'] if field.statement else None)
    assert result.eligible == (mode == 'supported')


class PublicationViews(RuleBasedStateMachine):
    """An item link cannot outlive the evidence view or migrate between siblings."""

    @initialize(order=st.permutations(range(3)), label=st.sampled_from(['北口', 'الفرع', 'Café', 'Δύση']))
    def capture(self, order, label):
        from nullion.retained_work_context import displayed_page_candidate

        self.store = PublicationEvidence()
        documents = [{'url': f'https://example.test/{i}', 'document_title': label, 'text': label,
                      'atomic_text_capture': True, 'publisher_article': i == 1, 'publisher_collection': i == 2}
                     for i in order]
        read = ToolResult('r', 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents})
        self.native = {'r': read}
        self.nodes = {}
        self.visible = set()
        for index, doc in enumerate(documents):
            ids = {key: register_field_reference(read, f'/documents/{index}/{key}', doc[key],
                                                 publication=self.store) for key in ('url', 'document_title', 'text')}
            candidate = displayed_page_candidate({**doc, 'title': label, 'title_evidence_ref': ids['document_title']})
            assert bool(candidate) == (order[index] == 0)
            self.nodes[order[index]] = (doc, ids)
        self.store.admit()

    @rule(views=st.sets(st.tuples(st.integers(0, 2), st.sampled_from(['url', 'text', 'document_title']))),
          extend=st.booleans())
    def show(self, views, extend):
        refs = [self.nodes[i][1][key] for i, key in views if key != 'url']
        pages = [{'opened_source_evidence_ref': self.nodes[i][1][key]} for i, key in views if key == 'url']
        self.store.admit(refs, pages, extend=extend)
        self.visible = self.visible | views if extend else views

    @invariant()
    def page_ownership(self):
        for i, (doc, ids) in self.nodes.items():
            for key in ('text', 'document_title'):
                ref = {'evidence_ref': ids[key]}
                proof, issue = self.store.resolve(ref, self.native, page_url=True)
                if (i, key) not in self.visible:
                    assert proof is None and issue == 'capture_id_not_displayed'
                    continue
                assert issue is None and proof[1]['source'] == doc['url']
                assert proof[0]['value'] == (doc['url'] if i == 0 and (i, 'url') in self.visible else doc[key])
                assert self.store.read(ref, self.native)[0]['value'] == doc[key]


TestPublicationViews = PublicationViews.TestCase
TestPublicationViews.settings = settings(max_examples=40, stateful_step_count=10, deadline=None)


@settings(max_examples=80, deadline=None)
@given(st.lists(st.tuples(st.booleans(), st.booleans(), st.sampled_from(['supported', 'partial', 'missing'])),
                min_size=1, max_size=6), st.booleans(), st.booleans())
def test_shortlist_keeps_each_address_and_only_batches_unanswered_requirements(cases, require_link, reverse):
    from nullion.agent_turn.discovery import _missing_itemized_search_plan
    from nullion.research_presentation import render_research_items

    fields = [{'kind': 'fact', 'id': 'where', 'label': '住所', 'required': True},
              {'kind': 'fact', 'id': 'condition', 'label': '条件', 'required': True, 'qualifies_item': True},
              {'kind': 'source_link', 'id': 'link', 'label': '店舗', 'link_authority': 'item_page',
               'required': require_link}]
    outcomes = {'x': {'description': '推薦', 'required': True, 'status': 'pending',
                      'itemized': {'allow_alternative_items': True, 'minimum': len(cases), 'fields': fields}}}
    docs = [{'url': f'https://example.test/{i}', 'document_title': f'北店{i}', 'text': f'中央区{i}',
             'atomic_text_capture': True} for i in range(len(cases))]
    docs.append({'url': 'https://publisher.test/a', 'publisher_article': True,
                 'text': '、'.join(f'北店{i} 対応' for i in range(len(cases)))})
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    pub = PublicationEvidence()

    def ref(i, key):
        return register_field_reference(read, f'/documents/{i}/{key}', docs[i][key], publication=pub)

    guide = ref(len(cases), 'text')
    items, shown = [], [guide]
    for i, (link, visible, status) in enumerate(cases):
        name, address, url = ref(i, 'document_title'), ref(i, 'text'), ref(i, 'url')
        shown.extend([name, address])
        if visible:
            shown.append({'opened_source_evidence_ref': url})
        claims = [{'id': 'where', 'publication_status': 'supported', 'statement': docs[i]['text'],
                   'evidence': {'evidence_ref': address}}]
        if status != 'missing':
            claims.append({'id': 'condition', 'publication_status': status,
                           'statement': f'北店{i} 対応', 'evidence': {'evidence_ref': guide}})
        if link:
            claims.append({'id': 'link', 'publication_status': 'supported', 'evidence': {'evidence_ref': url}})
        items.append({'outcome': 'x', 'title': {'evidence_ref': name}, 'fields': claims})
    pub.admit(shown)
    if reverse:
        items.reverse()
    result = _project_itemized_research(items, outcomes, {'r': read}, publication=pub)
    assert len(result) == len(cases)
    answer = render_research_items(tuple(item.presentation for item in result))
    named = {(g['subject'], g['field']) for g in _missing_itemized_search_plan(result, outcomes) if g['subject']}
    for i, (link, visible, status) in enumerate(cases):
        doc = docs[i]
        item = next(x for x in result if x.presentation.title == doc['document_title'])
        assert doc['text'] in answer and doc['url'] in answer
        assert item.eligible == (status == 'supported')
        assert (item.presentation.title, 'where') not in named
        assert ((item.presentation.title, 'link') in named) == (require_link and not (link and visible))
        assert ((item.presentation.title, 'condition') in named) == (status != 'supported')


@settings(max_examples=48, deadline=None)
@given(st.sampled_from(['Article', 'NewsArticle', 'BlogPosting']),
       st.sampled_from(['https://schema.org', 'http://schema.org']),
       st.sampled_from(['比較', 'مقارنة', 'Comparaison']), st.booleans(), st.booleans())
def test_article_metadata_cannot_nominate_a_guide_as_a_pick(kind, context, name, reverse, anchored):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence
    from nullion.retained_work_context import displayed_page_candidate

    url = 'https://publisher.test/guide'
    entities = [{'@id': '#webpage', '@type': 'WebPage', 'url': url},
                {'@id': '#post', '@type': kind, 'name': name,
                 'mainEntityOfPage': {'@id': '#webpage' if anchored else url}}]
    if reverse:
        entities.reverse()
    payload = json.dumps({'@context': context, '@graph': entities})
    fields, _, subject, role, _ = captured_page_evidence(
        [f'<script type="application/ld+json">{payload}</script>'], url)
    assert role == 'publisher_article' and subject is None
    assert not any(field['label'] == 'Name' for field in fields)
    assert not displayed_page_candidate({role: True, 'title': name, 'title_evidence_ref': 'E0000000000000001'})


@settings(max_examples=128, deadline=None)
@given(st.permutations(range(2)), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(['missing', 'foreign_sku', 'shared_model', 'wrong_model', 'other_model', 'same_sku', 'same_gtin',
                        'only_proof_sku', 'other_gtin', 'same_subject', 'duplicate_name']))
def test_unselected_variant_cannot_supply_a_fact(order, quoted, include_variant, required, mode):
    docs = [{'url': f'https://shop.test/{i}', 'document_title': f'機種 {i}', 'text': f'{i+1} kg'}
            for i in range(2)]
    if mode == 'duplicate_name':
        docs[1]['document_title'] = docs[0]['document_title']
    if mode == 'same_subject':
        for d in docs:
            d['captured_subject_id'] = 'https://shop.test/#one'
    if mode in ('foreign_sku', 'same_gtin'):
        docs[1]['url'] = 'https://other.test/one'
    if mode not in ('missing', 'same_subject'):
        for i, d in enumerate(docs):
            if mode == 'only_proof_sku' and not i:
                continue
            d['structured_metadata'] = [{'label': 'SKU', 'value': 'A'}]
            if mode in ('other_model', 'duplicate_name'):
                d['structured_metadata'].append({'label': 'Model', 'value': str(i)})
            if mode in ('same_gtin', 'other_gtin'):
                d['structured_metadata'].append({'label': 'GTIN', 'value':
                    '00012345600012' if not i or mode == 'same_gtin' else '00012345600029'})
    if mode in ('shared_model', 'wrong_model'):
        docs[0].update(document_title='機種 GX2020', structured_metadata=[{'label': 'SKU', 'value': '6171C002'}])
        docs[1].update(url='https://other.test/x', document_title='系列 GX2020' if mode == 'shared_model' else '系列 GX2021',
                       structured_metadata=[{'label': 'SKU', 'value': '12129240'}, {'label': 'Model', 'value': '6171C002'}])
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [docs[i] for i in order]})
    store = PublicationEvidence()
    titles = [register_field_reference(read, f'/documents/{order.index(i)}/document_title',
                                       d['document_title'], publication=store) for i, d in enumerate(docs)]
    passage = register_excerpt_reference(read, f'/documents/{order.index(1)}/text', 0, '2 kg', publication=store)
    store.admit([*titles, passage])
    claim = {'id': 'v', 'statement': '質量は2 kg。', 'publication_status': 'supported',
             'evidence': {'evidence_ref': passage, **({'quote': '2 kg'} if quoted else {})}}
    items = [{'outcome': 'x', 'title': {'evidence_ref': titles[0]}, 'fields': [claim]}]
    if include_variant:
        items.append({'outcome': 'x', 'title': {'evidence_ref': titles[1]}, 'fields': []})
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'v', 'kind': 'fact', 'label': '質量', 'presentation': 'synthesis', 'qualifies_item': required}]}
    rows = _project_itemized_research(items, {'x': {'itemized': plan}}, {'r': read}, publication=store)
    field, = rows[0].presentation.fields
    match = mode in ('same_subject', 'same_gtin', 'same_sku', 'shared_model')
    assert bool(field.value) == match
    assert field.source_url == (docs[1]['url'] if match else None)


@settings(max_examples=96, deadline=None)
@given(st.permutations(range(2)), st.sampled_from(['青空', 'Étoile', 'قمر', 'Αθήνα']),
       st.integers(1, 9999), st.booleans(), st.booleans(), st.booleans())
def test_directory_fact_keeps_its_own_citation(order, name, number, partial, shown, structured):
    address = f'{number} 通り'
    docs = [{'url': 'https://shop.test/', 'document_title': name, 'text': name,
             'captured_subject_id': 'https://shop.test/#organization'},
            {'url': 'https://directory.test/places/78', 'document_title': f'{name} — 本店',
             'text': address, 'structured_metadata': [{'label': 'Address', 'value': address}]}]
    if structured:
        docs[1]['captured_subject_id'] = 'https://directory.test/places/78#branch'
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [docs[i] for i in order]})
    store = PublicationEvidence()
    title = register_field_reference(read, f'/documents/{order.index(0)}/document_title', name, publication=store)
    proof = register_field_reference(read, f'/documents/{order.index(1)}/structured_metadata/0/value',
                                     address, publication=store)
    store.admit([title, proof] if shown else [title])
    claim = {'id': 'x', 'statement': address, 'publication_status': 'partial' if partial else 'supported',
             'evidence': {'evidence_ref': proof}}
    item = {'outcome': 'a', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'x', 'kind': 'fact', 'label': '住所', 'qualifies_item': True}]}
    row, = _project_itemized_research([item], {'a': {'itemized': plan}}, {'r': read}, publication=store)
    field, = row.presentation.fields
    assert field.statement == (address if shown else None)
    assert field.source_url == (docs[1]['url'] if shown else None)
    assert row.eligible == (shown and not partial)


@settings(max_examples=64, deadline=None)
@given(st.permutations(range(2)), st.integers(1, 999), st.booleans(), st.sampled_from(['青空', 'Étoile', 'قمر']))
def test_literal_inclusion_quote_cannot_cross_subjects(order, number, unrelated, name):
    table = f'作品\t列\n{name}\t{number}'
    quote = f'「{"別の展示" if unrelated else name}」が週間ランキングで{number}位になりました。'
    docs = [{'url': 'https://museum.test/list', 'table_text': table, 'text': table},
            {'url': 'https://chart.test/result', 'document_title': '週間ランキング', 'text': quote}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [docs[i] for i in order]})
    store = PublicationEvidence()
    title = register_excerpt_reference(read, f'/documents/{order.index(0)}/table_text', 0, table, publication=store)
    proof = register_excerpt_reference(read, f'/documents/{order.index(1)}/text', 0, quote, publication=store)
    store.admit([title, proof])
    claim = {'id': 'x', 'statement': f'{number}位です。', 'publication_status': 'supported',
             'evidence': {'evidence_ref': proof, 'quote': quote}}
    item = {'outcome': 'a', 'title': {'evidence_ref': title, 'quote': name}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'x', 'kind': 'fact', 'label': '順位', 'presentation': 'synthesis', 'qualifies_item': True}]}
    row, = _project_itemized_research([item], {'a': {'itemized': plan}}, {'r': read}, publication=store)
    assert row.eligible == (not unrelated)
    assert bool(row.presentation.fields[0].value) == (not unrelated)


@settings(max_examples=48, deadline=None)
@given(st.integers(2, 40), st.integers(2200, 5800), st.booleans(), st.sampled_from(['\n', '\r\n']))
def test_writer_table_citations_survive_compaction(count, budget, reverse, ending):
    import json
    from nullion.retained_work_context import research_document_context

    rows = [f'作品{i}\t会場{i}' for i in range(count)]
    table = ending.join(['展示\t場所', *(reversed(rows) if reverse else rows)])
    url = 'https://gallery.test/list'
    result = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'page_url': url, 'read_kind': 'text'}],
        'documents': [{'url': url, 'document_title': '展示一覧', 'text': table, 'table_text': table,
                       'table_headers': [{'offset': 0, 'columns': ['展示', '場所']}]}]})
    store = PublicationEvidence()
    message = research_document_context([result], lambda _: True, max_chars=budget,
        include_inspected_text=True, publication=store, prefer_table_records=True)
    text = message['content'][0]['text']
    assert len(text) <= budget
    window = json.loads(text.splitlines()[-2])[0]['documents'][0]['text_windows'][0]
    assert 'evidence_ref' not in window
    lines = window['value'].splitlines()
    assert len(lines) > 1
    for number, line in enumerate(lines[1:], 2):
        identity = window['row_refs_by_line'][str(number)]
        anchor, meta = store.read({'evidence_ref': identity}, {'r': result})
        assert anchor['value'] == line
        assert store.table_row(tuple(meta['scope'])) == dict(zip(['展示', '場所'], line.split('\t'), strict=True))


@settings(max_examples=24, deadline=None)
@given(st.integers(1, 1000), st.booleans())
def test_location_uses_publisher_name_and_address_together(number, reverse):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence
    from nullion.retained_work_context import research_document_context

    url = 'https://shop.test/'
    entity = {'@context': 'https://schema.org', '@type': 'Bakery', '@id': url + '#shop',
              'name': f'店舗{number}', 'url': url,
              'address': {'@type': 'PostalAddress', 'streetAddress': f'北通り{number}'}}
    fields, _, subject, _, _ = captured_page_evidence(
        ['<script type="application/ld+json">' + json.dumps(entity) + '</script>'], url)
    assert subject
    result = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'page_url': url, 'read_kind': 'text'}],
        'documents': [{'url': url, 'document_title': '南口店', 'text': '北通り', 'atomic_text_capture': True,
                       'structured_metadata': fields[::-1] if reverse else fields, 'captured_subject_id': subject}]})
    store = PublicationEvidence()
    message = research_document_context([result], lambda _: True, max_chars=4000,
        include_inspected_text=True, publication=store, prefer_table_records=True)
    doc = json.loads(message['content'][0]['text'].splitlines()[-2])[0]['documents'][0]
    assert doc['title'] == entity['name']
    fields = {field['label']: field for field in doc['structured_metadata']}
    assert doc['title_evidence_ref'] == fields['Name']['evidence_ref']
    assert fields['Address']['value'] == f'北通り{number}'


@settings(max_examples=40, deadline=None)
@given(st.integers(10, 900), st.booleans(), st.booleans(), st.booleans())
@example(number=10, other=False, comparison=True, reverse=False)
def test_product_attribute_row_belongs_only_to_its_captured_subject(number, other, comparison, reverse):
    from nullion.plugins.browser_plugin.browser_reads import _captured_table

    header = '<th scope="row">重量</th>' if not comparison else '<td>別機種</td>'
    table = _captured_table(f'<table><tr>{header}<td>{number} kg</td></tr></table>')
    docs = [{'url': f'https://shop.test/{i}', 'captured_subject_id': f'https://shop.test/{i}#sku',
             'atomic_text_capture': True, 'document_title': f'機種{i}', 'text': table['table_text'], **table} for i in range(2)]
    if reverse:
        docs.reverse()
    result = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(result, '/documents/0/document_title', docs[0]['document_title'], publication=store)
    ref = register_excerpt_reference(result, f'/documents/{int(other)}/table_text', 0, table['table_text'], publication=store)
    store.admit([title, ref])
    claim = {'id': 'v', 'statement': f'重量は{number} kg。', 'publication_status': 'supported',
             'evidence': {'evidence_ref': ref}}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [{'id': 'v', 'kind': 'fact', 'label': '仕様'}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': result}, publication=store)
    assert bool(row.presentation.fields[0].statement) == (not comparison and not other)


@settings(max_examples=36, deadline=None)
@given(st.integers(1, 1000), st.booleans(), st.booleans())
def test_directory_destination_does_not_own_independent_explanation(number, shown, reverse):
    name, detail = f'北店{number}', f'季節の菓子{number}種類'
    docs = [{'url': 'https://catalog.test/', 'text': name, 'section_records': [
                {'title': name, 'detail': '本店', 'url': 'https://catalog.test/entry'}]},
            {'url': 'https://maker.test/menu', 'document_title': '献立', 'text': detail}]
    if reverse:
        docs.reverse()
    result = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(result, f'/documents/{int(reverse)}/section_records/0/title',
                                     name, publication=store)
    ref = register_excerpt_reference(result, f'/documents/{int(not reverse)}/text', 0, detail, publication=store)
    store.admit([title, ref] if shown else [title])
    claim = {'id': 'v', 'statement': detail, 'publication_status': 'supported', 'evidence': {'evidence_ref': ref}}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'v', 'kind': 'fact', 'label': '特徴', 'presentation': 'synthesis'}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': result}, publication=store)
    field, = row.presentation.fields
    assert field.statement == (detail if shown else None)
    assert field.source_url == ('https://maker.test/menu' if shown else None)


@settings(max_examples=48, deadline=None)
@given(st.integers(100, 9999), st.sampled_from(['same', 'other', 'hidden', 'article']), st.booleans())
def test_directory_item_and_publisher_product_reference(number, mode, reverse):
    name = f'XY-{number}'
    heading = f'機種 XY-{number + (mode == "other")} 白色'
    url = 'https://maker.com/item'
    docs = [{'url': 'https://maker.com/index', 'text': name, 'section_records': [
                {'title': name, 'detail': '一覧', 'url': 'https://maker.com/summary'}]},
            {'url': url, 'document_title': heading, 'text': '販売中', 'atomic_text_capture': True,
             'captured_subject_id': url + '#product', 'publisher_article': mode == 'article',
             'structured_metadata': [{'label': 'Name', 'value': heading}, {'label': 'SKU', 'value': 'ABC'}]}]
    if reverse:
        docs.reverse()
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(read, f'/documents/{int(reverse)}/section_records/0/title', name, publication=store)
    ptr = f'/documents/{int(not reverse)}'
    owner = register_field_reference(read, ptr + '/structured_metadata/0/value', heading, publication=store)
    link = register_field_reference(read, ptr + '/url', url, publication=store)
    store.admit([title, {'opened_source_evidence_ref': link}, *([] if mode == 'hidden' else [owner])])
    claim = {'id': 'u', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'u', 'kind': 'source_link', 'label': '製品', 'link_authority': 'item_page'}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert row.presentation.fields[0].value == (url if mode == 'same' else None)


@settings(max_examples=48, deadline=None)
@given(st.sampled_from(['北の店', 'Καφέ', 'Été', 'سوق']), st.sampled_from(
    ['homepage', 'query', 'article', 'collection', 'unopened', 'different', 'product', 'interior']))
def test_open_graph_publisher_identity_is_limited_to_opened_homepages(name, mode):
    from nullion.html_source_reads import publisher_open_graph

    site = 'https://seller.test/' + {'query': '?q=1', 'interior': 'catalog'}.get(mode, '')
    site_name = name if mode != 'different' else name + ' II'
    markup = f'<html><head><meta property="og:site_name" content="{site_name}"></head></html>'
    _, publisher = publisher_open_graph(markup)
    docs = [{'url': 'https://directory.test/', 'text': name,
             'section_records': [{'title': name, 'detail': '資料'}]},
            {'url': site, 'atomic_text_capture': True, 'text': '資料', 'publisher_site_name': publisher,
             'publisher_collection': mode == 'collection', 'publisher_article': mode == 'article'}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/section_records/0/title', name, publication=store)
    link = register_field_reference(read, '/documents/1/url', site, publication=store)
    store.admit([title, link] if mode == 'unopened' else [title, {'opened_source_evidence_ref': link}])
    claim = {'id': 'u', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [{'id': 'u', 'kind': 'source_link',
            'label': '案内', 'link_authority': 'item_page' if mode == 'product' else 'publisher'}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert row.presentation.fields[0].value == (site if mode == 'homepage' else None)


@settings(max_examples=32, deadline=None)
@given(st.sampled_from(['brand', 'directory', 'hidden', 'other', 'query', 'private', 'product', 'unopened', 'site', 'conflict']),
       st.sampled_from(['Casa Sol', 'Casa Azul']))
def test_publisher_shop_needs_both_visible_identity_and_public_domain(mode, name):
    domain = name.lower().replace(' ', '')
    host = {'directory': 'directory.com', 'private': domain + '.github.io'}.get(mode, 'www.' + domain + '.co.uk')
    site = f'https://{host}/tienda' + ('?q=1' if mode == 'query' else '')
    heading = 'Tienda — ' + ('Otra' if mode == 'other' else name)
    docs = [{'url': 'https://directory.test/', 'text': name,
             'section_records': [{'title': name, 'detail': '資料'}]},
            {'url': site, 'atomic_text_capture': True, 'text': '資料', 'document_title': heading,
             'publisher_site_name': {'site': name, 'conflict': 'Otro'}.get(mode)}]
    assert _publisher_shop_link(docs, name, mode) == (site if mode in {'site', 'brand'} else None)


def _publisher_shop_link(docs, name, mode):
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/section_records/0/title', name, publication=store)
    link = register_field_reference(read, '/documents/1/url', docs[1]['url'], publication=store)
    heading = register_field_reference(read, '/documents/1/document_title', docs[1]['document_title'], publication=store)
    store.admit([title, link if mode == 'unopened' else {'opened_source_evidence_ref': link},
                 *([] if mode == 'hidden' else [heading])])
    claim = {'id': 'u', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [{'id': 'u', 'kind': 'source_link',
            'label': '案内', 'link_authority': 'item_page' if mode == 'product' else 'publisher'}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    return row.presentation.fields[0].value


@settings(max_examples=32, deadline=None)
@given(st.sampled_from(['Casa Azul', 'Café Sur', 'Καφέ', '朝の店']), st.booleans(), st.booleans(), st.booleans())
def test_publisher_short_name_requires_a_fact_from_the_same_opened_page(brand, same, opened, article):
    name = brand + ' Centro'
    site = 'https://seller.test/'
    address = '桜町 123'
    docs = [{'url': 'https://listing.test/', 'text': name,
             'section_records': [{'title': name, 'detail': '資料'}]},
            {'url': site, 'text': address, 'atomic_text_capture': True, 'publisher_site_name': brand,
             'publisher_article': article, 'captured_subject_id': site + '#store'},
            {'url': site + 'other', 'text': address, 'atomic_text_capture': True}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/section_records/0/title', name, publication=store)
    link = register_field_reference(read, '/documents/1/url', site, publication=store)
    fact = register_excerpt_reference(read, f'/documents/{1 if same else 2}/text', 0, address, publication=store)
    store.admit([title, fact, {'opened_source_evidence_ref': link} if opened else link])
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'u', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}},
        {'id': 'v', 'publication_status': 'supported', 'statement': address, 'evidence': {'evidence_ref': fact}}]}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'u', 'kind': 'source_link', 'label': '案内', 'link_authority': 'publisher'},
        {'id': 'v', 'kind': 'fact', 'label': '所在地', 'presentation': 'synthesis'}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert row.presentation.fields[0].value == (site if same and opened and not article else None)


@settings(max_examples=36, deadline=None)
@given(st.integers(10, 999), st.booleans(), st.booleans(), st.booleans())
def test_captured_card_owns_adjacent_sale_evidence(number, reverse, crossed, shared):
    from nullion.plugins.browser_plugin.public_page_reads import ListingEntries, bind_listing_entries

    names = [f'品番 {number}', f'品番 {number}e']
    prices = ['販売中 ¥1200', '販売中 ¥1200' if shared else '販売中 ¥1800']
    links = [{'text': name, 'url': f'https://maker.test/{i}', 'listing_candidate': True,
              'listing_content_link': True} for i, name in enumerate(names)]
    cards = {i: name + '\n' + prices[i] for i, name in enumerate(names)}
    body = '\n'.join(reversed(list(cards.values())) if reverse else cards.values())
    doc = {'url': 'https://maker.test/', 'text': body, 'links': links, 'atomic_text_capture': True}
    entries = ListingEntries(items=[{'source_index': i, 'detail': None} for i in range(2)])
    bind_listing_entries(doc, entries, cards)
    quote = prices[int(crossed)]
    field = project([doc], ('/documents/0/links/0/text', names[0]), ('/documents/0/text', body), quote)
    assert field.value == (None if crossed and not shared else prices[0])


@given(reverse=st.booleans(), visible=st.booleans(), opened=st.booleans(),
       origin=st.sampled_from(['guide', 'other']), collision=st.booleans())
def test_shared_directory_only_extends_a_visible_unique_landing(reverse, visible, opened, origin, collision):
    guide = 'https://guide.test/shops'
    target = f'https://{origin}.test/shop'
    rows = [{'title': '東店', 'url': target, 'source_page_url': guide},
            {'title': '西店', 'url': target if collision else 'https://guide.test/west', 'source_page_url': guide}]
    if reverse:
        rows.reverse()
    listing = ToolResult('a', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'items': rows,
        'pages': [{'page_url': guide, 'status': 'completed', 'read_kind': 'items', 'atomic_item_capture': True}]})
    detail = ToolResult('b', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'url': target, 'text': '営業案内'}],
        'pages': [{'status': 'completed', 'page_url': target, 'requested_url': target, 'read_kind': 'text'}]})
    store = PublicationEvidence()
    refs = [register_field_reference(listing, f'/items/{i}/title', row['title'], publication=store)
            for i, row in enumerate(rows)]
    store.admit(refs if visible else [])
    plan = {'item_sources': [{'title': row['title'], 'urls': [guide]} for row in rows],
            'fields': [{'link_authority': 'item_page'}]}
    index = store.linked_assignments(plan, {'a': listing, **({'b': detail} if opened else {})})
    expected = visible and opened and origin == 'guide' and not collision
    assert bool(index.owner(target, '東店', page=True)) == expected
    assert index.owner(target, '西店', page=True) is None
    assert all(entry['urls'] == [guide] for entry in plan['item_sources'])


@given(count=st.integers(1, 12), reverse=st.booleans(), budget=st.sampled_from([1600, 3200, 9000]))
@example(count=12, reverse=True, budget=9000)
@settings(deadline=None)
def test_listing_fields_stay_with_their_native_record(count, reverse, budget):
    import json
    from nullion.retained_work_context import _compact_browser_listings

    guide = 'https://guide.test/店'
    rows = [{'title': f'店 {i}', 'url': f'https://guide.test/{i}', 'source_page_url': guide,
             'price_text': f'¥{300+i}', 'date_time': f'{i+1}時', 'venue': f'会場 {i}',
             'compact_text': '詳しいご案内。' * 300} for i in range(count)]
    if reverse:
        rows.reverse()
    result = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'items': rows,
        'pages': [{'status': 'completed', 'page_url': guide, 'read_kind': 'items', 'atomic_item_capture': True}]})
    store = PublicationEvidence()
    packet = _compact_browser_listings(result, budget, publication=store)
    assert len(json.dumps(packet, ensure_ascii=False)) <= budget
    store.admit(packet)
    for i, item in enumerate(packet['listing_headlines']):
        if budget >= 3000 * count:
            assert item['excerpt_evidence_ref'] and len(item['listing_excerpt']) <= 1500
        for field in ('price_text', 'date_time', 'venue'):
            ref, meta = store.read({'evidence_ref': item[field + '_evidence_ref']}, {'r': result})
            assert ref['value'] == rows[i][field] == item[field]
            assert meta['scope'][2] == f'/items/{i}'


@settings(deadline=None)
@given(shown=st.booleans(), collision=st.booleans(), collection=st.booleans(), redirected=st.booleans())
def test_direct_link_uses_its_displayed_landing_independent_of_writer_id(shown, collision, collection, redirected):
    guide, page = 'https://GUIDE.test:443/案内', 'https://guide.test/店'
    items = [{'title': title, 'url': page, 'source_page_url': guide}
             for title in (['東', '西'] if collision else ['東'])]
    for shape in ('items', 'links', 'section_records'):
        _check_displayed_landing(guide, page, items, shown, collision, collection, redirected, shape)


def _check_displayed_landing(guide, page, items, shown, collision, collection, redirected, shape):
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'items': items,
        'documents': [{'url': page, 'text': '案内', 'publisher_collection': collection}],
        'pages': [{'status': 'completed', 'read_kind': 'items', 'page_url': guide, 'atomic_item_capture': True},
                  {'status': 'completed', 'read_kind': 'text', 'page_url': page,
                   'requested_url': page + '/other' if redirected else page}]})
    field = 'text' if shape == 'links' else 'title'
    prefix = '/items'
    if shape != 'items':
        read.output.pop('items')
        read.output['pages'][0].update(read_kind='text', requested_url=guide)
        read.output['documents'].append({'url': guide, 'atomic_text_capture': True, shape: [
            {field: row['title'], 'url': page, 'listing_content_link': True} for row in items]})
        prefix = '/documents/1/' + shape
    store = PublicationEvidence()
    titles = [register_field_reference(read, f'{prefix}/{i}/{field}', item['title'], publication=store)
              for i, item in enumerate(items)]
    url = register_field_reference(read, '/documents/0/url', page, publication=store)
    store.admit(titles, {'opened_source_evidence_ref': url} if shown else {})
    plan = {'fields': [{'id': 'link', 'kind': 'source_link', 'label': '案内', 'link_authority': 'item_page'}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': titles[0]}, 'fields': [
        {'id': 'link', 'publication_status': 'supported', 'evidence': {'evidence_ref': 'E0000000000000000'}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    direct = shown and not (collision or collection or redirected)
    assert result.presentation.fields[0].value == (page if direct else None)
    assert result.field_evidence.get('link') == (store.read({'evidence_ref': url}, {'r': read})[0] if direct else None)
    item['fields'][0]['publication_status'] = 'contradicted'
    changed, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert not changed.presentation.fields[0].value and not changed.field_evidence


@settings(deadline=None)
@given(number=st.integers(10, 9999), mode=st.sampled_from(['shared', 'variant', 'hidden', 'sibling', 'field', 'other_body']))
def test_directory_subject_can_cite_an_opened_manual_without_reassigning_other_models(number, mode):
    name = f'AX-{number}'
    heading = f'説明書 BX-11 / {name}' + ('e' if mode == 'variant' else '')
    body = ('BX-11 ' if mode == 'other_body' else '') + '用紙の両面を自動で印刷できます。'
    docs = [{'url': 'https://shop.example.org/list', 'text': name, 'section_records': [
                {'title': name, 'detail': '商品', 'url': 'https://shop.example.org/product'}]},
            {'url': 'https://support.example.org/guide', 'document_title': heading,
             'atomic_text_capture': True, 'text': body, 'section_records': [
                 {'title': '印刷', 'detail': body, 'page_section': True}]}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/section_records/0/title', name, publication=store)
    manual = register_field_reference(read, '/documents/1/document_title', heading, publication=store)
    pointer = '/documents/1/section_records/0/detail' if mode == 'field' else '/documents/1/text'
    fact = register_field_reference(read, pointer, body, publication=store)
    store.admit([title, fact] if mode == 'hidden' else [title, fact, manual])
    claim = {'id': 'v', 'publication_status': 'supported', 'statement': ('BX-11' if mode == 'sibling' else name) + ' 自動両面印刷',
             'evidence': {'evidence_ref': fact}}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'v', 'kind': 'fact', 'label': '印刷', 'qualifies_item': True}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert result.eligible == (mode in {'shared', 'field'})


@example(True, False, 'article', 10)
@given(st.booleans(), st.booleans(), st.sampled_from(['article', 'collection', 'card', 'link', 'nonatomic']),
       st.integers(10, 9999))
def test_article_section_belongs_only_to_its_selected_story(articles, other, case, value):
    detail = f'気温は{value}度。'
    section = {'title': '概要', 'detail': detail, 'page_section': case != 'card'}
    if case == 'link':
        section['url'] = 'https://news.test/related'
    docs = [{'url': f'https://news.test/{i}', 'document_title': f'記事{i}',
             'publisher_article': True, 'publisher_collection': case == 'collection',
             'atomic_text_capture': case != 'nonatomic', 'section_records': [section]} for i in range(2)]
    field = project(docs, ('/documents/0/document_title', '記事0'),
                    (f'/documents/{int(other)}/section_records/0/detail', detail), detail, articles=articles)
    assert field.value == (detail if articles and not other and case == 'article' else None)


@settings(deadline=None)
@given(st.sampled_from(['北の展示', 'École 22', 'معرض']), st.sampled_from(
    ['direct', 'other', 'collection', 'redirect', 'missing', 'navigation']), st.booleans())
@example('北の展示', 'direct', True)
def test_external_listing_receives_only_its_opened_article_fact(name, mode, reverse):
    url = 'https://publisher.test/a'
    link = {'url': url, 'text': name, 'listing_content_link': mode != 'navigation'}
    listing = {'url': 'https://index.test/b', 'links': [link], 'text': name, 'atomic_text_capture': True}
    fact = '12月23日'
    article = {'url': url + ('/other' if mode == 'other' else ''), 'text': fact,
               'atomic_text_capture': True, 'document_title': name + ' — 案内',
               'publisher_article': True, 'publisher_collection': mode == 'collection'}
    docs = [article, listing] if reverse else [listing, article]
    field = project(docs, (f'/documents/{int(reverse)}/links/0/text', name),
                    (f'/documents/{int(not reverse)}/text', fact), fact,
                    navigation=mode)
    assert field.value == (fact if mode == 'direct' else None)


@settings(deadline=None)
@given(st.integers(100, 9999), st.sampled_from(
    ['exact', 'variant', 'different', 'hidden', 'partial', 'other_site', 'no_code', 'collection', 'sibling', 'ambiguous', 'external_card']))
def test_publisher_product_code_links_same_model_across_pages(number, mode):
    code = f'B{number}X'
    name = f'白紙 {number}'
    url = 'https://shop.test/specs' if mode != 'other_site' else 'https://directory.test/specs'
    docs = [{'url': 'https://shop.test/shop', 'document_title': name, 'atomic_text_capture': True,
             'text': '有' if mode == 'no_code' else code + ('A' if mode == 'partial' else '#B1')},
            {'url': url, 'document_title': name + (' Plus' if mode == 'variant' else ' | 地区'),
             'atomic_text_capture': True, 'publisher_collection': mode == 'collection',
             'structured_metadata': [{'label': 'SKU', 'value': code if mode != 'different' else 'Y100'}],
             'captured_subject_id': url, 'text': '両面'}]
    cards = [{'url': docs[0]['url'], 'source_page_url': 'https://shop.test/list', 'title': name,
              'compact_text': 'X200' if mode == 'sibling' else docs[0]['text']}]
    if mode == 'external_card':
        cards[0]['source_page_url'] = 'https://other.test/list'
    if mode == 'ambiguous':
        cards.append({**cards[0], 'compact_text': 'X200'})
    result = project(docs, ('/documents/0/document_title', name), ('/documents/1/text', '両面'),
                     '両面', show_heading=mode != 'hidden', cards=cards)
    assert result.value == ('両面' if mode == 'exact' else None)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['報道', 'Résumé', 'أخبار']),
       st.sampled_from(['publisher', 'item_page']), st.booleans())
def test_article_as_item_can_use_its_own_publisher_link(articles, collection, other, name, authority, supplied):
    docs = [{'url': f'https://news.test/{i}', 'document_title': f'{name} {i}', 'publisher_article': True,
             'publisher_collection': collection, 'atomic_text_capture': True} for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs,
        'pages': [{'page_url': d['url'], 'read_kind': 'text', 'status': 'completed'} for d in docs]})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', docs[0]['document_title'], publication=store)
    url = register_field_reference(read, f'/documents/{int(other)}/url', docs[int(other)]['url'], publication=store)
    store.admit(title, {'opened_source_evidence_ref': url})
    plan = {'articles_as_items': articles, 'one_item_per_explicit_url': supplied, 'fields': [
        {'id': 'u', 'kind': 'source_link', 'label': name, 'link_authority': authority}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'u', 'publication_status': 'supported', 'evidence': {'evidence_ref': url}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    field = result.presentation.fields[0]
    expected = not other and (articles and not collection or supplied and authority == 'item_page')
    assert field.value == (docs[0]['url'] if expected else None)
    if expected:
        assert field.link_authority == 'supporting_source'


@settings(deadline=None, max_examples=64)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['absent', 'unknown', 'partial', 'other', 'hidden']))
def test_captured_article_link_requires_displayed_same_record(articles, collection, body, admitted, mode):
    docs = [{'url': f'https://news.test/{i}', 'document_title': f'報道 {i}', 'publisher_article': True,
             'text': '内容' if body else '', 'publisher_collection': collection, 'atomic_text_capture': True}
            for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs,
        'pages': [{'page_url': d['url'], 'read_kind': 'text', 'status': 'completed'} for d in docs]})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', docs[0]['document_title'], publication=store)
    urls = [register_field_reference(read, f'/documents/{i}/url', d['url'], publication=store)
            for i, d in enumerate(docs)]
    visible = urls[0 if admitted else 1:2 if mode != 'hidden' else 1]
    store.admit(title, *[{'opened_source_evidence_ref': url} for url in visible])
    plan = {'articles_as_items': articles, 'fields': [
        {'id': 'u', 'kind': 'source_link', 'label': '出典', 'link_authority': 'item_page'}]}
    fields = [] if mode == 'absent' else [{'id': 'u', 'publication_status': 'partial' if mode == 'partial' else 'supported',
        'evidence': {'evidence_ref': urls[1] if mode in ('other', 'hidden') else 'unknown'}}]
    result, = _project_itemized_research([{'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': fields}],
        {'x': {'itemized': plan}}, {'r': read}, publication=store)
    expected = articles and not collection and body and admitted and mode in ('absent', 'unknown')
    assert result.presentation.fields[0].value == (docs[0]['url'] if expected else None)


@settings(deadline=None, max_examples=16)
@given(st.integers(1, 60), st.sampled_from(["004", "NA", "長さ", "1,025"]), st.booleans())
def test_merged_headers_preserve_variant_values_and_late_rows(n, value, unsafe):
    from nullion.plugins.browser_plugin.browser_reads import _captured_table
    from nullion.research_evidence_nodes import displayed_table_rows

    span = 1000000 if unsafe else 2
    markup = ('<table><tr><th></th><th>欄</th><th>AX-1</th><th>AX-2</th></tr>' +
              '<tr><td>行</td><td>幅</td><td colspan="2">NA</td></tr>' * n +
              f'<tr><th rowspan="{span}">仕様</th><th>質量</th><td>20</td><td>{value}</td></tr>'
              '<tr><th>幅</th><td colspan="2">004</td></tr></table>')
    result = _captured_table(markup)
    if unsafe:
        assert not result
        return
    rows = list(displayed_table_rows(result, result["table_text"]))
    assert len(rows) == n + 2
    assert rows[-2][1]["AX-1"] == "20" and rows[-2][1]["AX-2"] == value
    assert list(rows[-1][1].values()) == ["仕様", "幅", "004", "004"]


@settings(deadline=None, max_examples=8)
@given(st.integers(60, 95), st.sampled_from(["Masse", "Weight", "Largeur"]))
def test_ranked_late_table_row_keeps_native_identity(n, term):
    import json
    from nullion.retained_work_context import research_document_context

    target = f"{term}\t022\t033"
    text = "Attribut\tAlpha\tBeta\n" + "A\t" + "X" * 95 + "\tZ\n"
    text += ("B\t" + "Y" * 95 + "\tZ\n") * n + target
    url = "https://gallery.test/list"
    result = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "page_url": url, "read_kind": "text"}],
        "documents": [{"url": url, "document_title": "展示一覧", "text": text, "table_text": text,
                       "table_headers": [{"offset": 0, "columns": ["Attribut", "Alpha", "Beta"]}]}]})
    store = PublicationEvidence()
    msg = research_document_context([result], lambda _: True, max_chars=3500, destination_focus_terms=(term,),
        include_inspected_text=True, publication=store, prefer_table_records=True)
    content = msg["content"][0]["text"]
    assert len(content) <= 3500
    windows = json.loads(content.splitlines()[-2])[0]["documents"][0]["text_windows"]
    window = next(w for w in windows if target in w["value"])
    ref = window["row_refs_by_line"]["1"]
    anchor, meta = store.read({"evidence_ref": ref}, {"r": result})
    assert anchor["offset"] == text.index(target)
    assert store.table_row(tuple(meta["scope"]))["Beta"] == "033"


@settings(deadline=None)
@given(st.sampled_from(["Product", "Article", "CollectionPage"]), st.booleans(),
       st.sampled_from(["機種 E40", "Cámara C20"]))
def test_social_card_does_not_override_a_page_bound_product(kind, same, name):
    import asyncio
    import json
    from nullion.plugins.browser_plugin.browser_reads import _structured_page_evidence

    url = "https://example.org/item"
    entity = {"@context": "https://schema.org", "@type": kind, "name": name,
              "url": url if same else url + "/elsewhere"}
    capture = {"url": url, "open_graph_markup": '<meta property="og:type" content="article">',
               "metadata_markup": ['<script type="application/ld+json">' + json.dumps(entity) + '</script>']}
    data = asyncio.run(_structured_page_evidence(capture, url))
    if same and kind == "Product":
        assert data["captured_subject_id"] == url and not data.get("publisher_article")
    else:
        assert data.get("publisher_article") or data.get("publisher_collection")


@settings(deadline=None)
@given(st.sampled_from(["東館", "جهاز", "Cámara"]), st.booleans(), st.booleans(),
       st.sampled_from(["資料", "site:catalog.test", "https://catalog.test/"]))
def test_named_fact_search_keeps_user_scope_but_not_guessed_domain(subject, planned, link, request_text):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _missing_itemized_search_plan
    from nullion.research_budget import ResearchBudget
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', 'Search', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                               5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    kind = 'source_link' if link else 'fact'
    item = _VerifiedResearchItem(ResearchItem(subject, 'https://catalog.test/a',
        (ResearchItemField('幅', kind, None),), ''), 'x', {}, prior_review(False), ('x', 'https://catalog.test/a', ()), requested_subject=subject)
    outcomes = {'x': {'kind': 'fact', 'required': True, 'status': 'pending', 'itemized': {
        'requested_subjects': [{'name': subject, 'evidence_name': subject}],
        'fields': [{'id': 'width', 'label': '幅', 'kind': kind, 'required': True}]}}}
    item = item.for_plan(outcomes["x"]["itemized"])
    gaps = _missing_itemized_search_plan([item], outcomes) if planned else ()
    target = {'gap_id': gaps[0]['gap_id']} if planned else {'outcome': 'x', 'field': 'width', 'subject': subject}
    query = f'site:catalog.test {subject} 333'
    decision = _decide_itemized_follow_up({'search_queries': [{'query': query, **target}]}, set(), outcomes,
        registry, ResearchBudget(), [], {'selected_tool_names': ['web_search']}, allow_search=True,
        verified_items=[item], presented_gaps=gaps, request=request_text)
    expected = f'{subject} 幅' if request_text == '資料' and not link else query
    call, targets = decision['selected']
    assert call['input'] == {'query': expected} and targets == {expected: item.search_gap_id('width')}


@settings(deadline=None)
@given(st.sampled_from(['Museo', '北館', 'متحف']), st.sampled_from(['valid', 'sibling', 'foreign', 'both', 'other', 'hidden']))
def test_named_section_fact_may_link_to_its_own_program(name, mode):
    detail = ('南館' if mode == 'sibling' else name) + ' 18:00'
    section = {'title': '南館' if mode == 'both' else '入館',
               'url': 'https://other.test/a' if mode == 'foreign' else 'https://museum.test/a', 'detail': detail}
    docs = [{'url': 'https://museum.test/' + str(i), 'document_title': name, 'atomic_text_capture': True,
             'section_records': [section]} for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main = register_field_reference(read, '/documents/0/document_title', name, publication=pub)
    proof = register_field_reference(read, f'/documents/{int(mode == "other")}/section_records/0/detail', detail, publication=pub)
    pub.admit([main] if mode == 'hidden' else [main, proof])
    plan = {'fields': [{'id': 'hours', 'label': '閉館', 'kind': 'fact'}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')]}
    item = {'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [
        {'id': 'hours', 'publication_status': 'supported', 'statement': '18:00', 'evidence': {'evidence_ref': proof}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert result.presentation.fields[0].value == ('18:00' if mode == 'valid' else None)


@settings(deadline=None)
@given(st.sampled_from(['Museo', '北館', 'متحف']), st.booleans(),
       st.sampled_from(['valid', 'foreign', 'sibling', 'other', 'hidden', 'no_parent', 'collection', 'card']))
def test_named_parent_can_cite_its_own_link_label(name, cite_title, mode):
    detail = '南館' if mode == 'sibling' else '中央駅'
    section = {'title': '別館' if mode == 'card' else detail,
               'url': 'https://other.test/a' if mode == 'foreign' else 'https://museum.test/a', 'detail': detail}
    docs = [{'url': 'https://museum.test/' + str(i), 'document_title': name, 'atomic_text_capture': True,
             'publisher_collection': mode == 'collection', 'section_records': [section]} for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main = register_field_reference(read, '/documents/0/document_title', name, publication=pub)
    key = 'title' if cite_title else 'detail'
    proof = register_field_reference(read, f'/documents/{int(mode == "other")}/section_records/0/{key}',
                                     section[key], publication=pub)
    pub.admit([main] if mode == 'hidden' else [main, proof])
    plan = {'fields': [{'id': 'hours', 'label': '閉館', 'kind': 'fact'}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')]}
    item = {'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [
        {'id': 'hours', 'publication_status': 'supported', 'statement': '中央駅', 'evidence': {'evidence_ref': proof}}]}
    if mode != 'no_parent':
        item['fields'][0]['source_title_ref'] = main
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    # The visible parent node is authoritative with or without a redundant title hint.
    assert result.presentation.fields[0].value == ('中央駅' if mode in ('valid', 'no_parent') else None)


@settings(deadline=None)
@given(st.sampled_from(['Museo', '北館', 'متحف']), st.sampled_from([
    'valid', 'sibling', 'ambiguous', 'collection', 'other', 'hidden', 'truncated', 'article', 'event', 'nonatomic'
]), st.booleans(), st.booleans())
def test_named_page_owns_unlinked_details(name, mode, explicit, marked):
    detail = '18:00'
    section = {'title': '南館' if mode == 'sibling' else '入館', 'detail': detail,
               'detail_truncated': mode == 'truncated', 'page_section': marked and mode != 'other'}
    docs = [{'url': 'https://museum.test/' + str(i), 'document_title': name,
             'atomic_text_capture': mode != 'nonatomic', 'publisher_collection': mode == 'collection',
             'publisher_article': mode == 'article', 'structured_event_records': [{}] if mode == 'event' else [],
             'section_records': [section]} for i in range(2)]
    if mode == 'ambiguous':
        docs[0]['primary_heading'] = '南館'
        docs[0]['headings'] = [{'level': 1, 'text': '南館'}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main = register_field_reference(read, '/documents/0/document_title', name, publication=pub)
    proof = register_field_reference(read, f'/documents/{int(mode == "other")}/section_records/0/detail', detail, publication=pub)
    visible = [main, proof]
    if mode == 'ambiguous':
        visible.append(register_field_reference(read, '/documents/0/primary_heading', '南館', publication=pub))
    pub.admit([main] if mode == 'hidden' else visible)
    plan = {'fields': [{'id': 'hours', 'label': '閉館', 'kind': 'fact'}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')]}
    item = {'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [
        {'id': 'hours', 'publication_status': 'supported', 'statement': '18:00', 'evidence': {'evidence_ref': proof}}]}
    if explicit:
        item['fields'][0]['source_title_ref'] = main
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert result.presentation.fields[0].value == ('18:00' if mode == 'valid' else None)


@settings(deadline=None)
@given(st.sampled_from(['北館', 'Cámara', 'متحف']), st.booleans(), st.booleans(), st.booleans())
def test_comparison_fact_batch_preserves_both_proposed_fields(name, planned, covered, restricted):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _missing_itemized_search_plan
    from nullion.research_budget import ResearchBudget
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', 'Search', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                               5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    names = [name, '南館']
    items = [_VerifiedResearchItem(ResearchItem(n, f'https://catalog.test/{i}',
        (ResearchItemField('幅', 'fact', '30' if i and covered else None),
         ResearchItemField('高さ', 'fact', None)), ''), 'x', {}, prior_review(False), ('x', f'https://catalog.test/{i}', ()), requested_subject=n) for i, n in enumerate(names)]
    outcomes = {'x': {'kind': 'fact', 'required': True, 'status': 'pending', 'itemized': {
        'requested_subjects': [{'name': n, 'evidence_name': n} for n in names],
        'fields': [{'id': k, 'label': label, 'kind': 'fact', 'required': True}
                   for k, label in [('width', '幅'), ('height', '高さ')]]}}}
    gaps = _missing_itemized_search_plan(items, outcomes)
    searches = [{'query': name + ' ' + g['evidence_needed'], **({'gap_id': g['gap_id']} if planned else
                 {'outcome': 'x', 'subject': name, 'field': g['field']})} for g in gaps if g['subject'] == name]
    decision = _decide_itemized_follow_up({'search_queries': searches}, set(), outcomes,
        registry, ResearchBudget(), [], {'selected_tool_names': ['web_search']}, allow_search=True,
        verified_items=items, presented_gaps=gaps if planned else (), request='site:catalog.test' if restricted else '資料')
    call, targets = decision['selected']
    assert call['input']['queries'] == [name + ' 幅', name + ' 高さ']
    assert [g['subject'] for g in decision['dispatched']] == [name, name]
    assert [g['field'] for g in decision['dispatched']] == ['width', 'height']
    assert list(targets.values()) == [g['gap_id'] for g in decision['dispatched']]


@settings(deadline=None)
@given(st.sampled_from(['東館', 'Museo', 'متحف']), st.sampled_from(['', '#faq', '/visit']), st.booleans())
def test_embedded_questions_do_not_own_the_page(name, identity, search):
    from nullion.plugins.browser_plugin.page_metadata import _captured_page_identity

    url = 'https://museum.test/visit'
    record = {'@context': 'https://schema.org', '@type': 'SearchResultsPage' if search else 'FAQPage',
              'mainEntity': [{'@type': 'Question', 'name': q} for q in (name, '南館')]}
    if identity:
        record['@id'] = identity
    assert _captured_page_identity([record], url)[1] == ('publisher_collection' if search or identity else None)


@settings(deadline=None)
@given(st.sampled_from(['東館', 'Museo', 'متحف']), st.sampled_from(
    ['valid', 'hidden', 'other', 'variant', 'collection', 'short_chunk', 'different_field']))
@example('Museo', 'short_chunk')
@example("東館", "variant")
def test_short_heading_requires_visible_full_title_on_same_landing(name, mode):
    title = name + ': 作品集'
    docs = [{'url': f'https://museum.test/{i}', 'document_title': name, 'atomic_text_capture': True,
             'publisher_collection': i == 1 and mode == 'collection', 'text': title + ('X' if mode == 'variant' else '')}
            for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    heading = register_field_reference(read, '/documents/1/document_title', name, publication=pub)
    dest = register_field_reference(read, '/documents/1/url', docs[1]['url'], publication=pub)
    idx = int(mode != 'other')
    if mode == 'short_chunk':
        body = register_excerpt_reference(read, '/documents/1/text', 0, name, publication=pub)
    elif mode == 'different_field':
        docs[1]['observed_text'] = name
        body = register_field_reference(read, '/documents/1/observed_text', name, publication=pub)
    else:
        body = register_field_reference(read, f'/documents/{idx}/text', docs[idx]['text'], publication=pub)
    pub.admit([heading] if mode == 'hidden' else [heading, body], {'opened_source_evidence_ref': dest})
    ref, metadata = pub.read({'evidence_ref': dest}, {'r': read})
    assert pub.owns_detail(metadata, [], title, heading, ref, {'r': read}) == (mode in {'valid', 'short_chunk'})


@settings(deadline=None)
@given(st.sampled_from(['Κάμερα', '北館', 'متحف']), st.booleans(), st.booleans())
@example("Κάμερα", False, True)
def test_comparison_title_rank_preserves_generic_pages(name, reverse, named):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _itemized_search_batch, _planned_itemized_fact_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                               5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    query = f'{name} A57'
    exact, other = 'https://a.test/1', 'https://b.test/2'
    results = [{'url': other, 'title': 'A570', 'snippet': query}, {'url': exact, 'title': 'A57'}]
    result = ToolResult('s', 'web_search', 'completed', {'result_kind': 'public_search_results', 'query': query,
        'results': results[::-1] if reverse else results})
    state = {'itemized_fact_search_id': 'f', 'itemized_fact_search_targets': {query: query},
             'invocation_metadata': {'s': {'tool_use_id': 'f'}}, 'tool_results': [result], 'tool_registry': registry}
    workflow = SimpleNamespace(outcomes={'x': {'required': True, 'status': 'pending',
        'itemized': {'requested_subjects': [{'name': query, 'evidence_name': 'A57'}]}}}) if named else object()
    with research_context():
        pages = _planned_itemized_fact_read(state, _itemized_search_batch(state, [result]), workflow=workflow)['input']['pages']
    assert {p['url'] for p in pages} == {exact, other}
    assert [page['url'] for page in pages] == [row['url'] for row in result.output['results']]


@given(st.sampled_from(['寸法', 'وزن', 'poids']), st.booleans(), st.permutations(['北館', '南館']))
def test_named_discovery_retains_requested_details(label, structured, order):
    from nullion.agent_turn.destinations import _initial_public_discovery_queries

    plan = {'minimum': 2, 'requested_subjects': [{'name': n, 'evidence_name': n} for n in order],
            'fields': [{'id': 'attribute', 'label': label, 'kind': 'fact', 'required': True}]}
    outcomes = {'compare': {'required': True, 'status': 'pending', 'itemized': plan}}
    queries = [n + ' ' + label for n in order]
    searches = [{'query': q, 'fields': ['attribute'], 'outcome': 'compare'} for q in queries] if structured else queries
    assert _initial_public_discovery_queries(searches, outcomes, request=label) == queries


@settings(deadline=None)
@given(st.sampled_from(['org', 'co.uk', 'github.io', 'museum.org']), st.booleans(), st.booleans())
def test_generated_suffix_is_not_a_publisher(site, restricted, listed):
    from nullion.research_ranking import discovery_query, discovery_arguments

    query = f'展覧会 site:{site} "東京 2026"'
    request = f'site:{site}' if restricted else '東京'
    expected = query if restricted or site == 'museum.org' else '展覧会 "東京 2026"'
    assert discovery_query(query, request, listed_items=listed) == (query if listed else expected)
    assert discovery_arguments({'queries': [query]}, request)['queries'] == [expected]


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(['item_page', 'publisher', 'supporting_source']),
       st.booleans(), st.booleans())
def test_writer_attaches_destination_title_only_to_its_item_url(reverse, listing, authority, crossed, explicit):
    from types import SimpleNamespace
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition

    urls = [f'E{i:016x}' for i in range(2)]
    titles = [f'E{i:016x}' for i in range(2, 4)]
    candidates = {titles[i]: {'evidence_ref': titles[i], 'opened_source_evidence_ref': urls[i],
        'page_title': ['東館', '西館'][i], 'listing_row': listing} for i in range(2)}
    outcomes = {'x': {'kind': 'fact', 'itemized': {'allow_alternative_items': True, 'fields': [
        {'id': 'page', 'label': '場所', 'kind': 'source_link', 'link_authority': authority}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    idx = int(reverse)

    def create(**options):
        item = {'outcome': 'x', 'title': {'evidence_ref': titles[1-idx]}, 'fields': {
            'page': {'status': 'supported', 'evidence': {'evidence_ref': urls[idx]}}}}
        if crossed and not listing and authority == 'item_page':
            item['fields']['page']['source_title_ref'] = titles[1-idx]
        elif explicit and not listing and authority == 'publisher':
            item['fields']['page']['source_title_ref'] = titles[idx]
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': definition['name'], 'input': {'items': [item]}}]}

    reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes,
                           candidates=candidates, opened_refs=urls)
    field, = reply['content'][0]['input']['items'][0]['fields']
    paired = not listing and (authority == 'item_page' or authority == 'publisher' and explicit)
    assert field.get('source_title_ref') == (titles[idx] if paired else None)


@settings(deadline=None)
@given(st.sampled_from(['資料', 'site:x.test', 'https://x.test/']), st.booleans(), st.booleans())
def test_comparison_discovery_keeps_explicit_scope(request, assigned, batch):
    from nullion.agent_turn.destinations import _unrestricted_comparison
    from nullion.research_ranking import discovery_arguments

    plan = {'requested_subjects': [{'name': '北', 'evidence_name': '北'}]}
    if assigned:
        plan['item_sources'] = [{'title': '北', 'urls': ['https://x.test/']}]
    query = 'site:x.test 北 寸法'
    args = {'queries': [query, '南 寸法']} if batch else {'query': query}
    result = discovery_arguments(args, request, named_comparison=_unrestricted_comparison([plan]))
    assert (result['queries'][0] if batch else result['query']) == (
        '北 寸法' if request == '資料' and not assigned else query)
    if batch:
        assert result['queries'][1] == '南 寸法'


@settings(deadline=None)
@given(st.sampled_from(['北の展示', 'Museo', 'معرض']), st.sampled_from(['own', 'foreign', 'other', 'hidden', 'collection', 'prefix', 'wrong_body', 'wrong_heading', 'variant']))
@example('Guggenheim Pop', 'prefix')
def test_linked_publisher_detail_requires_same_title_and_landing(name, mode):
    guide = 'https://museum.test/guide'
    dest = 'https://other.test/news' if mode == 'foreign' else 'https://museum.test/detail'
    heading = ('南の展示' if mode == 'other' else name) + ' - 展覧会'
    if mode in {'prefix', 'wrong_body', 'wrong_heading', 'variant'}:
        heading = '展示： ' + name + (' II' if mode == 'variant' else '')
    docs = [{'url': guide, 'text': name, 'links': [{'text': name, 'url': dest, 'listing_content_link': True}]},
            {'url': dest, 'document_title': heading, 'atomic_text_capture': True, 'publisher_article': True,
             'text': '別の名前' if mode == 'wrong_body' else name.upper(),
             'primary_heading': '別の名前' if mode == 'wrong_heading' else None,
             'publisher_collection': mode == 'collection'}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url'],
                                     'requested_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    label = register_field_reference(read, '/documents/0/links/0/text', name, publication=pub)
    title = register_field_reference(read, '/documents/1/document_title', heading, publication=pub)
    link = register_field_reference(read, '/documents/1/url', dest, publication=pub)
    pub.admit([label] if mode == 'hidden' else [label, title], {'opened_source_evidence_ref': link})
    plan = {'fields': [{'id': 'page', 'label': '展示', 'kind': 'source_link', 'link_authority': 'item_page'}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': label}, 'fields': [
        {'id': 'page', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert result.presentation.fields[0].value == (dest if mode in {'own', 'prefix'} else None)

    # A missing writer citation must not erase the same captured destination.
    result, = _project_itemized_research([{**item, 'fields': []}], {'x': {'itemized': plan}},
                                         {'r': read}, publication=pub)
    assert result.presentation.fields[0].value == (dest if mode in {'own', 'prefix'} else None)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(['確認', 'Abrir', 'افتح']))
def test_page_reads_distinguish_direct_and_verified_navigation(follow, invalid, label):
    from jsonschema import Draft202012Validator
    from pydantic import ValidationError
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, page_read_batch_schema

    direct = {'url': 'https://example.test/a', 'read_kind': 'text'}
    page = {**direct, 'url': 'https://example.test/b'}
    if follow:
        page.update(follow_link_text=label, retain_link_source={
            'selector': 'main', 'row_selector': 'li', 'context': [{'selector': 'h1', 'text': label}],
            'fields': {'title': 'h2'}})
    if invalid:
        page['retain_link_source'] = True
    batch = {'independent_pages': True, 'pages': [direct, page]}
    assert Draft202012Validator(page_read_batch_schema()).is_valid(batch) == (not (invalid and follow))
    try:
        parsed = PageReadBatch.model_validate(batch)
    except ValidationError as exc:
        assert invalid and follow and exc.errors()[0]['loc'] == ('pages', 1, 'retain_link_source')
    else:
        assert not (invalid and follow)
        assert (parsed.pages[1].retain_link_source is not None) == follow


@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['確認', 'Abrir', 'افتح']))
def test_direct_read_retains_its_own_source_without_selector_flags(flag, follow, query, label):
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    from pydantic import ValidationError

    page = {'url': 'https://example.test/a', 'retain_link_source': flag}
    if follow:
        page['follow_link_text'] = label
    if query:
        page['research_query'] = label
        page['read_kind'] = 'items'
    from jsonschema import Draft202012Validator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    assert Draft202012Validator(page_read_batch_schema()).is_valid({'pages': [page]}) == (not (flag and follow))
    try:
        read = PageReadBatch.model_validate({'pages': [page]}).pages[0]
    except ValidationError as exc:
        assert follow and flag and exc.errors()[0]['loc'] == ('pages', 0, 'retain_link_source')
    else:
        assert not (follow and flag)
        assert read.url == page['url'] and read.follow_link_text == page.get('follow_link_text')
        assert read.retain_link_source is None and 'research_query' not in read.model_fields_set
    assert page['retain_link_source'] is flag


@settings(deadline=None, max_examples=50)
@given(st.sampled_from(['東館', 'Museo', 'متحف']), st.integers(1, 999),
       st.sampled_from(['implicit', 'explicit', 'column', 'sibling', 'plain', 'partial', 'hidden', 'collection']))
@example(name='東館', number=560, mode='implicit')
def test_named_parent_owns_only_complete_attribute_rows(name, number, mode):
    from nullion.plugins.browser_plugin.browser_reads import _captured_table

    header = {'explicit': '<th scope="row">重量</th>', 'column': '<th scope="col">重量</th>',
              'sibling': '<th>南館</th>', 'plain': '<td>重量</td>'}.get(mode, '<th>重量</th>')
    detail = f'{number} g'
    table = _captured_table(f'<table><tr><th>色</th><td>青</td></tr><tr>{header}<td>{detail}</td></tr></table>')
    doc = dict(table, url='https://catalog.test/a', atomic_text_capture=True, document_title=name,
               publisher_collection=mode == 'collection')
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [doc], 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': doc['url']}]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', name, publication=pub)
    text = table['table_text']
    row = detail if mode == 'partial' else text.splitlines()[-1]
    ref = register_excerpt_reference(read, '/documents/0/table_text', text.index(row), row, publication=pub)
    pub.admit([title] if mode == 'hidden' else [title, ref])
    plan = {'fields': [{'id': 'v', 'label': '重量', 'kind': 'fact'}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')]}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'v', 'publication_status': 'supported', 'statement': detail, 'source_title_ref': title,
         'evidence': {'evidence_ref': ref, 'quote': detail}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert result.presentation.fields[0].value == (detail if mode in ('implicit', 'explicit') else None)


@settings(deadline=None, max_examples=48)
@given(st.sampled_from(['東館', 'Galería', 'متحف']), st.booleans(),
       st.sampled_from(['own', 'item_hint', 'auto', 'hidden', 'conflict', 'wrong_hint', 'missing', 'wrong_product']))
def test_named_fact_resolves_the_displayed_parent(name, section, mode):
    detail = '18:30'
    docs = [{'url': f'https://museum.test/{i}', 'document_title': heading, 'atomic_text_capture': True,
             'text': detail, 'section_records': [{'title': '閉館', 'detail': detail, 'page_section': True}],
             'structured_metadata': [{'label': 'GTIN', 'value': str(i)}] if mode == 'wrong_product' else []}
            for i, heading in enumerate([name, '南館' if mode == 'conflict' else f'情報 | {name}', '南館'])]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    main, heading, sibling = [register_field_reference(read, f'/documents/{i}/document_title',
        d['document_title'], publication=pub) for i, d in enumerate(docs)]
    proof = (register_field_reference(read, '/documents/1/section_records/0/detail', detail, publication=pub)
             if section else register_excerpt_reference(read, '/documents/1/text', 0, detail, publication=pub))
    pub.admit([main, sibling, *([] if mode == 'hidden' else [heading]), *([] if mode == 'missing' else [proof])])
    plan = {'fields': [{'id': 'time', 'label': '閉館', 'kind': 'fact'}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in (name, '南館')]}
    hint = {'item_hint': main, 'wrong_hint': sibling}.get(mode, heading)
    item = {'outcome': 'x', 'title': {'evidence_ref': main}, 'fields': [
        {'id': 'time', 'publication_status': 'supported', 'statement': detail, 'source_title_ref': hint,
         'evidence': {'evidence_ref': proof}}]}
    if mode == 'auto':
        del item['fields'][0]['source_title_ref']
    diagnostics = {}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read},
                                          publication=pub, diagnostics=diagnostics)
    field, = result.presentation.fields
    if mode in ('own', 'item_hint', 'auto'):
        assert (field.value, field.source_url) == (detail, docs[1]['url'])
    else:
        assert field.value is None
        if mode != 'missing':
            assert diagnostics['rejected_bindings'][0]['reason']


@settings(deadline=None, max_examples=32)
@given(st.integers(1, 28), st.sampled_from(['single', 'aligned', 'wrong_range', 'partial', 'missing']))
def test_endpoint_is_separate_from_period_eligibility(day, mode):
    from nullion.request_outcomes import _project_captured_fact, _itemized_field_status
    from nullion.research_presentation import ResearchItemField

    value = f'2027-02-{day:02}'
    spec = {'id': 'end', 'label': '最終日', 'kind': 'fact', 'required': True,
            'date_window': {'start': '2026-11-15', 'end': '2026-12-04', 'match': 'overlap'}}
    bounds = {'aligned': f'2026-11-10 – {value}', 'wrong_range': '2026-11-10 – 2027-03-01'}.get(mode)
    field = _project_captured_fact(ResearchItemField('最終日', 'fact', None), spec,
        {'publication_status': 'partial' if mode == 'partial' else 'supported'},
        '' if mode == 'missing' else value, 'https://museum.test/', aligned_context=bounds)
    status = _itemized_field_status({'fields': [spec]}, [field])
    assert field.value == (None if mode in ('partial', 'missing') else value)
    assert field.date_unconfirmed == (mode in ('single', 'wrong_range'))
    assert status.complete == (mode == 'aligned')


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(['最終日', 'Cierre', 'إغلاق']))
def test_period_recovery_keeps_the_best_date_and_optional_facts(reverse, complete, label):
    from nullion.request_outcomes import _merge_itemized_item
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'd', 'kind': 'fact', 'label': label, 'required': True, 'date_window': {'match': 'overlap'}},
        {'id': 'url', 'kind': 'source_link', 'required': False}]}

    def item(day, pending):
        fields = (ResearchItemField(label, 'fact', day, date_unconfirmed=pending),
                  ResearchItemField('動画', 'source_link', None))
        return _VerifiedResearchItem(ResearchItem('北館', 'https://museum.test', fields, ''), 'x', {}, prior_review(False), ('x', 'https://museum.test', ()))

    from nullion.agent_turn.discovery import _itemized_research_advanced
    pending = item('2027-01-18', True)
    outcomes = {'x': {'required': True, 'status': 'pending', 'itemized': plan}}
    assert not _itemized_research_advanced([pending], [pending], outcomes)
    assert _itemized_research_advanced([pending], [item('2027-01-18', False)], outcomes)
    pair = [item('2027-01-18', True), item('2027-01-18' if complete else None, False)]
    merged = _merge_itemized_item(*(pair[::-1] if reverse else pair), {'itemized': plan})
    assert merged.presentation.fields[0].value == '2027-01-18'
    assert merged.field_status(plan).complete == complete
    assert [f['id'] for f in merged.field_status(plan).unanswered_fields] == ([] if complete else ['d'])


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(['Cierre', '閉館', 'إغلاق']), st.booleans(), st.booleans())
def test_cited_statement_uses_single_capture_reference(label, conflicting_hint, hidden):
    from nullion.llama_research_writer import _CitedStatement
    from nullion.request_outcomes import scope_properties

    assert 'source_title_ref' not in _CitedStatement.model_json_schema()['properties']
    assert 'item fields only' in scope_properties()['required_outcomes']['description']
    assert 'prohibitions' in scope_properties()['required_outcomes']['description']
    docs = [{'url': f'https://catalog.test/{i}', 'document_title': label, 'atomic_text_capture': True,
             'text': '18:30'} for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', label, publication=pub)
    other = register_field_reference(read, '/documents/1/document_title', label, publication=pub)
    proof = register_excerpt_reference(read, '/documents/0/text', 0, '18:30', publication=pub)
    pub.admit([title, other] if hidden else [title, other, proof])
    plan = {'fields': [{'id': 'time', 'label': label, 'kind': 'fact'}]}
    claim = {'id': 'time', 'publication_status': 'supported', 'statement': '18:30', 'evidence': {'evidence_ref': proof}}
    if conflicting_hint:
        claim['source_title_ref'] = other
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    assert row.presentation.fields[0].value == (None if hidden else '18:30')


@settings(deadline=None)
@given(st.permutations(range(3)), st.booleans(), st.booleans())
def test_product_and_embedded_video_main_entity_order(order, competing, other_page):
    from nullion.plugins.browser_plugin.page_metadata import _captured_page_identity

    page = 'https://example.org/item'
    records = [{'@type': 'ItemPage', '@id': page + '#page', 'url': page},
               {'@type': 'Product', 'name': '機種 Y100', 'url': page + '/other' if other_page else page,
                'mainEntityOfPage': {'@id': page + '#page'}},
               {'@type': 'Product' if competing else 'VideoObject', 'name': '別の映像',
                '@id': page + '#clip', 'url': page, 'mainEntityOfPage': {'@id': page + '#page'}}]
    owner, _, entity, _ = _captured_page_identity([{'@context': 'https://schema.org',
        '@graph': [records[i] for i in order]}], page)
    if not competing and not other_page:
        assert owner == page and entity['name'] == '機種 Y100'
    else:
        assert owner != page


@settings(deadline=None, max_examples=48)
@given(st.sampled_from(['現在開催中', 'En cours', 'معروض الآن']), st.integers(-3, 10),
       st.sampled_from(['current', 'no_clock', 'bad_clock', 'partial', 'bare', 'future', 'unmarked']))
def test_current_listing_requires_supported_context_and_request_day(label, delta, mode):
    from datetime import date, timedelta
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    today = date(2026, 12, 13)
    closing = (today + timedelta(days=delta)).isoformat()
    context = {'bare': closing, 'future': '2026-12-21 – 2026-12-31'}.get(mode, label + ' ' + closing)
    claim = {'publication_status': 'partial' if mode == 'partial' else 'supported',
             'source_form': 'prose' if mode == 'unmarked' else 'current_until'}
    start = today + timedelta(days=2)
    plan = {'date_window': {'match': 'overlap', 'start': start.isoformat(), 'end': '2026-12-20'}}
    result = _project_captured_fact(ResearchItemField(label, 'fact', None), plan, claim, closing,
        'https://museum.test', aligned_context=context,
        request_day={'bad_clock': 'x', 'no_clock': None}.get(mode, today.isoformat()))
    assert result.confirmed == (mode == 'current' and delta >= 2)
    if result.confirmed:
        assert result.value == closing


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['作品', 'Été', 'الفن']))
def test_gap_link_from_related_directory_is_discovery_only(same_site, heading, attempted, title):
    from nullion.agent_turn.discovery import _captured_item_gap_links
    site = 'https://museum.test' if same_site else 'https://elsewhere.test'
    source = 'https://museum.test/a'
    directory, target = site + '/b', site + '/c'
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': directory}],
        'documents': [{'url': directory, 'atomic_text_capture': True, 'text': title, 'links': [
            {'url': target, 'text': title, 'listing_content_link': True, 'listing_heading_link': heading}]}]})
    gaps = [{'outcome': 'x', 'source_url': source, 'gap_id': name, 'subject': '同名', 'captured_details': [{'value': detail}]}
            for name, detail in [('甲', title + ': 2026'), ('乙', '別館')]]
    sources, links = _captured_item_gap_links([read], {('x', source)}, set() if attempted else {target}, gaps=gaps)
    assert (target in links['甲']) == (same_site and heading and not attempted)
    assert not links['乙'] and source not in sources


@given(retained=st.booleans(), reused=st.booleans(), name=st.sampled_from(['資料', 'Été', 'كتاب']))
def test_observation_freshness_is_runtime_owned(retained, reused, name):
    from nullion.request_outcomes import _opened_current_research_urls, _reused_observation

    url = 'https://example.org/123'
    flags = {'_retained_observation': retained, '_native_reused_observation': reused}
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'text': name}],
        'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'}],
        **{key: not value for key, value in flags.items()},
    }, response_requirements=flags)
    assert _reused_observation(read) == (retained or reused)
    assert _opened_current_research_urls([read]) == (set() if retained or reused else {url})


@given(st.lists(st.text(alphabet='a/東京~é01', max_size=8), max_size=6))
@example(['documents', '0', 'links/0', '~1'])
def test_evidence_pointer_components_round_trip(keys):
    from jsonpointer import JsonPointer
    from nullion.request_outcomes import _source_parts, _browser_listing_link

    path = JsonPointer.from_parts(keys).path
    assert _source_parts(path) == keys
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection'})
    assert not _browser_listing_link(read, '/documents/0/links~10/url')
    assert not _browser_listing_link(read, '/documents/0/links/~3/url')
    assert _browser_listing_link(read, '/documents/0/links/0/url')


@settings(deadline=None)
@given(st.booleans(), st.one_of(st.none(), st.integers(-1, 3)), st.sampled_from(['店', 'كتب', 'étape']))
def test_writer_identity_schema_matches_adapter(has_title, retained, outcome):
    from jsonschema import Draft202012Validator
    from pydantic import ValidationError
    from nullion.llama_research_writer import _ITEM_ADAPTER, published_research_item_schema

    item = {'outcome': outcome, 'fields': []}
    if has_title:
        item['title'] = {'evidence_ref': 'E0123456789abcdef', 'quote': outcome}
    if retained is not None:
        item['retained_item'] = retained
    expected = has_title if retained is None else retained > 0 and not has_title
    assert Draft202012Validator(published_research_item_schema([outcome])).is_valid(item) == expected
    try:
        parsed = _ITEM_ADAPTER.validate_python(item, strict=True)
    except ValidationError:
        assert not expected
    else:
        assert expected and _ITEM_ADAPTER.dump_python(parsed, exclude_none=True) == item


@settings(deadline=None)
@given(st.sampled_from(['展示', 'Exposição', 'عرض']), st.sampled_from([
    'linked', 'campaign', 'wrong_subject', 'wrong_variant', 'unrelated', 'failed', 'unseen_title',
    'direct', 'direct_wrong_subject', 'direct_variant', 'direct_failed']))
def test_linked_listing_can_credit_its_own_opened_detail(name, mode):
    origin = 'https://guide.test/collection'
    listing = 'https://guide.test/entry'
    target = 'https://museum.test/detail?variant=1'
    url = target + ('&mc_cid=123' if mode == 'campaign' else '')
    href = target + ('&utm_source=guide' if mode == 'campaign' else '')
    heading = '別の展示' if mode in {'wrong_subject', 'direct_wrong_subject'} else name
    docs = [
        {'url': origin, 'links': [{'text': name, 'url': listing, 'listing_content_link': True}]},
        {'url': listing, 'links': [{'url': href, 'text': '詳細'}]},
        {'url': url, 'atomic_text_capture': True, 'observed_title': heading, 'observed_text': name},
    ]
    if mode == 'wrong_variant':
        docs[1]['links'][0]['url'] = 'https://museum.test/detail?variant=2'
    if mode == 'unrelated':
        docs[0]['links'].extend(docs[1].pop('links'))
    if mode.startswith('direct'):
        docs[0]['links'][0]['url'] = href if mode != 'direct_variant' else target + '9'
        del docs[1]
    detail = len(docs) - 1
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'documents': docs, 'result_kind': 'browser_page_collection', 'pages': [
            {'status': 'failed' if (mode == 'failed' and d['url'] == listing
                                    or mode == 'direct_failed' and d['url'] == url) else 'completed',
             'read_kind': 'text', 'page_url': d['url'], 'requested_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/links/0/text', name, publication=pub)
    shown = register_field_reference(read, f'/documents/{detail}/observed_title', heading, publication=pub)
    link = register_field_reference(read, f'/documents/{detail}/url', url, publication=pub)
    pub.admit([title] if mode == 'unseen_title' else [title, shown], {'opened_source_evidence_ref': link})
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'page', 'label': '場所', 'kind': 'source_link', 'link_authority': 'item_page'}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'page', 'source_title_ref': shown, 'publication_status': 'supported', 'evidence': {'evidence_ref': link}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=pub)
    page = result.presentation.fields[0]
    # A listing's own link stays visible when its page could not be opened.
    assert page.value == (url if mode in {'linked', 'campaign', 'direct', 'direct_failed'} else None)
    assert page.included_in_listing is (mode == 'direct_failed')


@settings(max_examples=25, deadline=None)
@example(date(2026, 12, 15), '5 – 7 pm', 'mercredi')
@given(st.dates(), st.sampled_from(['5 – 7 pm', '6:30 – 8 pm', '18:00', '19:30–21:00']),
       st.sampled_from(['', '2026-12-32', 'Dec. 23', '2026-12-26', 'invalid 123', 'duplicate', 'mercredi', 'WEDNESDAY',
                        'Wednesday:', '« mercredi »', 'miércoles:']))
def test_shared_schedule_never_borrows_another_day(day, clock, boundary):
    from nullion.research_dates import listing_schedule

    heading = f'{day}\n5 – 6 pm\n劇場 2\n北会館'
    if boundary:
        heading += '\n' + ('上映会' if boundary == 'duplicate' else boundary)
    schedule = listing_schedule(f'{heading}\n{clock}\n上映会', '上映会')
    expected = day if not boundary else date(2026, 12, 26) if boundary == '2026-12-26' else None
    assert schedule == ((expected, clock) if expected else None)


@given(st.sampled_from(['展示', 'Cinéma', 'منصة']), st.booleans(), st.booleans())
def test_service_filter_does_not_require_an_inferred_publisher_link(service, explicit, reverse):
    from nullion.request_outcomes import apply_scope

    fields = [{'id': 'f', 'label': '配信', 'role': 'required_for_inclusion', 'request_excerpt': service},
              {'id': 'l', 'kind': 'source_link', 'role': 'explicitly_requested_link' if explicit else 'optional_if_available', 'label': '公式',
               'link_authority': 'publisher', 'request_excerpt': '公式ページ' if explicit else service}]
    plan = {'allow_alternative_items': True, 'answer': {'id': 'a', 'label': '概要'},
            'fields': fields[::-1] if reverse else fields}
    scope = {'required_outcomes': [{'id': 'a', 'description': '作品', 'itemized': plan}]}
    saved = apply_scope({}, scope, [], user_message=service + (' 公式ページ' if explicit else ''))
    link = next(f for f in saved['a']['itemized']['fields'] if f['id'] == 'l')
    assert link['required'] == explicit
    assert not link.get('qualifies_item')
    if not explicit:
        assert link['lookup_request_excerpt'] == service


@given(st.booleans(), st.booleans(), st.booleans())
def test_replan_only_skips_an_unproductive_named_read(read, progressed, discovery):
    gaps = ({'subject': '劇場', 'outcome': 'x', 'gap_id': 'a'},)
    if discovery:
        gaps += ({'subject': None, 'outcome': 'x', 'gap_id': 'b'},)
    decision = _ItemizedPublicationDecision(gaps, (), progressed, False, True,
                                            {'itemized_fact_read_ids': ('r',) if read else ()})
    assert _itemized_replan_node({'publication': decision})['search_only'] == (
        read and not progressed and not discovery)


@given(st.integers(1, 10), st.integers(0, 59), st.sampled_from(['am', 'pm']), st.sampled_from([' – ', '—', ' - ']))
def test_schedule_clock_shares_meridiem_only_when_unambiguous(hour, minute, suffix, dash):
    from datetime import time
    from nullion.research_dates import listing_start

    assert listing_start(f'{hour}:{minute:02}{dash}{hour+1} {suffix}') == time(
        hour + 12 * (suffix == 'pm'), minute)
    assert listing_start(f'11{dash}1 {suffix}') is None
    assert listing_start(f'11{dash}25 {suffix}') is None


@settings(deadline=None)
@given(st.sampled_from(['朝の会', 'Encuentro', 'حفلة']), st.sampled_from(['browser_read_pages', 'browser_run_task']),
       st.sampled_from(['direct', 'redirect', 'followed', 'conflict', 'different', 'other-origin', 'hidden', 'partial',
                        'stale', 'not-owner', 'duplicate', 'conflicting-day', 'login', 'reused', 'reused-receipt', 'renamed']))
@example('朝の会', 'browser_read_pages', 'renamed')
@example('朝の会', 'browser_read_pages', 'reused')
@example('朝の会', 'browser_read_pages', 'reused-receipt')
def test_incoming_schedule_follows_displayed_landing_and_owner_only(name, reader, mode):
    page = 'https://events.test/list'
    link = 'https://events.test/show'
    target = {'different': link + '/other', 'redirect': link + '/actual', 'followed': link + '/final',
              'other-origin': 'https://elsewhere.test/item', 'login': 'https://events.test/login'}.get(mode, link)
    card = {'url': link, 'text': name, 'listing_content_link': True}
    source = {'url': page, 'atomic_text_capture': True, 'links': [card],
              'text': f'2026-12-15\n6:30 – 10 pm\n{name}'}
    if mode == 'duplicate':
        source['text'] += f'\n7 pm\n{name}'
    detail = {'url': target, 'atomic_text_capture': True, 'document_title': name + ' | 会場', 'text': '会場'}
    if mode in {'reused', 'renamed'}:
        detail['document_title'] = name + ' 第三回 | 会場'
    docs = [source, detail]
    pages = [{'status': 'completed', 'read_kind': 'text', 'requested_url': d['url'], 'page_url': d['url']} for d in docs]
    if mode == 'followed':
        pages[1]['followed_link'] = {'source_url': page, 'destination_url': link}
    elif mode != 'different':
        pages[1]['requested_url'] = link
    if mode == 'reused-receipt':
        pages[1]['reused_from'] = 'previous'
    if mode == 'conflict':
        docs.append({**detail, 'url': target + '/other'})
        pages.append({**pages[1], 'page_url': docs[-1]['url']})
    if mode in {'conflicting-day', 'reused'}:
        docs.append({**source, 'url': page + '/next', 'text': source['text'].replace('-15', '-16')})
        pages.append({**pages[0], 'requested_url': docs[-1]['url'], 'page_url': docs[-1]['url']})
    read = ToolResult('r', reader, 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs, 'pages': pages})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/1/document_title', detail['document_title'], publication=store)
    evidence = register_excerpt_reference(read, '/documents/0/links/0/text', 0,
                                          name[:1] if mode == 'partial' else name, publication=store)
    labels = [evidence] if mode != 'hidden' else []
    if mode in {'conflicting-day', 'reused'}:
        labels.append(register_field_reference(read, '/documents/2/links/0/text', name, publication=store))
    store.admit(title, labels)
    owner, _ = store.read({'evidence_ref': title}, {'r': read})
    if mode == 'stale':
        store.admit(title)
    result = store.item_schedules(owner, target, {'r': read}, detail=mode != 'not-owner')
    if mode in {'direct', 'redirect', 'followed', 'renamed'}:
        assert result[0][0].isoformat() == '2026-12-15T18:30:00'
        assert result[1] == (page, '2026-12-15 · 6:30 – 10 pm')
    else:
        assert result is None
    assert store.new_sources(store.displayed_ids) == set()
    assert store.new_sources(()) == ({target} if mode in {'hidden', 'stale'} else
                                      {target, page, page + '/next'} if mode in {'conflicting-day', 'reused'} else {target, page})


@settings(deadline=None)
@given(st.integers(100, 9999), st.sampled_from(['same', 'variant', 'another', 'multiple', 'hidden', 'unrelated',
                                              'h1', 'h1-truncated', 'h1-conflict', 'h1-wrong', 'h1-many']))
def test_product_attribute_table_follows_exact_publisher_code(number, mode):
    name, code = f'印刷 {number}', f'B{number}X'
    current = 'https://maker.test/product'
    url = 'https://maker.test/spec' if mode != 'unrelated' else 'https://another.test/spec'
    table = '見開き\t自動'
    docs = [{'url': current, 'document_title': name, 'atomic_text_capture': True, 'text': name},
            {'url': url, 'document_title': name + (' XL' if mode == 'variant' else ' | 詳細'),
             'atomic_text_capture': True, 'text': name, 'table_text': table,
             'structured_metadata': [{'label': 'SKU', 'value': code if mode != 'another' else code + 'Z'}],
             'table_headers': [{'offset': 0, 'columns': [], 'row_headers': True}]}]
    cards = [{'url': current, 'source_page_url': 'https://maker.test/list', 'title': name,
              'compact_text': f'{name} {code}#ZZ'}]
    if mode.startswith('h1'):
        docs[1].pop('structured_metadata')
        label = name if mode != 'h1-wrong' else '別品'
        docs[1]['headings'] = [{'level': 1, 'text': f'{label} ({code})'}]
        if mode == 'h1-conflict':
            docs[1]['headings'][0]['text'] += ' Z752K'
        if mode == 'h1-many':
            docs[1]['headings'].append({'level': 1, 'text': '別品'})
        docs[1]['heading_coverage'] = {'scope_found': True, 'truncated': mode == 'h1-truncated'}
    if mode == 'multiple':
        cards.append({**cards[0], 'compact_text': 'X998'})
    field = project(docs, ('/documents/0/document_title', name), ('/documents/1/table_text', table),
                    table, show_heading=mode != 'hidden', cards=cards)
    assert field.value == ('自動' if mode in ('same', 'h1') else None)


@given(st.sampled_from(['公開', 'Tienda', 'متجر']), st.booleans(), st.booleans())
def test_one_opened_item_link_supersedes_unchecked_listing_link(title, opened, supporting):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    url, listed = 'https://maker.test/item', 'https://maker.test/offer'
    field = ResearchItemField('頁', 'source_link', url if opened else None,
                              source_url=url, link_authority='supporting_source' if supporting else 'item_page')
    item = ResearchItem(title, url, (field,), '', listed_url=listed)
    text = render_research_items((item,))
    assert text.count(url) == 1
    assert (listed in text) is (supporting or not opened)


@given(st.sampled_from(['展示一', 'Taller', 'مقهى']), st.booleans(), st.booleans(), st.booleans())
def test_selected_detail_card_is_its_own_llamaindex_record(name, reverse, same, separate):
    url = 'https://gallery.test/rooms'
    first, other = {'title': name, 'price': '35 €'}, {'title': '別館', 'price': '86 €'}
    details = [first, other] if not reverse else [other, first]
    for index, detail in enumerate(details):
        detail.update(ok=True, source_page_url=url, record_scope='selected_root', selector=f'#slot-{index}')
    left, right = int(reverse), int(reverse if same else not reverse)

    def receipt(key, rows):
        return ToolResult(key, 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'details': rows,
            'pages': [{'status': 'completed', 'read_kind': 'detail', 'requested_url': url, 'page_url': url}
                      for _ in rows]})

    read = receipt('read', details)
    owner = receipt('later', details) if separate else read
    pub = PublicationEvidence()
    name_ref = register_field_reference(read, f'/details/{left}/title', name, publication=pub)
    register_field_reference(owner, f'/details/{right}/title', details[right]['title'], publication=pub)
    price = register_field_reference(owner, f'/details/{right}/price', details[right]['price'], publication=pub)
    plan = {'show': {'itemized': {'fields': [{'id': 'price', 'kind': 'fact', 'label': '価格'}]}}}
    row = {'outcome': 'show', 'title': {'evidence_ref': name_ref}, 'fields': [
        {'id': 'price', 'publication_status': 'supported', 'evidence': {'evidence_ref': price}}]}
    item, = _project_itemized_research([row], plan, {r.invocation_id: r for r in (read, owner)}, publication=pub)
    assert item.presentation.title == name
    assert item.presentation.fields[0].value == ('35 €' if same else None)


@given(st.sampled_from(['展示一', 'Taller', 'مقهى']), st.booleans())
def test_detail_and_atomic_page_for_one_item_can_supply_different_facts(name, root_first):
    url = 'https://gallery.test/work'
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'details': [{'source_page_url': url, 'title': name, 'record_scope': 'selected_root', 'price': '32 €'}],
        'documents': [{'url': url, 'atomic_text_capture': True, 'document_title': name, 'text': '火曜日'}],
        'pages': [{'status': 'completed', 'read_kind': kind, 'requested_url': url, 'page_url': url}
                  for kind in ['detail', 'text']]})
    pub = PublicationEvidence()
    path = '/details/0/title' if root_first else '/documents/0/document_title'
    subject = register_field_reference(read, path, name, publication=pub)
    cost = register_field_reference(read, '/details/0/price', '32 €', publication=pub)
    day = register_field_reference(read, '/documents/0/text', '火曜日', publication=pub)
    field_map = {'cost': cost, 'day': day}
    plan = {'show': {'itemized': {'fields': [{'id': k, 'kind': 'fact', 'label': k} for k in field_map]}}}
    row = {'outcome': 'show', 'title': {'evidence_ref': subject}, 'fields': [
        {'id': k, 'publication_status': 'supported', 'evidence': {'evidence_ref': v}} for k, v in field_map.items()]}
    item, = _project_itemized_research([row], plan, {'read': read}, publication=pub)
    assert [f.value for f in item.presentation.fields] == ['32 €', '火曜日']


@given(st.sampled_from(['北の光', 'Luz', 'ضياء']), st.booleans(), st.booleans())
def test_creative_work_creation_date_is_not_a_release_date(name, asks_creation, created):
    from nullion.plugins.browser_plugin.page_metadata import CREATION_DATE_LABEL

    url = 'https://gallery.test/work'
    day = '2026-12-12'
    doc = {'url': url, 'document_title': name, 'atomic_text_capture': True, 'text': '海の記録',
           'structured_metadata': [{'label': CREATION_DATE_LABEL if created else 'Publication date', 'value': day}]}
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [doc],
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', name, publication=pub)
    released = register_field_reference(read, '/documents/0/structured_metadata/0/value', day, publication=pub)
    desc = register_field_reference(read, '/documents/0/text', doc['text'], publication=pub)
    definition = {'id': 'when', 'kind': 'fact', 'label': '日時', 'order_by_date': 'newest_first'}
    if asks_creation:
        definition['date_property'] = 'dateCreated'
    outcome = {'x': {'itemized': {'fields': [{'id': 'about', 'kind': 'fact', 'label': '概要'}, definition]}}}
    row = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'about', 'evidence': {'evidence_ref': desc}},
        {'id': 'when', 'publication_status': 'supported', 'evidence': {'evidence_ref': released}}]}
    item, = _project_itemized_research([row], outcome, {'read': read}, publication=pub)
    assert item.presentation.fields[0].value == doc['text']
    assert item.presentation.fields[1].value == (day if created == asks_creation else None)


@given(st.sampled_from(['光', 'Luz', 'ضياء']), st.booleans())
def test_title_as_window_date_leaves_independent_facts_intact(name, reverse):
    url = 'https://gallery.test/work'
    doc = {'url': url, 'document_title': name, 'atomic_text_capture': True, 'text': '海の記録'}
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [doc],
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', name, publication=pub)
    desc = register_field_reference(read, '/documents/0/text', doc['text'], publication=pub)
    fields = [{'id': 'about', 'kind': 'fact', 'label': '概要'},
              {'id': 'when', 'kind': 'fact', 'label': '日時',
               'date_window': {'start': '2026-11-15', 'end': '2026-12-04', 'match': 'overlap'}}]
    claims = [{'id': 'about', 'evidence': {'evidence_ref': desc}},
              {'id': 'when', 'publication_status': 'supported', 'evidence': {'evidence_ref': title}}]
    row = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': claims[::-1] if reverse else claims}
    item, = _project_itemized_research([row], {'x': {'itemized': {'fields': fields}}},
                                       {'read': read}, publication=pub)
    assert [field.value for field in item.presentation.fields] == [doc['text'], None]


@settings(deadline=None, max_examples=30)
@example(date(2026, 12, 16), "09:00-11:00", 9)
@example(date(2026, 12, 16), "7pm-9pm", 19)
@given(st.dates(min_value=date(2024, 1, 1), max_value=date(2029, 12, 31)),
       st.sampled_from(("7pm – 9pm", "19:00–21:00", "7–9 pm")), st.just(19))
def test_date_and_interval_share_one_local_start(day, span, hour):
    from datetime import datetime, timedelta
    from nullion.research_dates import schedule_start

    stamp = datetime.combine(day, datetime.min.time()).replace(hour=hour)
    source = f"{day} {span}"
    assert schedule_start(source) == stamp
    assert schedule_start(source, calendar_day=day + timedelta(days=1)) is None
    assert schedule_start(f"{day}T09:00-11:00").utcoffset() == timedelta(hours=-11)


@settings(deadline=None, max_examples=14)
@given(st.integers(1, 28), st.sampled_from(("newest_first", "earliest_first")), st.sampled_from(("日期", "Dates", "تاريخ")))
def test_sorting_an_overlap_keeps_the_original_period(day, order, label):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    field = ResearchItemField(label, "fact", None)
    window = {"start": "2026-12-05", "end": "2026-12-09", "match": "overlap"}
    value = f"2026-11-{day:02} – 2027-01-08"
    shown = _project_captured_fact(field, {"date_window": window, "order_by_date": order},
                                  {"publication_status": "supported"}, value, "https://calendar.test/")
    assert shown.value == value and shown.source_day == date(2026, 11, day)


@settings(deadline=None, max_examples=25)
@given(st.sampled_from(("映画作品", "Histoires", "أفلام")), st.booleans(),
       st.sampled_from(("single", "other", "duplicate", "truncated", "link")))
def test_supplemental_table_on_another_page_needs_one_displayed_record(name, first, mode):
    title = name if mode != "other" else "Different"
    names = [title, name if mode == "duplicate" else "Second"]
    columns = ["作品", "順位"] if first else ["順位", "作品"]
    rows = [f"{v}\t{i}" if first else f"{i}\t{v}" for i, v in enumerate(names, 1)]
    body = "\n".join(["\t".join(columns), *rows])
    section = {"title": name, "detail": "Description of the item", "detail_truncated": mode == "truncated"}
    if mode == "link":
        section["url"] = "https://gallery.test/content"
    docs = [{"url": "https://gallery.test/a", "text": name, "section_records": [section]},
            {"url": "https://charts.test/b", "text": body, "publisher_article": True, "table_text": body,
             "table_headers": [{"offset": 0, "columns": columns}]}]
    result = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "pages": [{"read_kind": "text", "status": "completed", "page_url": d["url"]} for d in docs], "documents": docs})
    native = {"r": result}
    store = PublicationEvidence()
    title_key = register_field_reference(result, "/documents/0/section_records/0/title", name, publication=store)
    row_key = register_excerpt_reference(result, "/documents/1/table_text", body.index(rows[0]), rows[0], publication=store)
    store.admit([title_key, row_key])
    title_proof, info = store.read({"evidence_ref": title_key}, native)
    row_proof, data = store.read({"evidence_ref": row_key}, native)
    matched = store.unique_heading(name, (tuple(info["scope"]), title_proof),
        (tuple(data["scope"]), row_proof), native=native, named_row=True)
    assert matched is (mode == "single")


@settings(deadline=None)
@given(st.sampled_from(("原文", "Fuente", "مرجع")), st.booleans())
def test_writer_offers_translation_and_followup_without_rejecting_partial_layout(label, open_list):
    from types import SimpleNamespace
    from nullion.request_outcomes import research_answer_definition
    from nullion.llama_research_writer import _publication_tool_with_slots, _slot_adapter, _valid_publication_fields
    from nullion.research_presentation import RESEARCH_LABELS

    plan = {"allow_alternative_items": open_list, "minimum": 2,
            "fields": [{"id": "note", "kind": "fact", "label": label, "required": True}]}
    outcomes = {"items": {"itemized": plan, "kind": "fact", "required": True, "status": "pending"}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    offered = _publication_tool_with_slots(definition, {"items": _slot_adapter(("note",))}, {}, {}, outcomes)
    schema = offered["input_schema"]
    assert ("follow_up" in schema["required"]) == open_list
    assert "captions" not in schema["required"]
    assert set(schema["properties"]["captions"]["properties"]) == set(RESEARCH_LABELS)
    partial = {"captions": {"supporting": label, "related": None}, "opening": label, "follow_up": None}
    assert _valid_publication_fields(partial, definition["input_schema"]["properties"]) == {
        "captions": {"supporting": label}}


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(['国立館', 'قاعة الفنون', 'Sala de lectura']), st.booleans(),
       st.sampled_from(['2026-12-21', '2026-12-19']), st.booleans(), st.sampled_from(['columns','attributes','subject']))
@example('国立館', False, '2026-12-21', False, 'attributes')
@example('国立館', False, '2026-12-21', True, 'subject')
def test_opening_hours_keep_weekday_from_the_cited_row(name, reverse, day, quote_cell, layout):
    rows = ['Monday–Friday\t09:00–17:00', 'Saturday\t11:00–13:00']
    table = '\n'.join(reversed(rows) if reverse else rows)
    headers = {'row_headers': True, 'columns': []}
    if layout == 'columns':
        table = '曜日\t時間\n' + table
        headers = {'columns': ['曜日', '時間']}
    doc = {'url': 'https://museum.test/visit', 'document_title': name, 'atomic_text_capture': True, 'text': name,
           'table_text': table, 'table_headers': [{'offset': 0, **headers}]}
    if layout == 'subject':
        doc['captured_subject_id'] = doc['url'] + '#owner'
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [doc],
        'pages': [{'page_url': doc['url'], 'status': 'completed', 'read_kind': 'text'}]})
    store = PublicationEvidence()
    owner = register_field_reference(read, '/documents/0/document_title', name, publication=store)
    shown = rows[0] if layout == 'subject' else table
    hours = register_excerpt_reference(read, '/documents/0/table_text', table.index(shown), shown, publication=store)
    store.admit([owner, hours])
    item = {'outcome': 'x', 'title': {'evidence_ref': owner}, 'fields': [{
        'id': 'h', 'publication_status': 'supported', 'evidence': {
            'evidence_ref': hours, 'quote': '09:00–17:00' if quote_cell else rows[0]}}]}
    plan = {'x': {'itemized': {'fields': [{'id': 'h', 'kind': 'fact', 'label': '時間',
             'date_window': {'start': day, 'end': day, 'match': 'opening_hours'}}]}}}
    result, = _project_itemized_research([item], plan, {'r': read}, publication=store)
    field, = result.presentation.fields
    assert field.confirmed == (day == '2026-12-21')
    if field.confirmed:
        assert 'Monday' in field.value and '09:00' in field.value and '11:00' not in field.value


@settings(deadline=None, max_examples=24)
@given(st.booleans(), st.sampled_from(["次は？", "¿Ahora?", "ثم؟"]),
       st.sampled_from(["user_opt_out", "strict_format", None, "menu", "bad"]))
def test_writer_menu_contract_and_literal_capture(scheduled, question, form):
    from types import SimpleNamespace
    from jsonschema import Draft202012Validator
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition

    outcomes = {"a": {"kind": "fact", "itemized": {"allow_alternative_items": True,
        "fields": [{"id": "day", "kind": "fact", "order_by_date": "newest_first", "required": False}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    ref = "E1234567890abcdef"
    item = {"candidate_id": ref, "candidate_name": "桜", "fields": {}}
    menu = {"question": question, "options": ["甲", "乙"]} if form == "menu" else form

    def create(**options):
        props = options["tools"][0]["input_schema"]["properties"]
        assert ("follow_up" in props) is not scheduled
        if not scheduled:
            assert Draft202012Validator(props["follow_up"]).is_valid(menu) == (form in ("menu", "user_opt_out"))
        return {"content": [{"type": "tool_use", "name": tool["name"], "input": {"items": [item], "follow_up": menu}}]}

    metrics = {}
    reply = write_research(create, {"tools": [tool]}, tool, outcomes=outcomes, suggestions=not scheduled, diagnostics=metrics)
    result = reply["content"][0]["input"]
    assert result["items"][0]["title"] == {"evidence_ref": ref, "quote": "桜"}
    assert ("follow_up" in result) == (not scheduled and form in ("menu", "user_opt_out"))
    assert question not in str(metrics) and ref not in str(metrics)


@settings(deadline=None)
@given(st.sampled_from(["user_opt_out", "strict_format", None, [], {}, {"question": "?", "options": ["甲", "甲"]}]),
       st.booleans())
def test_writer_merges_only_actionable_menus_and_honors_suppression(other, reverse):
    from types import SimpleNamespace
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition

    outcomes = {"a": {"kind": "fact", "itemized": {"allow_alternative_items": True,
        "fields": [{"id": "x", "kind": "fact"}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    valid = {"question": "次は？", "options": ["甲", "乙"]}
    rows = [valid, other] if reverse else [other, valid]
    raw = {"content": [{"type": "tool_use", "name": tool["name"], "input": {"items": [], "follow_up": x}}
                       for x in rows]}
    reply = write_research(lambda **_: raw, {"tools": [tool]}, tool, outcomes=outcomes)
    block, = reply["content"]
    assert block["input"]["follow_up"] == (other if other == "user_opt_out" else valid)


@settings(deadline=None, max_examples=24)
@example("作品", False, "same", True)
@example("作品", False, "same", False)
@given(st.sampled_from(["作品", "Lumière", "المساء"]), st.booleans(), st.sampled_from(["same", "other", "duplicate", "other_column"]), st.booleans())
def test_ordering_date_binds_one_unique_displayed_table_record(title, reverse, mode, article):
    other = title if mode == "duplicate" else "Andere"
    target = title if mode != "other" else title + " Plus"
    day = "2026-12-15"
    data = [f"{day}\t{target}", f"2026-12-16\t{other}"]
    first = f"作品\t地域\n{title}\t東京\n別\t大阪"
    label = "地域" if mode == "other_column" else "作品"
    second = "\n".join([f"日付\t{label}", *(reversed(data) if reverse else data)])
    docs = [{"url": f"https://{i}.test/catalog", "table_text": body, "publisher_article": bool(i) and article,
             "table_headers": [{"offset": 0, "columns": body.splitlines()[0].split("\t")}]}
            for i, body in enumerate((first, second))]
    result = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "documents": docs, "pages": [{"page_url": d["url"], "read_kind": "text", "status": "completed"} for d in docs]})
    store = PublicationEvidence()
    left, right = [register_excerpt_reference(result, f"/documents/{i}/table_text", body.index(row), row, publication=store)
                   for i, (body, row) in enumerate(((first, first.splitlines()[1]), (second, data[0])))]
    store.admit([left, right])
    item = {"outcome": "x", "title": {"evidence_ref": left, "quote": title},
            "fields": [{"id": "day", "publication_status": "supported",
                        "evidence": {"evidence_ref": right, "quote": day}}]}
    plan = {"x": {"itemized": {"allow_alternative_items": True, "fields": [
        {"id": "day", "label": "日付", "kind": "fact", "required": False, "order_by_date": "newest_first"}]}}}
    record, = _project_itemized_research([item], plan, {"r": result}, publication=store)
    field, = record.presentation.fields
    assert field.source_day == (date.fromisoformat(day) if mode == "same" else None)


@settings(deadline=None, max_examples=32)
@given(st.sampled_from(('5 PM - 6 PM', '5:30 PM - 7:30 PM')), st.sampled_from((' ', '\n', '\n\n')),
       st.sampled_from(('supported', 'partial')), st.booleans())
def test_schedule_projection_keeps_interval_without_scalar_reparse(clock, space, status, outside):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    day = '2026-12-17' if outside else '2026-12-16'
    window = dict(start=day, end=day, match='schedule')
    value = 'Wednesday, December 16, 2026' + space + clock
    field = _project_captured_fact(ResearchItemField('開始', 'fact', None), {'date_window': window},
                                   {'publication_status': status}, value, 'https://show.test/')
    assert field.confirmed == (not outside and status == 'supported')
    if field.confirmed:
        assert field.occurrence == '2026-12-16T17:' + ('30' if ':' in clock else '00')


@settings(deadline=None)
@given(st.sampled_from(('演奏会', 'عرض', 'El concierto')),
       st.sampled_from(('shown', 'hidden', 'sibling', 'conflict', 'contradicted', 'outside')), st.booleans())
def test_schedule_node_is_bound_to_one_displayed_owning_page(title, mode, attribute):
    from nullion.plugins.browser_plugin.page_metadata import EVENT_DATE_LABEL

    stamp = '2026-12-16T22:30:00+00:00'
    docs = [{'url': f'https://show.test/{n}', 'document_title': title, 'text': '文化',
             'atomic_text_capture': True, 'structured_metadata': [{'label': EVENT_DATE_LABEL, 'value': stamp}]}
            for n in range(2)]
    if mode == 'conflict':
        docs[0]['structured_metadata'].append({'label': EVENT_DATE_LABEL, 'value': '2026-12-17T00:30:00Z'})
    key = "timestamps" if attribute else "structured_metadata"
    if attribute:
        for doc in docs:
            doc[key] = [{"property": "startDate", "value": row["value"]}
                        for row in doc.pop("structured_metadata")]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs,
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    heading = register_field_reference(read, '/documents/0/document_title', title, publication=pub)
    text = register_field_reference(read, '/documents/0/text', '文化', publication=pub)
    nodes = [register_field_reference(read, f'/documents/{i}/{key}/{j}/value',
                                      meta['value'], publication=pub)
             for i, d in enumerate(docs) for j, meta in enumerate(d[key])]
    pub.admit(heading, text, [] if mode == 'hidden' else nodes[-1:] if mode == 'sibling' else nodes)
    day = '2026-12-18' if mode == 'outside' else '2026-12-16'
    fields = [{'id': 'a', 'kind': 'fact', 'label': '概要'},
              {'id': 'b', 'kind': 'fact', 'label': '日時', 'required': False,
               'date_window': dict(start=day, end=day, match='schedule', start_time='17:00',
                                   end_time='19:00', timezone='America/New_York')}]
    if attribute:
        fields.append({'id': 'c', 'label': 'Lien', 'kind': 'source_link', 'link_authority': 'item_page',
                       'required': False})
    row = {'outcome': 'x', 'title': {'evidence_ref': heading}, 'fields': [
        {'id': 'a', 'publication_status': 'supported', 'evidence': {'evidence_ref': text}}]}
    if mode == 'contradicted':
        row['fields'].append({'id': 'b', 'publication_status': 'contradicted', 'evidence': {'evidence_ref': nodes[0]}})
    records = _project_itemized_research([row], {'x': {'itemized': {'fields': fields}}}, {'r': read}, publication=pub)
    if attribute:
        assert not any(f.confirmed for r in records for f in r.presentation.fields if f.label == 'Lien')
    values = [f.value for r in records for f in r.presentation.fields if f.label == '日時' and f.confirmed]
    assert values == (['2026-12-16 17:30-05:00'] if mode == 'shown' else [])


@settings(deadline=None)
@given(st.sampled_from(('演奏会', 'مهرجان', 'La fête')), st.sampled_from((' ', '\n\n', '\t')), st.booleans())
def test_grounded_quote_offsets_preserve_unique_displayed_tokens(name, gap, repeated):
    from nullion.evidence_alignment import displayed_quote_span

    phrase = name + gap + '2026'
    body = '▶ ' + phrase + (' / ' + phrase if repeated else '')
    span = displayed_quote_span(body, name + ' 2026', prose=True)
    if repeated:
        assert span is None
    else:
        assert span and body[slice(*span)] == phrase


@settings(deadline=None)
@example(('Saturday', 'Sunday', {5, 6}), '–', False, ',')
@given(st.sampled_from([('sábado', 'domingo', {5, 6}), ('domingo', 'martes', {6, 0, 1}),
                       ('Montag', 'Mittwoch', {0, 1, 2})]), st.sampled_from([' – ', '-', '—', '–']), st.booleans(), st.sampled_from(['', ',']))
def test_localized_opening_range_keeps_all_days_without_guessing_exceptions(days, separator, exception, punctuation):
    from nullion.research_dates import regular_open_days

    first, last, expected = days
    quote = f'{first}{separator}{last}{punctuation} 10:00–17:00'
    assert regular_open_days(quote + (' excepto festivos' if exception else '')) == (set() if exception else expected)


@settings(deadline=None)
@given(st.integers(2, 12), st.integers(0, 11))
def test_retention_checks_one_receipt_without_shifting_a_stale_slot(count, position):
    from unittest.mock import patch
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion import request_outcomes as outcomes
    from nullion.research_presentation import ResearchItem

    bad = position % count
    result = ToolResult('r', 'browser_read_pages', 'completed', {'text': '一覧'})
    stamp = outcomes._receipt(result)
    previous = [_VerifiedResearchItem(
        ResearchItem(str(i), 'https://gallery.test', (), ''), 'x',
        {'invocation_id': 'r', 'receipt': stamp if i != bad else 'stale'}, prior_review(True), ('x', 'r', (i,)))
        for i in range(count)]
    diagnostics = {}
    with patch.object(outcomes, '_receipt', wraps=outcomes._receipt) as receipt:
        slots = outcomes._review_retained_items(previous, {'r': result}, {'x': {'itemized': {}}}, diagnostics=diagnostics)
        receipt.assert_called_once_with(result)
    assert len(slots) == count and slots[bad] is None
    assert all(item is previous[i] for i, item in enumerate(slots) if i != bad)
    assert diagnostics['retained_item_omissions'] == {'source_receipt_changed': 1}


@given(st.sampled_from(('概要', 'Résumé', 'وصف')), st.booleans())
def test_reuse_review_only_for_the_original_requirements_and_fields(label, change_plan):
    from dataclasses import replace
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion import request_outcomes as outcomes
    from nullion.research_presentation import ResearchItem, ResearchItemField

    fields = (ResearchItemField(label, 'fact', None),)
    plan = {'fields': [{'id': 'a', 'label': label, 'kind': 'fact', 'required': True}]}
    review = _FieldReview.assess(plan, fields, None)
    item = _VerifiedResearchItem(ResearchItem(label, 'https://gallery.test', fields, ''),
        'x', {}, review, ('x', 'r', ()))
    assert item.field_status(plan) is review.status
    if change_plan:
        plan['fields'][0]['required'] = False
    else:
        item = replace(item, presentation=replace(item.presentation, fields=(replace(fields[0], value=label),)))
    assert item.field_status(plan).complete
    assert not review.status.complete
    item = item.for_plan(plan)
    assert item.complete
    assert not replace(item, disqualified=True).complete
    assert not replace(item, unverified_discovery_lead=True).complete


@given(st.booleans(), st.booleans(), st.sampled_from(('記録', 'موعد', 'dato')))
def test_dated_section_across_publisher_pages_requires_same_record(identical, assigned, key):
    from nullion.research_evidence_nodes import PublicationEvidence, RecordOwner

    owner = RecordOwner('https://gallery.test/a', ('section', 'a', 1, key), {}, None, None, True)
    metadata = {'source': 'https://gallery.test/b', 'independent_record': True,
                'scope': ('section', 'b', 2, key if identical else key + '2')}
    assert PublicationEvidence().owns_record(
        owner, {}, metadata, {}, {'date_window': True}, listed_url=None,
        assigned=assigned, authored=False, cited=False, requested=None, name=key,
    ) == (identical and not assigned)


@given(st.lists(st.tuples(st.sampled_from(('fact', 'read_coverage', 'source_link')), st.booleans()),
                max_size=12))
@example([('read_coverage', True)])
def test_read_count_alone_cannot_end_research(specs):
    from types import SimpleNamespace
    from nullion.request_outcomes import required_answer_outcomes

    rows = {i: {'kind': kind, 'required': required, 'status': 'verified', 'id': i}
            for i, (kind, required) in enumerate(specs)}
    answers = required_answer_outcomes(SimpleNamespace(outcomes=rows))
    assert [row['id'] for row in answers] == [
        i for i, spec in enumerate(specs) if spec in (('fact', True), ('source_link', True))]


@given(st.permutations(('a', 'b', 'c')), st.booleans(), st.booleans())
def test_review_survives_reordered_fields_and_rechecks_changed_requirements(order, required, changed):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    specs = {'a': {'id': 'a', 'kind': 'fact', 'label': '住所', 'required': True},
             'b': {'id': 'b', 'kind': 'source_link', 'label': '片段', 'required': False},
             'c': {'id': 'c', 'kind': 'fact', 'label': '日時', 'required': False}}
    fields = (ResearchItemField('住所', 'fact', '京都'), ResearchItemField('片段', 'source_link', None),
              ResearchItemField('日時', 'fact', '2026-12-16'))
    plan = {'fields': list(specs.values()), 'allow_alternative_items': True}
    item = _VerifiedResearchItem(ResearchItem('作品', 'https://example.test', fields, ''), 'x', {},
                                 _FieldReview.assess(plan, fields, None), ('x', 'r', ()))
    amended = {**specs, 'b': dict(specs['b'], required=required, qualifies_item=required)}
    if changed:
        amended['c'] = dict(specs['c'], date_property='dateCreated')
    next_plan = {**plan, 'fields': [amended[k] for k in order]}
    result = item.for_plan(next_plan)
    assert result.for_plan(next_plan) is result
    assert result.eligible == result.complete == (not required)
    assert item.complete
    values = dict(zip(order, (field.value for field in result.presentation.fields), strict=True))
    assert values == {'a': '京都', 'b': None, 'c': None if changed else '2026-12-16'}


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(('Spring 2026', 'été 2026', 'mayo 2026')), st.booleans())
def test_coarse_order_never_becomes_an_exact_day(value, newest):
    from types import SimpleNamespace
    from nullion.request_outcomes import _chronological_items, _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    spec = dict(id='d', kind='fact', label='時期', required=False,
                order_by_date='newest_first' if newest else 'earliest_first')
    outcomes = {'x': {'itemized': dict(fields=[spec], allow_alternative_items=True)}}
    def pick(text, quote):
        field = _project_captured_fact(ResearchItemField('時期', 'fact', None), spec,
            {'publication_status': 'supported', 'evidence': {'quote': quote},
             'source_form': 'prose' if value == 'mayo 2026' else 'season'}, text, 'https://example.test')
        return SimpleNamespace(presentation=SimpleNamespace(fields=(field,)))
    older = pick('2025-12-16', '2025-12-16')
    recent = pick(value, value)
    fact, = recent.presentation.fields
    assert fact.statement == value and fact.source_day is None and not fact.confirmed
    from nullion.research_item_review import _itemized_field_status
    for required in (True, False):
        plan = dict(fields=[dict(spec, required=required, qualifies_item=True)])
        status = _itemized_field_status(plan, [fact])
        assert status.approximate_fields == {'d'} and not status.dated
        assert bool(status.missing_fields) == required
        assert not status.confirmed_fields and not status.qualifying_fields
    assert pick(value, None).presentation.fields[0].ordering_year is None
    assert _chronological_items((older, recent), outcomes)[0] is (recent if newest else older)


@given(st.sampled_from(('shown', 'hidden', 'contradicted', 'different_property', 'date_only', 'utc')))
def test_structured_event_has_priority_only_on_the_owning_record(mode):
    from nullion.plugins.browser_plugin.page_metadata import EVENT_DATE_LABEL, CREATION_DATE_LABEL

    url = 'https://gallery.test/a'
    label = CREATION_DATE_LABEL if mode == 'different_property' else EVENT_DATE_LABEL
    stamp = {'date_only': '2026-12-16', 'utc': '2026-12-17T01:00:00Z'}.get(mode, '2026-12-16T22:30:00+00:00')
    doc = dict(url=url, document_title='演奏会', text='2026-12-16 16:00',
               atomic_text_capture=True, structured_metadata=[{'label': label, 'value': stamp}])
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [doc], 'pages': [dict(status='completed', read_kind='text', page_url=url)]})
    pub = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', doc['document_title'], publication=pub)
    body = register_field_reference(read, '/documents/0/text', doc['text'], publication=pub)
    event = register_field_reference(read, '/documents/0/structured_metadata/0/value', stamp, publication=pub)
    pub.admit(title, body, [] if mode == 'hidden' else [event])
    fields = [{'id': 't', 'kind': 'fact', 'label': '日時', 'required': False, 'date_window': dict(
        start='2026-12-16', end='2026-12-16', match='schedule', start_time='15:00',
        end_time='19:00', timezone='America/New_York')}]
    if mode in ('date_only', 'utc'):
        fields[0]['date_window'] = dict(start='2026-12-16', end='2026-12-16', match='schedule')
    row = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 't', 'publication_status': 'contradicted' if mode == 'contradicted' else 'supported',
         'evidence': {'evidence_ref': body}}]}
    items = _project_itemized_research([row], {'x': {'itemized': {'fields': fields}}}, {'r': read}, publication=pub)
    values = [f.value for item in items for f in item.presentation.fields if f.confirmed]
    assert ('2026-12-16 17:30-05:00' in values) == (mode == 'shown')

    if mode in ('date_only', 'utc'):
        assert values == ['2026-12-16 16:00']


@settings(deadline=None)
@given(st.sampled_from(('Model 4090', 'USD 3500', '2000 Broadway', '2026-02-31', '2025–2026')))
def test_non_dates_cannot_promote_a_result(value):
    from nullion.research_dates import quoted_ordering_year
    assert quoted_ordering_year(value) is None


@given(st.sampled_from(('requested_subjects', 'item_sources', 'one_item_per_explicit_url')))
def test_changed_targets_cannot_inherit_an_old_item(key):
    from nullion import request_outcomes as r
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem
    native = ToolResult('a', 'browser_read_pages', 'completed', {})
    plan = {'fields': []}
    old = _VerifiedResearchItem(ResearchItem('東', 'https://example.test', (), ''), 'x',
        {'invocation_id': 'a', 'receipt': r._receipt(native)}, _FieldReview.assess(plan, (), None), ('x', 'r', ()))
    changed = {**plan, key: True if key == 'one_item_per_explicit_url' else [{'title': '西'}]}
    assert r._review_retained_items([old], {'a': native}, {'x': {'itemized': changed}}) == (None,)


@settings(deadline=None)
@given(st.sampled_from(['同名', 'متحف', 'Titre']), st.booleans(),
       st.sampled_from(['unchanged', 'missing', 'new_receipt', 'new_plan', 'no_facts']))
def test_retry_uses_original_capture_even_when_titles_collide(label, reverse, change):
    from types import SimpleNamespace
    from nullion.llama_research_writer import captured_retry_slots, rebound_assignments

    url = 'https://catalog.test/guide'
    names = ['東館', '西館']
    plan = {'x': {'itemized': {'item_sources': [{'title': n, 'urls': [url]} for n in names]}}}
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}],
        'documents': [{'url': url, 'atomic_text_capture': True,
                       'links': [{'url': url + str(i), 'text': n} for i, n in enumerate(names)]}]})
    store = PublicationEvidence()
    refs = [register_field_reference(read, f'/documents/0/links/{i}/text', n, publication=store)
            for i, n in enumerate(names)]
    assert all(refs) and len(set(refs)) == 2
    indexed = SimpleNamespace(candidates={ref: {'page_title': n, 'page_url': url, 'listing_row': True,
                                              'has_fact_evidence': True} for ref, n in zip(refs, names)})
    finished = SimpleNamespace(slot=0, outcome_id='x', complete=True, disqualified=False)
    pending = tuple(captured_retry_slots(plan, indexed, [finished]))
    assert len(pending) == 1 and pending[0][1] == 1
    candidates = {ref: dict(indexed.candidates[ref], page_title=label)
                  for ref in (reversed(refs) if reverse else refs)}
    if change == 'missing':
        del candidates[refs[1]]
    elif change == 'new_receipt':
        candidates['other'] = candidates.pop(refs[1])
    elif change == 'new_plan':
        plan['x']['itemized']['item_sources'].reverse()
    elif change == 'no_facts':
        candidates[refs[1]]['has_fact_evidence'] = False
    bound = list(rebound_assignments(plan, candidates, pending))
    assert [(assignment['slot'], sources) for _, assignment, sources in bound] == (
        [(1, {url: refs[1]})] if change == 'unchanged' else [])


@given(st.sampled_from(['西', 'أ', 'Δ']), st.booleans(), st.booleans())
def test_surplus_keeps_supported_detail_without_padding_with_bare_links(label, has_detail, shortage):
    from nullion.research_item_review import _VerifiedResearchItem, reviewed_selection
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'minimum': 2 if shortage else 1, 'allow_alternative_items': True, 'fields': [
        {'id': 'a', 'kind': 'fact', 'required': True, 'label': '甲'},
        {'id': 'b', 'kind': 'fact', 'required': False, 'label': '乙'},
        {'id': 'p', 'kind': 'source_link', 'link_authority': 'item_page', 'required': False, 'label': '丙'}]}
    items = []
    for i in range(2):
        url = f'https://catalog.test/{i}'
        fields = (ResearchItemField('甲', 'fact', label if not i else None),
                  ResearchItemField('乙', 'fact', label if has_detail else None),
                  ResearchItemField('丙', 'source_link', url))
        item = ResearchItem(label, url, fields, '')
        items.append(_VerifiedResearchItem(item, 'x', {'id': i}, prior_review(True), ('x', url, ())).for_plan(plan))
    anchors, visible = reviewed_selection(items, {'x': {'itemized': plan}})
    assert len(visible) == (2 if has_detail or shortage else 1)
    assert bool(anchors['x']) != shortage
    assert items[0].search_gap_id('a') != items[1].search_gap_id('a')


@given(st.sampled_from(['詳細', 'سعر', 'Precio']), st.booleans())
def test_changed_target_or_field_cannot_spend_previous_lookup(label, reorder):
    from copy import deepcopy
    from nullion.agent_turn.discovery import _missing_itemized_search_plan
    plan = {'required': True, 'status': 'pending', 'itemized': {
        'requested_subjects': [{'name': '甲'}, {'name': '乙'}],
        'fields': [{'id': 'a', 'kind': 'fact', 'required': True, 'label': '場所'}]}}
    old = _missing_itemized_search_plan((), {'x': plan})
    changed = deepcopy(plan)
    if reorder:
        changed['itemized']['requested_subjects'].reverse()
    else:
        changed['itemized']['fields'][0]['label'] = label
    seen = {g['gap_id'] for g in old}
    new = _missing_itemized_search_plan((), {'x': changed}, seen)
    assert len(new) == len(old) == 2
    assert seen.isdisjoint(g['gap_id'] for g in new)


@given(st.booleans(), st.sampled_from(['秋', 'مرحبًا', 'été']))
def test_retry_only_updates_offered_refs_without_losing_valid_siblings(reverse, label):
    from types import SimpleNamespace
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition

    outcomes = {'x': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [{'id': 'date'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    refs = ['E0123456789abcdef', 'E1123456789abcdef']
    candidates = {ref: {'evidence_ref': ref, 'page_title': label} for ref in refs}
    rows = [{'outcome': 'x', 'title': {'evidence_ref': ref}, 'fields': {
        'date': {'status': 'supported', 'evidence': {'evidence_ref': ref}}}} for ref in refs]

    def create(**options):
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'a',
            'name': definition['name'], 'input': {'items': rows[::-1] if reverse else rows}}]}

    result = write_research(create, {'tools': [definition], 'system': ''}, definition, outcomes=outcomes,
        candidates=candidates, retry_assignments=(('x', {'title': label, 'slot': 1}, {'https://a.test': refs[1]}),))
    assert [row['title']['evidence_ref'] for row in result['content'][0]['input']['items']] == refs[1:]


@settings(deadline=None)
@given(st.sampled_from(['変更', '없음', 'ok']), st.booleans(), st.sampled_from(['住所', 'Lieu', 'مكان']))
def test_merged_field_depends_on_its_own_receipt(mode, reverse, label):
    from nullion import request_outcomes as r
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    native = {key: ToolResult(key, 'browser_read_pages', 'completed', {'text': key}) for key in ('a', 'b')}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': key, 'label': label, 'kind': 'fact', 'required': True} for key in native]}
    outcomes = {'x': {'itemized': plan}}
    url = 'https://example.test/shop'
    title = {'invocation_id': 'a', 'receipt': r._receipt(native['a'])}

    def row(key):
        fields = tuple(ResearchItemField(label, 'fact', k if k == key else None) for k in native)
        return _VerifiedResearchItem(ResearchItem('店', url, fields, ''), 'x', title,
            _FieldReview.assess(plan, fields, None), ('x', url, ()),
            field_evidence={key: {'invocation_id': key, 'receipt': r._receipt(native[key])}})

    rows = [row('a'), row('b')]
    if reverse:
        rows.reverse()
    merged = r._merge_itemized_item(*rows, outcomes['x'])
    refs, _ = r.reviewed_selection([merged], outcomes)
    assert [ref['invocation_id'] for ref in refs['x']] == ['a', 'b']
    if mode == '変更':
        native['b'].output['text'] = '新'
    if mode == '없음':
        del native['b']
    kept, = r._review_retained_items([merged], native, outcomes)
    assert [f.value for f in kept.presentation.fields] == ['a', 'b' if mode == 'ok' else None]
    assert kept.complete == (mode == 'ok')
    assert kept.search_gap_id('a') != kept.for_plan(dict(plan, region=label)).search_gap_id('a')


@given(st.booleans(), st.sampled_from(['条件', 'Lieu', 'مكان']))
def test_identical_display_labels_do_not_clear_other_outcome_requirements(reverse, label):
    from nullion import request_outcomes as r
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    url = 'https://example.test/shop'
    rows = []
    for key, value in [('x', '北'), ('y', None)]:
        fields = (ResearchItemField(label, 'fact', value),)
        plan = {'fields': [{'id': key, 'kind': 'fact', 'label': label, 'qualifies_item': True}]}
        review = _FieldReview.assess(plan, fields, None)
        item = ResearchItem('店', url, fields, '', unconfirmed_eligibility=tuple(review.status.missing_eligibility))
        rows.append(_VerifiedResearchItem(item, key, {}, review, (key, url, ())))
    shown, = r._research_presentations_by_subject(rows[::-1] if reverse else rows).values()
    assert shown.unconfirmed_eligibility == (label,)
    assert any(field.value == '北' for field in shown.fields)


@given(st.sampled_from(['動画', 'Vídeo', 'عرض']), st.booleans())
def test_preference_attempt_is_scoped_to_plan_without_status_noise(label, change):
    from nullion.agent_turn.state import preference_attempted, preference_plan_id
    plan = {'fields': [{'id': 'x', 'label': label}]}
    outcomes = {'a': {'itemized': plan, 'status': 'pending'}}
    state = {'itemized_preference_plan': preference_plan_id(outcomes)}
    outcomes['a']['status'] = 'verified'
    if change:
        plan['fields'][0]['id'] = 'y'
    assert preference_attempted(state, outcomes) is not change


@given(st.sampled_from(['required_for_inclusion', 'optional_if_available', 'requested_fact']),
       st.sampled_from(['上映', 'Lieu', 'مكان']))
def test_only_explicit_inclusion_can_be_disproved_without_a_quote(role, label):
    from nullion.request_outcomes import _normalize_itemized_fields
    from nullion.research_item_review import contradiction_excludes, _itemized_field_qualifies

    fields = _normalize_itemized_fields([{'id': 'a', 'kind': 'fact', 'label': label, 'role': role}],
                                        '選択', open_shortlist=True)
    field, = fields
    assert _itemized_field_qualifies(field) == (role == 'required_for_inclusion')
    assert contradiction_excludes({'allow_alternative_items': True}, field) == (role == 'required_for_inclusion')
    assert not contradiction_excludes({'allow_alternative_items': False}, field)


@settings(deadline=None)
@example('section_records', '東', 'unattributed')
@given(st.sampled_from(['section_records', 'links']), st.sampled_from(['東', 'Αθήνα', 'قمر']),
       st.sampled_from(['matched', 'unattributed', 'redirect', 'sibling', 'collection', 'shared']))
def test_external_detail_follows_the_same_captured_destination_across_card_shapes(shape, name, mode):
    target = 'https://detail.test/72'
    key = 'title' if shape == 'section_records' else 'text'
    card = {key: name, 'url': target, 'listing_content_link': True}
    directory = {'url': 'https://directory.test/all', 'atomic_text_capture': True, shape: [card]}
    if mode == 'shared':
        directory[shape].append({**card, key: '別'})
    page = {'url': target if mode != 'sibling' else target + '1', 'text': '23 mm',
            'atomic_text_capture': True, 'publisher_collection': mode == 'collection'}
    field = project([directory, page], (f'/documents/0/{shape}/0/{key}', name),
                    ('/documents/1/text', page['text']), page['text'], navigation=mode,
                    shown_links=[1] if mode == 'shared' and shape == 'links' else [])
    assert field.value == (page['text'] if mode == 'matched' else None)
    assert field.source_url == (target if mode == 'matched' else None)


@given(st.permutations(('α', 'β', 'γ')), st.booleans(), st.booleans())
def test_repeated_detail_keeps_exact_source_and_subset(names, different_source, ambiguous):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    detail = '会員限定の作品です。'
    items = []
    for name in names:
        source = 'https://example.test/' + ('other' if different_source and name == 'β' else 'collection')
        field = ResearchItemField('記録', 'fact', '原文', source_url=source,
                                  statement=detail if name != 'γ' else '一般公開',
                                  statement_ref='E2' if different_source and name == 'β' else 'E1')
        items.append(ResearchItem('α' if ambiguous and name == 'β' else name,
                                  f'https://example.test/{name}', (field,), ''))
    visible = render_research_items(tuple(items))
    # Each item keeps its own detail, because the third one does not share it.
    assert visible.count(detail) == 2


@given(st.integers(2, 6), st.integers(1, 4))
def test_gap_summary_uses_applicable_subjects_only(count, extra):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem, reviewed_gaps
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    names = [str(i) for i in range(count + extra)]
    plan = {'fields': [dict(id='u', kind='source_link', label='場所', required=False, applies_to=names[:count])]}
    rows = []
    for i, name in enumerate(names):
        source = 'https://a.test/' + name
        fields = (ResearchItemField('場所', 'source_link', source if i == 0 else None),)
        rows.append(_VerifiedResearchItem(ResearchItem(name, source, fields, ''), 'x', {},
            _FieldReview.assess(plan, fields, name), ('x', source, ()), requested_subject=name))
    links, details, partial = reviewed_gaps([*rows, rows[-1], rows[1]])
    assert not links and not details and partial == (('場所', count-1, count),)
    answer = render_research_items(tuple(row.presentation for row in rows), partial_gaps=partial,
                                    captions={'links': '全部不明'})
    assert '全部不明' not in answer and f'({count-1}/{count})' in answer


@given(st.permutations(('甲', '乙', '丙')))
def test_repeated_confirmed_facts_do_not_swallow_a_partial_excerpt(names):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    rows = tuple(ResearchItem(name, 'https://a.test/' + name, (
        ResearchItemField('情報', 'fact', '内容' if name != '丙' else None,
                          statement='同じ抜粋', statement_ref='E1', source_url='https://a.test/all'),), '') for name in names)
    assert render_research_items(rows).count('同じ抜粋') == 3


@given(st.booleans(), st.sampled_from(['東', 'Été', 'قمر']))
def test_external_link_and_section_share_only_one_owner(ambiguous, name):
    target = 'https://detail.test/72'
    sections = [{'title': name, 'url': target}]
    if ambiguous:
        sections.append({'title': '別', 'url': target})
    else:
        sections[0]['listing_link_indices'] = [0]
    directory = {'url': 'https://directory.test/all', 'atomic_text_capture': True,
                 'links': [{'text': name, 'url': target, 'listing_content_link': True}],
                 'section_records': sections}
    page = {'url': target, 'text': '23 mm', 'atomic_text_capture': True}
    field = project([directory, page], ('/documents/0/links/0/text', name),
                    ('/documents/1/text', page['text']), page['text'],
                    navigation='ambiguous_pair' if ambiguous else 'paired')
    assert field.value == (None if ambiguous else page['text'])


@settings(deadline=None, max_examples=10)
@given(st.permutations(["甲", "乙", "丙"]), st.booleans())
def test_crawl4ai_visible_dates_stay_in_their_own_cards(order, incomplete):
    from nullion.plugins.browser_plugin.crawl4ai_records import listing_sections
    markup = ""
    for name in order:
        date = "" if incomplete and name == "乙" else f'<span itemprop="startDate" data-nullion-rendered="{name}の日"></span>'
        markup += (f'<article data-listing-card="1"><div><h2 data-nullion-rendered="{name}"></h2></div>'
                   f'<div>{date}<p data-nullion-rendered="{name}会場"></p></div>'
                   '<li itemprop="location" data-nullion-rendered="別"></li>'
                   '<li data-nullion-rendered="別"><time data-nullion-rendered="別の日"></time></li></article>')
    rows = list(listing_sections(markup, "https://example.test/"))
    assert [title for title, *_ in rows] == list(order)
    for name, _, detail, _, _ in rows:
        assert detail == ("" if incomplete and name == "乙" else f"{name}の日\n") + f"{name}会場"

    empty = ('<article data-listing-card="1"><h2 data-nullion-rendered="甲"></h2>'
             '<div itemprop="location" data-nullion-rendered="乙"><li data-nullion-rendered="乙">'
             '<time data-nullion-rendered="乙"></time></li></div></article>')
    assert list(listing_sections(empty, "https://example.test/")) == [("甲", None, "", True, None)]


@settings(deadline=None)
@given(st.sampled_from(['演奏会', 'مهرجان', 'La fête']), st.sampled_from([' ', '\t', '\n\n']),
       st.sampled_from(['node', 'unique', 'context', 'ambiguous', 'outside', 'hidden']))
def test_quote_alignment_reuses_admitted_node_and_context_offsets(name, gap, mode):
    from unittest.mock import patch
    from nullion import evidence_alignment

    phrase = name + gap + '2026'
    quote = name + ' 2026'
    prefix = '▶ '
    row = '甲 ' + phrase
    window = row + (' / 乙 ' + quote if mode in {'context', 'ambiguous'} else '')
    body = prefix + window + ' / 丙 2027'
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://guide.test/a', 'text': body}]})
    store = PublicationEvidence()
    pointer = '/documents/0/text'
    key = register_excerpt_reference(read, pointer, len(prefix), window, publication=store)
    exact = register_excerpt_reference(read, pointer, body.index(phrase), phrase, publication=store)
    store.admit([exact] if mode == 'hidden' else [exact, key])
    citation = {'evidence_ref': key, 'quote': '丙 2027' if mode == 'outside' else quote}
    if mode == 'node':
        citation = {'evidence_ref': exact}
    elif mode == 'context':
        citation['context'] = row
    with patch.object(evidence_alignment, '_quote_offsets', wraps=evidence_alignment._quote_offsets) as align:
        result, issue = store.resolve(citation, {'r': read})
    assert align.call_count == int(gap != ' ' and mode in {'unique', 'context'})
    errors = {'hidden': 'capture_id_not_displayed', 'outside': 'quote_outside_capture',
              'ambiguous': 'quote_ambiguous'}
    assert issue == errors.get(mode)
    if issue:
        assert result is None
    else:
        anchor, metadata = result
        direct, _ = store.read({'evidence_ref': exact}, {'r': read})
        assert anchor == direct
        assert metadata['capture_id'] == citation['evidence_ref']
        assert metadata.get('aligned_context') == (row if mode == 'context' else None)


@settings(deadline=None)
@given(st.sampled_from(['楽堂', 'دار', 'Café']), st.integers(0, 1), st.booleans())
def test_repeated_quote_uses_only_stored_offsets_in_the_cited_window(name, index, other_document):
    from unittest.mock import patch
    from nullion import evidence_alignment

    prefix = '▶ '
    body = prefix + name + ' / ' + name
    offsets = (body.index(name), body.rindex(name))
    links = [{'text': name, 'url': f'https://guide.test/{i}', 'listing_content_link': True,
              'listing_spans': {'text': [start, start + len(name)]}} for i, start in enumerate(offsets)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://guide.test/' + key, 'text': body, 'links': links} for key in ('a', 'b')]})
    store = PublicationEvidence()
    window = register_excerpt_reference(read, '/documents/0/text', len(prefix), body[len(prefix):], publication=store)
    pointer = f'/documents/{int(other_document)}/links/{index}/text'
    card = register_excerpt_reference(read, pointer, 0, name, publication=store)
    store.admit([window, card])
    native = {'r': read}
    _, owner = store.read({'evidence_ref': card}, native)
    with patch.object(evidence_alignment, '_quote_offsets', side_effect=AssertionError('stored offsets suffice')):
        citation = {'evidence_ref': window, 'quote': name}
        result, issue = store.resolve(citation, native, item_scope=owner['scope'])
        assert store.resolve(dict(citation, context=name), native, item_scope=owner['scope']) == (result, issue)
    if other_document:
        assert result is None and issue == 'quote_ambiguous'
    else:
        assert issue is None and result[0]['offset'] == offsets[index]
        assert result[0]['json_pointer'] == '/documents/0/text'


@settings(deadline=None)
@given(st.sampled_from(['演奏会', 'مهرجان', 'La fête']), st.booleans())
def test_context_alignment_failure_does_not_retry_the_same_quote_globally(name, ambiguous):
    from unittest.mock import patch
    from nullion import evidence_alignment

    quote = name + ' 2026'
    context = '甲 ' + name + '\t2026' + (' / ' + quote if ambiguous else '')
    body = '▶ ' + context + ' / 丙'
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://guide.test/a', 'text': body}]})
    store = PublicationEvidence()
    key = register_excerpt_reference(read, '/documents/0/text', 0, body, publication=store)
    store.admit([key])
    with patch.object(evidence_alignment, '_quote_offsets', return_value=None) as align:
        result, issue = store.resolve({'evidence_ref': key, 'quote': quote, 'context': context}, {'r': read})
    assert result is None
    assert issue == ('quote_ambiguous' if ambiguous else 'quote_alignment_failed')
    assert align.call_count == int(not ambiguous)


@given(st.sampled_from(['L’été', 'The Banker’s Widow', 'L’ora 2']), st.booleans())
@settings(deadline=None)
def test_publication_title_alignment_preserves_source_and_identity(name, repeated):
    from nullion.evidence_alignment import match_displayed_quote

    quote = name.replace('’', "'")
    text = f'案内: {name}.' + (f' 第二: {name}.' if repeated else '')
    result = match_displayed_quote(text, quote, prose=True, item_title=True)
    if repeated:
        assert result.issue == 'quote_ambiguous'
    else:
        assert result.span and text[slice(*result.span)] == name
    assert not match_displayed_quote(text, quote + ' II', prose=True, item_title=True).span
    assert not match_displayed_quote(text, quote, prose=True).span


@given(st.sampled_from(['北の店', 'Mercado', 'مدريد']), st.booleans(), st.booleans())
@settings(deadline=None)
def test_selected_record_survives_retyped_name_and_missing_optional_slot(label, wrong_ref, malformed):
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition
    from jsonschema import Draft202012Validator
    from types import SimpleNamespace

    key, other = 'E0123456789abcdef', 'E0000000000000001'
    outcomes = {'x': {'kind': 'fact', 'itemized': {'fields': [
        {'id': 'v', 'kind': 'fact'}, {'id': 'link', 'kind': 'source_link', 'required': False}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    candidate = {'evidence_ref': key, 'quote': label}
    def create(**options):
        validator = Draft202012Validator(options['tools'][0]['input_schema'])
        assert validator.is_valid({'items': [{'candidate_id': key, 'fields': {}}]})
        assert not validator.is_valid({'items': [{'candidate_id': other, 'fields': {}}]})
        row = {'candidate_id': key, 'title': {'evidence_ref': other if wrong_ref else key, 'quote': '誤記'},
               'fields': {'v': {'status': 'supported', 'evidence': {'evidence_ref': other}},
                          'link': {} if malformed else {'status': 'missing'}}}
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': definition['name'], 'input': {'items': [row]}}]}
    reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, candidates={key: candidate})
    item, = reply['content'][0]['input']['items']
    assert item['title'] == candidate
    assert [field['id'] for field in item['fields']] == ['v']


def test_normalization_cannot_select_part_of_a_single_source_character():
    from nullion.evidence_alignment import match_displayed_quote

    assert not match_displayed_quote('Club ½', 'Club 1', prose=True, item_title=True).span


@given(st.booleans(), st.booleans(), st.sampled_from(['映画', 'Película', 'فيلم']))
def test_merged_identity_stays_with_preferred_title(reverse, supporting, label):
    from nullion.request_outcomes import _merge_research_row
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    plan = {'fields': [{'id': 'name', 'presentation': 'item_identity', 'kind': 'fact', 'label': label},
                       {'id': 'place', 'kind': 'fact', 'label': '場所'}]}

    def row(title, secondary):
        field = ResearchItemField(label, 'fact', title, included_in_listing=True)
        fact = ResearchItemField('場所', 'fact', '北館' if secondary else None)
        presentation = ResearchItem(title, 'https://example.org', (field, fact), '', source_is_supporting=secondary)
        return _VerifiedResearchItem(presentation, 'x', {'offset': len(title)}, prior_review(False),
                                     ('x', 'https://example.org', ()))

    pair = [row('甲', supporting), row('乙丙', False)]
    rows = {}
    for item in pair[::-1] if reverse else pair:
        _merge_research_row(rows, item, {'x': {'itemized': plan}})
    merged, = rows.values()
    field, place = merged.presentation.fields
    rendered = render_research_items((merged.presentation,))
    if supporting:
        assert merged.presentation.title == '乙丙' and place.value == '北館'
        assert '北館' in rendered and '甲' not in rendered
    assert merged.presentation.title in rendered
    assert field.value == merged.presentation.title
    assert field.included_in_listing
    assert merged.field_evidence['name'] == merged.title_evidence


@settings(deadline=None)
@given(st.sampled_from(['映画', 'فيلم', 'Película']), st.booleans(),
       st.sampled_from(['same', 'neighbor', 'other-site', 'clipped', 'hidden', 'partial', 'repeated', 'split', 'table_conflict']), st.booleans())
def test_scheduled_quote_uses_its_displayed_heading(title, reverse, mode, calendar):
    clock = 'TOMORROW, DECEMBER 18, 2026\n10:00 AM'
    source = 'https://museum.org/title'
    page = 'https://other.org/ticket' if mode == 'other-site' else 'https://museum.org/ticket'
    if mode == 'table_conflict':
        calendar = True
    if calendar:
        clock = '10:00 AM'
        page += '?day=2026-12-18'
    titles = ['案内', title] + (['別'] if mode in ('neighbor', 'repeated', 'split') else [])
    body = '\n'.join([*titles, '北館', clock, '地図'])
    headings = [*titles, '地図']
    if mode == 'repeated':
        body = body.replace('北館', title)
    if mode == 'split':
        body = body.replace('別', '別\n館')
        headings[-2] = '別 館'
    docs = [{'url': source, 'document_title': title, 'text': title, 'atomic_text_capture': True},
            {'url': page, 'document_title': '案内', 'text': body, 'atomic_text_capture': True,
             'headings': [{'level': 2, 'text': label} for label in headings],
             'heading_coverage': {'observed_count': len(headings), 'scope_found': True, 'truncated': mode == 'clipped'}}]
    if calendar:
        docs[1]['links'] = [dict(url=page, text='Dec 18')]
        if mode == 'table_conflict':
            docs[1]['links'].extend([
                dict(text=title, url=source, table_row='0', table_cell='0'),
                dict(text=clock, url=source + '?at=2026-12-19+10:00', table_row='0', table_cell='1')])
        docs[1]['text'] = body = body.replace('地図', '11:00 AM\n地図')
    if reverse:
        docs.reverse()
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs,
        'pages': [{'page_url': d['url'], 'requested_url': d['url'], 'read_kind': 'text', 'status': 'completed'}
                  for d in docs]})
    pub = PublicationEvidence()
    name = register_field_reference(read, f'/documents/{int(reverse)}/document_title', title, publication=pub)
    start = body.index(clock) if mode == 'partial' else 0
    proof = register_excerpt_reference(read, f'/documents/{int(not reverse)}/text', start, body[start:], publication=pub)
    pub.admit([name] if mode == 'hidden' else [name, proof])
    plan = {'x': {'itemized': {'allow_alternative_items': True, 'fields': [
        {'id': 'd', 'kind': 'fact', 'label': '時', 'required': True, 'qualifies_item': True,
         'date_window': {'match': 'schedule', 'start': '2026-12-18', 'end': '2026-12-18'}}]}}}
    item = {'outcome': 'x', 'title': {'evidence_ref': name}, 'fields': [
        {'id': 'd', 'publication_status': 'supported', 'evidence': {'evidence_ref': proof, 'quote': clock}}]}
    row, = _project_itemized_research([item], plan, {'r': read}, publication=pub)
    field, = row.presentation.fields
    assert field.confirmed == (mode == 'same')
    if field.confirmed:
        assert '11:00' not in field.value
        assert field.source_url == page


@settings(max_examples=16, deadline=None)
@given(st.lists(st.integers(min_value=1, max_value=8), max_size=24))
def test_crawl4ai_heading_order_survives_capture(levels):
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    markup = ''.join(f'<span data-level="{level}" data-rendered="第{i}"></span>' for i, level in enumerate(levels))
    capture = parse_page_references({'url': 'https://museum.org', 'reference_markup': markup})
    assert capture['headings'] == [{'level': level, 'text': f'第{i}'} for i, level in enumerate(levels)]


@given(st.sampled_from(['https', 'http']), st.sampled_from(['', ':80', ':443', ':8000', ':bad']))
def test_research_origin_uses_http_default_ports(scheme, port):
    from nullion.search_coverage import public_source_url, research_origin
    origin = research_origin(public_source_url(f'{scheme}://例子.test/一'))
    target = research_origin(public_source_url(f'{scheme}://xn--fsqu00a.TEST{port}/二'))
    assert origin and (origin == target) == (port in ('', ':443' if scheme == 'https' else ':80'))
    assert research_origin(public_source_url('https://user@host.test/')) is None


@settings(deadline=None)
@given(st.sampled_from(['通常', 'مساعدة']), st.sampled_from([
    'local', 'other', 'publisher', 'card', 'listing', 'collection', 'unplanned', 'unlabelled']))
def test_explicit_page_owns_plain_anchor_fact_only_on_its_capture(label, case):
    target = 'https://other.test/v' if case == 'publisher' else 'https://source.test/v'
    docs = [{'url': f'https://source.test/{i}', 'document_title': f'{label} {i}',
             'publisher_collection': case == 'collection', 'atomic_text_capture': True,
             'links': [{'text': '' if case == 'unlabelled' else label, 'url': target,
                        'listing_content_link': case == 'card', 'listing_model_item': case == 'listing'}]}
            for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs,
        'pages': [{'page_url': d['url'], 'read_kind': 'text', 'status': 'completed'} for d in docs]})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/document_title', docs[0]['document_title'], publication=store)
    link = register_field_reference(read, f"/documents/{int(case == 'other')}/links/0/url", target, publication=store)
    store.admit([title, link])
    plan = {'one_item_per_explicit_url': case != 'unplanned',
            'fields': [{'kind': 'fact', 'id': 'v', 'label': label}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'v', 'statement': label, 'source_title_ref': title, 'source_form': 'prose',
         'publication_status': 'supported', 'evidence': {'evidence_ref': link}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    field = result.presentation.fields[0]
    assert field.statement == (label if case == 'local' else None)
    assert field.value == (target if case == 'local' else None)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.integers(0, 1), st.sampled_from(['同じ', 'É', 'ع']), st.booleans())
def test_listing_ids_survive_shared_destination_and_renaming(reverse, changed_url, selected, label, augment):
    from nullion.plugins.browser_plugin.public_page_reads import ListingEntries, bind_listing_entries
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings

    urls = ["https://example.org/a", "https://example.org/b" if changed_url else "https://example.org/a"]
    links = [dict(text=label, url=url, listing_candidate=True) for url in urls]
    cards = {i: f'{label}\n{i}時' for i in range(2)}
    doc = dict(url="https://example.org/", links=links, text='\n'.join(cards.values()))
    entries = ListingEntries(items=[dict(source_index=selected, detail=f'{1-selected}時')])
    assert bind_listing_entries(doc, entries, cards) == (1, 0)
    assert links[selected]["listing_model_item"] and 'listing_model_item' not in links[1-selected]
    indices = [1, 0] if reverse else [0, 1]
    markup = ''.join(f'<h2 data-nullion-rendered="{label}"><a href="{urls[i]}" data-link-index="{i}"></a></h2>'
                     f'<p data-nullion-rendered="{i}時"></p>' for i in indices)
    _parse_captured_listings(doc, doc["url"], snapshot=([markup], doc['url']), augment=augment)
    assert [(row['listing_link_indices'], row['detail']) for row in doc['section_records']] == [
        ([i], f'{i}時') for i in indices]


@given(st.sampled_from(["h1", "h2", "h3", "h4", "h5", "h6", "div"]), st.booleans())
def test_partial_card_never_crosses_heading_boundary(tag, nested):
    from nullion.plugins.browser_plugin.crawl4ai_records import listing_sections

    start = f'<{tag} role="heading">' if tag == 'div' else f'<{tag}>'
    heading = start + '次' + f'</{tag}>'
    if nested:
        heading = f'<div>{heading}</div>'
    markup = ('<article data-listing-card="true"><h2 data-nullion-rendered="最初"></h2>'
              '<p data-nullion-rendered="12:30"></p>' + heading + '<p data-nullion-rendered="18:45"></p></article>')
    assert next(listing_sections(markup, "https://example.org"))[2] == "12:30"


@settings(deadline=None, max_examples=36)
@given(st.sampled_from(['東館', 'Musée', 'متحف']), st.booleans(),
       st.sampled_from(['same', 'hidden', 'other', 'variant', 'missing', 'ambiguous', 'unrelated']))
@example("東館", False, "suffix")
@example("東館", True, "spaced_suffix")
@example("東館", False, "same")
def test_decorated_title_needs_exact_visible_primary_heading_on_its_own_capture(subject, reverse, mode):
    heading = subject + (' II' if mode == 'variant' else '')
    title = '▶ ' + ('別' if mode == 'unrelated' else subject) + ' | ◇'
    if mode in ('suffix', 'spaced_suffix'):
        title = ('別館|' if mode == 'suffix' else '別館 |') + subject
    headings = [{'level': 1, 'text': heading}]
    docs = [{'url': f'https://exhibit.test/{i}', 'document_title': title, 'primary_heading': heading,
             'headings': (headings * 2 if mode == 'ambiguous' else [] if mode == 'missing' else headings),
             'text': heading, 'atomic_text_capture': True} for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    i = int(reverse)
    selected = register_field_reference(read, f'/documents/{i}/document_title', title, publication=pub)
    owner = 1 - i if mode == 'other' else i
    primary = register_field_reference(read, f'/documents/{owner}/primary_heading', heading, publication=pub)
    dest = register_field_reference(read, f'/documents/{i}/url', docs[i]['url'], publication=pub)
    pub.admit([selected] if mode == 'hidden' else [selected, primary], {'opened_source_evidence_ref': dest})
    ref, metadata = pub.read({'evidence_ref': dest}, {'r': read})
    assert pub.owns_detail(metadata, [], subject, selected, ref, {'r': read}) == (mode == 'same')
    inferred = pub.displayed_destination_title(metadata, subject)
    assert inferred == (primary if mode == 'same' else None)


@settings(deadline=None, max_examples=42)
@given(st.sampled_from(["北の展示", "L’été", "معرض", "Proyecto 7"]), st.booleans(),
       st.sampled_from(["same", "hidden", "neighbor", "variant", "ambiguous", "other", "incomplete", "publisher"]), st.booleans())
def test_open_item_uses_admitted_heading_for_cross_page_evidence(subject, reverse, mode, whole):
    title = f"▶ {subject}{' II' if mode == 'variant' else ''} | ◇"
    if mode == "publisher":
        title = f"East Wing | {subject}"
    label = "別の展示" if mode == "neighbor" else subject
    passage = f"{label} — 2026-12-16."
    docs = [{"url": "https://guide.test/a", "document_title": title, "text": subject,
             "primary_heading": subject, "headings": [{"level": 1, "text": subject}] * (2 if mode == "ambiguous" else 1),
             "atomic_text_capture": True},
            {"url": "https://press.test/a", "document_title": "◇", "text": passage, "publisher_article": True,
             "primary_heading": subject, "atomic_text_capture": True, "headings": [{"level": 1, "text": subject}],
             "heading_coverage": {"scope_found": True, "truncated": mode == "incomplete"}}]
    if reverse:
        docs.reverse()
    i, j = int(reverse), int(not reverse)
    read = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "documents": docs, "pages": [{"status": "completed", "read_kind": "text", "page_url": d["url"]} for d in docs]})
    pub = PublicationEvidence()
    tab = register_field_reference(read, f"/documents/{i}/document_title", title, publication=pub)
    h1 = register_field_reference(read, f"/documents/{j if mode == 'other' else i}/primary_heading", subject, publication=pub)
    proof = register_excerpt_reference(read, f"/documents/{j}/text", 0, passage, publication=pub)
    pub.admit([tab, proof] if mode == "hidden" else [tab, proof, h1])
    item = {"outcome": "x", "title": {"evidence_ref": tab, **({"quote": title} if whole else {})}, "fields": [
        {"id": "v", "publication_status": "supported", "evidence": {"evidence_ref": proof, "quote": "2026-12-16"}}]}
    plan = {"x": {"itemized": {"allow_alternative_items": True, "fields": [
        {"id": "v", "kind": "fact", "label": "公開"}]}}}
    row, = _project_itemized_research([item], plan, {"r": read}, publication=pub)
    assert row.presentation.title == (subject if mode in {"same", "neighbor", "incomplete"} else title)
    field, = row.presentation.fields
    assert field.confirmed == (mode in {"same", "incomplete"})
    if field.confirmed:
        assert field.source_url == docs[j]["url"] and row.title_evidence["json_pointer"] == f"/documents/{i}/primary_heading"


@settings(deadline=None)
@given(st.sampled_from(["L’île", "مسار ٢", "第３館", "Puerta: Norte"]), st.booleans(), st.booleans())
def test_item_title_normalization_keeps_unique_native_offsets(title, repeated, different):
    from nullion.evidence_alignment import match_displayed_quote, title_key

    label = title.replace("’", "'").replace(":", " : ").replace("３", "3")
    body = f"△ {label} | ◇" + (f" {title}" if repeated else "")
    result = match_displayed_quote(body, title + (" II" if different else ""), item_title=True, prose=True)
    if different or repeated:
        assert result.span is None
    else:
        assert result.span and title_key(body[slice(*result.span)]) == title_key(title)
    assert not match_displayed_quote("", title, item_title=True).span


@settings(deadline=None, max_examples=52)
@given(st.sampled_from(["L’été?", "متحف", "美術館", "Plan A.1"]), st.sampled_from(["text", "observed_text"]),
       st.sampled_from(["same", "different", "break", "paragraph", "unpaired", "later"]), st.booleans())
@example("L’été?", "text", "later", True)
def test_cited_highlight_keeps_native_sentence_boundaries(subject, field, mode, crlf):
    from nullion.llama_research import source_highlights

    label = "Andre" if mode == "different" else subject
    prefix = label + (" Andre" if mode == "later" else "") + " ouvre le "
    if mode == "later":
        prefix = label + ("" if label.endswith("?") else ".") + " Andre ouvre le "
    if mode == "break":
        prefix += "\n別館 "
    if mode == "paragraph":
        prefix += "\n"
    date = "2026-07-08"
    body = "◇\n" + prefix + "\n[Highlight start]\n" + date
    if mode != "unpaired":
        body += "\n[Highlight end]"
    if crlf:
        body = body.replace("\n", "\r\n")
    result = ToolResult("a", "browser_read_pages", "completed", {"documents": [{field: body}]})
    ref = dict(invocation_id="a", json_pointer=f"/documents/0/{field}", offset=body.index(date), value=date)
    found = PublicationEvidence.supporting_sentence(ref, {"a": result}, subject)
    assert bool(found) == (mode == "same")
    if found:
        assert found in body and subject in found and date in found
        assert "[Highlight" not in source_highlights(found)
        assert source_highlights(body, citation=(ref["offset"], ref["offset"] + len(date))).index(date) == ref["offset"]


@settings(deadline=None)
@given(st.sampled_from(["East Wing", "東館", "المعرض"]), st.sampled_from(["\n", "\r\n"]),
       st.sampled_from(["paragraph", "inline", "row"]))
def test_highlight_on_another_record_never_joins_the_previous_title(title, sep, mode):
    from nullion.llama_research import containing_source_sentence

    value = "2026-07-08"
    paragraph = mode == "paragraph"
    following = {
        "paragraph": sep.join(["[Highlight start]", value, "[Highlight end]"]),
        "inline": f"[Highlight start]West Wing[Highlight end] — {value}",
        "row": sep.join(["[Highlight start]", f"West Wing — {value}", "[Highlight end]"]),
    }[mode]
    body = title + sep * (2 if paragraph else 1) + following
    _, sentence = containing_source_sentence(body, body.index(value), len(value), soft_breaks=paragraph, subject=title)
    assert value in sentence and title not in sentence


@settings(deadline=None, max_examples=36)
@given(st.sampled_from(['光の庭', 'L’été', 'متحف']), st.booleans(),
       st.sampled_from(['same', 'hidden', 'variant', 'other', 'explicit-wrong', 'conflict', 'collection']))
def test_external_destination_inherits_only_its_admitted_page_identity(subject, reverse, mode):
    target = f"{subject} II" if mode == "variant" else subject
    docs = [{'url': 'https://gallery.test/page', 'document_title': subject, 'text': subject},
            {'url': 'https://video.test/item', 'document_title': f'{target} | ◇', 'text': target,
             'atomic_text_capture': True, 'publisher_collection': mode == 'collection'}]
    if mode == 'other':
        docs[1]['document_title'] = '別館'
    if mode == 'conflict':
        docs[1].update(primary_heading='別館', headings=[{'level': 1, 'text': '別館'}])
    if reverse:
        docs.reverse()
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': docs, 'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': d['url']} for d in docs]})
    pub = PublicationEvidence()
    i, j = int(reverse), 1-int(reverse)

    def ref(index, key):
        return register_field_reference(read, f'/documents/{index}/{key}', docs[index][key], publication=pub)

    title, clip, link = ref(i, 'document_title'), ref(j, 'document_title'), ref(j, 'url')
    shown = [title] if mode == 'hidden' else [title, clip]
    if mode == 'conflict':
        shown.append(ref(j, 'primary_heading'))
    pub.admit(shown, {'opened_source_evidence_ref': link})
    claim = {'id': 'media', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}}
    if mode == 'explicit-wrong':
        claim['source_title_ref'] = title
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'media', 'kind': 'source_link', 'label': '映像', 'link_authority': 'publisher'}]}
    row, = _project_itemized_research([{'outcome': 'e', 'title': {'evidence_ref': title}, 'fields': [claim]}],
        {'e': {'itemized': plan}}, {'r': read}, publication=pub)
    field, = row.presentation.fields
    assert field.confirmed == (mode == 'same')
    if field.confirmed:
        assert field.value == docs[j]['url']
        # The same destination is independently selected for a second item.
        items = [{'outcome': 'e', 'title': {'evidence_ref': title}, 'fields': [claim]},
                 {'outcome': 'other', 'title': {'evidence_ref': clip}, 'fields': []}]
        projected = _project_itemized_research(items[::-1] if reverse else items,
            {key: {'itemized': plan} for key in ('e', 'other')}, {'r': read}, publication=pub)
        original = next(item for item in projected if item.outcome_id == 'e')
        assert not original.presentation.fields[0].confirmed


@given(st.sampled_from(["Ångström", "Ελλάδα", "東京", "Straße", "महल"]), st.integers(10, 999999),
       st.sampled_from(["  ", "\n", "\t\u00a0"]), st.booleans())
def test_quote_alignment_maps_native_offsets_and_rejects_duplicate_or_partial_tokens(name, number, gap, title):
    from nullion.evidence_alignment import match_displayed_quote

    original = f"{name}{gap}{number}"
    query = f"{name.casefold() if title else name} {number}"
    body = f"📚  {original} !"
    assert match_displayed_quote(body, query, item_title=title).span == (3, 3 + len(original))
    assert match_displayed_quote(body + body, query, item_title=title).issue == "quote_ambiguous"
    assert match_displayed_quote(body, query[:-1], item_title=title).span is None


@given(st.sampled_from(["+", "_", "★", "؟"]), st.integers(2, 8))
@example("+", 2)
def test_title_alignment_preserves_entire_symbol_run(symbol, count):
    from nullion.evidence_alignment import match_displayed_quote

    title = "Guide C" + symbol * count
    assert match_displayed_quote(title, title[:-1], item_title=True).span is None
    assert match_displayed_quote(title, title, item_title=True).span == (0, len(title))
    assert match_displayed_quote(title + " 月", symbol + " 月", item_title=True).span is None


@settings(max_examples=18, deadline=None)
@given(term=st.sampled_from(['宵', 'Étoile', 'Маяк']), n=st.integers(1, 12), reverse=st.booleans())
def test_document_passages_share_one_budget_across_windows(term, n, reverse):
    from nullion.retained_work_context import _PassageSource, _index_document_passages, _passage_cost

    noise = '\n'.join(['★'] * n + ['Navigation secondaire'] * 2)
    proof = f'{term} • 123 Place Centrale'
    text = noise + '\n' + proof + '\n' + proof
    windows = [{'offset': 0, 'value': noise, 'json_pointer': '/text'},
               {'offset': len(noise) + 1, 'value': text[len(noise) + 1:], 'json_pointer': '/text'}]
    if reverse:
        windows.reverse()
    from unittest.mock import patch
    from nullion.research_ranking import PassageIndex

    sources = []
    for invocation in ('first', 'second'):
        result = ToolResult(invocation, 'browser_read_pages', 'completed', {'text': text})
        sources.append(_PassageSource([('/text', dict(w)) for w in windows], result, None, None,
                                      2 * _passage_cost(proof), False))
    with patch('nullion.research_ranking.PassageIndex', wraps=PassageIndex) as index:
        _index_document_passages(sources, focus_terms={term})
        assert index.call_count == 1
    windows = [w for source in sources for _, w in source.windows]
    selected = [row for w in windows for row in w.get('passages', ())]
    assert [row['value'] for row in selected] == [proof] * 4
    assert len({row['evidence_ref'] for row in selected}) == 4


@settings(max_examples=10, deadline=None)
@given(budget=st.integers(min_value=0, max_value=55))
def test_insufficient_space_skips_passage_ranking(budget):
    from unittest.mock import patch
    from nullion.retained_work_context import _PassageSource, _index_document_passages

    text = 'Table des matières\nPremière activité'
    window = {'offset': 0, 'value': text, 'json_pointer': '/text'}
    result = ToolResult('id', 'browser_read_pages', 'completed', {'text': text})
    with patch('nullion.research_ranking.rank_evidence') as rank:
        source = _PassageSource([('/text', window)], result, None, None, budget, False)
        _index_document_passages([source], focus_terms='activité')
        rank.assert_not_called()
    assert window['value'] == text and 'passages' not in window
