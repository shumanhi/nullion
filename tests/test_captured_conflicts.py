"""Captured conflicts are resolved before generation. Unknown evidence never is."""
import json

from hypothesis import given, settings, strategies as st

from nullion.retained_work_context import research_document_context
from nullion.tools import ToolResult

NAMES = st.lists(st.sampled_from(['夜の展示', 'Sesión de música', 'سهرة', 'Ночь', 'Lesung']), min_size=2, max_size=4, unique=True)
WINDOW = {'start': '2026-12-15', 'end': '2026-12-17', 'match': 'schedule'}


def _outcomes(*fields, **plan):
    return {'r': {'required': True, 'kind': 'fact', 'status': 'pending', 'description': '資料', 'itemized': {
        'minimum': 1, 'allow_alternative_items': True, 'fields': list(fields), **plan}}}


def _when(**changes):
    return {'id': 'when', 'label': '日時', 'kind': 'fact', 'required': True, 'qualifies_item': True,
            'date_window': WINDOW, **changes}


def _kind(**changes):
    return {'id': 'kind', 'label': '種別', 'kind': 'fact', 'required': True, 'qualifies_item': True, **changes}


def _packet(outcomes, *documents, max_chars=20000):
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': list(documents),
        'pages': [{'page_url': doc['url'], 'status': 'completed', 'read_kind': 'text'} for doc in documents]})
    publication, candidates = PublicationEvidence(), {}
    rows = [{**row, 'id': key} for key, row in outcomes.items()]
    message = research_document_context(
        [read], lambda _: True, include_inspected_text=True, publication=publication, max_chars=max_chars,
        displayed_candidate_titles=candidates, allow_partial_documents=True, **_record_projection_options(rows, ()))
    return {'r': read}, publication, candidates, message['content'][0]['text']


def _calendar(names, days):
    # Every showing shares a destination, so only its own record can identify it.
    text, links, sections = '', [], []
    for index, (name, day) in enumerate(zip(names, days)):
        start = len(text)
        text += f'{name}\n{day}\n'
        links.append({'text': name, 'url': 'https://arts.test/ticket', 'listing_content_link': True,
                      'listing_spans': {'text': [start, len(text) - 1]}})
        sections.append({'title': name, 'detail': day, 'url': 'https://arts.test/ticket', 'listing_link_indices': [index]})
        text += '\n'
    return {'url': 'https://arts.test/list', 'document_title': '日程', 'atomic_text_capture': True,
            'text': text, 'section_records': sections, 'links': links}


def _titles(candidates, keys):
    return {candidates[key]['page_title'] for key in keys}


@settings(deadline=None, max_examples=30)
@given(NAMES, st.data())
def test_only_records_wholly_outside_the_window_are_dropped(names, data):
    kinds = {'outside': '2026-12-20 19:00', 'inside': '2026-12-16 19:00', 'yearless': '20/12 19:00',
             'running': '2026-12-10 – 2027-01-05', 'both': '2026-12-20 19:00\n2026-12-16 19:00', 'unknown': '会館'}
    chosen = [data.draw(st.sampled_from(sorted(kinds))) for _ in names]
    outcomes = _outcomes(_when())
    native, publication, candidates, _ = _packet(outcomes, _calendar(names, [kinds[c] for c in chosen]))
    conflicts = conflicting_candidates(candidates, outcomes, native, publication)
    assert set(conflicts.values()) <= {'outside_date_window'}
    assert _titles(candidates, conflicts) == {name for name, c in zip(names, chosen) if c == 'outside'}


@settings(deadline=None, max_examples=20)
@given(st.sampled_from(['required', 'qualifies_item', 'allow_alternative_items', 'second']))
def test_preferences_and_other_outcomes_keep_a_dated_record(relaxed):
    outcomes = _outcomes(_when(**({relaxed: False} if relaxed in ('required', 'qualifies_item') else {})),
                         allow_alternative_items=relaxed != 'allow_alternative_items')
    if relaxed == 'second':
        outcomes['s'] = _outcomes(_kind())['r']
    native, publication, candidates, _ = _packet(outcomes, _calendar(['夜', '朝'], ['2026-12-20 19:00'] * 2))
    assert candidates and not conflicting_candidates(candidates, outcomes, native, publication)


@settings(deadline=None, max_examples=20)
@given(st.booleans(), st.booleans())
def test_exact_sources_drop_other_pages_but_not_listing_records(reverse, listed):
    pages = [{'url': f'https://arts.test/{i}', 'document_title': name, 'atomic_text_capture': True, 'text': f'{name}\n本文'}
             for i, name in enumerate(('夜', 'ليل'))]
    outcomes = _outcomes(_kind())
    native, publication, candidates, _ = _packet(outcomes, *(reversed(pages) if reverse else pages))
    if listed:
        candidates = {key: {**row, 'listing_row': True} for key, row in candidates.items()}
    conflicts = conflicting_candidates(candidates, outcomes, native, publication,
                                       exact_source_urls=('https://arts.test/0',))
    assert {candidates[key]['page_url'] for key in conflicts} == (set() if listed else {'https://arts.test/1'})
    assert set(conflicts.values()) <= {'different_source'}
    assert not conflicting_candidates(candidates, outcomes, native, publication)


def _detail(url, name, lead, *, repeated=2):
    return {'url': url, 'document_title': name, 'primary_heading': name, 'atomic_text_capture': True,
            'headings': [{'level': 1, 'text': name}],
            'text': '\n'.join([*[name] * repeated, 'メニュー', '', name, lead, '説明文です。'])}


@settings(deadline=None, max_examples=25)
@given(st.permutations([('夜の記録', '2026 劇映画'), ('ليل', '2026 وثائقي'), ('Ночь', '2026 Драма')]),
       st.integers(0, 2), st.integers(1, 3))
def test_page_lead_contradiction_removes_only_its_own_pick(rows, rejected, repeated):
    outcomes = _outcomes(_kind())
    documents = [_detail(f'https://arts.test/{i}', *row, repeated=repeated) for i, row in enumerate(rows)]
    native, publication, candidates, text = _packet(outcomes, *documents)
    shown = {doc['source_url']: doc['page_lead'] for doc in json.loads(text.splitlines()[-2])[0]['documents']}
    items = []
    for i, (name, lead) in enumerate(rows):
        own = shown[f'https://arts.test/{i}']
        assert lead in own['value'].splitlines()
        identity = next(key for key, row in candidates.items() if row['page_title'] == name)
        items.append({'outcome': 'r', 'title': {'evidence_ref': identity}, 'fields': [{
            'id': 'kind', 'publication_status': 'contradicted' if i == rejected else 'supported',
            'statement': lead, 'evidence': {'evidence_ref': own['evidence_ref']}}]})
    reviewed = _project_itemized_research(items, outcomes, native, publication=publication)
    assert {item.presentation.title: item.disqualified for item in reviewed} == {
        name: i == rejected for i, (name, _) in enumerate(rows)}


@given(st.sampled_from(['劇映画', 'Drama', 'دراما']), st.booleans())
def test_page_lead_never_isolates_a_related_item(other, near):
    from nullion.source_context_projection import native_page_lead

    document = _detail('https://arts.test/a', '夜の記録', '2026 記録映画', repeated=0)
    document['text'] = '\n'.join(['夜の記録', '2026 記録映画', '説明' * (5 if near else 150), '関連作品', '夜の記録', f'1998 {other}'])
    lead = native_page_lead(document)
    assert (lead is not None) == near
    assert not lead or lead[1].splitlines()[0] == '2026 記録映画' and document['text'][lead[0]:].startswith(lead[1])


@settings(deadline=None, max_examples=20)
@given(st.booleans(), NAMES)
def test_a_page_of_records_has_no_page_lead(sections, names):
    """Text under a listing's heading belongs to one of its records, never to a sibling."""
    page = _calendar(names, ['2026 劇映画'] * len(names))
    if not sections:
        del page['section_records']
    title = '一覧\n'
    for link in page['links']:
        link['listing_spans']['text'] = [at + len(title) for at in link['listing_spans']['text']]
    page.update(text=title + page['text'], document_title='一覧', primary_heading='一覧', headings=[{'level': 1, 'text': '一覧'}])
    _, _, _, text = _packet(_outcomes(_kind()), page)
    assert 'page_lead' not in text


@given(st.sampled_from(['publisher_article', 'publisher_collection', 'no_heading', 'optional']))
def test_page_lead_is_offered_only_for_a_condition_on_an_item_page(mode):
    document = _detail('https://arts.test/a', '夜の記録', '2026 劇映画')
    if mode == 'no_heading':
        document.update(text='説明文です。')
    elif mode != 'optional':
        document[mode] = True
    _, _, _, text = _packet(_outcomes(_kind(required=mode != 'optional')), document)
    assert 'page_lead' not in text


@given(st.integers(1, 3), st.booleans())
def test_new_picks_owe_a_verdict_while_retained_updates_do_not(count, optional):
    from types import SimpleNamespace

    from jsonschema import Draft202012Validator
    from nullion.llama_research_writer import _publication_tool_with_slots, _slot_adapter
    from nullion.request_outcomes import research_answer_definition

    outcomes = {str(i): _outcomes(_kind(required=not optional), {'id': 'note', 'label': '補足', 'kind': 'fact', 'required': False})['r']
                for i in range(count)}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes, open_issues={}))
    tool = _publication_tool_with_slots(tool, {key: _slot_adapter(('kind', 'note')) for key in outcomes},
                                        {'E1': {'page_title': '夜'}}, {}, outcomes)
    item = Draft202012Validator(tool['input_schema']['properties']['items']['items'])
    missing = {'status': 'missing'}
    assert item.is_valid({'outcome': '0', 'candidate_id': 'E1', 'fields': {'kind': missing}})
    assert item.is_valid({'outcome': '0', 'candidate_id': 'E1', 'fields': {'note': missing}}) == optional
    assert item.is_valid({'outcome': '0', 'retained_item': 1, 'fields': {'note': missing}})


@given(st.sampled_from(['genre', 'category']), st.lists(st.sampled_from(['ドラマ', 'وثائقي', 'Krimi']), min_size=1, max_size=3, unique=True),
       st.booleans())
def test_page_category_comes_from_its_own_markup(key, kinds, own):
    from nullion.plugins.browser_plugin.page_metadata import captured_page_metadata

    page = 'https://arts.test/a'
    block = '<script type="application/ld+json">' + json.dumps({'@context': 'https://schema.org', '@type': 'CreativeWork', 'name': '夜',
                        'url': page if own else page + '/other', key: kinds if len(kinds) > 1 else kinds[0]}) + '</script>'
    fields = {row['label']: row['value'] for row in captured_page_metadata([block], page)}
    assert fields.get('Category') == (', '.join(kinds) if own else None)
