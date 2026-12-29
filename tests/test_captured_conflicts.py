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


def _detail(url, name, lead, *, repeated=2):
    return {'url': url, 'document_title': name, 'primary_heading': name, 'atomic_text_capture': True,
            'headings': [{'level': 1, 'text': name}],
            'text': '\n'.join([*[name] * repeated, 'メニュー', '', name, lead, '説明文です。'])}


@given(st.sampled_from(['genre', 'category']), st.lists(st.sampled_from(['ドラマ', 'وثائقي', 'Krimi']), min_size=1, max_size=3, unique=True),
       st.booleans())
def test_page_category_comes_from_its_own_markup(key, kinds, own):
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    page = 'https://arts.test/a'
    block = '<script type="application/ld+json">' + json.dumps({'@context': 'https://schema.org', '@type': 'CreativeWork', 'name': '夜',
                        'url': page if own else page + '/other', key: kinds if len(kinds) > 1 else kinds[0]}) + '</script>'
    fields = {row['label']: row['value'] for row in captured_page_evidence([block], page)[0]}
    assert fields.get('Category') == (', '.join(kinds) if own else None)
