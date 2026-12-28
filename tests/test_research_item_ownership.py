"""Items listed on one page keep their own facts, and each fact stays with its own item."""
import pytest

from nullion.tools import ToolResult

URL = 'https://example.test/list'


def _read(document, url=URL):
    return ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'}],
        'documents': [{'url': url, 'atomic_text_capture': True, 'links': [], **document}]})


def _project(items, fields, read, publication):
    from nullion.request_outcomes import _project_itemized_research

    diagnostics = {}
    rows = _project_itemized_research(
        [{'outcome': 'list', **item} for item in items],
        {'list': {'itemized': {'allow_alternative_items': True, 'fields': fields}}},
        {'read': read}, publication=publication, diagnostics=diagnostics)
    return rows, diagnostics


EVENT = '2026-12-22T21:00:00'


@pytest.mark.parametrize('event, names, same', [
    ('New York Knicks vs. Boston Celtics', ['Knicks vs. Celtics'], True),
    ('Night at the Opera', ['Night at the Museum'], False), ('Yoga Class Level 1', ['Yoga Class Level 2'], False),
    ('The Nutcracker (Matinee)', ['The Nutcracker (Evening)'], False), ('Jazz Night', ['Jazz Night at Blue Note'], True),
    ('New York Knicks vs. Boston Celtics', ['Knicks game', 'New York Knicks vs. Boston Celtics'], True),
    ('Romeo and Juliet', ['Romeo & Juliet'], True), ('Les Misérables', ['Les Miserables'], True),
    ('Beyoncé', ['BEYONCE live'], True), ('くるみ割り人形', ['くるみ割り人形 公演'], True), (None, ['Anything'], True),
    ('Blue Lake', ['Red Lake'], False), ('Wicked', ['Hamilton'], False), ('夜の海', ['光の庭'], False)])
def test_an_event_is_recognised_however_its_name_is_written(event, names, same):
    from nullion.evidence_alignment import event_names_item

    assert event_names_item(event, *names) is same


@pytest.mark.parametrize('event, start', [
    ('Red Lake', True), ('Red Lake at The Hall', True), (None, True), ('Blue Lake', False)])
def test_a_page_clock_ignores_an_event_of_another_name(event, start):
    from datetime import UTC

    from nullion.research_page_dates import PageClock, event_start

    row = {'label': 'Event date', 'value': '2026-12-24T19:00:00', **({'event_name': event} if event else {})}
    output = {'documents': [{'url': URL, 'document_title': 'Red Lake', 'text': 'Dec 24 7 PM', 'structured_metadata': [row]}]}
    page = PageClock.read(output, '/documents/0/text', UTC, 'Red Lake')
    assert bool(event_start('Dec 24 7 PM', page)) is start


@pytest.mark.parametrize('names, saved', [(['Hamilton'], 'Hamilton'), (['Hamilton', 'Wicked'], None), ([''], None)])
def test_a_page_saves_which_event_its_date_belongs_to(names, saved):
    import json

    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    page = 'https://example.test/show'
    markup = ['<script type="application/ld+json">' + json.dumps({
        '@context': 'https://schema.org', '@type': 'TheaterEvent', 'url': page, 'startDate': EVENT, 'name': name,
    }) + '</script>' for name in names]
    rows = [row for row in captured_page_evidence(markup, page)[0] if row['label'] == 'Event date']
    assert [row['value'] for row in rows] == [EVENT]
    assert rows[0].get('event_name') == saved
