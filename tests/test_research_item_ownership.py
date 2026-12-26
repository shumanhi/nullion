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


@pytest.mark.parametrize('entries', [
    [('Exhumation', 'Ada Bell', 'A detective returns.'), ('Fetal Position', 'Bo Chen', 'A startup hides a secret.'),
     ('Fabrications', 'Cy Dorn', 'Stories of near futures.')],
    [('光の庭', '山田', '北館の物語。'), ('夜の海', '佐藤', '港の物語。')],
    [('Drill X', '$19.99', 'Cordless.'), ('Drill X Pro', '$29.99', 'Brushless.')],
])
@pytest.mark.parametrize('reverse', [False, True])
def test_items_in_one_section_never_share_facts(entries, reverse):
    from nullion.request_outcomes import register_excerpt_reference
    from nullion.research_evidence_nodes import PublicationEvidence

    detail = '\n\n'.join(f'{name} — {maker}\n{plot}' for name, maker, plot in entries)
    read = _read({'document_title': 'Guide', 'text': detail, 'section_records': [{'title': '1', 'detail': detail}]})
    publication = PublicationEvidence()
    ref = register_excerpt_reference(read, '/documents/0/section_records/0/detail', 0, detail, publication=publication)
    publication.admit([ref])
    fields = [{'id': 'maker', 'label': 'M', 'kind': 'fact'}, {'id': 'plot', 'label': 'P', 'kind': 'fact'}]
    items = [{'title': {'evidence_ref': ref, 'quote': name, 'context': f'{name} — {maker}'}, 'fields': [
        {'id': 'maker', 'statement': maker, 'publication_status': 'supported', 'evidence': {'evidence_ref': ref}},
        {'id': 'plot', 'statement': plot, 'publication_status': 'supported',
         'evidence': {'evidence_ref': ref, 'quote': plot}}]} for name, maker, plot in entries]
    rows, diagnostics = _project(items[::-1] if reverse else items, fields, read, publication)
    assert diagnostics['merged_items'] == 0
    shown = {row.presentation.title: tuple(f.statement or f.value for f in row.presentation.fields) for row in rows}
    assert shown == {name: (maker, plot) for name, maker, plot in entries}
    # The same place quoted again is still the same item.
    again, diagnostics = _project([items[0], items[0]], fields, read, publication)
    assert len(again) == 1 and diagnostics['merged_items'] == 1


@pytest.mark.parametrize('two_passes', [False, True])
@pytest.mark.parametrize('contradicted', [False, True])
def test_one_item_named_in_a_heading_and_in_the_text_stays_one_item(two_passes, contradicted):
    from nullion.request_outcomes import _merge_reviewed_items, register_excerpt_reference, register_field_reference
    from nullion.research_evidence_nodes import PublicationEvidence

    detail = 'Drill X\nMade by Acme.\nSold out everywhere.\nVerdict: Drill X wins.'
    read = _read({'document_title': 'Guide', 'text': detail, 'section_records': [{'title': 'Drill X', 'detail': detail}]})
    publication = PublicationEvidence()
    text = register_excerpt_reference(read, '/documents/0/section_records/0/detail', 0, detail, publication=publication)
    head = register_field_reference(read, '/documents/0/section_records/0/title', 'Drill X', publication=publication)
    publication.admit([text, head])
    fields = [{'id': 'maker', 'label': 'M', 'kind': 'fact'}, {'id': 'stock', 'label': 'In stock', 'kind': 'fact',
                                                             'qualifies_item': True}]
    status = 'contradicted' if contradicted else 'supported'
    first = {'title': {'evidence_ref': head}, 'fields': [
        {'id': 'maker', 'statement': 'Acme', 'publication_status': 'supported', 'evidence': {'evidence_ref': text}}]}
    second = {'title': {'evidence_ref': text, 'quote': 'Drill X', 'context': 'Verdict: Drill X'}, 'fields': [
        {'id': 'stock', 'statement': 'Sold out everywhere.', 'publication_status': status,
         'evidence': {'evidence_ref': text, 'quote': 'Sold out everywhere.'}}]}
    outcomes = {'list': {'itemized': {'allow_alternative_items': True, 'fields': fields}}}
    if two_passes:
        rows = ()
        for item in (first, second):
            found, _ = _project([item], fields, read, publication)
            rows = _merge_reviewed_items(rows, found, outcomes)
    else:
        rows, _ = _project([first, second], fields, read, publication)
    # A later contradiction removes the retained item. In one pass it stays, without the refuted fact.
    assert len(rows) == (0 if contradicted and two_passes else 1)
    if rows:
        assert [bool(f.statement or f.value) for f in rows[0].presentation.fields] == [True, not contradicted]


@pytest.mark.parametrize('text, quote, expected', [
    ('$29.99\n$29\n.\n99', '$29.99', '$29.99'), ('$129.99 then $29.99', '29.99', '29.99'),
    ('4.5 of 5\n14.5 of 5', '4.5 of 5', '4.5 of 5'), ('1.29.99', '29.99', None), ('29.995', '29.99', None),
    ('Ultra', 'Ult', None), ('', ' ', None),
])
def test_a_repeated_quote_is_never_cut_out_of_a_longer_value(text, quote, expected):
    from nullion.evidence_alignment import first_whole_quote

    span = first_whole_quote(text, quote)
    assert (text[slice(*span)] if span else None) == expected
    if span:
        assert not text[:span[0]].endswith(('1', '1.'))


@pytest.mark.parametrize('own_page, dated', [(True, False), (False, False), (True, True)])
def test_a_repeated_price_counts_only_on_the_items_own_page(own_page, dated):
    from nullion.request_outcomes import register_excerpt_reference, register_field_reference
    from nullion.research_evidence_nodes import PublicationEvidence

    title = 'Filament PP 1 kg'
    body = f'{title}\n4.7\n$29.99\n$29\n.\n99\nSubscribe\n$29.99'
    # A native detail page shows its own title once. A guide only mentions the item.
    read = _read({'document_title': title if own_page else 'Filament guide', 'text': body,
                  **({'observed_title': title, 'observed_text': body, 'primary_heading': title} if own_page else {})})
    publication = PublicationEvidence()
    pointer = '/documents/0/' + ('observed_text' if own_page else 'text')
    text = register_excerpt_reference(read, pointer, 0, body, publication=publication)
    refs = [text]
    if own_page:
        refs.append(register_field_reference(read, '/documents/0/observed_title', title, publication=publication))
    publication.admit(refs)
    head = {'evidence_ref': refs[-1]} if own_page else {'evidence_ref': text, 'quote': title}
    field = {'id': 'price', 'label': 'Price', 'kind': 'fact', **({'order_by_date': True} if dated else {})}
    rows, diagnostics = _project([{'title': head, 'fields': [
        {'id': 'price', 'statement': '$29.99', 'publication_status': 'supported',
         'evidence': {'evidence_ref': text, 'quote': '$29.99'}}]}], [field], read, publication)
    shown = [value for row in rows for f in row.presentation.fields if (value := f.statement or f.value)]
    assert shown == (['$29.99'] if own_page and not dated else [])


EVENT = '2026-12-22T21:00:00'


@pytest.mark.parametrize('name, quote, shown', [
    ('Hamilton', None, True), ('Hamilton', 'December 22, 2026', True), ('Hamilton | Teatro', '22 décembre', True),
    ('Hamilton', 'December 23, 2026', False), ('Hamilton', 'Dec 23', False), ('Hamilton', 'Wed, Dec 23 at 7:00 PM', False),
    ('Wicked', None, False), ('Wicked', 'December 22, 2026', False), ('Hamilton', 'Tonight', True),
    ('Hamilton', 'Dec 22 at 9:00 PM', True), ('Hamilton', 'December 22, 2026 Doors 8:00 PM', True),
    ('Hamilton', 'Dec 22 at 8:00 PM CT', True), ('Hamilton', '9 – 11 PM', True),
])
def test_an_events_date_answers_only_for_its_own_name_and_day(name, quote, shown):
    from nullion.request_outcomes import register_field_reference
    from nullion.research_evidence_nodes import CapturedPage, PublicationEvidence

    read = _read({'document_title': name, 'text': 'x', 'structured_metadata': [
        {'label': 'Event date', 'value': EVENT, 'event_name': 'Hamilton'}]})
    publication = PublicationEvidence()
    ref = register_field_reference(read, '/documents/0/structured_metadata/0/value', EVENT, publication=publication)
    publication.admit([ref])
    window = {'match': 'schedule', 'start': '2026-12-22', 'end': '2026-12-22'}
    value = publication.structured_date(CapturedPage(verified=True, event_ref=ref), URL, {'read': read},
                                        {'date_window': window}, cited=False, names=(name,), quote=quote)
    assert value == (EVENT if shown else None)


@pytest.mark.parametrize('raw, quote, other', [
    ('2026-12-23T00:00:00+00:00', 'December 22, 2026', False), ('2026-12-23T00:00:00Z', 'December 23, 2026', False),
    ('2026-12-23T00:00:00Z', 'December 20, 2026', True), ('2026-12-22T19:00:00-05:00', 'December 23, 2026', True),
    ('2026-12-22T19:00:00-05:00', 'Dec 22 at 6:00 PM CT', False), ('2026-12-22', 'Dec 23', True),
    ('2026-12-22', 'Tonight', False), ('2027-01-01T02:00:00Z', 'Thu, Dec 31 at 9:00 PM', False),
    ('2027-01-01T02:00:00Z', 'Dec 31', False), ('2026-12-31T22:00:00Z', 'Jan 1 at 7:00', False),
    ('2027-01-01T02:00:00Z', 'Dec 29', True), ('2027-01-01T02:00:00Z', 'December 31, 2027', True)])
def test_a_quote_disagrees_only_when_it_shows_another_day(raw, quote, other):
    from nullion.research_evidence_nodes import _quote_names_another_day

    assert _quote_names_another_day(quote, raw) is other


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
