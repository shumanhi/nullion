"""One item is listed once, however often it was reported. Anything that differs keeps both."""
import pytest

from nullion.captured_rows import page_marks
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, PageEvidence

TOP = ['Berlin – Bonn', 'Fr 25']
ONE = [('Zug 51', '7:12', '45 €'), ('Zug 53', '7:25', '90 €'), ('Zug 55', '8:40', '60 €')]
TWO = [('Zug 61', '9:12', '45 €'), ('Zug 63', '9:25', '90 €'), ('Zug 65', '10:40', '60 €')]


def add(evidence, rows, top=TOP, end=(), controls=(), number=None, url='https://bahn.example/', marked=True):
    lines, marks, words, at = [*top], [], [], sum(len(line) + 1 for line in top)
    for row in rows:
        size = len('\n'.join(row))
        marks.append([at, at + size, 1, 1])
        for look, cell in enumerate(row):
            words.append([at, at + len(cell), min(look, 2)])
            at += len(cell) + 1
        lines += row
    text = '\n'.join([*lines, *end])
    evidence.pages.append({
        'source_id': len(evidence.pages), 'url': url, 'title': '', 'path': None, 'captured_at': 1.0, 'visible_text': text,
        'text': text, 'text_lines': text.splitlines(), 'controls': list(controls), 'control_places': [None] * len(controls),
        'pager': [{'more': True, 'number': number, 'next': f'n{number + 1}', 'numbered': [[n, f'n{n}'] for n in (1, 2, 3) if n != number],
                   'controls': ['n1', 'n2', 'n3', 'n4']}]
        if number else [], **page_marks(text, {'marks': marks if marked else [], 'words': words})})
    return evidence


def tell(evidence, *items, page=-1, whole=False, date=False, status='answered'):
    """Report these items of one page, each with its price. ``whole`` cites the row, and otherwise the name."""
    source = evidence.pages[page]
    lines = source['text_lines']

    def cite(first, last=None):
        return {'source_id': source['source_id'], 'start_line': first, 'end_line': first if last is None else last}
    rows = []
    for name in items:
        at = lines.index(name)
        rows += [{'label': '列車', 'semantic_role': 'entity', 'text_selection': cite(at, at + 2 if whole else at)},
                 {'label': 'Preis' if whole else 'preis_ab', 'semantic_role': 'attribute', 'entity_index': len(rows),
                  'text_selection': cite(at + 2)}]
    if date:
        rows.append({'label': '日付', 'semantic_role': 'context', 'entity_indices': list(range(0, len(rows), 2)),
                     'text_selection': cite(1)})
    evidence.retain(BrowserReport(goal_status=status, next_action='report', observations=rows))


def shown(evidence):
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    rows = result['observations']
    assert [row['native_observation_index'] for row in rows] == list(range(len(rows)))
    for row in rows:
        if (item := row.get('native_entity_index')) is not None:
            assert rows[item]['semantic_role'] == 'entity' and rows[item]['source_id'] == row['source_id']
        assert row['value'] in evidence.pages[row['source_id']]['visible_text']
    return [(row['value'].split('\n')[0], [fact['value'] for fact in rows if fact.get('native_entity_index') == index])
            for index, row in enumerate(rows) if row['semantic_role'] == 'entity']


def start():
    return PageEvidence('w', BrowserPolicy())


@pytest.mark.parametrize('first,second', [(False, True), (True, False), (True, True), (False, False)])
def test_a_page_that_is_read_again_adds_no_second_copy_of_its_items(first, second):
    evidence = add(add(start(), ONE, number=1), TWO, number=2)
    tell(evidence, 'Zug 51', 'Zug 53', page=0, whole=first, date=True)
    tell(evidence, 'Zug 61', whole=first)
    # The page says something more at its end when it is opened again.
    add(evidence, ONE, end=['1 – 3'], number=1)
    tell(evidence, 'Zug 51', 'Zug 53', 'Zug 55', whole=second, date=True)
    assert shown(evidence) == [('Zug 51', ['45 €']), ('Zug 53', ['90 €']), ('Zug 61', ['45 €']), ('Zug 55', ['60 €'])]
    dates = [row for row in evidence.result(error=None, elapsed=1, steps=1, done=True)['observations'] if row['label'] == '日付']
    assert sorted(len(row['native_entity_indices']) for row in dates) == [1, 2]
    assert len(evidence.observations) > len(evidence._once()[0])


@pytest.mark.parametrize('back,url,copies', [
    ('n1', '?page=1', 1), ('n1', '#', 1), ('a7', '#', 1), ('a7', '?page=1', 2)], ids=['page turn', 'empty anchor', 'anchor link', 'other link'])
def test_another_address_is_the_same_page_only_after_a_page_turn(back, url, copies):
    evidence = start()
    for action, rows, number, address in (('a1', ONE, 1, ''), ('n2', TWO, 2, '?page=2'), (back, ONE, 1, url)):
        evidence.note_action(action, 'click')
        add(evidence, rows, number=number, url='https://bahn.example/' + address)
        evidence.pages[-1]['list_from'] = evidence._list_from
        tell(evidence, rows[0][0])
    assert [name for name, _ in shown(evidence)].count('Zug 51') == copies


@pytest.mark.parametrize('address', ['', '?page=2'])
def test_rows_that_read_the_same_on_two_pages_are_two_items(address):
    evidence = start()
    for number, rows, url in ((1, ONE, ''), (2, [ONE[0], *TWO[1:]], address), (1, ONE, '')):
        evidence.note_action(f'n{number}', 'click')
        add(evidence, rows, number=number, url='https://bahn.example/' + url)
        evidence.pages[-1]['list_from'] = evidence._list_from
        tell(evidence, 'Zug 51')
    assert shown(evidence) == [('Zug 51', ['45 €']), ('Zug 51', ['45 €'])]


@pytest.mark.parametrize('second,items', [([ONE[0], *TWO[1:]], 2), (ONE, 1)], ids=['other rows below', 'same text'])
@pytest.mark.parametrize('pagers', [
    ([], []),
    ([{'more': True, 'number': None}], [{'more': True, 'number': None}]),
    ([{'more': True, 'number': 25}, {'more': True, 'number': None}],) * 2,
], ids=['no navigation', 'no number', 'days beside a navigation without numbers'])
def test_without_a_page_number_only_the_same_text_is_the_same_page(pagers, second, items):
    evidence = start()
    for rows, pager in zip((ONE, second), pagers):
        add(evidence, rows)
        evidence.pages[-1].update(pager=[{'next': None, 'numbered': [], 'controls': [], **part} for part in pager], list_from=0)
        tell(evidence, 'Zug 51')
    assert shown(evidence) == [('Zug 51', ['45 €'])] * items


def test_every_page_navigation_has_to_show_the_same_number():
    evidence = start()
    for number, rows in ((1, ONE), (2, [ONE[0], *TWO[1:]])):
        add(evidence, rows, number=number)
        evidence.pages[-1]['pager'].insert(0, {'more': True, 'number': 25, 'next': None, 'numbered': [], 'controls': []})
        tell(evidence, 'Zug 51')
    assert shown(evidence) == [('Zug 51', ['45 €'])] * 2


def test_a_detail_that_a_later_report_adds_goes_to_the_item_that_is_kept():
    evidence = add(start(), ONE, number=1)
    tell(evidence, 'Zug 51')
    add(evidence, ONE, end=['1 – 3'], number=1)
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '列車', 'semantic_role': 'entity', 'text_selection': {'source_id': 1, 'start_line': 2, 'end_line': 4}},
        {'label': '出発', 'semantic_role': 'attribute', 'entity_index': 0, 'text_selection': {'source_id': 1, 'start_line': 3, 'end_line': 3}}]))
    assert shown(evidence) == [('Zug 51', ['45 €', '7:12'])]


STRIP = [{'tag': 'BUTTON', 'text': 'Fr 25', 'selected': True}, {'tag': 'BUTTON', 'text': 'Sa 26', 'selected': False}]


@pytest.mark.parametrize('changed', [
    {'rows': [('Zug 51', '7:12', '49 €'), *ONE[1:]]}, {'top': ['Berlin – Bonn', 'Sa 26']}, {'url': 'https://bahn.example/?d=26'},
    {'controls': [{**STRIP[0], 'selected': False}, {**STRIP[1], 'selected': True}]},
    {'controls': [*STRIP, {'tag': 'INPUT', 'value': '26.12.'}]},
], ids=['price', 'date in the text', 'address', 'chosen date', 'date in a field'])
def test_a_page_that_differs_keeps_its_own_items(changed):
    evidence = add(start(), ONE, controls=STRIP)
    tell(evidence, 'Zug 51')
    add(evidence, changed.pop('rows', ONE), **{'controls': STRIP, **changed})
    tell(evidence, 'Zug 51')
    assert [name for name, _ in shown(evidence)] == ['Zug 51', 'Zug 51']


def test_only_a_marked_row_shows_that_two_citations_are_one_item():
    for marked in (True, False):
        evidence = add(start(), ONE, marked=marked)
        tell(evidence, 'Zug 51')
        tell(evidence, 'Zug 51', whole=True)
        assert len(shown(evidence)) == (1 if marked else 2)


def test_two_items_of_one_report_and_two_alike_in_one_row_stay_two():
    evidence = add(start(), [('山の店', '19:00', '19:30'), ('海の店', '20:00', '20:30')])
    page = evidence.pages[0]

    def item(first, last):
        return {'label': '空席', 'semantic_role': 'entity', 'text_selection': {'source_id': 0, 'start_line': first, 'end_line': last}}

    def send(*rows):
        evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=list(rows)))
    page['words'] = [(start, end, 1 if page['visible_text'][start:end][0].isdigit() else 0) for start, end, _ in page['words']]
    send(item(2, 4))
    send(item(3, 3))   # One of two times in that row.
    send(item(6, 6), item(5, 7))  # One report tells these two apart.
    send(item(5, 6))  # A part of the row that holds both.
    assert len(shown(evidence)) == 5


def test_the_name_of_a_control_counts_when_its_place_shows_the_same_words():
    for label, count in (('51 Zug', 1), ('19:00', 2)):  # The words in another order, and the hidden name of an icon.
        evidence = add(start(), ONE, controls=[{'tag': 'A', 'text': '', 'label': label, 'visible': True, 'disabled': False}])
        row = evidence.pages[0]['marks'][0][:2]
        evidence.pages[0].update(control_places=[None], control_around=[row])
        tell(evidence, 'Zug 51')
        evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
            {'label': '列車', 'semantic_role': 'entity', 'source_id': 0, 'control_index': 0, 'control_property': 'label'}]))
        result = evidence.result(error=None, elapsed=1, steps=1, done=True)
        assert sum(row['semantic_role'] == 'entity' for row in result['observations']) == count


def test_the_model_sees_what_it_reported_and_no_page_is_offered_twice():
    evidence = add(start(), ONE, number=1)
    assert evidence.reported_so_far() == {}
    tell(evidence, 'Zug 51', page=0)
    assert evidence.next_page() == 'n2'
    tell(add(evidence, TWO, number=2), 'Zug 61', 'Zug 63')
    assert evidence.next_page() == 'n3'
    add(evidence, ONE, end=['1 – 3'], number=1)
    tell(evidence, 'Zug 51')
    told = evidence.reported_so_far()['already_reported']
    assert [(page['source_id'], page['items']) for page in told['pages']] == [(0, ['Zug 51']), (1, ['Zug 61', 'Zug 63'])]
    assert told['pages_of_the_list_read'] == [1, 2] and evidence.next_page() == 'n3'
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert result['listing_coverage'] == {'rows_beside_reported_were_read': False, 'pages_read': [1, 2],
                                          'first_row_after_the_reported_ones': 'Zug 65 10:40 60 €'}
    assert any('more pages of this list' in row for row in result['unknowns'])


def test_the_pages_of_another_search_do_not_count_as_read():
    evidence = add(add(start(), ONE, number=1), TWO, number=2)
    tell(evidence, 'Zug 61')
    add(evidence, ONE, top=['Berlin – Bonn', 'Sa 26'], number=1)
    tell(evidence, 'Zug 51')
    assert evidence.next_page() == 'n2'
    assert evidence.reported_so_far()['already_reported']['pages_of_the_list_read'] == [1]


FIELD = {'tag': 'INPUT', 'label': 'Datum', 'text': '', 'value': '25.12.'}
SORT = {'tag': 'SELECT', 'label': 'Sort', 'text': '', 'value': 'time'}


def read_two_pages(**page):
    evidence = start()
    for number, rows in ((1, ONE), (2, TWO)):
        evidence.note_action(f'n{number}')
        tell(add(evidence, rows, number=number, **page), rows[0][0], rows[1][0])
    assert evidence.reported_so_far()['already_reported']['pages_of_the_list_read'] == [1, 2]
    return evidence


@pytest.mark.parametrize('before,after', [
    ({'controls': [FIELD]}, {'controls': [{**FIELD, 'value': '26.12.'}]}),
    ({'controls': [SORT]}, {'controls': [{**SORT, 'value': 'price'}]}),
    ({'controls': STRIP}, {'controls': [{**STRIP[0], 'selected': False}, {**STRIP[1], 'selected': True}]}),
    ({'top': TOP}, {'top': ['Berlin – Bonn', 'Sa 26']}),
    ({}, {}),  # The page marks the new date in a way that no capture has, and the same trains run on it.
], ids=['date field', 'sorting', 'chosen date', 'date in the text', 'unseen'])
@pytest.mark.parametrize('opens', [1, 3])
@pytest.mark.parametrize('action', ['a7', 'n1'], ids=['own action', 'page turn'])
def test_nothing_read_or_reported_counts_after_any_other_change(before, after, opens, action):
    if not after and action == 'n1':
        return  # Only the page was turned, and nothing changed.
    evidence = read_two_pages(**before)
    evidence.note_action(action, 'click')
    add(evidence, ONE, number=opens, **{**before, **after})
    assert evidence.reported_so_far() == {}
    tell(evidence, 'Zug 51')
    told = evidence.reported_so_far()['already_reported']
    assert [page['items'] for page in told['pages']] == [['Zug 51']] and told['pages_of_the_list_read'] == [opens]
    assert evidence.next_page() == f'n{opens + 1}'
    coverage = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert coverage['report_status'] == 'partial' and coverage['listing_coverage'] == {
        'rows_beside_reported_were_read': False, 'pages_read': [opens], 'first_row_after_the_reported_ones': 'Zug 53 7:25 90 €'}


@pytest.mark.parametrize('method,kept', [('scroll', True), ('hover', True), ('click', False), ('fill', False), ('press', False)])
def test_looking_around_forgets_nothing(method, kept):
    evidence = read_two_pages()
    evidence.note_action('a7', method)
    add(evidence, TWO, number=2)
    assert bool(evidence.reported_so_far()) == kept



def test_going_back_to_an_earlier_capture_shows_what_was_reported_from_it():
    evidence = read_two_pages(controls=[FIELD])
    evidence.note_action('a7')
    add(evidence, ONE, number=1, controls=[{**FIELD, 'value': '26.12.'}])
    assert evidence.reported_so_far() == {}  # The same trains on another date are new.
    evidence.note_shown(evidence.page_state(source_id=1))
    told = evidence.reported_so_far()['already_reported']
    assert [(page['source_id'], page['items']) for page in told['pages']] == [(1, ['Zug 61', 'Zug 63'])]
    assert told['pages_of_the_list_read'] == [1]  # Still the list that is open now.
    evidence.note_shown(evidence.page_state())
    assert evidence.reported_so_far() == {}


def test_other_rows_on_a_page_that_was_read_are_another_list():
    evidence = read_two_pages()
    evidence.note_action('n1')
    tell(add(evidence, [('Zug 91', '6:12', '15 €'), ('Zug 93', '6:25', '20 €')], number=1), 'Zug 91')
    assert evidence.next_page() == 'n2'
    told = evidence.reported_so_far()['already_reported']
    assert told['pages_of_the_list_read'] == [1] and [page['items'] for page in told['pages']] == [['Zug 91']]


def test_the_numbers_above_a_list_are_no_part_of_the_search():
    evidence = start()
    for number, rows in ((1, ONE), (2, TWO)):
        controls = [{'tag': 'A', 'text': str(n), 'selected': n == number} for n in (1, 2)]
        page = add(evidence, rows, top=['12', *TOP], number=number, controls=controls).pages[-1]
        page['pager'][0].update(at=0, end=2)
        page['control_places'] = [(0, 1), (1, 2)]
        tell(evidence, rows[0][0])
    assert evidence.reported_so_far()['already_reported']['pages_of_the_list_read'] == [1, 2]


OTHER = {'more': False, 'number': 1, 'next': None, 'numbered': [], 'controls': ['r1']}


@pytest.mark.parametrize('order', [1, -1])
def test_other_navigation_at_its_end_does_not_make_the_list_complete(order):
    evidence = add(start(), ONE, number=1)
    evidence.pages[0]['pager'] = [*evidence.pages[0]['pager'], OTHER][::order]
    tell(evidence, *(row[0] for row in ONE))
    # Nothing says which navigation belongs to the list, so nothing is remembered.
    assert evidence.reported_so_far() == {}
    assert evidence.result(error=None, elapsed=1, steps=1, done=True)['report_status'] == 'partial'


def test_the_end_of_one_list_does_not_make_the_same_rows_of_another_date_complete():
    evidence = start()  # Only a class marks the date, and the same trains run on both.
    for number, rows in ((1, ONE), (2, TWO), (1, ONE)):
        add(evidence, rows, number=number)
        evidence.pages[-1]['pager'][0]['more'] = number < 2
        tell(evidence, *(row[0] for row in rows))
    assert evidence.result(error=None, elapsed=1, steps=1, done=True)['report_status'] == 'partial'


def test_two_names_for_one_detail_keep_the_one_that_says_more():
    evidence = add(add(start(), ONE, number=1), ONE, end=['1 – 3'], number=1)
    for source, label in ((0, 'price'), (1, 'lowest price'), (1, 'ice')):
        evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
            {'label': '列車', 'semantic_role': 'entity', 'text_selection': {'source_id': source, 'start_line': 2, 'end_line': 2}},
            {'label': label, 'semantic_role': 'attribute', 'entity_index': 0, 'value': '45 €',
             'text_selection': {'source_id': source, 'start_line': 4 - (label == 'ice'), 'end_line': 4}}]))
    rows = evidence.result(error=None, elapsed=1, steps=1, done=True)['observations']
    assert [row['label'] for row in rows if row['semantic_role'] == 'attribute'] == ['lowest price', 'ice']


def test_a_long_result_shows_the_model_the_newest_names():
    evidence = add(start(), [(f'Zug {n}', f'{n}:12', f'{n} €') for n in range(100, 140)], number=1)
    for first in (100, 120):
        tell(evidence, *(f'Zug {n}' for n in range(first, first + 20)))
    add(evidence, [(f'Zug {n}', f'{n}:12', f'{n} €') for n in range(200, 240)], number=2)
    for first in (200, 220):
        tell(evidence, *(f'Zug {n}' for n in range(first, first + 20)))
    pages = evidence.reported_so_far()['already_reported']['pages']
    assert [(page['count'], len(page['items'])) for page in pages] == [(40, 20), (40, 40)]


@pytest.mark.parametrize('text,value,shown', [('7:12\n45 €', '45 €', True), ('7:12\n45 €', '2', False), ('19:30', '9:30', False), ('1,45 €', '45 €', False)])
def test_a_number_ends_with_its_line(text, value, shown):
    from nullion.plugins.browser_plugin.browser_citations import shows_value

    assert shows_value(text, value) == shown


def recommend(evidence, name, price=2):
    """Recommend one item of the last page. ``price`` is the line below its name that is cited as the price."""
    lines = evidence.pages[-1]['text_lines']
    at = lines.index(name)
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': 'おすすめ', 'semantic_role': 'entity', 'value': name, 'text_selection': {'source_id': 0, 'start_line': at, 'end_line': at}},
        {'label': 'Preis', 'semantic_role': 'attribute', 'entity_index': 0, 'value': lines[at + 2],
         'text_selection': {'source_id': 0, 'start_line': at + price, 'end_line': at + price}}]))


def test_a_refused_detail_is_named_with_its_item():
    evidence = add(start(), ONE)
    recommend(evidence, 'Zug 53', price=1)  # The cited line shows the time and not the price.
    assert evidence.refused_details == [{'detail': 'Preis', 'item': 'Zug 53'}]
    told = evidence.reported_so_far(correcting=True)['already_reported']
    assert 'only to give its refused detail' in told['note'] and 'Do not report them again' not in told['note']
    recommend(evidence, 'Zug 53')
    assert evidence.refused_details == [] and shown(evidence) == [('Zug 53', ['90 €'])]
    assert 'Do not report them again' in evidence.reported_so_far()['already_reported']['note']


@pytest.mark.parametrize('rows,cited_rows,confirmed', [
    # A row shows its name once more for screen readers, and has more fares after the cited one.
    ([('UA 51', 'Flug UA 51', '45 €', '245 €'), ('UA 53', 'Flug UA 53', '90 €', '290 €')], 1, True),
    # The name stands in two rows, so the page does not say whose price it is.
    ([('UA 51', 'Flug UA 51', '45 €', '245 €'), ('UA 51', 'Flug UA 51', '90 €', '290 €')], 2, False),
    # One citation over two items proves nothing about the second one's price.
    ([('UA 51', 'Flug UA 51', '45 €', '245 €'), ('UA 53', 'Flug UA 53', '90 €', '290 €')], 2, False),
    # One card holds two flights, and a note names the first one again. The price is the second one's.
    ([('UA 51', '45 €', 'UA 53', 'statt UA 51', '90 €')], 'last', False),
    ([('UA 53', 'statt UA 51', '90 €', 'UA 51', '45 €')], 'last', False),
    ([('UA 53', 'statt UA 51', 'UA 51', '90 €', '45 €')], 'last', False),
    # A title that the card repeats further down names no other item.
    ([('UA 51', '90 €', 'Teilen: UA 51'), ('UA 53', '95 €', 'Teilen: UA 53')], 'first', True),
], ids=['twice in one row', 'in two rows', 'price of the next row', 'note after', 'note before', 'note beside', 'title repeated'])
def test_a_name_that_its_row_shows_twice_still_has_its_price(rows, cited_rows, confirmed):
    evidence = add(start(), rows)
    page = evidence.pages[0]
    # Every flight's name looks the same.
    page['words'] = [(first, last, 0 if page['visible_text'][first:last].startswith('UA') else look + 1) for first, last, look in page['words']]
    lines = evidence.pages[0]['text_lines']
    # The first price of the last cited row, or the one of UA 53.
    price = lines.index('90 €') if cited_rows in ('last', 'first') else len(TOP) + 4 * cited_rows - 2
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': 'Flug', 'semantic_role': 'entity', 'value': 'UA 51',
         'text_selection': {'source_id': 0, 'start_line': len(TOP), 'end_line': {'last': len(lines) - 1, 'first': len(TOP) + 2}.get(cited_rows, price)}},
        {'label': '料金', 'semantic_role': 'attribute', 'entity_index': 0,
         'text_selection': {'source_id': 0, 'start_line': price, 'end_line': price}}]))
    fact = evidence.observations[1]
    assert (fact.get('native_entity_index') == 0) is confirmed and (fact.get('not_confirmed_for') is None) is confirmed
