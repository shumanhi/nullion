"""An answer that puts values of two columns side by side says so. It never loses an entry: two columns can belong together."""
from time import perf_counter

import pytest
from hypothesis import given
from hypothesis import strategies as st

from nullion.wide_tables import split_values

TRAINS = """50|Zug|801|803|805|715|807
0|Hauptbahnhof|6 14|6 46|7 19|8 15|8 38
20|Dorf|6 40|7 10|7 45|8 59|9 01
50|Garten|7 29|8 01|8 36|-|9 52"""
RIGHT = ['6:14 → 7:29', '6:46 → 8:01', '8:38 → 9:52']
SIZES = """Größe|S|M|L|XL
Preis|19,90|24,90|29,90|34,90
Gewicht|310 g|355 g|402 g|448 g"""


def split(entries, *texts, form='- {}'):
    return split_values('Hier:\n' + '\n'.join(form.format(entry) for entry in entries), texts or [TRAINS])


@pytest.mark.parametrize('form', ['- {}', '1. {}', '| {} |'])
def test_values_of_two_columns_are_named_in_every_form_of_a_list(form):
    assert split([*RIGHT, '8:15 → 9:52'], form=form) == ['8:15 and 9:52']


def test_it_holds_for_every_table_and_not_only_for_times():
    sizes = ['S: 19,90 €, 310 g', 'M: 24,90 €, 355 g', 'L: 29,90 €, 448 g']
    assert split(sizes, SIZES) == ['29,90 and 448'] and split(sizes[:2], SIZES) == []


def test_a_value_from_another_row_is_named_if_the_usual_row_is_empty_there():
    assert split([*RIGHT, '8:15 → 8:59'], TRAINS) == ['8:15 and 8:59']  # This train ends in Dorf.
    assert split([*RIGHT, '8:15 → 8:59'], TRAINS, TRAINS) == ['8:15 and 8:59']  # The same page read twice.
    prices = 'Artikel|Menge|Zwischensumme|Summe\nStuhl|4|80,00|95,20\nTisch|2|210,00|249,90\nRegal|3|150,00|–\nLampe|6|66,00|78,54'
    assert split(['Stuhl: 4 Stück, 95,20', 'Tisch: 2 Stück, 249,90', 'Lampe: 6 Stück, 78,54', 'Regal: 3 Stück, 150,00'], prices) == ['3 and 150,00']
    assert split(['Stuhl: 4 Stück, 95,20', 'Regal: 3 Stück, 150,00'], prices) == []  # One other entry shows nothing.


def test_two_values_that_meet_by_chance_in_another_table_are_not_named():
    assert split([*RIGHT, '8:15 → 9:52'], TRAINS, 'Bus\n0|Dorf|8 15|\n9|Garten|9 52|') == []


@pytest.mark.parametrize(('entries', 'text'), [
    (RIGHT, TRAINS),
    (['6:14 AM → 7:29 AM', '6:46 AM → 8:01 AM', '20:38 → 21:52'], TRAINS),  # Another way to write the hour.
    ([RIGHT[0], '8:15 → 9:52'], TRAINS),  # One match does not say which rows are meant.
    ([*RIGHT, '8:59 → 10:14'], TRAINS),  # The first value stands in a row that the other entries don't read.
    ([*RIGHT, 'Museum: 10:00–17:00'], 'Montag|10 00|17 00'),
    # Two entries read another row on purpose: the usual one isn't empty there.
    ([*RIGHT, '7:19 → 7:45'], TRAINS), ([*RIGHT, '4:00 → 5:00', '6:46 → 7:10', '7:19 → 7:45'], TRAINS + '\n51|Nord|4 00|-|-|-|-\n52|Ost|5 00|-|-|-|-'),
    ([*RIGHT, '8:15 → 10:14'], TRAINS.replace('8 36|-', '8 36|C 1014')),  # The page lost the space.
    ([*RIGHT, '8:15 → 9:52'], 'Text ohne Tabelle 6:14 7:29'),
    ([*RIGHT, '8:15 → 9:52', '6:14 → 8:36', '7:19 → 9:52', '6:46 → 7:29'], TRAINS),  # Most entries read it in another way.
    (['6:14 → 7:29, 75 min', '6:46 → 8:01, 75 min', '8:38 → 9:52, 74 min'], TRAINS),  # A value that was worked out.
])
def test_everything_else_is_not_named(entries, text):
    assert split(entries, text) == []


def test_a_page_full_of_the_same_few_values_takes_no_time():
    ratings = '\n'.join('|'.join(str(1 + (row + column) % 3) for column in range(20)) for row in range(3000))
    assert len(ratings) > 115_000
    start = perf_counter()
    assert split([*RIGHT, '1 → 2', '2 → 3', '3 → 1', '8:15 → 9:52'], TRAINS, ratings) == ['8:15 and 9:52']
    assert perf_counter() - start < 1


@given(st.integers(2, 8), st.integers(0, 6), st.data())
def test_values_of_one_column_are_never_named(columns, gaps, data):
    above = [str(100 + number) for number in range(columns)]
    below = [str(200 + number) for number in range(columns)]
    for column in data.draw(st.lists(st.integers(0, columns - 1), max_size=gaps)):
        below[column] = '-'
    entries = [f'{one}, {two}' for one, two in zip(above, below) if two != '-']
    assert split(entries, '|'.join(['A', *above]) + '\n' + '|'.join(['B', *below])) == []


@given(st.integers(5, 9), st.data())
def test_another_row_is_named_only_where_the_usual_one_is_empty(columns, data):
    numbers = range(columns)
    ends_early = data.draw(st.sets(st.sampled_from(numbers), max_size=1))
    gets_off_early = data.draw(st.sets(st.sampled_from(numbers), max_size=1)) - ends_early
    start, middle, end = ([str(hundred + number) for number in numbers] for hundred in (100, 200, 300))
    table = [start, middle, ['-' if number in ends_early else end[number] for number in numbers]]
    entries = [f'{start[number]}, {(middle if number in ends_early | gets_off_early else end)[number]}' for number in numbers]
    turned = [list(row) for row in zip(*table)]
    for rows in (table, turned):
        assert split(entries, '\n'.join('|'.join(['A', *row, 'B']) for row in rows)) == [f'{start[n]} and {middle[n]}' for n in ends_early]


def test_the_reader_keeps_every_entry_and_learns_what_to_check():
    from nullion.page_answer import PageEvidence, prepare_prose
    from nullion.tools import ToolResult

    address = 'https://bahn.test/plan'
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [{'url': address, 'text': TRAINS}],
        'pages': [{'status': 'completed', 'requested_url': address, 'page_url': address, 'read_kind': 'text'}]}, None)
    evidence = PageEvidence([read])
    form = {'name': 'answer', 'description': '', 'input_schema': {}}
    request = prepare_prose({'tools': [form], 'system': ''}, form, evidence=evidence, native={'r': read},
                            outcomes={'a': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Züge'}})
    answer = '\n'.join(f'- {entry}' for entry in [*RIGHT, '8:15 → 9:52'])
    reply = str(request.decode({'content': [{'type': 'tool_use', 'id': 'a', 'name': 'answer', 'input': {'answer': answer, 'outcomes': []}}]}))
    assert evidence.split_values == ['8:15 and 9:52'] and '8:15' in reply
