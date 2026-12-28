"""A wide table names the column of every value, and a quote from it is still found on the page."""
from nullion.page_answer import PageEvidence, prepare_prose
from nullion.tools import ToolResult
from nullion.wide_tables import as_on_the_page, split_values, with_column_numbers

NUMBERS = '|'.join(['-', 'Zug', *(str(700 + n) for n in range(12))])
START = '|'.join(['0', 'Hafen', '8 38', '8 59', '9 14', '9 35', '9 58', '10 14', '10 35', '11 14', '11 35', '12 48', '150', '2 10'])
END = '|'.join(['50', 'Burg', '9 52', '-', '-', '10 52', '-', '-', '11 52', '-', '12 52', 'H 2 16', 'C 332', '-'])
TABLE = '\n'.join([NUMBERS, START, END])


def _read(text):
    address = 'https://bahn.test/plan'
    return ToolResult('r', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [{'url': address, 'text': text}],
        'pages': [{'status': 'completed', 'requested_url': address, 'page_url': address, 'read_kind': 'text'}]}, None)


def test_values_of_one_column_have_the_same_number():
    note, _, start, end = with_column_numbers(TABLE).split('\n')
    assert note.startswith('(') and '[6] 9 35' in start and end.startswith('[1] 50|[2] Burg|[3] 9 52|[6] 10 52|[9] 11 52')


def test_everything_else_stays_as_it_is():
    small = 'Klasse|Preis\n1|30\n2|-\n3|10'
    full = '\n'.join(['|'.join('abcdefghijklm')] * 4)
    assert with_column_numbers(small) == small and with_column_numbers(full) == full
    assert with_column_numbers('Text\n' + TABLE + '\nMehr').startswith('Text\n(') and with_column_numbers('') == ''


def test_a_quote_with_column_numbers_is_the_row_of_the_page():
    assert as_on_the_page('[2] Burg|[6] 10 52', [TABLE]) == END
    assert as_on_the_page('Burg 10 52', [TABLE]) == 'Burg 10 52'
    # A value in another column is not what the page says.
    assert as_on_the_page('[2] Burg|[5] 10 52', [TABLE]) is None


def test_the_writer_sees_the_numbers_and_its_quote_proves_the_goal():
    read = _read(TABLE)
    evidence, native = PageEvidence([read]), {'r': read}
    assert '[6] 10 52' in evidence.message()
    form = {'name': 'answer', 'description': '', 'input_schema': {}}
    outcomes = {'zug': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Zug'}}
    request = prepare_prose({'tools': [form], 'system': ''}, form, outcomes=outcomes, evidence=evidence, native=native)
    row = {'id': 'zug', 'complete': True, 'evidence': [{'page': 'P1', 'quote': '[2] Burg|[3] 9 52|[6] 10 52'}]}
    request.decode({'content': [{'type': 'tool_use', 'id': 'a', 'name': 'answer', 'input': {'answer': 'Ab 9:35, an 10:52.', 'outcomes': [row]}}]})
    assert evidence.unproven == []


def test_a_time_without_its_space_stands_in_its_column():
    journeys = ['8:38 → 9:52', '9:35 → 10:52', '10:35 → 11:52', '1:50 → 3:32']
    other = TABLE.replace('150', '1 50').replace('C 332', '-')
    assert split_values('\n'.join('- ' + journey for journey in journeys), [TABLE, other]) == []


def test_an_arrival_of_a_train_that_had_already_left_is_named():
    right = ['9:35 → 10:52', '10:35 → 11:52', '11:35 → 12:52']
    answer = '\n'.join('- ' + row for row in [*right, '8:59 → 9:52', '9:58 → 10:52'])
    assert split_values(answer, [TABLE]) == ['8:59 and 9:52', '9:58 and 10:52']


def test_a_footnote_is_no_column_and_every_quoted_row_has_to_be_right():
    text = 'Die Burg wurde 1849[12] eröffnet und später erweitert.\n' + TABLE
    evidence = PageEvidence([_read(text)])
    found = lambda quote: bool(evidence.places(evidence.by_id['P1'], quote))
    assert found('Die Burg wurde 1849[12] eröffnet') and found('[2] Burg|[6] 10 52')
    assert not found('[2] Hafen|[6] 9 35\n[2] Burg|[6] 10 15') and not found('Alle Züge sind frei. [6] 9 35')
