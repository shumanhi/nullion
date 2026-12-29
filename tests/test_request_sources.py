"""Everything a request has read has one short ID, opens whole by it and can be searched."""
import json

import pytest

from nullion.request_sources import request_sources, search_sources, source_list, table_blocks
from nullion.retained_work_context import INSPECT_TOOL, inspect_retained
from nullion.tools import ToolResult

TRAINS = 23


def timetable(trains=TRAINS):
    """A timetable as a PDF table writes it: one row for each stop, one column for each train."""
    rows = [['Station', *(str(3800 + n) for n in range(trains))]]
    rows += [[stop, *(f'{5 + n // 2}:{(n % 2) * 30 + minute:02d}' if (n + minute) % 5 else '-' for n in range(trains))]
             for minute, stop in enumerate(['Trenton', 'Hamilton', 'Princeton Jct', 'New Brunswick', 'Newark Penn', 'New York Penn'])]
    return '\n'.join('|'.join(row) for row in rows)


def page(invocation, text, url='https://example.com/a', title='Page'):
    return ToolResult(invocation, 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection', 'documents': [
        {'url': url, 'title': title, 'text': text, 'text_length': len(text), 'truncated': False}]})


def mails(invocation, bodies):
    return ToolResult(invocation, 'email_read', 'completed', {'result_kind': 'email_message_batch', 'provider_id': 'p', 'messages': [
        {'id': key, 'status': 'completed', 'output': {'provider_id': 'p', 'evidence_scope': {'kind': 'email_message'},
                                                     'message': {'id': key, 'subject': subject, 'body': body}}}
        for key, (subject, body) in bodies.items()]})


def inspect(results, *requests, max_chars=48_000):
    return inspect_retained({'requests': list(requests)}, results, max_chars=max_chars, source_completed=lambda row: True)


def text_of(output):
    return ''.join(window['content'] for window in output['windows'])


@pytest.fixture
def results():
    long_text = 'Weekday service\n\n' + 'General notes about tickets.\n\n' * 200 + timetable() + '\n\n' + 'More notes.\n\n' * 300
    return [page('one', long_text, title='Line schedule'),
            mails('two', {'a': ('Stromrechnung', 'Fällig am 14. Januar 2027. Betrag 84,10 €.'), 'b': ('News', 'Nothing here.')}),
            ToolResult('three', 'terminal_exec', 'completed', {'stdout': 'disk 81 percent\n' * 3, 'exit_code': 0}),
            ToolResult('four', 'web_search', 'failed', {'reason': 'x'}, 'failed')]


def test_every_piece_has_one_id_that_stays_the_same(results):
    sources = request_sources(results)
    assert [source.kind for source in sources] == ['page', 'table', 'mail', 'mail', 'result']
    assert len({source.id for source in sources}) == 5
    # Another order, or results from before that are gone, changes no ID.
    later = {source.id for source in request_sources([results[2], results[1]])}
    assert later == {source.id for source in sources[2:]}


@pytest.mark.parametrize('request_', [{'search': 'Princeton Jct'}, {'search': '3817'}])
def test_a_hit_in_one_row_brings_every_train(results, request_):
    output = inspect(results, request_)
    assert timetable() in text_of(output)
    assert any(window['id'].startswith('T') for window in output['windows'])


def test_a_table_opens_whole_by_its_id_even_when_it_is_long():
    table = timetable(400)
    result = page('one', 'Notes\n' + table)
    table_id = next(source.id for source in request_sources([result]) if source.kind == 'table')
    assert len(table) > 12_000
    output = inspect([result], {'id': table_id})
    assert text_of(output).endswith(table) and 'request_errors' not in output
    # Every window ends with a whole row.
    assert all(window['content'].endswith('\n') for window in output['windows'][:-1])


def test_the_original_text_proves_what_a_window_shows(results):
    output = inspect(results, {'search': 'Betrag fällig'})
    window = output['windows'][0]
    body = results[1].output['messages'][0]['output']['message']['body']
    assert window['json_pointer'] == '/messages/0/output/message/body' and window['title'] == 'Stromrechnung'
    assert body[window['offset']:window['offset'] + window['shown_chars']] == window['content'] and '14. Januar' in window['content']


def test_a_search_can_stay_inside_named_sources(results):
    disk = next(source.id for source in request_sources(results) if source.kind == 'result')
    output = inspect(results, {'search': 'disk Betrag', 'ids': [disk]})
    assert {window['id'] for window in output['windows']} == {disk}


def test_a_hit_in_a_list_brings_its_whole_row():
    rows = [{'id': f'm{n}', 'subject': f'Rechnung {n}', 'snippet': 'x ' * 40} for n in range(30)]
    result = ToolResult('one', 'email_search', 'completed', {'results': rows, 'has_more': False})
    window, = inspect([result], {'search': '17'})['windows']
    assert window['json_pointer'] == '/results/17' and json.loads(window['content']) == rows[17]


def test_an_attachment_is_a_file_under_its_own_name():
    result = ToolResult('one', 'email_attachment_read', 'completed', {
        'filename': 'Rechnung.pdf', 'mime_type': 'application/pdf', 'size': 9, 'text_preview': 'Zahlbar bis 14. Januar 2027.'})
    source, = request_sources([result])
    assert (source.kind, source.title, source.pointer) == ('file', 'Rechnung.pdf', '/text_preview')
    assert text_of(inspect([result], {'search': 'zahlbar'})) == result.output['text_preview']


def test_a_button_is_found_with_its_offer_and_its_whole_address():
    links = [{"url": f"https://shop.example/go/{n}?" + "x" * 300, "text": "Activer", "context": f"Remise de {n} euros"} for n in range(60)]
    result = ToolResult("m", "email_read", "completed", {"result_kind": "email_message", "id": "m1",
        "evidence_scope": {"kind": "email_message"}, "message": {
        "id": "m1", "subject": "Offres", "from": "shop@example.test", "body": "Bonjour. " * 30, "links": links}})
    sources = request_sources([result])
    mail, listed = (next(source for source in sources if source.kind == kind) for kind in ("mail", "links"))
    (row,), more = source_list(sources)
    assert (row["id"], row["links"], more) == (mail.id, listed.id, 0)
    assert links[47]["url"] in text_of(inspect([result], {"search": "remise 47 euros"}))


def test_no_hit_is_an_answer_and_not_a_failure(results):
    output = inspect(results, {'search': 'xylophon'})
    assert output['windows'] == [] and output['searches'] == [
        {'request_index': 0, 'search': 'xylophon', 'places': 0, 'sources_searched': 5, 'places_shown': 0}]


def test_an_unknown_id_keeps_the_other_requests(results):
    mail = next(source.id for source in request_sources(results) if source.kind == 'mail')
    output = inspect(results, {'id': 'Pzzzzzz'}, {'id': mail})
    assert [window['id'] for window in output['windows']] == [mail]
    assert output['request_errors'][0]['request_index'] == 0 and mail in output['request_errors'][0]['known_ids']


@pytest.mark.parametrize('wrong, reason', [
    ({'id': None}, 'invalid_request'), ({'search': 'x' * 301}, 'invalid_request'), ({'id': 'KNOWN', 'search': 'x'}, 'invalid_request'),
    ({'id': 'KNOWN', 'offset': 99_999}, 'offset_behind_the_end'), ({'id': 'Pzzzzzz'}, 'unknown_id')])
def test_one_wrong_request_says_why_and_stops_no_other(results, wrong, reason):
    from nullion.retained_work_context import inspection_failure_output
    mail = next(source.id for source in request_sources(results) if source.kind == 'mail')
    wrong = {key: mail if value == 'KNOWN' else value for key, value in wrong.items()}
    output = inspect(results, wrong, {'search': 'Betrag'})
    assert output['windows'] and [(row['request_index'], row['reason']) for row in output['request_errors']] == [(0, reason)]
    # Text of the request itself never fills the explanation.
    assert 'xxx' not in str(output['request_errors'])
    # Alone it fails, with the same reason.
    with pytest.raises(ValueError):
        inspect(results, wrong)
    assert inspection_failure_output({'requests': [wrong]}, results)['request_errors'][0]['reason'] == reason


def test_a_whole_source_may_be_asked_with_any_length(results):
    whole = next(source for source in request_sources(results) if source.kind == 'page')
    assert text_of(inspect(results, {'id': whole.id, 'length': 40_000})) == whole.text


def test_what_a_partly_failed_group_did_read_is_found():
    group = mails('m', {'a': ('Shop', 'Your parcel arrives on Monday.'), 'b': ('x', 'y')}).output
    group['messages'][1] = {'id': 'b', 'status': 'failed', 'error': 'unavailable'}
    rows = [ToolResult('m', 'email_read', 'failed', group, 'one mail failed')]
    assert [window['title'] for window in inspect(rows, {'search': 'parcel'})['windows']] == ['Shop']


@pytest.mark.parametrize('status, more', [('failed', {}), ('completed', {'goal_status': 'blocked'})])
def test_a_page_that_stopped_a_task_is_no_source(status, more):
    output = {**page('p', 'Please confirm that you are human.').output, **more}
    assert request_sources([ToolResult('p', 'browser_run_task', status, output, 'stopped' if status == 'failed' else None)]) == []


def test_a_long_source_leaves_room_for_a_short_one():
    long = page('one', '\n'.join(f'line {n} of the text' for n in range(4000)))
    short = mails('two', {'a': ('Shop', 'Due on January 14.')})
    ids = [source.id for source in request_sources([long, short])]
    output = inspect([long, short], *({'id': identity} for identity in ids))
    assert any('January 14' in window.get('content', '') for window in output['windows'])
    assert sum('next_inspection_request' in window for window in output['windows']) == 1


def test_a_field_request_works_as_before_beside_an_id(results):
    mail = next(source.id for source in request_sources(results) if source.kind == 'mail')
    output = inspect(results, {'id': mail}, {'invocation_id': 'three', 'json_pointer': '/stdout', 'length': 4},
                     {'invocation_id': 'gone', 'json_pointer': '/x'})
    assert [window['content'] for window in output['windows']][1] == 'disk'
    assert output['request_errors'][0]['request_index'] == 2


def test_a_source_that_does_not_fit_says_where_it_goes_on():
    result = page('one', '\n'.join(f'line {n} of the text' for n in range(4000)))
    source, = request_sources([result])
    output = inspect([result], {'id': source.id}, max_chars=20_000)
    more = [window['next_inspection_request'] for window in output['windows'] if window['shown_chars'] and 'next_inspection_request' in window]
    shown = sum(window['shown_chars'] for window in output['windows'])
    assert shown <= 20_000 and more == [{'id': source.id, 'offset': shown}]


def test_the_list_is_short_and_counts_what_it_leaves_out(results):
    rows, more = source_list(request_sources(results))
    assert more == 0 and {row['is'] for row in rows} == {'page', 'table', 'mail', 'result'}
    many = [page(str(n), f'text {n} ' * (n + 1), url=f'https://example.com/{n}', title=f'Page {n}') for n in range(300)]
    rows, more = source_list(request_sources(many), max_chars=2_000)
    assert len(json.dumps(rows)) <= 2_100 and more == 300 - len(rows) and rows[-1]['title'] == 'Page 299'


def test_secrets_stay_hidden_and_the_windows_still_fit():
    from nullion.redaction import redact_value
    text = 'api_key=sk-abcdefghijklmnopqrstuvwxyz0123456789\n\nThe fare is 12.50 dollars.'
    result = ToolResult('one', 'terminal_exec', 'completed', {'stdout': text})
    window = inspect([result], {'search': 'fare dollars'})['windows'][0]
    shown = redact_value(text)
    assert 'sk-abc' not in json.dumps(window) and window['content'] == shown[window['offset']:window['offset'] + window['shown_chars']]


def test_tables_are_found_without_words():
    text = f'Intro\n\nHeading\n{timetable(5)}\n\nEnd a | b\n'
    (start, end), = table_blocks(text)
    assert text[start:end].startswith('Heading') and text[start:end].rstrip().endswith(timetable(5)[-5:])


def test_a_search_shows_several_sources_before_one_takes_all_places():
    loud = page('one', '\n\n'.join(f'delivery offer {n}' for n in range(50)), title='Loud')
    quiet = page('two', 'Your delivery is late.', url='https://example.com/b', title='Quiet')
    sources = request_sources([loud, quiet])
    assert {source.title for source, *_ in search_sources(sources, 'delivery')} == {'Loud', 'Quiet'}


def test_inspections_are_no_sources(results):
    looked = ToolResult('five', INSPECT_TOOL, 'completed', inspect(results, {'search': 'disk'}))
    assert len(request_sources([*results, looked])) == len(request_sources(results))


@pytest.mark.parametrize('written, wanted', [('A fruit or nut tree or vine bears its first crop.', 'trees vines'),
                                              ('Ein Obstbaum trägt im dritten Jahr. Der Mieter kündigt.', 'Kündigung Mieters'),
                                              ('果樹は三年目に実をつけます。', '果樹の実')])
def test_a_search_finds_another_form_of_a_word(written, wanted):
    filler = '\n\n'.join(f'Paragraph {n} speaks about something else entirely.' for n in range(60))
    sources = request_sources([page('p', f'{filler}\n\n{written}\n\n{filler}')])
    source, start, end = search_sources(sources, wanted)[0]
    assert written in source.text[start:end]


def program(value, invocation='own', **more):
    return ToolResult(invocation, 'code_mode', 'completed', {'value': value, 'operations': [], **more})


def test_a_program_result_is_found_after_the_source_and_marked_as_own_output():
    report = 'Bericht, Teil 1\n\nGasvertrag Nord: 84,10 € bis 14. Januar.'
    results = [program(report), page('one', 'Ein Hinweis.\n\nDer Gasvertrag Nord kostet 84,10 €.')]
    output = inspect(results, {'search': 'Gasvertrag Nord'})
    assert [window['invocation_id'] for window in output['windows']] == ['one', 'own']
    source, own = output['windows']
    assert 'own_output' in own and own['evidence_blocks']
    assert 'own_output' not in source and source['evidence_blocks']


def test_a_program_result_is_found_alone_and_opens_whole_by_its_id():
    rows = [{'kunde': f'Kunde {n}', 'summe': n * 7} for n in range(400)]
    results = [program(rows), page('one', 'Etwas ganz anderes.')]
    own = next(source for source in request_sources(results) if source.invocation_id == 'own')
    assert own.id in {row['id'] for row in source_list(request_sources(results))[0]}
    assert 'Kunde 399' in text_of(inspect(results, {'search': 'Kunde 399'}))
    opened = inspect(results, {'id': own.id})
    assert text_of(opened) == own.text and all('own_output' in window for window in opened['windows'])


def test_a_calculated_value_has_the_same_proof_by_its_id_as_by_its_place():
    results = [program({'summe': 126.5})]
    own, = request_sources(results)
    by_id, = inspect(results, {'id': own.id})['windows']
    by_place, = inspect(results, {'invocation_id': 'own', 'json_pointer': own.pointer})['windows']
    proof = {'evidence_blocks', 'evidence_fields'} & by_place.keys()
    assert proof and all(by_id[key] == by_place[key] for key in proof)


def test_program_results_leave_the_sources_their_room():
    pages = [page(f'p{n}', f'Seite {n}: Tarif Blau kostet {n} Euro.', url=f'https://example.com/{n}') for n in range(6)]
    drafts = [program('\n\n'.join(f'Entwurf {k}.{n}: Tarif Blau, Tarif Blau, Tarif Blau.' for k in range(30)), f'd{n}') for n in range(6)]
    alone = [place[0].id for place in search_sources(request_sources(pages), 'Tarif Blau')]
    found = search_sources(request_sources([*drafts, *pages]), 'Tarif Blau')
    assert {place[0].id for place in found[:len(alone)]} == set(alone)
    assert sum(end - start for source, start, end in found if source.kind == 'program result') <= 2 * 1_500


def test_a_program_that_only_repeats_a_read_is_not_listed_beside_it():
    copied = page('one', 'Der Tarif kostet 5 Euro.')
    results = [copied, program(copied.output, value_reference={'invocation_id': 'one', 'json_pointer': ''})]
    assert {source.invocation_id for source in request_sources(results)} == {'one'}


def test_empty_table_rows_are_only_a_gap():
    """Quote pages leave rows of empty cells before a table. They ended the whole run."""
    gap = "\t\t\n" * 3
    assert table_blocks(f"Quotes\n{gap}Next line") == table_blocks(gap) == []
    text = f"Quotes\n{gap}Name\tPrice\tChange\nAcme\t12\t1\n{gap}Bolt\t7\t2\nNext line"
    (start, end), = table_blocks(text)
    assert text[start:end].startswith("Quotes") and text[start:end].endswith("Bolt\t7\t2\n")


def test_one_result_that_cannot_be_taken_apart_stays_as_one_piece(results, monkeypatch, caplog):
    from nullion import request_sources as module
    places = module._places

    def odd(result, output):
        yield from places(result, output)
        if result.invocation_id == 'two':
            float(output['messages'][0]['output']['message']['subject'])

    monkeypatch.setattr(module, '_places', odd)
    sources = request_sources(results)
    assert [source.kind for source in sources] == ['page', 'table', 'result', 'result']
    assert '14. Januar 2027' in text_of(inspect(results, {'id': sources[2].id}))
    assert text_of(inspect(results, {'search': 'Stromrechnung'}))
    # The message of this error quotes the mail.
    assert 'ValueError at' in caplog.text and 'in odd' in caplog.text and 'Stromrechnung' not in caplog.text


def test_one_odd_mail_leaves_the_others_as_they_are(results, monkeypatch):
    from nullion import request_sources as module
    places = module._mail_places

    def odd(message, pointer):
        return places({}, pointer) if message['id'] == 'a' else places(message, pointer)

    whole = request_sources(results)
    monkeypatch.setattr(module, '_mail_places', odd)
    sources = request_sources(results)
    assert [source.kind for source in sources] == ['page', 'table', 'mail', 'mail', 'result']
    assert sources[3] == whole[3]
    assert '14. Januar 2027' in text_of(inspect(results, {'id': sources[2].id}))


def test_a_result_whose_secrets_cannot_be_found_is_not_shown(results, monkeypatch):
    from nullion import redaction
    redact = redaction.redact_value
    monkeypatch.setattr(redaction, 'redact_value', lambda value: 1 // 0 if isinstance(value, dict) and 'messages' in value else redact(value))
    assert [source.kind for source in request_sources(results)] == ['page', 'table', 'result']


def test_a_text_whose_tables_cannot_be_found_is_still_a_source(results, monkeypatch, caplog):
    from nullion import request_sources as module
    monkeypatch.setattr(module, '_table_blocks', lambda text: 1 // 0)
    assert [source.kind for source in request_sources(results)] == ['page', 'mail', 'mail', 'result']
    assert 'ZeroDivisionError' in caplog.text
