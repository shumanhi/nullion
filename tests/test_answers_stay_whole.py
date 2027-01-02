"""After the run, Nullion adds files, receipts and reasons to an answer. It never puts a text of its own in its place."""
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from nullion import chat_operator, messaging_turn_graph, web_app
from nullion.chat_attachments import FILES_WITHOUT_WORDS, ChatAttachment
from nullion.response_sanitizer import sanitize_user_visible_reply
from nullion.tools import ToolResult, _terminal_delete_receipt, _terminal_delete_receipt_metadata

ANSWERS = [
    'The total is 42.',
    'El plazo termina el viernes, no el jueves.',
    '\u5408\u8a08\u306f42\u3067\u3059\u3002',
    'First I compared both offers.\n\nThe second one is 12 dollars cheaper.',
]
PAGE = 'Made-up page. ' + 'Opening hours are listed below. ' * 6


def _row(name, output, status='completed'):
    return ToolResult(f'{name}-1', name, status, output)


EVIDENCE = {
    'mail list': [_row('email_search', {'results': [{'id': 'a', 'subject': 'Invoice', 'from': 'Shop', 'snippet': 'Due soon'}]}),
                  _row('request_tool_scope', {'required_tool_names': ['email_read']})],
    'mail and a wrong attachment': [
        _row('email_read', {'message': {'subject': 'Invoice', 'from': 'Shop', 'body': 'Due soon'}}),
        _row('email_attachment_read', {'attachment_id': 'unknown', 'message_id': 'unknown'}, 'failed')],
    'calendar with a selection': [_row('calendar_list', {
        'results': [{'id': 'a', 'summary': '42'}], 'selected_result_ids': ['a']})],
    'search results': [_row('web_search', {'results': [{'title': 'Unrelated', 'url': 'https://example.com/', 'snippet': 'Other words'}]})],
    'found files': [_row('file_search', {'matches': ['/tmp/made-up/list.csv'], 'search_contents': False})],
    'command': [_row('terminal_exec', {'exit_code': 0, 'stdout': 'some other output'})],
    'page': [_row('browser_extract_text', {'text': PAGE, 'url': 'https://example.com/'})],
    'made file': [_row('request_tool_scope', {'artifact_extensions': ['.xlsx']}),
                  _row('spreadsheet_create', {'artifact_path': '/tmp/made-up/table.xlsx'})],
}


@pytest.mark.parametrize('evidence', EVIDENCE)
@pytest.mark.parametrize('answer', ANSWERS)
def test_no_source_list_replaces_an_answer(evidence, answer):
    reply = sanitize_user_visible_reply(user_message='q', reply=answer, tool_results=EVIDENCE[evidence])
    assert answer in reply


@settings(max_examples=60, deadline=None)
@given(answer=st.text(st.characters(whitelist_categories=('L', 'N', 'Zs')), min_size=1, max_size=60).map(str.strip).filter(bool),
       evidence=st.sampled_from(sorted(EVIDENCE)), directive=st.booleans())
def test_the_words_of_an_answer_are_kept_in_any_language(answer, evidence, directive):
    if answer in {'no reply', 'Done.'}:
        return
    reply = answer + '\nMEDIA:/tmp/made-up/picture.png' * directive
    assert chat_operator._own_words(reply, EVIDENCE[evidence]) == answer
    assert chat_operator._page_text_without_an_answer(reply, EVIDENCE[evidence]) is None
    assert chat_operator._command_outcome_reply(reply, EVIDENCE[evidence]) is None


@pytest.mark.parametrize('reply', [
    '', None, '(no reply)', 'MEDIA:/tmp/made-up/picture.png', 'Done \u2014 attached the requested file.',
    'Done - attached the requested PDF.\nMEDIA:/tmp/made-up/a.pdf', "I couldn't attach the requested file.", PAGE + '\n' + PAGE])
def test_texts_of_nullion_and_a_copied_page_are_no_answer(reply):
    page = [_row('browser_extract_text', {'text': PAGE + '\n' + PAGE, 'url': 'https://example.com/'})]
    assert chat_operator._own_words(reply, page) == ''


@pytest.mark.parametrize('note,sent,stays', [
    ("I couldn't attach the requested file.", ['/a/table.xlsx'], False),
    ("I couldn't attach the requested file.", ['/a/table.pdf'], True),
    ("I couldn't attach the requested file.", [], True),
    ('Some requested files are not available for delivery.', ['/a/table.xlsx'], True),
])
def test_a_note_about_a_missing_file_stays_until_the_file_is_there(note, sent, stays):
    reply = f'{ANSWERS[0]}\n\n{note}'
    assert chat_operator._own_words(reply, [], sent=sent, required=['.xlsx']) == (reply if stays else ANSWERS[0])
    assert chat_operator._own_words(reply, [], sent=sent) == reply
    assert chat_operator._own_words(note, []) == ''


def test_a_partial_file_delivery_still_says_what_is_missing(tmp_path, monkeypatch):
    path = tmp_path / 'table.xlsx'
    path.write_bytes(b'PK\x03\x04 made-up')
    monkeypatch.setattr(chat_operator, '_artifact_roots_for_delivery', lambda *_: (tmp_path,))
    results = [_row('spreadsheet_create', {'artifact_path': str(path)}), _row('pdf_create', {}, 'failed')]
    answer = f'{ANSWERS[0]}\n\nSome requested files are not available for delivery.'
    reply = chat_operator._append_chat_artifacts_to_reply(
        SimpleNamespace(), reply=answer, artifact_paths=[str(path)], prompt='q', tool_results=results)
    assert reply == f'{answer}\n\nMEDIA:{path}'


@pytest.mark.parametrize('said,left', [
    ('It has 200 rows, and March is 12 percent higher.', 'It has 200 rows, and March is 12 percent higher.'),
    ('Sent as `made-up-id-1`. The total is 42.', 'Sent as. The total is 42.'),
    ('See https://example.com/mail/made-up-id-1 for it.', 'See https://example.com/mail/made-up-id-1 for it.'),
])
def test_a_sent_mail_never_costs_the_answer(monkeypatch, said, left):
    monkeypatch.setattr(chat_operator, '_completed_email_send_summaries', lambda rows: ['Email sent.'])
    rows = [_row('email_send', {'id': 'made-up-id-1', 'status_code': 200, 'json': {'status_code': 200}})]
    assert chat_operator._prepend_completed_email_send_summaries(said, rows) == f'Email sent.\n\n{left}'


def test_a_few_lines_of_a_page_can_be_the_answer():
    page = [_row('browser_extract_text', {'text': 'Made-up Museum\n1 Example Street\n' + PAGE, 'url': 'https://example.com/'})]
    assert chat_operator._own_words('Made-up Museum\n1 Example Street', page) == 'Made-up Museum\n1 Example Street'


@pytest.mark.parametrize('answer', ANSWERS)
def test_the_reason_for_a_missing_file_goes_below_the_answer(answer):
    reply = chat_operator._answer_without_its_file(answer, [], prompt='q')
    assert reply == f"{answer}\n\nI couldn't attach the requested file."
    assert chat_operator._answer_without_its_file(reply, [], prompt='q') == reply
    assert chat_operator._answer_without_its_file('', [], prompt='q') == "I couldn't attach the requested file."


def _deletion(*observations):
    receipt = _terminal_delete_receipt(list(observations))
    invocation = SimpleNamespace(invocation_id='delete-1')
    return ToolResult('delete-1', 'terminal_exec', 'completed', {'exit_code': 0, 'action_receipt': receipt},
                      response_requirements=_terminal_delete_receipt_metadata(invocation, receipt))


def test_command_output_only_fills_a_gap():
    assert 'some other output' in chat_operator._command_outcome_reply('', EVIDENCE['command'])
    assert chat_operator._command_outcome_reply(ANSWERS[0], EVIDENCE['command']) is None


def test_the_receipt_of_a_deletion_goes_below_the_answer_once(tmp_path):
    gone, absent = str(tmp_path / 'a'), str(tmp_path / 'b')
    rows = [_deletion({'path': gone, 'present_before': True}, {'path': absent, 'present_before': False})]
    reply = chat_operator._command_outcome_reply(ANSWERS[0], rows)
    assert reply.startswith(f'{ANSWERS[0]}\n\nDeleted 1 path.')
    assert chat_operator._command_outcome_reply(reply, rows) == reply


def test_a_deletion_that_was_not_confirmed_stands_above_the_answer(tmp_path):
    kept = tmp_path / 'c'
    kept.write_text('made-up')
    rows = [_deletion({'path': str(tmp_path / 'a'), 'present_before': True}, {'path': str(kept), 'present_before': True})]
    reply = chat_operator._command_outcome_reply('I deleted both files.', rows)
    assert reply.startswith('Deleted 1 path. Deletion of 1 other target was not confirmed.')
    assert reply.endswith('\n\nI deleted both files.')


@pytest.mark.parametrize('answer', ANSWERS)
def test_a_file_goes_out_below_a_short_answer(tmp_path, monkeypatch, answer):
    path = tmp_path / 'table.xlsx'
    path.write_bytes(b'PK\x03\x04 made-up')
    monkeypatch.setattr(chat_operator, '_artifact_roots_for_delivery', lambda *_: (tmp_path,))
    results = [_row('spreadsheet_create', {'artifact_path': str(path)})]
    reply = chat_operator._append_chat_artifacts_to_reply(
        SimpleNamespace(), reply=answer, artifact_paths=[str(path)], prompt='q', tool_results=results,
        required_attachment_extensions=('.xlsx',))
    assert reply == f'{answer}\n\nMEDIA:{path}'


@pytest.mark.parametrize('answer', ANSWERS)
def test_an_unrequested_picture_never_costs_the_answer(monkeypatch, answer):
    monkeypatch.setattr(messaging_turn_graph, '_requested_attachment_output_extensions', lambda text: ())
    results = [*EVIDENCE['page'], _row('browser_screenshot', {'path': '/tmp/made-up/picture.png'})]
    reply = f'{answer}\n\nMEDIA:/tmp/made-up/picture.png'
    deliver = messaging_turn_graph._browser_extract_text_fallback_for_unrequested_screenshot
    assert deliver(reply, results, request_text='q') == reply
    assert deliver('MEDIA:/tmp/made-up/picture.png', results, request_text='q') == PAGE.strip()


def test_a_sent_mail_with_a_file_keeps_the_answer_on_the_web_page(monkeypatch):
    monkeypatch.setattr(web_app, '_web_completed_email_attachment_notice', lambda *_: 'Email sent.\n\nDone \u2014 attached the requested file.')
    monkeypatch.setattr(web_app, '_web_normalize_completed_email_send_reply', lambda text, rows: f'Email sent.\n\n{text}')
    payload = [{'name': 'table.xlsx', 'path': '/tmp/made-up/table.xlsx'}]
    notice = lambda text: web_app._web_artifact_delivery_notice(text, ['/tmp/made-up/table.xlsx'], payload, tool_results=[])
    assert notice(ANSWERS[0]) == f'Email sent.\n\n{ANSWERS[0]}'
    assert notice('') == 'Email sent.\n\nDone \u2014 attached the requested file.'


@pytest.mark.parametrize('prompt,names,keeps', [
    (FILES_WITHOUT_WORDS, ['voice.ogg'], False), ('', ['voice.ogg', 'second.m4a'], False),
    ('How much is 40 plus 2?', ['voice.ogg'], True), (FILES_WITHOUT_WORDS, ['voice.ogg', 'offer.pdf'], True)])
@pytest.mark.parametrize('answer', ANSWERS)
def test_unread_audio_is_named_below_an_answer_that_can_be_about_something_else(answer, prompt, names, keeps):
    failure = "I couldn't transcribe the attached audio file."
    files = [ChatAttachment(name, f'/tmp/made-up/{name}', 'application/pdf' if name.endswith('.pdf') else 'audio/ogg') for name in names]
    note = lambda reply: chat_operator._with_attachment_failure(reply, failure, [], prompt=prompt, attachments=files)
    assert note(answer) == (f'{answer}\n\n{failure}' if keeps else failure)
    assert note('') == note('(no reply)') == failure


def test_the_web_page_sends_the_same_text_for_files_without_words():
    assert f"'{FILES_WITHOUT_WORDS}'" in Path(web_app.__file__).read_text()


@pytest.mark.parametrize('field', ['visible_reply', 'user_visible_summary', 'sanitized_reply'])
@pytest.mark.parametrize('nested', [False, True])
def test_a_field_of_a_connector_result_never_replaces_the_answer(field, nested):
    said = {field: 'Text of an outside service.'}
    rows = [_row('connector_request', {'reply_metadata': {**said, 'internal_tool_state': True}} if nested else said)]
    for answer in ANSWERS:
        assert answer in sanitize_user_visible_reply(user_message='q', reply=answer, tool_results=rows)


@pytest.mark.parametrize('answer', [
    'Choose the .NET worker and edit\n.gitignore :\n\n```\nls ../a ./b\n.env\n```',
    'Prix : 12 € ! Vraiment ?',
])
def test_a_page_read_in_the_browser_changes_no_spaces_in_the_answer(answer):
    assert sanitize_user_visible_reply(user_message='q', reply=answer, tool_results=EVIDENCE['page']) == answer


@pytest.mark.parametrize("reply,raw", [
    ({"matches": ["/Users/a/uno.pdf", "/Users/a/dos.pdf"], "search_contents": False}, True), ({"matches": ["/Users/a/dos.pdf"]}, True),
    ({"detail": {"mode": "名前"}, "truncated": False}, True), ({"truncated": False}, False), ({"matches": []}, False),
    ({"matches": ["uno.pdf"]}, False), ({"archivos": ["/Users/a/uno.pdf"]}, False), ({"matches": ["/Users/a/uno.pdf"], "total": 2}, False)])
def test_a_piece_of_what_a_tool_returned_is_no_answer(reply, raw):
    import json

    from nullion.response_sanitizer import is_raw_tool_payload_reply
    from nullion.tools import ToolResult

    found = ToolResult("find", "file_search", "completed", {
        "matches": ["/Users/a/uno.pdf", "/Users/a/dos.pdf"], "search_contents": False, "truncated": False, "detail": {"mode": "名前"}})
    for text in (json.dumps(reply), f"```json\n{json.dumps(reply)}\n```"):
        assert is_raw_tool_payload_reply(reply=text, tool_results=[found]) is raw
        assert is_raw_tool_payload_reply(reply=f"Uno: {text}", tool_results=[found]) is False
