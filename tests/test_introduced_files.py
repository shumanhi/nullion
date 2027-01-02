"""A file that the reply presents with its own words is a promise. A bare list of paths is not."""
import os

import pytest

from nullion.agent_turn.selection import _introduced_files
from nullion.tools import ToolResult


def _made(paths):
    return [ToolResult(f'w{index}', 'file_write', 'completed', {'path': path, 'artifact_path': path})
            for index, path in enumerate(paths)]


def _hold(reply, artifacts, results, message='Wo ist meine Steuer?', **extra):
    from nullion.artifacts import hold_back_found_files
    return hold_back_found_files(reply, artifacts, user_message=message, tool_results=results, **extra)


def _scope(evidence):
    return ToolResult('plan', 'request_tool_scope', 'completed', {
        'artifact_extensions': ['.png'], 'source_artifact_delivery_requested': bool(evidence),
        'source_artifact_request_evidence': evidence})


@pytest.mark.parametrize('plan', [[], [_scope('')], [_scope('schick sie mir')]])
@pytest.mark.parametrize('tool', ['file_search', 'file_read', 'terminal_exec'])
def test_files_that_were_only_found_are_held_back(files, tool, plan):
    from nullion.artifacts import filter_source_artifact_paths

    found = {'file_search': {'matches': files[:1]}, 'file_read': {'path': files[0]},
             'terminal_exec': {'local_files': files[:1], 'stdout': ''}}[tool]
    results = [*plan, ToolResult('found', tool, 'completed', dict(found)), *_made(files[1:2])]
    reply = f'Steuer 2025\nMEDIA:{files[0]}\nNeu\nMEDIA:{files[1]}'
    text, artifacts, held = _hold(reply, files[:2], results)
    # A plan with words that the person never wrote proves nothing.
    assert artifacts == files[1:2] and held and 'Steuer 2025' in text
    assert files[0] not in text and os.path.basename(files[0]) in text and f'MEDIA:{files[1]}' in text
    # Every later step on every channel follows the same decision.
    assert filter_source_artifact_paths(files[:2], results) == files[1:2]
    assert _introduced_files(files[:2], reply, results) == []


def test_a_file_that_was_asked_for_stays(files):
    results = [_scope('schick sie mir'), ToolResult('found', 'file_search', 'completed', {'matches': files})]
    reply = f'Steuer 2025\nMEDIA:{files[0]}'
    text, artifacts, held = _hold(reply, files[:1], results, 'Finde die Steuer und schick sie mir.')
    assert (text, artifacts, held) == (reply, files[:1], [])


def test_a_file_that_a_command_made_during_the_request_stays(files):
    results = [ToolResult('found', 'file_search', 'completed', {'matches': files[:1]})]
    assert _hold(None, files[:1], results, started_utc='2020-01-01T00:00:00+00:00')[1] == files[:1]
    assert _hold(None, files[:1], results, started_utc='2999-01-01T00:00:00+00:00')[1] == []


@pytest.fixture
def files(tmp_path):
    made = [tmp_path / name for name in ('eins.png', 'zwei.png', 'drei.png')]
    for index, path in enumerate(made):
        path.write_bytes(b'x' * (index + 1))
    return [str(path) for path in made]


@pytest.mark.parametrize('reply, expected', [
    ('**Original**\nMEDIA:{0}\n\n**Karte mit Text**\nMEDIA:{1}', [0, 1]),
    ('元の絵\nMEDIA:{0}\n文字入りカード\nMEDIA:{1}', [0, 1]),
    ('Fertig.\nMEDIA:{0}\nMEDIA:{1}\nMEDIA:{2}', []),
    ('MEDIA:{0}\nMEDIA:{1}', []),
    ('**Original**\nMEDIA:{0}\n---\nMEDIA:{1}', []),
    ('Nur eins\nMEDIA:{0}', []),
    ('Eins\nMEDIA:{0}\nUnbekannt\nMEDIA:/nowhere/x.png', []),
    ('', []),
    (None, []),
])
def test_only_files_with_their_own_words_count(files, reply, expected):
    assert _introduced_files(files, reply and reply.format(*files), _made(files)) == [files[index] for index in expected]


def test_two_spellings_of_one_file_count_once(files, tmp_path):
    other = str(tmp_path / 'same.png')
    os.link(files[0], other)
    paths = [*files, other]
    assert _introduced_files(paths, f'A\nMEDIA:{files[0]}\nB\nMEDIA:{other}', _made(paths)) == []
    assert _introduced_files(paths, f'A\nMEDIA:{files[0]}\nB\nMEDIA:{other}\nC\nMEDIA:{files[1]}', _made(paths)) == files[:2]


def _state(paths, reply, **extra):
    return {'tool_results': _made(paths), 'artifact_selection_draft_reply': reply,
            'artifact_selection_signatures': {path: (os.stat(path).st_size, os.stat(path).st_mtime_ns) for path in paths}, **extra}


@pytest.mark.parametrize('change, extra, added', [
    (None, {}, True),
    ('changed', {}, False),
    ('gone', {}, False),
    ('broken', {}, False),
    # A packed file travels in its archive.
    (None, {'artifact_packaging_request': {'linked_paths': []}}, False),
    (None, {'artifact_packaging_selection_required': True}, False),
])
def test_a_choice_cannot_take_back_a_sound_file(tmp_path, change, extra, added):
    from nullion.agent_turn.selection import _with_introduced_files

    good, other = (str(tmp_path / name) for name in ('gut.csv', 'andere.csv'))
    for path in (good, other):
        with open(path, 'w') as stream:
            stream.write('Name,Wert\nA,1\n')
    if change == 'broken':
        with open(other, 'w') as stream:
            stream.write('Notiz\nName,Wert\nA,1\n')
    state = _state([good, other], f'Eins\nMEDIA:{good}\nZwei\nMEDIA:{other}', **extra)
    if change == 'changed':
        with open(other, 'a') as stream:
            stream.write('B,2\n')
    if change == 'gone':
        os.remove(other)
    # The choice kept one file. A file that is not sound never costs the good one.
    assert _with_introduced_files(state, [good, other], [good]) == ([good, other] if added else [good])


def test_a_reply_never_shrinks_an_earlier_choice(files):
    from nullion.artifact_lifecycle import record_delivery_manifest, reply_presents_files, select_delivery_paths

    state = _state(files, '')
    record_delivery_manifest(state['tool_results'], files, reply_presents_files=False)
    reply = f'Eins\nMEDIA:{files[0]}\nZwei\nMEDIA:{files[1]}'
    assert select_delivery_paths(files, state['tool_results'], reply) == (files, False)
    assert len(_introduced_files(files, reply, state['tool_results'])) < len(files)
    # Web keeps the reply's own words only when they cover every file that is sent.
    assert not reply_presents_files(state['tool_results'], files)
    record_delivery_manifest(state['tool_results'], files[:2], reply_presents_files=True)
    assert reply_presents_files(state['tool_results'], files[:2]) and not reply_presents_files(state['tool_results'], files)


def test_an_old_file_with_the_name_of_a_new_one_stays_where_it_is(tmp_path):
    old, new, card = (tmp_path / place for place in ('alt/pfau.png', 'neu/pfau.png', 'neu/karte.png'))
    for path in (old, new, card):
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(path.parent.name.encode() + path.name.encode())
    paths = [str(old), str(new), str(card)]
    results = [ToolResult('found', 'file_search', 'completed', {'matches': paths[:1]}), *_made(paths[1:])]
    _hold(None, paths, results)
    assert _introduced_files(paths, f'A\nMEDIA:{new}\nB\nMEDIA:{card}', results) == paths[1:]
    assert _introduced_files(paths, f'A\nMEDIA:{old}\nB\nMEDIA:{new}', results) == []


@pytest.mark.parametrize('line', ['-rw-r--r--  1 me  staff  37 Jan  2 10:00 {}', 'Gefunden: {}', '見つかりました: {}', '{}'])
def test_a_file_that_a_command_only_listed_is_not_a_new_one(tmp_path, line):
    from nullion.artifacts import filter_source_artifact_paths

    old, new = tmp_path / 'alt.png', tmp_path / 'neu.png'
    for path in (old, new):
        path.write_bytes(path.name.encode())
    os.utime(old, (1, 1))
    started = '2999-01-01T00:00:00+00:00'
    listed = ToolResult('list', 'terminal_exec', 'completed', {'stdout': line.format(old), 'local_files': []})
    results = [_scope(''), listed]
    assert _hold(f'Bild\nMEDIA:{old}', [str(old)], results, started_utc=started)[1] == []
    assert filter_source_artifact_paths([str(old)], results) == []
    # A file that the command made during the request goes out, although the same line names it.
    made = ToolResult('make', 'terminal_exec', 'completed', {'stdout': line.format(new), 'local_files': [str(new)]})
    assert _hold(f'Bild\nMEDIA:{new}', [str(new)], [_scope(''), made],
                 started_utc='2020-01-01T00:00:00+00:00')[1] == [str(new)]


def test_a_path_on_the_line_after_the_marker_stays_back_too(tmp_path, monkeypatch):
    from nullion.artifacts import artifact_root_for_principal
    from nullion.messaging_adapters import prepare_reply_for_platform_delivery

    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path))
    root = artifact_root_for_principal('telegram:90210')
    root.mkdir(parents=True, exist_ok=True)
    old = root / 'steuer.csv'
    old.write_text('Jahr,Betrag\n2025,37\n')
    reply = f'Steuer\nMEDIA\n{old}'
    results = [ToolResult('found', 'file_search', 'completed', {'matches': [str(old)]})]
    sent = dict(principal_id='telegram:90210', allow_attachments=True, tool_results=results)
    assert prepare_reply_for_platform_delivery(reply, **sent).attachments
    _hold(reply, [], results)
    assert not prepare_reply_for_platform_delivery(reply, **sent).attachments


@pytest.mark.parametrize('plan', ['', 'schick sie mir'])
def test_a_file_that_a_command_listed_by_name_only_stays_back(tmp_path, plan):
    old = tmp_path / 'steuer.csv'
    old.write_text('Jahr,Betrag\n2025,37\n')
    results = [_scope(plan), ToolResult('list', 'terminal_exec', 'completed', {'stdout': 'notizen.txt\nsteuer.csv\n'})]
    kept = _hold(f'Steuer\nMEDIA:{old}', [str(old)], results, 'Finde die Steuer und schick sie mir.',
                 started_utc='2999-01-01T00:00:00+00:00')[1]
    assert kept == ([str(old)] if plan else [])


@pytest.mark.parametrize('end', [{'reached_iteration_limit': True}, {'model_timed_out': True}, {'response_fulfilled': False}])
def test_a_turn_that_ends_early_sends_no_found_file(files, end):
    from nullion.agent_turn.completion import _complete_agent_turn
    from nullion.tools import ToolRegistry

    results = [ToolResult('found', 'file_search', 'completed', {'matches': files[:1]}), *_made(files[1:2])]
    state = {'user_message': '税金のファイルはどこ？', 'tool_results': results, 'artifacts': files[:2], 'messages': [],
             'tool_registry': ToolRegistry(), 'principal_id': 'operator', 'conversation_id': 'web:frueh', 'cleanup_scope': 'x'}
    done = _complete_agent_turn(state, final_text=f'Alt\nMEDIA:{files[0]}\nNeu\nMEDIA:{files[1]}', **end)
    assert files[0] not in str(done.get('final_text')), done.get('final_text')
    assert files[0] not in (done.get('artifacts') or [])


def test_a_second_look_keeps_the_mark(tmp_path):
    from nullion.artifacts import filter_source_artifact_paths

    old, other = tmp_path / 'steuer.csv', tmp_path / 'notiz.csv'
    for path in (old, other):
        path.write_text('Jahr,Betrag\n2025,37\n')
    results = [_scope(''), ToolResult('list', 'terminal_exec', 'completed', {'stdout': 'steuer.csv\n'}),
               ToolResult('found', 'file_search', 'completed', {'matches': [str(other)]})]
    text, artifacts, _ = _hold(f'Steuer\nMEDIA:{old}', [str(old)], results)
    assert (text, artifacts) == ('Steuer\n`steuer.csv` (not attached)', [])
    assert _hold(text, artifacts, results) == (text, [], [])
    assert filter_source_artifact_paths([str(old), str(other)], results) == []


@pytest.mark.parametrize('printed, held', [
    ('data-a.csv', False), ('data.a.csv', False), ('a.csv-alt', False), ('a.csv', True), ('- a.csv, 3 KB', True)])
def test_only_the_whole_name_counts(tmp_path, printed, held):
    path = tmp_path / 'a.csv'
    path.write_text('x,y\n1,2\n')
    results = [ToolResult('list', 'terminal_exec', 'completed', {'stdout': printed})]
    assert _hold(f'Datei\nMEDIA:{path}', [str(path)], results)[1] == ([] if held else [str(path)])


def test_a_file_that_a_command_made_before_a_pause_goes_out(tmp_path):
    import time
    from nullion.response_fulfillment_contract import terminal_changed_files

    old, new = tmp_path / 'alt.csv', tmp_path / 'neu.csv'
    old.write_text('x,y\n1,2\n')
    time.sleep(2.2)
    started = time.time()
    new.write_text('x,y\n3,4\n')
    command = f'cp {old} {new}'
    changed = terminal_changed_files(command, 'neu.csv\n', cwd=tmp_path, started_at=started)
    assert changed == [str(new.resolve())]
    results = [ToolResult('make', 'terminal_exec', 'completed',
                          {'stdout': '', 'local_files': [str(old), str(new)], 'changed_files': changed})]
    # The request went on after an approval, so its start is later than the command.
    kept = _hold(f'Neu\nMEDIA:{new}\nAlt\nMEDIA:{old}', [str(new), str(old)], results, started_utc='2999-01-01T00:00:00+00:00')[1]
    assert kept == [str(new)]


def test_the_mark_does_not_undo_a_prepared_answer(files):
    from nullion.workflow_reasoning import outcome_binding

    results = [ToolResult('found', 'file_search', 'completed', {'matches': files[:1]})]
    before = outcome_binding('税金は？', {}, 'Antwort', results, [])
    assert _hold(f'Alt\nMEDIA:{files[0]}', files[:1], results)[1] == []
    assert 'found_files_not_sent' in results[0].output
    assert outcome_binding('税金は？', {}, 'Antwort', results, []) == before


def _message_only():
    return ToolResult('plan', 'request_tool_scope', 'completed', {
        'artifact_extensions': [], 'source_artifact_delivery_requested': False})


@pytest.mark.parametrize('words', ['Bericht von 3 Uhr: 23 Aufrufe.', '3時のレポート：23件。'])
def test_a_plan_without_files_never_costs_the_answer(files, words):
    from nullion.artifacts import name_files_outside_plan
    from nullion.messaging_adapters import prepare_reply_for_platform_delivery

    plan = [_message_only()]
    text, left_out = name_files_outside_plan(f'{words}\nMEDIA:{files[0]}', tool_results=plan, approved_paths=[])
    assert text == f'{words}\n`eins.png` (not attached)' and [str(path) for path in left_out] == files[:1]
    text, left_out = name_files_outside_plan(f'{words}\nMEDIA:{files[0]}\nMEDIA:{files[1]}', tool_results=plan, approved_paths=files[1:2])
    assert words in text and f'MEDIA:{files[1]}' in text and files[0] not in text and len(left_out) == 1
    # Only files and no words: it says what was found.
    text, _ = name_files_outside_plan(f'MEDIA:{files[0]}', tool_results=plan, approved_paths=[])
    assert 'eins.png' in text and files[0] not in text and len(text.split()) > 5
    many = '\n'.join(f'MEDIA:/x/{number}.png' for number in range(30))
    assert name_files_outside_plan(f'{words}\n{many}', tool_results=plan, approved_paths=[])[0].count('.png') == 0
    # A plan with files is not touched, and the last step before an app follows the same rule.
    assert name_files_outside_plan(f'{words}\nMEDIA:{files[0]}', tool_results=[_scope('')], approved_paths=[])[1] == []
    delivery = prepare_reply_for_platform_delivery(f'{words}\nMEDIA:{files[0]}', tool_results=plan)
    assert words in delivery.text and not delivery.attachments


def test_an_answer_that_ends_early_names_the_file_it_found(files):
    found = ToolResult('found', 'chat_history_search', 'completed', {'matches': [
        {'artifact_refs': [{'path': files[0], 'availability': 'available'}]}]})
    text, artifacts, held = _hold(f'23 Aufrufe.\nMEDIA:{files[0]}', files[:1], [_message_only(), found])
    assert text == '23 Aufrufe.\n`eins.png` (not attached)' and artifacts == [] and held == files[:1]


def test_a_name_in_the_answer_can_not_read_as_if_the_file_was_sent(files):
    found = ToolResult('found', 'chat_history_search', 'completed', {'matches': [
        {'artifact_refs': [{'path': files[0], 'availability': 'available'}]}]})
    text, _, _ = _hold(f'The chart eins.png is attached.\nMEDIA:{files[0]}', files[:1], [_message_only(), found])
    assert text.endswith('`eins.png` (not attached)')
    # Nullion's own line about a delivered file goes, because nothing is delivered.
    text, _, _ = _hold(f'Done — attached the requested images.\nMEDIA:{files[0]}', files[:1], [_message_only(), found])
    assert 'Done' not in text and "I found `eins.png`, but didn't attach it." == text


@pytest.mark.parametrize('plan', [[_message_only()], [_scope('')]])
def test_a_found_file_is_not_sent_because_the_answer_names_it(tmp_path, monkeypatch, plan):
    """After an approval the answer goes through this step once more, with the name in it."""
    from nullion import chat_operator

    monkeypatch.setattr(chat_operator, '_artifact_roots_for_delivery', lambda *_: (tmp_path,))
    report = tmp_path / 'bericht.pdf'
    report.write_bytes(b'x')
    found = ToolResult('found', 'chat_history_search', 'completed', {'matches': [
        {'artifact_refs': [{'path': str(report), 'availability': 'available'}]}]})
    results = [*plan, found]
    text, _, _ = _hold(f'23 Aufrufe.\nMEDIA:{report}', [str(report)], results)
    assert chat_operator._artifact_candidate_paths_from_reply(text, principal_id='p', runtime=None, tool_results=results) == ()
    assert chat_operator._artifact_candidate_paths_from_reply(text, principal_id='p', runtime=None) != ()


@pytest.mark.parametrize('ending', [{'model_timed_out': True}, {'model_response_failed': True}, {'reached_iteration_limit': True}])
def test_the_first_answer_stands_if_its_rewording_fails(ending):
    from types import SimpleNamespace

    from nullion.agent_turn.completion import _TurnCompletion

    facts = dict(suspended_for_approval=False, model_timed_out=False, model_response_failed=False, reached_iteration_limit=False,
                 final_text='I ran out of time.', response_fulfilled=None, completion_failure_reply=None, native_failure_reply='x')
    for state, expected in (({'message_only_reply_repair': 'pending', 'message_only_reply_draft': '23 Aufrufe.'}, '23 Aufrufe.'),
                            ({'message_only_reply_repair': 'attempted', 'message_only_reply_draft': '23 Aufrufe.'}, 'I ran out of time.')):
        turn = SimpleNamespace(**{**facts, **ending, 'state': state})
        _TurnCompletion._bring_back_unrepaired_draft(turn)
        assert turn.final_text == expected


@pytest.mark.parametrize('words', ['**Umsatz**: 37 Euro im Januar.\n\n1. Berlin\n2. Bonn', '**売上**：1月は37ユーロ。\n\n1. 東京\n2. 大阪'])
@pytest.mark.parametrize('way', ['exact', 'paths', 'media'])
@pytest.mark.parametrize('held', ['large', 'many'])
def test_a_question_about_files_goes_below_the_answer(files, monkeypatch, words, way, held):
    from nullion import messaging_adapters as adapters

    monkeypatch.setattr(adapters, '_is_deliverable_messaging_attachment', lambda *_, **__: True)
    monkeypatch.setenv('NULLION_MAX_AUTOMATIC_ATTACHMENT_BATCH', '2' if held == 'many' else '9')
    reply = words + ''.join(f'\nMEDIA:{path}' for path in files)
    chosen = {'exact': {'exact_artifact_paths': tuple(files)}, 'paths': {'artifact_paths': files}, 'media': {}}[way]
    delivery = adapters.prepare_reply_for_platform_delivery(
        reply, max_attachment_bytes=1 if held == 'large' else None,
        delivery_contract=adapters.DeliveryContract.attachment_required(source='task_frame'), **chosen)
    first = words.partition('\n')[0]
    assert delivery.text.startswith(first) and delivery.attachments == () and 'MEDIA:' not in delivery.text
    question = delivery.text.index('I prepared **')
    # A number can only mean the question.
    assert '1. ' not in delivery.text[:question] and words.split()[-1] in delivery.text[:question]
    assert delivery.pending_attachment_count == (2 if held == 'large' else 3)
    # A chat turn is prepared before it is sent, and leaves the question to the sender.
    early = adapters.prepare_reply_for_platform_delivery(
        reply, sends=False, max_attachment_bytes=1 if held == 'large' else None,
        delivery_contract=adapters.DeliveryContract.attachment_required(source='task_frame'), **chosen)
    assert len(early.attachments) == 3 and 'I prepared **' not in early.text and early.pending_attachment_count == 0


def test_the_menu_of_an_answer_goes_when_a_file_question_has_numbers():
    from nullion.response_fulfillment_contract import answer_above_file_note

    answer = 'Umsatz: 37 Euro.\n\nWas soll ich als Nächstes tun?\n\n1. Februar holen\n2. Nichts'
    text = answer_above_file_note(answer, 'Zu groß.\n\n1. Archiv\n2. Teile', [], asks=True)
    assert 'Umsatz' in text and 'Februar' not in text and text.count('1. ') == 1
    assert answer_above_file_note('Umsatz: 37 Euro.', 'Notiz.', []) == 'Umsatz: 37 Euro.\n\nNotiz.'
    assert answer_above_file_note('Umsatz: 37 Euro.\n\nNotiz.', 'Notiz.', []).count('Notiz.') == 1
    for nothing in (None, '', 'MEDIA:/x/a.png', 'Done — attached the requested images.', '📎 Attached the requested files.\n\nAttached 13 files.',
                    'Attached the requested file.\n\nAttached file:\n- a.png'):
        assert answer_above_file_note(nothing, 'Notiz.', []) == 'Notiz.'
    for listed in ('Attached files:\n- a.csv: 37 Euro, 5 % mehr\n\n- Berlin führt', '請求書：\n\nAttached files:\n- 請求書.pdf、1月5日まで'):
        text = answer_above_file_note(listed, 'Notiz.', [])
        assert text.endswith('Notiz.') and all(word in text for word in listed.split()), text


def test_a_note_about_versions_keeps_the_answer_but_not_in_an_alert():
    from nullion.agent_turn.selection import _answer_above_file_note, _artifact_selection_update

    state = {'tool_results': [], 'artifact_selection_answer': 'Umsatz: 37 Euro.'}
    # The newest text only picked the files.
    assert _answer_above_file_note(state, 'MEDIA:/x/a.csv', 'Unklar.') == 'Umsatz: 37 Euro.\n\nUnklar.'
    alert = {**state, 'tool_flow_context': {'scheduled_alert_delivery_mode': 'verified_matches_only'}}
    assert _answer_above_file_note(alert, 'MEDIA:/x/a.csv', 'Unklar.') == 'Unklar.'
    # A line of Nullion's own is no answer, and doesn't take the place of one.
    own = 'The prepared files are ready for delivery.'
    assert _artifact_selection_update({}, [], own)['artifact_selection_answer'] is None
    assert _artifact_selection_update(state, [], own)['artifact_selection_answer'] == 'Umsatz: 37 Euro.'
    sent = 'Done — attached the requested images.'
    assert _artifact_selection_update(state, [], own, answer=sent)['artifact_selection_answer'] == 'Umsatz: 37 Euro.'
