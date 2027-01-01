"""Open goals that ask the same of different things take one row in a job's message, in any language."""
import pytest

from nullion.cron_delivery import _open_parts_note, _said_once
from nullion.request_outcomes import with_grouped_proofs

ONE, TWO, THREE = ('E' + digit * 16 for digit in '123')
NAMES = ('Aral', 'Biel', 'Cham', 'Deva', 'Enns', 'Fier', 'Gela')


@pytest.mark.parametrize('wording, shared', [
    ('{} closing price and latest notice if found', 'closing price and latest notice if found'),
    ('Schlusskurs von {} am 31. Dezember', 'Schlusskurs von … am 31. Dezember'),
    ('{}の終値と前日比を確認', 'の終値と前日比を確認')])
def test_the_shared_words_come_once(wording, shared):
    note = _open_parts_note([*map(wording.format, NAMES), 'Etwas anderes'], heading='Couldn’t confirm')
    assert note.count(shared) == 1 and 'Aral, Biel, Cham, Deva, Enns, and 2 more: ' in note and 'Etwas anderes' in note


@pytest.mark.parametrize('goals, row', [
    (['Samsungの終値と出来高を確認', 'Sonyの終値と出来高を確認', 'Siemensの終値と出来高を確認'], 'Samsung, Sony, Siemens: の終値と出来高を確認'),
    (['7203の終値と出来高を確認', '7204の終値と出来高を確認', '7205の終値と出来高を確認'], '7203, 7204, 7205: の終値と出来高を確認'),
    (['東山の終値と出来高を確認', '西山の終値と出来高を確認', '北山の終値と出来高を確認'], '東山, 西山, 北山: の終値と出来高を確認'),
    (['1月11日の売上を確認する', '1月12日の売上を確認する', '1月13日の売上を確認する'], '11, 12, 13: 1月 … 日の売上を確認する')])
def test_no_name_or_number_is_cut(goals, row):
    assert _said_once(goals) == [row]


@pytest.mark.parametrize('goals', [
    ['請求 1', '請求 2', '請求 3'], ['Open item one', 'ohne', 'Open item two', 'Open item three four'],
    ['Rechnungen prüfen', 'Fristen'], ['請求書を確認', '期限を確認'], ['Price of Aral', 'Price of Biel'],
    ['Open the mails', 'Read the calendar', 'Write the summary'], ['Same', 'Same longer', 'Same longer still']])
def test_different_goals_keep_their_own_rows(goals):
    assert _said_once(goals) == goals


def test_one_proof_settles_several_goals_and_a_bad_entry_spoils_nothing():
    outcomes = {key: {'kind': 'fact', 'status': 'pending'} for key in ('a', 'b', 'c')} | {'link': {'kind': 'source_link'}}
    own = {'id': 'c', 'status': 'verified', 'evidence': [{'evidence_ref': THREE}]}
    call = {'capabilities': [], 'outcome_updates': [own], 'proofs': [
        {'outcomes': ['a', 'b', 'c', 'link', 'unknown'], 'refs': [ONE, TWO]}, {'outcomes': 'a'}, 'text', {'outcomes': ['a'], 'refs': []}]}
    changed = with_grouped_proofs(call, ['a', 'b', 'c', 'link'], outcomes)
    assert changed == {'capabilities': [], 'outcome_updates': [own, *(
        {'id': key, 'status': 'verified', 'evidence': [{'evidence_ref': ONE}, {'evidence_ref': TWO}]} for key in ('a', 'b'))]}
    assert 'proofs' in call and with_grouped_proofs(own, ['c'], outcomes) is own
    odd = {'id': ['a', 'b'], 'status': 'verified'}
    assert with_grouped_proofs({**call, 'outcome_updates': [odd]}, ['a'], outcomes)['outcome_updates'][0] is odd
    assert len(with_grouped_proofs({**call, 'outcome_updates': None}, ['a'], outcomes)['outcome_updates']) == 1
    assert with_grouped_proofs({'proofs': None}, ['a'], outcomes) == {'outcome_updates': []}
