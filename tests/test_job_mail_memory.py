from datetime import date
from types import SimpleNamespace

import pytest

from nullion.job_mail_memory import JobMailMemory, last_day
from nullion.tools import ToolResult

TODAY = date(2027, 1, 5)


@pytest.fixture
def load(tmp_path):
    runtime = SimpleNamespace(checkpoint_path=tmp_path / 'runtime.db')

    def load(run, today=TODAY, task='t'):
        job = SimpleNamespace(id='j', workspace_id='w', task=task, delivery_channel='telegram', delivery_target='1',
                              artifact_delivery_options={})
        return JobMailMemory.load(runtime, job, run_id=run, today=today)
    return load


def read(bodies, cited=(), invocation='r'):
    rows = [{'id': key, 'status': 'completed', 'output': {'provider_id': 'p', 'evidence_scope': {'kind': 'email_message'}, 'message': {'id': key, 'subject': 's', 'body': body}}}
            for key, body in bodies.items()]
    paths = {f'E{at}': f'/messages/{at}/output/message/body' for at, key in enumerate(bodies) if key in cited}
    return ToolResult(invocation, 'email_read', 'completed', {'result_kind': 'email_message_batch', 'provider_id': 'p', 'messages': rows},
                      response_requirements={'_selected_mail_excerpts': paths})


def listed(memory, *ids):
    result = ToolResult('s', 'email_search', 'completed', {'provider_id': 'p', 'result_count': len(ids), 'results': [{'id': key} for key in ids]})
    output = memory.project(result).output
    return [row['id'] for row in output['results']], output.get('settled_in_earlier_runs', 0)


@pytest.mark.parametrize('text,expected', [
    ('Fällig am 14. Januar 2027', date(2027, 1, 14)), ('期限 2027年1月14日', date(2027, 1, 14)),
    ('Due January 14', date(2027, 1, 14)), ('Vence 2026-12-01 y 2027-01-14', date(2027, 1, 14)),
    ('December 28', date(2026, 12, 28)), ('Danke', None)])
def test_last_day(text, expected):
    assert last_day(text, TODAY) == expected


def test_an_open_deadline_is_read_until_it_is_over(load):
    memory = load('1')
    memory.save(memory.after([read({'bill': '2027-01-14', 'news': 'x'}, cited=['bill'])], {}, complete=True))
    memory = load('2')
    assert memory.open_messages() == {'p': ['bill']} and 'bill' in memory.notice()
    # The new reply comes after the open item, and the settled message is gone.
    assert listed(memory, 'news', 'reply', 'bill') == (['bill', 'reply'], 1)
    # A run that leaves the open item out, even a complete one, does not settle it before its date.
    memory.save(memory.after([read({'bill': '2027-01-14'})], {}, complete=True))
    assert load('3').open_messages() == {'p': ['bill']}
    later = load('4', today=date(2027, 1, 15))
    # Over is not paid: it is listed until a report after that day leaves it out.
    assert not later.open_messages() and 'bill' not in later.notice() and listed(later, 'bill') == (['bill'], 0)
    later.save(later.after([read({'bill': '2027-01-14'})], {}, complete=True))
    assert listed(load('5', today=date(2027, 1, 16)), 'bill') == ([], 1)


def test_an_unfinished_run_settles_nothing_at_once(load):
    memory = load('1')
    memory.save(memory.after([read({'a': 'x'})], {}, complete=False))
    memory = load('2')
    # It was opened before, so a new message goes first.
    assert listed(memory, 'a', 'b') == (['b', 'a'], 0)
    memory.save(memory.after([read({'a': 'x'})], {}, complete=False))
    memory.save(load('2').after([read({'b': 'x'})], {}, complete=False))
    # Continuing the same run counts once.
    memory = load('2')
    memory.save(memory.after([read({'b': 'x'})], {}, complete=False))
    assert listed(load('3'), 'a', 'b') == (['b'], 1)


def test_verified_outcomes_count_and_unread_messages_stay_new(load):
    memory = load('1')
    result = read({'a': '2027-02-01'})
    outcomes = {'x': {'status': 'verified', 'evidence': [{'invocation_id': 'r', 'json_pointer': '/messages/0/output/message/body'}]}}
    result.output['messages'].append({'id': 'failed', 'status': 'failed', 'output': {}})
    memory.save(memory.after([result], {'outcomes': outcomes}, complete=True))
    assert load('2').open_messages() == {'p': ['a']} and listed(load('2'), 'failed') == (['failed'], 0)


def test_a_bill_that_one_report_overlooked_is_listed_again(load):
    for _ in range(2):
        # The second time, the same run was continued.
        memory = load('1')
        memory.save(memory.after([read({'bill': 'Fällig am 14. Januar 2027', 'news': 'x'})], {}, complete=True))
    memory = load('2')
    assert listed(memory, 'bill', 'news') == (['bill'], 1)
    memory.save(memory.after([read({'bill': 'Fällig am 14. Januar 2027'})], {}, complete=True))
    assert listed(load('3'), 'bill') == ([], 1)


def run(load, name, bodies, today=TODAY, **options):
    memory = load(name, today=today)
    memory.save(memory.after([read(bodies, **options)], {}, complete=False))


def test_second_looks_leave_the_reads_to_new_mail(load):
    """Unfinished runs opened 40 messages without a day. The next one offers half of them, and none gets lost."""
    old = [f'old{at}' for at in range(40)]
    run(load, '1', dict.fromkeys(old, 'x'))
    memory = load('2')
    shown, _ = listed(memory, *old[:30], 'new')
    assert shown[0] == 'new' and len(shown) == 21
    # Another search in the same run offers the same ones and no more.
    assert listed(memory, *old)[0] == shown[1:]
    output = memory.project(ToolResult('s', 'email_search', 'completed', {
        'provider_id': 'p', 'results': [{'id': key} for key in old]})).output
    assert output['checked_again_later'] == 20 and output['result_count'] == 20
    run(load, '2', dict.fromkeys(shown[1:], 'x'))
    rest, settled = listed(load('3'), *old)
    assert sorted(rest) == sorted(set(old) - set(shown)) and settled == 20


@pytest.mark.parametrize('body', ['Fällig am 14. Januar 2027', '期限 2027年1月14日', 'Vence el 14/01/2027'])
def test_a_deadline_never_waits_behind_second_looks(load, body):
    old = [f'old{at}' for at in range(40)]
    run(load, '1', {**dict.fromkeys(old, 'x'), 'bill': body})
    assert 'bill' in listed(load('2'), *old, 'bill')[0]


def test_a_message_from_before_the_days_were_kept_never_waits(load):
    old = [f'old{at}' for at in range(40)]
    run(load, '1', dict.fromkeys(old, 'x'))
    memory = load('2')
    for row in memory.rows.values():
        del row['days']
    assert listed(memory, *old) == (old, 0)


def test_a_deadline_that_two_reports_overlooked_comes_back_before_its_day(load):
    bill = {'bill': 'Fällig am 14. Januar 2027. Angebot bis 1. März 2027.'}
    run(load, '1', bill)
    run(load, '2', bill)
    assert listed(load('3'), 'bill') == ([], 1) and 'bill' not in load('3').notice()
    near = load('4', today=date(2027, 1, 11))
    assert 'bill' in near.notice() and listed(near, 'new', 'bill') == (['bill', 'new'], 0)
    # Reported now, it stays open like any other item.
    near.save(near.after([read(bill, cited=['bill'])], {}, complete=False))
    assert load('5', today=date(2027, 1, 12)).open_messages() == {'p': ['bill']}


def test_a_day_that_is_close_brings_a_message_back_only_once(load):
    offer = {'offer': 'Bis 14. Januar 2027'}
    run(load, '1', offer)
    run(load, '2', offer)
    day = date(2027, 1, 12)
    assert listed(load('3', today=day), 'offer') == (['offer'], 0)
    run(load, '3', offer, today=day)
    for later in (day, date(2027, 1, 13), date(2027, 1, 14)):
        assert listed(load('4', today=later), 'offer') == ([], 1)


def test_a_deadline_months_ahead_is_not_forgotten(load):
    bill = {'bill': 'Fällig am 14. April 2027'}
    run(load, '1', bill)
    run(load, '2', bill)
    run(load, '3', {'other': 'x'}, today=date(2027, 3, 20))
    assert listed(load('4', today=date(2027, 4, 12)), 'bill') == (['bill'], 0)


def test_second_looks_that_a_run_skips_do_not_block_the_others(load):
    old = [f'old{at}' for at in range(60)]
    run(load, '1', dict.fromkeys(old, 'x'))
    offered = []
    for name in '234':
        memory = load(name)
        offered += listed(memory, *old)[0]
        # The run opened none of them.
        memory.save(memory.after([], {}, complete=False))
    assert sorted(offered) == sorted(old)


@pytest.mark.parametrize('more', [{'body_truncated': True}, {'attachments': [{'filename': 'x.pdf'}]}])
@pytest.mark.parametrize('complete', [False, True])
def test_a_message_that_was_not_seen_in_full_never_waits(load, more, complete):
    old = [f'old{at}' for at in range(40)]
    memory = load('1')
    result = read(dict.fromkeys([*old, 'cut'], 'x'))
    result.output['messages'][-1]['output']['message'].update(more)
    memory.save(memory.after([result], {}, complete=complete))
    assert 'cut' in listed(load('2'), *old, 'cut')[0]


def test_a_continued_run_does_not_call_its_own_reads_an_earlier_run(load):
    old = [f'old{at}' for at in range(40)]
    run(load, '1', dict.fromkeys(old, 'x'))
    assert listed(load('1'), *old) == (old, 0)


def test_an_edited_job_starts_over(load):
    memory = load('1')
    memory.save(memory.after([read({'a': 'x'})], {}, complete=True))
    assert listed(load('2'), 'a') == ([], 1) and listed(load('2', task='new'), 'a') == (['a'], 0)


def test_an_edited_job_keeps_the_messages_behind_open_dates(load):
    """Their mail can be older than the days that the job searches, so nothing else brings them back."""
    memory = load('1')
    memory.save(memory.after([read({'bill': '2027-01-14', 'over': '2027-01-04', 'news': 'x'}, cited=['bill', 'over'])], {}, complete=True))
    edited = load('2', task='new')
    assert edited.open_messages() == {'p': ['bill']} and 'bill' in edited.notice()
    # Everything else is looked at again.
    assert listed(edited, 'over', 'news') == (['over', 'news'], 0)
    edited.save(edited.after([read({'news': 'x'})], {}, complete=True))
    assert load('3', task='new').open_messages() == {'p': ['bill']}


@pytest.mark.parametrize('report', ['Bill, Jan 14', 'Rechnung, 14. Januar', '請求書 1月14日'])
def test_a_day_in_the_report_keeps_its_message_open_without_a_proof(load, report):
    memory = load('1')
    memory.save(memory.after([read({'bill': '2027-01-14', 'other': '2027-02-20', 'old': '2026-12-20'})], {}, complete=True, text=report))
    assert load('2').open_messages() == {'p': ['bill']}


def test_a_shared_day_keeps_a_message_only_until_that_day(load):
    mails = {'news': 'News 2027-01-05. Sale ends 2027-01-31', 'bill': 'Due 2027-01-14. Contract runs until 2027-02-20'}
    memory = load('1')
    memory.save(memory.after([read(mails)], {}, complete=True, text='Report of 2027-01-05\n- Bill, 2027-01-14'))
    # The report's own date connects it with nothing.
    assert load('2').open_messages() == {'p': ['bill']}
    assert not load('3', today=date(2027, 1, 15)).open_messages()


def test_a_shared_day_never_shortens_what_an_answer_rested_on(load):
    mail = {'bill': 'Due 2027-01-14. Contract runs until 2027-02-20'}
    memory = load('1')
    memory.save(memory.after([read(mail, cited=['bill'])], {}, complete=True))
    memory = load('2')
    memory.save(memory.after([read(mail)], {}, complete=True, text='Bill, 2027-01-14'))
    assert load('3', today=date(2027, 1, 20)).open_messages() == {'p': ['bill']}


def test_no_text_is_stored(load, tmp_path):
    memory = load('1')
    memory.save(memory.after([read({'a': 'geheim 2027-01-14'}, cited=['a'])], {}, complete=True))
    assert b'geheim' not in (tmp_path / 'runtime.db').read_bytes()


def test_a_first_run_gets_no_notice(load):
    assert load('1').notice() == ''
