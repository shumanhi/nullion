"""A mail report names every confirmed message that still has a day ahead, and nothing else."""
from datetime import date
from types import SimpleNamespace

import pytest

from nullion.job_mail_memory import JobMailMemory, _mail_name, last_day

TODAY = date(2026, 12, 27)


def _left_out(passages, text, status='verified'):
    mails = [{'id': f'm{at}', 'from': 'Karte <post@karte.test>', 'subject': f'Auszug *{at}*', 'body': value}
             for at, value in enumerate(passages)]
    results = [SimpleNamespace(tool_name='email_read', invocation_id=f'r{at}', output={
        'evidence_scope': {'kind': 'email_message'}, 'provider_id': 'fixture', 'message': mail})
               for at, mail in enumerate(mails)]
    evidence = [{'invocation_id': f'r{at}', 'json_pointer': '/message/body', 'value': value}
                for at, value in enumerate(passages) if value]
    memory = JobMailMemory('x', 'c', 's', 'run', TODAY)
    return memory.left_out(results, {'outcomes': {'due': {'status': status, 'evidence': evidence}}}, text,
                           date_format='YYYY-MM-DD')


@pytest.mark.parametrize('passage,text,added', [
    ('Zahlbar bis 14. Januar 2027', '- Miete fällig', True),
    ('Zahlbar bis 14. Januar 2027', '- Karte: 1/14', False),
    ('Payment due January 14, 2027', '- Karte: Jan 14 fällig', False),
    ('期限 2027年1月14日', '- Miete', True),
    # Over, or without a day.
    ('Gezahlt am 21. Dezember 2026', '- Miete', False),
    ('Ihr Auszug ist da', '- Miete', False),
    # The number beside the day is part of a card number, not its year.
    ('g in 5007 on January 13, 2027.* Membership', '- CVS: Jan 13', False)])
def test_only_a_confirmed_day_ahead_that_is_missing_is_added(passage, text, added):
    lines = _left_out([passage], text)
    assert len(lines) == added
    if added:
        assert lines[0].startswith('- Karte – Auszug 0: ') and '14' in lines[0]
        assert _left_out([passage], text, status='pending') == []


def test_a_number_that_is_no_year_does_not_keep_a_message_open_for_ever():
    assert last_day('Ending in 5007 on January 13', TODAY) == date(2027, 1, 13)


@pytest.mark.parametrize('sender,subject,name', [
    ('Strom AG <a@b.test>', 'Rechnung [hier](https://evil.test/x)', 'Strom AG – Rechnung'),
    ('Amazon.com <a@b.test>', 'Pay at evil.co.uk/now or www.evil.test, @channel', 'Amazon – Pay at evil or'),
    ('post@b.test', 'Betrag 1.250,50 € um 10 a.m.', 'Betrag 1.250,50 € um 10 a.m.')])
def test_nothing_in_a_name_is_a_link_or_a_mention(sender, subject, name):
    assert _mail_name({'from': sender, 'subject': subject}) == name
