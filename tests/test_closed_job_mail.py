"""The last step of a job sees the due date of every mail it read."""
import json

import pytest

from nullion.retained_work_context import CLOSED_JOB_MAIL_CHARS, closed_job_mail
from nullion.tools import ToolResult

FILLER = 'Vielen Dank für Ihr Vertrauen. ' * 40
STATEMENTS = {
    'de': ('Kontostand 1.204,50 €\nGebühr 12,00 €\nZinsen 3,40 €\nMindestbetrag 45,00 €', 'Zahlbar bis {}.04.2028'),
    'en': ('Balance $1,204.50\nInterest $12.00\nFees $3.40\nMinimum payment $45.00', 'Payment due January {}, 2027'),
    'de written': ('Kontostand 1.204,50 €\nGebühr 12,00 €\nZinsen 3,40 €\nMindestbetrag 45,00 €', 'Zahlbar bis {}. Januar'),
    'ja written': ('残高 120,450円\n手数料 1,200円\n利息 340円\n最低支払額 4,500円', 'お支払い期限 4月{}日'),
    'ja': ('残高 120,450円\n手数料 1,200円\n利息 340円\n最低支払額 4,500円', 'お支払い期限 2028-04-{:02d}'),
}


def job_reads(language, count):
    amounts, due = STATEMENTS[language]
    rows = [{'id': f'm{n}', 'evidence_scope': {'kind': 'email_message'}, 'message': {'id': f'm{n}', 'subject': f'S{n}', 'from': f'bank{n}@example.test',
             'body': f'{FILLER}\n{amounts}\n{FILLER}\n{due.format(n % 28 + 1)}\n{FILLER}'}} for n in range(count)]
    return [ToolResult(f'r{at}', 'email_read', 'completed', {
        'result_kind': 'email_message_batch', 'requested_messages': len(part), 'completed_messages': len(part), 'complete': True,
        'messages': [{'id': row['id'], 'status': 'completed', 'output': row} for row in part]})
        for at in range(0, count, 10) if (part := rows[at:at + 10])]


@pytest.mark.parametrize('language', STATEMENTS)
@pytest.mark.parametrize('count,room', [(1, None), (128, None), (128, 62_000)])
def test_four_amounts_never_hide_the_due_date(monkeypatch, language, count, room):
    monkeypatch.setattr('nullion.retained_work_context.CLOSED_JOB_MAIL_CHARS', room or CLOSED_JOB_MAIL_CHARS)
    text = closed_job_mail(job_reads(language, count))['content'][0]['text']
    due = STATEMENTS[language][1]
    rows = json.loads(text[text.index('{'):text.rindex('}') + 1])['opened_messages']
    assert len(rows) == count and len(text) < CLOSED_JOB_MAIL_CHARS + 2000
    for n, row in enumerate(rows):
        assert any(due.format(n % 28 + 1)[-10:] in fact['text'] and fact['evidence_ref'] for fact in row['facts']), row


def test_a_statement_keeps_its_own_date_and_the_due_date():
    read, = job_reads('en', 1)
    message = read.output['messages'][0]['output']['message']
    message['body'] = 'Statement date December 20, 2026\n' + message['body']
    text = closed_job_mail([read])['content'][0]['text']
    assert 'December 20, 2026' in text and 'due January 1, 2027' in text


def test_no_room_is_said_and_no_mail_adds_nothing(monkeypatch):
    monkeypatch.setattr('nullion.retained_work_context.CLOSED_JOB_MAIL_CHARS', 100)
    assert 'could not be checked' in closed_job_mail(job_reads('de', 3))['content'][0]['text']
    assert closed_job_mail([]) is None
