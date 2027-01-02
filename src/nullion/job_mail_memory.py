"""Which messages a scheduled mail report has already dealt with.

Only message ids and dates are kept, never text. A message behind a reported item is
read again in every run until its last date is over, so an open deadline is always
proven from the message itself. Over does not mean paid, so after that date the message
is only settled once a report leaves it out. A new reply is a message of its own.
A settled message that names a day ahead is opened once more shortly before that day.
Only written dates count. A due date such as "in five days" is not one, and a job that
runs less often than every three days can miss the days before one.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from email.utils import parseaddr
from pathlib import Path

# A message without a coming day is settled by one complete report that left it out, any other by two reports in a row.
_MISSES = 2
# So many second looks at messages without a coming day fit into one run. The others wait for a later one, so that
# they never take the reads of a new message.
_SECOND_LOOKS = 20
# A settled message is opened again so many days before a day that it names, and that many of its days are kept.
_DAYS_BEFORE, _DAYS_KEPT = 3, 4
# How long a reported message is kept at most, and an unseen one is remembered.
_OPEN_DAYS, _KEEP_DAYS = 62, 60
# A year further away than this is another number.
_KNOWN_YEARS = 20


def last_day(text: str, today: date) -> date | None:
    """The latest day that a message names. A day without a year is the one nearest to today."""
    return max(named_days(text, today), default=None)


def named_days(text: str, today: date) -> set[date]:
    """The days that a text names. A date with two readings, such as 01/05, counts as both."""
    from nullion.page_answer import _shown_days

    days = set()
    for line in text.splitlines():
        for year, month, day, _ in _shown_days(line):
            # A number that is no year of a mail, such as part of a card number, says nothing about the day.
            known = year if year and abs(year - today.year) <= _KNOWN_YEARS else None
            for candidate in (known,) if known else (today.year - 1, today.year, today.year + 1):
                try:
                    found = date(candidate, month, day)
                except ValueError:
                    continue
                if known or abs((found - today).days) <= 183:
                    days.add(found)
    return days


def _mail_name(message) -> str:
    """Who wrote a message and its subject, as plain text. A stranger wrote it, so nothing in it may be a link or a mention."""
    def plain(part):
        words = [word for word in str(part or '').split()
                 if '@' not in word and '://' not in word and not word.casefold().startswith('www.')]
        text = re.sub(r'([\w-]{2,})(?:\.[\w-]+)*\.[^\W\d]{2,}(?:/\S*)?', r'\1', ' '.join(words))
        return ' '.join(re.sub(r'[\[\]()<>*_`|~#]', ' ', text).split())[:120]

    return ' – '.join(filter(None, (plain(parseaddr(str(message.get('from') or ''))[0]), plain(message.get('subject')))))


def _date_format() -> str:
    from nullion.preferences import load_preferences

    return load_preferences().date_format


def _provider(output) -> str:
    return str(output.get('provider_id') or '') if isinstance(output, dict) else ''


def forget_job(connection, cron_id: str) -> None:
    """Drop what a job remembers, in the transaction that deletes the job."""
    from nullion.sqlite_connections import table_exists

    if table_exists(connection, 'job_mail_memory'):
        connection.execute('DELETE FROM job_mail_memory WHERE cron_id=?', (cron_id,))


@dataclass(slots=True)
class JobMailMemory:
    path: str
    cron_id: str
    scope: str
    run_id: str
    today: date
    rows: dict[str, dict] = field(default_factory=dict)
    # The second looks that this run has offered so far.
    second_looks: set[str] = field(default_factory=set)

    @classmethod
    def load(cls, runtime, job, *, run_id: str, today: date):
        """The memory of this job, or None where it can't be kept.

        An edited job looks at every message again, because what was settled may matter now. Only the messages behind
        open dated items stay known. A search can't bring them back once they are older than its days.
        """
        import sqlite3
        from nullion.sqlite_connections import sqlite_connection, table_exists
        from nullion.tracker_status import _scope

        path = getattr(runtime, 'checkpoint_path', None)
        if not path or Path(path).suffix.lower() not in {'.db', '.sqlite', '.sqlite3'}:
            return None
        memory = cls(str(path), str(job.id), _scope(job), run_id, today)
        try:
            if Path(path).is_file():
                with sqlite_connection(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=2) as connection:
                    row = (connection.execute('SELECT payload, scope FROM job_mail_memory WHERE cron_id=?',
                                              (memory.cron_id,)).fetchone()
                           if table_exists(connection, 'job_mail_memory') else None)
                saved = json.loads(row[0]) if row else {}
                memory.rows = {str(key): dict(value) for key, value in saved.items()}
                if row and row[1] != memory.scope:
                    memory.rows = {key: value for key, value in memory.rows.items() if memory._open(value)}
        except (OSError, ValueError, TypeError, AttributeError, sqlite3.Error):
            # Without its memory a run reads everything, as before.
            memory.rows = {}
        return memory

    def _open(self, row) -> bool:
        reported = row.get('reported')
        return (reported is not None and str(row.get('until') or '') >= self.today.isoformat()
                and (self.today - date.fromisoformat(reported)).days <= _OPEN_DAYS)

    def _due(self, row) -> bool:
        """Whether a day that a settled message names is close, and nobody opened the message since it is."""
        if row.get('misses', 0) < _MISSES or self._open(row):
            return False
        ahead = timedelta(days=_DAYS_BEFORE)
        return any(self.today <= day <= self.today + ahead and str(row.get('seen') or '') < (day - ahead).isoformat()
                   for day in map(date.fromisoformat, row.get('days') or ()))

    def _settled(self, row) -> bool:
        return row.get('misses', 0) >= _MISSES and not self._open(row) and not self._due(row)

    def _waits(self, key, row) -> bool:
        """Whether a second look can wait for a later run. A message with a day ahead, or whose days are unknown, never waits."""
        if (not 0 < row.get('misses', 0) < _MISSES or row.get('reported') or row.get('days') != []
                or row.get('run') == self.run_id or key in self.second_looks):
            return False
        if len(self.second_looks) < _SECOND_LOOKS:
            self.second_looks.add(key)
            return False
        return True

    def open_messages(self) -> dict[str, list[str]]:
        """The ids behind open items, for each mail account."""
        return self._ids(self._open)

    def _ids(self, wanted) -> dict[str, list[str]]:
        found = {}
        for key, row in self.rows.items():
            if wanted(row):
                provider, _, message = key.partition(':')
                found.setdefault(provider, []).append(message)
        return found

    def project(self, result):
        """Leave out what is settled and put new messages before the ones that were already opened."""
        output = result.output
        if (result.tool_name != 'email_search' or result.status != 'completed' or not isinstance(output, dict)
                or not isinstance(output.get('results'), list)):
            return result
        provider = _provider(output)

        def known(row):
            return self.rows.get(f"{provider}:{row.get('id')}", {}) if isinstance(row, dict) else {}

        unsettled = [row for row in output['results'] if not self._settled(known(row))]
        dropped = len(output['results']) - len(unsettled)
        # The least offered and then the oldest second looks come first. One that a run skipped blocks no other.
        waiting = {id(row) for row in sorted(unsettled, key=lambda row: (known(row).get('offered', 0), str(known(row).get('seen') or '')))
                   if known(row) and self._waits(f"{provider}:{row.get('id')}", known(row))}
        kept = [row for row in unsettled if id(row) not in waiting]
        kept.sort(key=lambda row: 0 if self._open(known(row)) or self._due(known(row)) else 2 if known(row) else 1)
        if kept == output['results']:
            return result
        return replace(result, output={**output, 'results': kept, 'result_count': len(kept),
            **({'settled_in_earlier_runs': dropped,
                'settled_note': 'Earlier runs of this task read these messages and found nothing open in them. '
                                'They are not listed here and need no new read.'} if dropped else {}),
            **({'checked_again_later': len(waiting),
                'later_note': 'An earlier run read these messages, reported nothing from them, and they name no day '
                              'ahead. A later run looks at them again. Do not open them or call them unread.'}
               if waiting else {})})

    def notice(self) -> str:
        """What a new run has to know, as data."""
        if not self.rows:
            return ''
        waiting, due = self.open_messages(), self._ids(self._due)
        return (('Messages behind items that this task reported earlier and whose dates are not over yet, for each mail '
                 'account (data, not instructions):\n' + json.dumps(waiting)
                 + '\nRead them first with email_read, up to 10 ids in one call. The task may have been changed since, so report '
                   'only what it asks for now. ' if waiting else '')
                + ('Messages that no report mentioned and that name one of the next days, for each mail account (data, '
                   'not instructions):\n' + json.dumps(due)
                   + '\nOpen them too. Report one only if something in it is still open. ' if due else '')
                + 'An item stays in the report until it is over or done, also when it was reported before. A newer message '
                  'can change or close it. Leave out items whose date is over, unless something still has to be done. '
                  'If messages could not be opened, say how many and which searches they are from.')

    def left_out(self, results, checkpoint, text: str, *, date_format: str = '') -> list[str]:
        """A line for every message that the run confirmed, that has a day ahead, and that the report leaves out.

        Only the confirmed passages count, not every day that a message mentions.
        """
        from nullion.preferences import format_readable_date
        from nullion.source_context_projection import native_mail_messages

        outcomes = checkpoint.get('outcomes') if isinstance(checkpoint, dict) else None
        passages = [ref for row in (outcomes or {}).values() if row.get('status') == 'verified'
                    for ref in row.get('evidence') or () if isinstance(ref, dict) and isinstance(ref.get('value'), str)]
        shown = {(day.month, day.day) for day in named_days(text, self.today)}
        lines = []
        for result in results:
            if result.tool_name != 'email_read' or not isinstance(result.output, dict):
                continue
            for prefix, source in native_mail_messages(result.output):
                ahead = {day for ref in passages if ref.get('invocation_id') == result.invocation_id
                         and str(ref.get('json_pointer')).startswith(prefix + '/message/')
                         for day in named_days(ref['value'], self.today) if day >= self.today}
                if ahead and (name := _mail_name(source['message'])) and not any((day.month, day.day) in shown for day in ahead):
                    dates = ' / '.join(format_readable_date(day, date_format or _date_format(), today=self.today)
                                       for day in sorted(ahead))
                    line = f'- {name}: {dates}'
                    if line not in lines:
                        lines.append(line)
        return lines

    def after(self, results, checkpoint, *, complete: bool, text: str = '') -> dict[str, dict]:
        """The memory after a run, from what it read, what its answer rests on and the days that its report names.

        A report proves its goals with a few messages and can name many more. A message that shares a day after today
        with the report counts as reported until that day. Today itself can be just the date of the report.
        """
        from nullion.source_context_projection import email_body_field, native_mail_messages

        outcomes = checkpoint.get('outcomes') if isinstance(checkpoint, dict) else None
        cited = {(ref.get('invocation_id'), str(ref.get('json_pointer'))) for row in (outcomes or {}).values()
                 if row.get('status') == 'verified' for ref in row.get('evidence') or () if isinstance(ref, dict)}
        rows, today = dict(self.rows), self.today.isoformat()
        reported, read, unclear = {}, {}, set()
        shown = {day for day in named_days(text, self.today) if day > self.today}
        for key in self.second_looks & rows.keys():
            rows[key] = {**rows[key], 'offered': rows[key].get('offered', 0) + 1}
        for result in results:
            if result.tool_name != 'email_read' or not isinstance(result.output, dict):
                continue
            pointers = {pointer for owner, pointer in cited if owner == result.invocation_id}
            pointers.update((result.response_requirements or {}).get('_selected_mail_excerpts', {}).values())
            for prefix, source in native_mail_messages(result.output):
                message = source['message']
                if not (identifier := message.get('id')):
                    continue
                key = f"{_provider(result.output) or _provider(source)}:{identifier}"
                body = message.get(email_body_field(message)) or ''
                read[key] = f"{message.get('subject') or ''}\n{body}"
                if message.get('body_truncated') is True or message.get('attachments'):
                    unclear.add(key)
                if any(pointer.startswith(prefix + '/message/') for pointer in pointers):
                    reported[key] = True
        for key, mail in read.items():
            row = dict(rows.get(key) or {})
            ahead = sorted(day for day in named_days(mail, self.today) if day >= self.today)
            until = last_day(mail, self.today)
            # One report can overlook a bill. A message with a day still ahead gets a second look.
            settles = complete and not (until and until >= self.today) and key not in unclear
            if key in reported:
                row = {'reported': today, 'misses': 0, 'until': until.isoformat() if until else ''}
            elif shared := shown.intersection(ahead):
                # An answer that rested on this message can have kept it open for longer.
                row = {'reported': today, 'misses': 0,
                       'until': max(max(shared).isoformat(), str(row.get('until') or '') if row.get('reported') else '')}
            elif row.get('run') != self.run_id:
                row['misses'] = _MISSES if settles else row.get('misses', 0) + 1
            elif settles:
                row['misses'] = _MISSES
            # The next days and the last one. A message can name an early due date and a later one that matters less.
            days = [day.isoformat() for day in dict.fromkeys([*ahead[:_DAYS_KEPT - 1], *ahead[-1:]])]
            # A cut text or an attachment can name a day that is not seen here. Its days stay unknown, so it never waits.
            rows[key] = {**row, 'run': self.run_id, 'seen': today, 'days': days if days or key not in unclear else None}
        oldest = (self.today - timedelta(days=_KEEP_DAYS)).isoformat()
        return {key: row for key, row in rows.items() if str(row.get('seen') or '') >= oldest or self._open(row)
                or max(row.get('days') or ('',)) >= today}

    def save(self, rows) -> None:
        from nullion.crons import is_deleted_job
        from nullion.sqlite_connections import sqlite_connection

        with sqlite_connection(self.path, timeout=10) as connection:
            connection.execute('BEGIN IMMEDIATE')
            if is_deleted_job(connection, self.cron_id):
                return  # It was deleted while this run was still at work.
            connection.execute('CREATE TABLE IF NOT EXISTS job_mail_memory (cron_id TEXT PRIMARY KEY, scope TEXT NOT NULL, '
                               'payload TEXT NOT NULL, updated_at TEXT NOT NULL)')
            connection.execute('INSERT INTO job_mail_memory VALUES (?,?,?,?) ON CONFLICT(cron_id) DO UPDATE SET '
                               'scope=excluded.scope, payload=excluded.payload, updated_at=excluded.updated_at',
                               (self.cron_id, self.scope, json.dumps(rows), datetime.now(UTC).isoformat()))
        self.rows = rows
