"""Normalize source dates without inventing missing date or time components."""

from datetime import date, datetime, time, timezone
from functools import lru_cache
import re
import unicodedata


# dateparser orders its languages by use. Rarer ones reuse common day and month names for others.
COMMON_LANGUAGES = 60
_YEAR = re.compile(r'(?<!\d)\d{4}(?!\d)')
_CLOCK_ANNOTATION = re.compile(
    r'\s+[–—]\s+'
    r'(?:[1-9]|1[0-2])(?::[0-5]\d)?/(?:[1-9]|1[0-2])(?::[0-5]\d)?[cC]$'
)


def research_source_timestamp(value: str) -> datetime | None:
    if value[10:11] not in {'T', ' '}:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _research_date_parsers(*, period=None, reference_day=None, languages=None):
    from dateparser import DateDataParser

    settings = {
        'PARSERS': ['absolute-time'],
        'REQUIRE_PARTS': ['month', 'day'] if reference_day else ['year', 'month'],
        'STRICT_PARSING': reference_day is None and period != 'month',
        'RETURN_TIME_AS_PERIOD': True,
        'PREFER_LOCALE_DATE_ORDER': False,
        **({'RELATIVE_BASE': datetime.combine(reference_day, time.min)} if reference_day else {}),
    }
    return (DateDataParser(languages=languages, settings={**settings, 'DATE_ORDER': order}) for order in ('MDY', 'DMY'))


def load_date_languages():
    """Load what `parse_research_date` needs, one language at a time. A caller can rest between them."""
    from dateparser.data.languages_info import language_order

    for language in language_order:
        for parser in _research_date_parsers(languages=[language]):
            # Text that is not a date makes a parser prepare its whole language.
            parser.get_date_data('Research title 7, 2000')
            yield


@lru_cache(maxsize=4096)
def parse_research_date(value, *, period=None, reference_day=None):
    if reference_day is None and not _YEAR.search(value):
        return None
    try:
        first, second = (parser.get_date_data(value)
                         for parser in _research_date_parsers(period=period, reference_day=reference_day))
    except (ValueError, OverflowError):
        return None
    if first.date_obj is None or second.date_obj is None:
        return None
    if reference_day and ('year' in first.parts or 'year' in second.parts):
        return None
    if period == 'day' and not first.period == second.period == 'day':
        return None
    if period == 'time':
        if first.period == second.period == 'time' and first.date_obj == second.date_obj:
            return first.date_obj
        return None
    if period == 'month':
        if first.period == second.period == 'month' and first.date_obj.date() == second.date_obj.date():
            return first.date_obj.date().replace(day=1)
        return None
    return first.date_obj.date() if first.date_obj.date() == second.date_obj.date() else None


def calendar_day_parts(value):
    """(year or None, month, day) of text that shows one calendar day and nothing else."""
    if day := parse_research_date(value):
        # A month with a year has no day of its own.
        return ((day.year, day.month, day.day)
                if re.search(r'(?<!\d)0?%d(?!\d)' % day.day, _YEAR.sub('', value)) else None)
    if not re.search(r'(?<!\d)\d{1,2}(?!\d)', value) or not re.search(r'[^\W\d_]', value):
        return None
    day = parse_research_date(value, reference_day=date(2024, 1, 1), period='day')
    return (None, day.month, day.day) if day else None


def shows_day_within(value, spans):
    """Whether a listing cell shows a day in a window. None means it is not a date.

    This only orders work, it proves nothing. A cell must name a month in words
    or carry a year. A bare "8.8" is as likely to be a rating as a day.
    """
    if (len(value) > 40 or not re.search(r'(?<!\d)\d{1,2}(?!\d)', value)
            or not (_YEAR.search(value) or re.search(r'[^\W\d_]', value))):
        return None
    dated = None
    for start, end in spans:
        for near in dict.fromkeys((None, start, end)):
            if day := parse_research_date(value, reference_day=near):
                if start <= day <= end:
                    return True
                dated = False
    return dated


@lru_cache(maxsize=128)
def calendar_title_date(title, *, standalone=False):
    """An explicit date or month displayed in the title of a calendar."""
    if not title or len(_YEAR.findall(title)) != 1:
        return None
    from dateparser.search import search_dates

    required = ['month', 'year'] if None == 'month' else ['day', 'month', 'year']
    parts = search_dates(title, settings={'PARSERS': ['absolute-time'], 'REQUIRE_PARTS': required}) or []
    if len(parts) == 1:
        if standalone and any(c.isdecimal() for c in title.replace(parts[0][0], '', 1)):
            return None
        # The 10 of "Top 10 2026 films" is a count, not October.
        if None == 'month' and re.fullmatch(r'\d{1,2}\s+\d{4}', parts[0][0].strip()):
            return None
        return parse_research_date(parts[0][0])
    if None == 'month' and not parts:
        # Date search picks one language for the whole title and can miss a
        # month in another. Try only the words that touch the single year.
        words = [match.span() for match in re.finditer(r'\w+', title)]
        year = _YEAR.search(title).start()
        at = next(i for i, (start, end) in enumerate(words) if start <= year < end)
        phrases = [title[words[first][0]:words[last][1]] for first, last in ((at - 1, at), (at, at), (at, at + 1))
                   if 0 <= first and last < len(words)]
        # A month is named in words here, for the same reason.
        months = {month for phrase in phrases if re.search(r'[^\W\d_]', phrase)
                  and (month := parse_research_date(phrase, period='month'))}
        return months.pop() if len(months) == 1 else None
    return None


def labeled_source_value(value: str, labels) -> str:
    if labels:
        from dateutil.parser import parse
        from unicodedata import normalize

        try:
            _, ignored = parse(value, fuzzy_with_tokens=True)
        except (ValueError, OverflowError):
            ignored = ()
        # Use only the recognized label boundary. dateutil fills missing
        # components, so the date itself must still pass the strict parser.
        if (ignored and not any(token.strip() for token in ignored[1:])
                and normalize('NFKC', ignored[0]).strip(' :') in labels):
            value = value.removeprefix(ignored[0]).strip()
    return value


def relative_calendar_day(label, request_day):
    """Resolve a selected relative day against the turn's accepted local date."""
    from dateparser import DateDataParser

    # Relative parsing ignores conflicting digits. Only accept an isolated
    # relative label or its matching calendar day number.
    words = label.split()
    if not request_day or not words or not words[0].isalpha():
        return None
    number = words.pop() if words[-1].isdecimal() else None
    if not all(word.isalpha() for word in words):
        return None
    try:
        base = datetime.combine(date.fromisoformat(request_day), time.min)
        parsed = DateDataParser(settings={'PARSERS': ['relative-time'], 'RELATIVE_BASE': base}).get_date_data(' '.join(words))
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.date_obj and parsed.period == 'day' and (
            number is None or number.lstrip('0') == str(parsed.date_obj.day)):
        return parsed.date_obj.date()
    return None


def research_source_day(value: str) -> date | None:
    # Preserve the explicit date on schedule lines that append paired
    # broadcast times. Other suffixes may qualify or supersede the date.
    value = _CLOCK_ANNOTATION.sub('', value.strip())
    value = labeled_source_value(value, ())
    try:
        return date.fromisoformat(value)
    except ValueError:
        pass
    if timestamp := research_source_timestamp(value):
        return timestamp.date()
    return parse_research_date(value)


@lru_cache(maxsize=1)
def _clock_locale():
    from dateutil.parser import parserinfo

    return parserinfo()


def _clock_time(value):
    value = value.strip()
    value = value.replace('.', '') if value.endswith('.') else value
    if ':' in value and value[-1:].isalpha() and value[-2:-1].isdecimal():
        if (period := _clock_locale().ampm(value[-1])) is not None:
            value = value[:-1] + time(12 * period).strftime('%p')
    for fmt in ('%H:%M', '%I %p', '%I:%M %p', '%I%p', '%I:%M%p'):
        try:
            return datetime.strptime(value, fmt).time()
        except ValueError:
            continue
    return None


@lru_cache(maxsize=1)
def _clock_interval():
    """Use the installed opening-hours grammar for both card and inline clock ranges."""
    from opening_hours.patterns import clocktime, range_separator
    from pyparsing import StringEnd, Suppress, original_text_for

    clock = original_text_for(clocktime)
    return clock + Suppress(range_separator) + clock + StringEnd()


def _interval_start(first, last):
    # A shared meridiem is unambiguous only in an increasing interval.
    first, last = first.strip(), last.strip()
    end = _clock_time(last)
    if end is None:
        return None
    if last.endswith('.'):
        last = last.replace('.', '')
    if last[-1:].isalpha() and first[-1:].isdecimal():
        start = _clock_time(first + ' ' + last[-2:])
        return start if start and start < end else None
    return _clock_time(first)


def listing_start(value):
    value = value.strip()
    if (clock := _clock_time(value)) is not None:
        return clock
    if not value or not value[0].isdecimal():
        return None
    from pyparsing import ParseBaseException

    try:
        return _interval_start(*_clock_interval().parse_string(value, parse_all=True))
    except ParseBaseException:
        return None


@lru_cache(maxsize=256)
def _absolute_schedule_label(value):
    """A displayed relative label may decorate an explicit date, never supply it."""
    from dateparser import DateDataParser

    label, sep, absolute = value.partition(',')
    if not sep or not label.isalpha() or not (_YEAR.search(absolute)):
        return value
    parsed = DateDataParser(settings={'PARSERS': ['relative-time']}).get_date_data(label)
    if parsed.date_obj and parsed.period == 'day':
        return absolute.strip()
    return value


def schedule_day_label(passage: str, *, shared=False) -> date | None:
    """Read a date heading with optional nonnumeric display notes, never a time."""
    lines = [line.strip() for line in passage.splitlines() if any(c.isdecimal() for c in line)]
    if len(lines) == 1 and (day := research_source_day(_absolute_schedule_label(lines[0]))):
        return day
    if shared:
        # A shared condition may repeat the full date in a shorter display form.
        # Resolve that form against the captured year, never the request date.
        dated = [(i, calendar_title_date(line, standalone=True)) for i, line in enumerate(lines) if _YEAR.search(line)]
        if len(dated) == 1:
            index, day = dated[0]
            if day and all(i == index or parse_research_date(line, reference_day=day) == day
                           for i, line in enumerate(lines)):
                return day
    return None


def _dated_clock_pair(passage, calendar_day=None):
    """None when no pair is present, empty when a displayed pair is ambiguous."""
    # Match the interval before dateparser can mistake a compact end time
    # for a timezone. Only the complete date on this very record may own it.
    if len(passage) <= 256:
        for clocks, offset, _ in _clock_interval().scan_string(passage):
            prefix = passage[:offset].rstrip(' ·,|\t')
            if not prefix or offset and not passage[offset - 1].isspace():
                break
            day = research_source_day(prefix) or (
                parse_research_date(prefix, reference_day=calendar_day) if calendar_day else None)
            start = _interval_start(*clocks)
            if day and start is not None and (not calendar_day or day == calendar_day):
                return datetime.combine(day, start), datetime.combine(day, _clock_time(clocks[1]))
            return ()
    return None


def _dated_start(passage: str, *, calendar_day=None):
    """One complete date and its start time, including an interval on the same line."""
    passage = _absolute_schedule_label(passage.strip())
    if (pair := _dated_clock_pair(passage, calendar_day)) is not None:
        return pair[0] if pair else None
    stamp = research_source_timestamp(passage) or parse_research_date(
        passage, period='time', reference_day=calendar_day)
    return stamp if not calendar_day or stamp and stamp.date() == calendar_day else None


def schedule_date_rows(passage, *, calendar_day=None):
    """Keep a weekday on its own line coupled to the displayed date."""
    rows = passage.strip().splitlines()
    if len(rows) > 1 and rows[0].strip().isalpha() and (weekday := _localized_weekday(rows[0].strip())) is not None:
        if calendar_day and weekday != calendar_day.weekday():
            return []
        return rows[1:]
    return rows


def _schedule_parts(passage, *, calendar_day=None, title=None, owned=False):
    """Collect clocks under one date. Only an owned listing may contain other details."""
    from nullion.evidence_alignment import currency_amount

    owned = owned or title is not None
    day = None
    heading = None
    clocks = {}
    if calendar_day and not title:
        passage = '\n'.join(schedule_date_rows(passage, calendar_day=calendar_day))
    for row in passage.replace('\t', '\n').splitlines():
        row = row.strip()
        # A permissive date parser can read a price as a day or a year.
        if not row or row == title or (owned and currency_amount(row)):
            continue
        if len(row) > 256 or not any(c.isdecimal() for c in row):
            # Keep intervening annotations verbatim in a quoted, undated
            # excerpt only. Never use them to infer a confirmed occurrence.
            if not owned or (len(row) <= 256 and _calendar_boundary(row)):
                return None
            continue
        # A display label can decorate a clock. The group still needs a
        # separately supported day, never a date inferred from the label.
        label, separator, value = row.partition('·')
        clock = value.strip() if separator and label.strip().isalpha() else row
        if (local := listing_start(clock)) is not None:
            clocks.setdefault(local, clock)
            continue
        if stamp := _dated_start(row, calendar_day=calendar_day):
            if stamp.tzinfo is not None:
                return None  # Keep timezone conversion with the dated evidence.
            found = stamp.date()
            clocks.setdefault(stamp.time(), stamp.strftime('%H:%M'))
        else:
            found = research_source_day(_absolute_schedule_label(row))
            if not found and calendar_day:
                found = parse_research_date(row, reference_day=calendar_day)
            if not found:
                if not owned or _calendar_boundary(row):
                    return None
                continue
        if (day and day != found) or (calendar_day and calendar_day != found):
            return None
        day = found
    return day, clocks


def observation_starts(value, context):
    """Combine a result's clock with its explicitly linked date, never the requested date."""
    day = schedule_day_label(context, shared=True)
    if not day:
        return ()
    parts = _schedule_parts(day.isoformat() + '\n' + value, owned=True)
    if not parts or parts[0] != day:
        return ()
    return tuple(datetime.combine(day, clock) for clock in sorted(parts[1]))


def schedule_starts(passage: str, *, calendar_day=None) -> tuple[datetime, ...]:
    """All distinct starts from one complete, single-day schedule excerpt."""
    passage = passage.strip()
    if not any(c in passage for c in '\n\t\r'):
        stamp = _dated_start(passage, calendar_day=calendar_day)
        return (stamp,) if stamp else ()
    parts = _schedule_parts(passage, calendar_day=calendar_day)
    if not parts or not parts[0]:
        return ()
    day, clocks = parts
    return tuple(datetime.combine(day, clock) for clock in sorted(clocks))


def schedule_start(passage: str, *, calendar_day=None):
    starts = schedule_starts(passage, calendar_day=calendar_day)
    return starts[0] if len(starts) == 1 else None


@lru_cache(maxsize=1)
def _weekday_names() -> frozenset[str]:
    from dateparser.languages import default_loader
    from opening_hours.models.day import DaysEnum

    return frozenset(name.casefold() for locale in default_loader.get_locales() for day in DaysEnum
                     for name in locale.info.get(day.value, ()))


@lru_cache(maxsize=128)
def _localized_weekday(label: str) -> int | None:
    """Resolve one exact weekday from the locale data, never a relative date."""
    # Trying an ordinary table cell in every language is slow, and only a listed name can match.
    if label.casefold() not in _weekday_names():
        return None
    from dateparser import DateDataParser
    from dateparser.languages import default_loader
    from opening_hours.models.day import DaysEnum

    parsed = DateDataParser(settings={"PARSERS": ["absolute-time"]}).get_date_data(label)
    if not parsed.locale or not parsed.date_obj:
        return None
    index = parsed.date_obj.weekday()
    names = default_loader.get_locale(parsed.locale).info.get(tuple(DaysEnum)[index].value, ())
    return index if label.casefold() in map(str.casefold, names) else None


def listing_line_index(body):
    """Build exact line coordinates once for one immutable page."""
    from collections import defaultdict
    from itertools import accumulate

    raw = body.splitlines(keepends=True)
    offsets = tuple(accumulate(map(len, raw), initial=0))
    lines = tuple(line.strip() for line in raw)
    positions = defaultdict(list)
    for i, title in enumerate(lines):
        if title:
            positions[title].append((i, offsets[i] + raw[i].index(title)))
    return lines, offsets, positions


def _query_values(url):
    from urllib.parse import parse_qsl, urlsplit

    try:
        return [value for _, value in parse_qsl(urlsplit(url).query, max_num_fields=100)]
    except (TypeError, ValueError):
        return []


def _page_day(page_url):
    dates = set()
    for value in _query_values(page_url):
        if len(value) == 10:
            try:
                dates.add(date.fromisoformat(value))
            except ValueError:
                pass
    return next(iter(dates)) if len(dates) == 1 else None


def selected_calendar_day(page_url, links, *, requested=()):
    """Use a page date only when a displayed calendar entry links back to it."""
    if (day := _page_day(page_url)) and (not requested or day.isoformat() in requested):
        for link in links:
            if isinstance(link, dict) and link.get('url') == page_url and isinstance(label := link.get('text'), str):
                for line in label.splitlines():
                    if any(c.isdecimal() for c in line) and (
                            research_source_day(_absolute_schedule_label(line)) or parse_research_date(line, reference_day=day)) == day:
                        return day
    return None


def listing_schedule(body: str, title: str, span: tuple[int, int] | None = None, previous_end: int = 0,
                     *, line_index=None):
    schedules = listing_schedules(body, title, span, previous_end, line_index=line_index)
    return schedules[0] if len(schedules) == 1 else None


def listing_schedules(body: str, title: str, span: tuple[int, int] | None = None, previous_end: int = 0,
                      *, line_index=None):
    """Collect one owned card's starts, optionally under a shared calendar heading."""
    if not title:
        return ()
    lines, offsets, positions = line_index or listing_line_index(body)
    start, stop = span if span is not None else (0, len(body))
    if not 0 <= start < stop <= len(body):
        return ()
    candidates = [i for i, pos in positions.get(title, ()) if start <= pos and pos + len(title) <= stop]
    if len(candidates) != 1:
        return ()
    index, = candidates
    if span and stop - start > len(title):
        parts = _schedule_parts(body[start:stop], title=title)
        if not parts:
            return ()
        day, clocks = parts
        if clocks:
            day = day or _calendar_heading(lines, index) or None
            return tuple((day, clocks[t]) for t in sorted(clocks)) if day else ()
    if index < 2 or listing_start(clock := lines[index - 1].strip()) is None:
        return ()
    # A clock-first listing puts the time immediately before a title
    # (and sometimes a description). A preceding card still owns its rows.
    if previous_end and previous_end > offsets[index - 1]:
        return ()
    first = index - 1
    while first and offsets[first - 1] >= previous_end and listing_start(lines[first - 1]) is not None:
        first -= 1
    day = _calendar_heading(lines, first)
    if not day:
        return ()
    _, clocks = _schedule_parts('\n'.join(lines[first:index]), calendar_day=day)
    return tuple((day, clocks[t]) for t in sorted(clocks))


@lru_cache(maxsize=256)
def _calendar_boundary(label, *, relative=False):
    from dateparser import DateDataParser

    # Interpret ambiguous abbreviations in the schedule heading's locale.
    settings = {'PARSERS': ['absolute-time', 'relative-time'] if relative else ['absolute-time']}
    parser = DateDataParser(settings=settings)
    return bool(parser.get_date_data(label).date_obj)


def _calendar_heading(lines, before):
    import regex

    crossed_group = False
    for i in range(before - 1, -1, -1):
        line = lines[i]
        if not line:
            break
        if not any(c.isdecimal() for c in line):
            # A weekday without a date also starts a new section. A parser
            # default is useful as a boundary only, never as a calendar day.
            day_label = regex.sub(r'^[\p{P}\s]+|[\p{P}\s]+$', '', line)
            if day_label and _calendar_boundary(day_label, relative=False):
                break
            continue
        if (listing_start(line)):
            continue
        if day := research_source_day(_absolute_schedule_label(line)):
            if crossed_group and day != None:
                return None
            return day
        if not i or not listing_start(lines[i - 1]):
            break  # Ambiguous date. Only a previous event title may be skipped.
    return None
