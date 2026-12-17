"""Normalize source dates without inventing missing date or time components."""

from datetime import date, datetime, time
from functools import lru_cache
import re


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


def quoted_ordering_year(value: str, *, season=False) -> int | None:
    """Only rank an already attributed date excerpt at its explicit year precision."""
    years = _YEAR.findall(value)
    if len(years) != 1 or not int(years[0]):
        return None
    if season or value == years[0]:
        return int(years[0])
    month = parse_research_date(value, period='month')
    return month.year if month else None


def parse_research_date(value, *, period=None, reference_day=None):
    if reference_day is None and not _YEAR.search(value):
        return None
    from dateparser import DateDataParser

    settings = {
        'PARSERS': ['absolute-time'],
        'REQUIRE_PARTS': ['month', 'day'] if reference_day else ['year', 'month'],
        'STRICT_PARSING': reference_day is None and period != 'month',
        'RETURN_TIME_AS_PERIOD': True,
        'PREFER_LOCALE_DATE_ORDER': False,
        **({'RELATIVE_BASE': datetime.combine(reference_day, time.min)} if reference_day else {}),
    }
    try:
        first, second = (
            DateDataParser(settings={**settings, 'DATE_ORDER': order}).get_date_data(value)
            for order in ('MDY', 'DMY')
        )
    except (ValueError, OverflowError):
        return None
    if first.date_obj is None or second.date_obj is None:
        return None
    if reference_day and ('year' in first.parts or 'year' in second.parts):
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


def research_source_day(value: str, *, labels=()) -> date | None:
    # Preserve the explicit date on schedule lines that append paired
    # broadcast times. Other suffixes may qualify or supersede the date.
    value = _CLOCK_ANNOTATION.sub('', value.strip())
    value = labeled_source_value(value, labels)
    try:
        return date.fromisoformat(value)
    except ValueError:
        pass
    if timestamp := research_source_timestamp(value):
        return timestamp.date()
    return parse_research_date(value)


_DATE_RANGE_SPLIT = re.compile(r'\s*[–—]\s*|\s+(?:-|to|through)\s+', re.IGNORECASE)


def research_source_period(value: str, *, allow_shared_year=False) -> tuple[date, date] | None:
    parts = _DATE_RANGE_SPLIT.split(value.strip())
    if len(parts) != 2:
        return None
    start, end = map(research_source_day, parts)
    if allow_shared_year:
        if start is None and end is not None:
            start = parse_research_date(parts[0], reference_day=end)
        elif end is None and start is not None:
            end = parse_research_date(parts[1], reference_day=start)
    return (start, end) if start is not None and end is not None and start <= end else None



def overlap_evidence(value, day, context, request_day, *, current_until):
    """Return the supported interval and optional display endpoint, never an inferred opening date."""
    if period := research_source_period(value, allow_shared_year=True):
        return period, None
    if not day or not context:
        return None, None
    # Explicit ranges take precedence even when the writer selects just one date.
    if bounds := research_source_period(context, allow_shared_year=True):
        return (bounds, day) if day in bounds else (None, None)
    if current_until and context.strip() != value.strip() and isinstance(request_day, str):
        try:
            observed = date.fromisoformat(request_day)
        except ValueError:
            return None, None
        if observed <= day:
            return (observed, day), day
    return None, None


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
def _absolute_schedule_label(value, *, excerpt_only=False):
    """A displayed relative label may decorate an explicit date, never supply it."""
    from dateparser import DateDataParser

    label, sep, absolute = value.partition(',')
    if not sep or not label.isalpha() or not (excerpt_only or _YEAR.search(absolute)):
        return value
    parsed = DateDataParser(settings={'PARSERS': ['relative-time']}).get_date_data(label)
    if parsed.date_obj and parsed.period == 'day':
        return absolute.strip()
    return value


def _dated_start(passage: str, *, calendar_day=None):
    """One complete date and its start time, including an interval on the same line."""
    passage = _absolute_schedule_label(passage.strip())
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
                return datetime.combine(day, start)
            return None
    stamp = research_source_timestamp(passage) or parse_research_date(
        passage, period='time', reference_day=calendar_day)
    return stamp if not calendar_day or stamp and stamp.date() == calendar_day else None


def _schedule_parts(passage, *, calendar_day=None, title=None, excerpt_only=False):
    """Collect clocks under one date. Only an owned listing may contain other details."""
    day = None
    heading = None
    clocks = {}
    for row in passage.replace('\t', '\n').splitlines():
        row = row.strip()
        if not row or row == title:
            continue
        if len(row) > 256 or not any(c.isdecimal() for c in row):
            # Keep intervening annotations verbatim in a quoted, undated
            # excerpt only. Never use them to infer a confirmed occurrence.
            if excerpt_only and heading and clocks and len(row) <= 256 and not _calendar_boundary(row, heading):
                continue
            if title is None or (len(row) <= 256 and _calendar_boundary(row)):
                return None
            continue
        # A display label can decorate a clock. The group still needs a
        # separately supported day, never a date inferred from the label.
        label, separator, value = row.partition('·')
        clock = value.strip() if separator and label.strip().isalpha() else row
        if (local := listing_start(clock)) is not None:
            clocks.setdefault(local, clock)
            continue
        if excerpt_only:
            # A calendar supplied by the request may identify a yearless
            # quote for display, never establish a year or a confirmed start.
            heading = row
            found = parse_research_date(_absolute_schedule_label(row, excerpt_only=True), reference_day=calendar_day)
            if not found:
                return None
        elif stamp := _dated_start(row, calendar_day=calendar_day):
            if stamp.tzinfo is not None:
                return None  # Keep timezone conversion with the dated evidence.
            found = stamp.date()
            clocks.setdefault(stamp.time(), stamp.strftime('%H:%M'))
        else:
            found = research_source_day(_absolute_schedule_label(row))
            if not found and calendar_day:
                found = parse_research_date(row, reference_day=calendar_day)
            if not found:
                if title is None or _calendar_boundary(row):
                    return None
                continue
        if (day and day != found) or (calendar_day and calendar_day != found):
            return None
        day = found
    return day, clocks


@lru_cache(maxsize=1)
def _inline_clocks():
    from opening_hours.patterns import clocktime
    from pyparsing import OneOrMore, original_text_for

    return OneOrMore(original_text_for(clocktime))


def schedule_starts(passage: str, *, calendar_day=None, excerpt_only=False) -> tuple[datetime, ...]:
    """All distinct starts from one complete, single-day schedule excerpt."""
    passage = passage.strip()
    if excerpt_only and calendar_day and ': ' in passage and not any(c in passage for c in '\n\t\r'):
        # A displayed day and one uninterrupted row of clocks. The caller
        # preserves the quote and never promotes the missing year to confirmed.
        from pyparsing import ParseBaseException

        label, _, row = passage.partition(': ')
        try:
            clocks = _inline_clocks().parse_string(row, parse_all=True)
        except ParseBaseException:
            return ()
        passage = '\n'.join((label, *clocks))
    if not any(c in passage for c in '\n\t\r'):
        stamp = _dated_start(passage, calendar_day=calendar_day)
        return (stamp,) if stamp else ()
    parts = _schedule_parts(passage, calendar_day=calendar_day, excerpt_only=excerpt_only)
    if not parts or not parts[0]:
        return ()
    day, clocks = parts
    return tuple(datetime.combine(day, clock) for clock in sorted(clocks))


def schedule_start(passage: str, *, calendar_day=None):
    starts = schedule_starts(passage, calendar_day=calendar_day)
    return starts[0] if len(starts) == 1 else None


@lru_cache(maxsize=128)
def _localized_weekday(label: str) -> int | None:
    """Resolve one exact weekday from the locale data, never a relative date."""
    from dateparser import DateDataParser
    from dateparser.languages import default_loader
    from opening_hours.models.day import DaysEnum

    parsed = DateDataParser(settings={"PARSERS": ["absolute-time"]}).get_date_data(label)
    if not parsed.locale or not parsed.date_obj:
        return None
    index = parsed.date_obj.weekday()
    names = default_loader.get_locale(parsed.locale).info.get(tuple(DaysEnum)[index].value, ())
    return index if label.casefold() in map(str.casefold, names) else None


@lru_cache(maxsize=1)
def _hours_parser():
    # OpeningHours.parse accepts trailing exceptions and fills missing
    # weekdays. Use its components with complete-input parsing instead.
    from opening_hours.patterns import dates, day_time_separators, range_separator, timerange, useless_optional_prefixes
    from pyparsing import Group, OneOrMore, Optional, Regex, Suppress

    day = Regex(r"[^\d\s.,:‐–—-]+")
    weekday = dates ^ (day("locale_day") + Optional(Suppress(range_separator) + day("locale_end")))
    row = Group(weekday + day_time_separators + timerange + Optional(Suppress("h")))
    return useless_optional_prefixes + OneOrMore(row) + Optional(Suppress('.'))


def regular_open_days(passage: str) -> frozenset[int]:
    """Parse complete, explicit weekday ranges, including adjacent table cells."""
    from opening_hours.models.day import DaysEnum
    from opening_hours.models.days import Days
    from pyparsing import ParseBaseException

    week = tuple(DaysEnum)
    selected = set()
    try:
        for parsed in _hours_parser().parse_string(' '.join(passage.split()), parse_all=True):
            if not parsed.get('endtime') or parsed.get('time_shortcuts'):
                return frozenset()
            if label := parsed.get("locale_day"):
                first = _localized_weekday(label)
                last = _localized_weekday(parsed.get("locale_end", label))
                if first is None or last is None:
                    return frozenset()
            else:
                days = Days.from_parse_results(parsed)
                if not isinstance(days, Days):
                    selected.update(week.index(day.day) for day in days)
                    continue
                first, last = week.index(days.start_day), week.index(days.end_day)
            # The library iterator drops days in ranges wrapping past Sunday.
            selected.update((first + day) % 7 for day in range((last - first) % 7 + 1))
    except (ParseBaseException, TypeError, ValueError, IndexError):
        return frozenset()
    return frozenset(selected)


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


def _linked_timestamp(value):
    if value[10:11] not in {'T', ' ', '+'}:
        return None
    # strptime accepts non-padded hours and minutes in ticket parameters.
    normalized = value[:10] + 'T' + value[11:]
    if len(normalized) < 16 and ':' in normalized:
        try:
            return datetime.strptime(normalized, '%Y-%m-%dT%H:%M')
        except ValueError:
            return None
    return research_source_timestamp(normalized)


def _page_day(page_url):
    dates = set()
    for value in _query_values(page_url):
        if len(value) == 10:
            try:
                dates.add(date.fromisoformat(value))
            except ValueError:
                pass
    return next(iter(dates)) if len(dates) == 1 else None


@lru_cache(maxsize=256)
def calendar_column_day(month_label, column):
    """Resolve a weekday/day column against its own captured month, never the request."""
    month = parse_research_date(month_label, period='month')
    weekday, _, number = column.strip().rpartition(' ')
    if month and number.isdecimal() and len(number) <= 2:
        try:
            day = month.replace(day=int(number))
        except ValueError:
            return None
        if _localized_weekday(weekday.strip()) == day.weekday():
            return day
    return None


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


def _matching_timestamp(stamps, label, clock):
    stamp = next(iter(stamps)) if len(stamps) == 1 else None
    # A clock without a meridiem can display 4:00 for a 16:00 link.
    valid = stamp is not None and stamp.tzinfo is None and (
        stamp.time() == clock or label[-1:].isdecimal() and 1 <= clock.hour <= 12
        and clock == stamp.time().replace(hour=stamp.hour % 12 or 12))
    return stamp if valid else None


def shared_row_day(links, rows):
    """One calendar day supported by displayed clocks and dated targets in every row."""
    observed = set()
    days = set()
    for link in links:
        row = link.get('table_row')
        if row not in rows or not (clock := _clock_time(label := (link.get('text') or '').strip())):
            continue
        stamps = {stamp for value in _query_values(link.get('url') or '') if (stamp := _linked_timestamp(value))}
        if stamp := _matching_timestamp(stamps, label, clock):
            observed.add(row)
            days.add(stamp.date())
    return days.pop().isoformat() if observed == rows and len(days) == 1 else None


def linked_listing_times(links, line_index, page_url=''):
    """Use a dated listing's link positions, or its visible calendar when undated."""
    lines, _, positions = line_index
    if not any(isinstance(link, dict) and '?' in str(link.get('url', '')) for link in links):
        return {}, set()
    selected = _page_day(page_url)
    owners = set()
    anchors = {}
    dated = {}
    by_line = {}
    slots = set()
    # Group by native DOM cells before looking at links in extraction order.
    # A cell containing clocks can also contain an action link.
    row_heads, clock_cells = {}, set()
    if selected:
        for link in links:
            if not isinstance(link, dict) or not isinstance(text := link.get('text'), str) or not text.strip():
                continue
            row, cell = link.get('table_row'), link.get('table_cell')
            if not isinstance(row, str) or not row or not isinstance(cell, str) or not cell:
                continue
            if _clock_time(text) is not None:
                clock_cells.add((row, cell))
            else:
                row_heads.setdefault(row, {}).setdefault(cell, id(link))
        for row, cell in clock_cells:
            row_heads.get(row, {}).pop(cell, None)
    table_titles = {next(iter(heads.values())) for heads in row_heads.values() if len(heads) == 1}
    owner = record = None
    for link in links:
        if not isinstance(link, dict) or not isinstance(label := link.get('text'), str):
            owner = record = None
            continue
        label = label.strip()
        row, cell = link.get('table_row'), link.get('table_cell')
        if (clock := _clock_time(label)) is None:
            owner = record = None
            if len(positions.get(label, ())) == 1:
                line = positions[label][0][0]
                owners.add(line)
                if id(link) in table_titles:
                    by_line[line] = id(link)
                if link.get('listing_content_link'):
                    owner = line
            if selected and label and link.get('listing_heading_link') and link.get('listing_content_link'):
                record = id(link)
                if owner is not None:
                    by_line[owner] = record
            continue
        target = record if link.get('listing_content_link') else None
        if selected and isinstance(row, str) and row:
            owner = record = None
            heads = row_heads.get(row, {})
            target = (next(iter(heads.values())) if len(heads) == 1 and isinstance(cell, str)
                      and (row, cell) in clock_cells else None)
        if (owner is None and target is None) or not isinstance(url := link.get('url'), str):
            continue
        values = _query_values(url)
        stamps = {stamp for value in values if (stamp := _linked_timestamp(value))}
        if selected and not stamps and not any(value[:4].isdigit() and value[4:5] == '-' for value in values):
            # An opaque checkout ID supplies no timestamp and cannot contradict
            # a dated, independently captured section.
            continue
        stamp = _matching_timestamp(stamps, label, clock)
        valid = stamp is not None
        if valid:
            slots.add(id(link))
        if target is not None and valid:
            group = dated.setdefault(target, set())
            if stamp.date() == selected:
                group.add(stamp.time())
        if owner is not None:
            if not valid:
                anchors[owner] = None
            elif (times := anchors.setdefault(owner, set())) is not None:
                times.add(stamp)

    # Once the title owns clock links, never borrow a preceding card's last clock.
    result = {lines[i]: () for i in anchors}
    result.update({index: tuple((selected, t.strftime('%H:%M')) for t in sorted(times))
                   for index, times in dated.items()})
    if not any(anchors.values()) and not dated:
        return result, slots
    groups = {}
    day = active = None
    reference = selected or next(stamp.date() for times in anchors.values() if times for stamp in times)
    for i, line in enumerate(lines):
        if i in owners:
            active = i
            if day and selected and day != selected and i in by_line:
                result[by_line[i]] = ()
        if not line:
            continue
        if (clock := _clock_time(line)) is not None:
            if day and (stamp := datetime.combine(day, clock)) in (anchors.get(active) or ()):
                groups.setdefault(active, {})[stamp] = line
        elif any(c.isdecimal() for c in line):
            if heading := research_source_day(_absolute_schedule_label(line)) or parse_research_date(line, reference_day=reference):
                if active in by_line and heading != selected and active not in groups:
                    result[by_line[active]] = ()
                day, active = heading, None
        elif day and _localized_weekday(line) is not None:
            day = active = None
    for index, times in groups.items():
        if times.keys() == anchors[index] and len({stamp.date() for stamp in times}) == 1:
            result[lines[index]] = tuple((stamp.date(), times[stamp]) for stamp in sorted(times))
    return result, slots


def listing_schedule(body: str, title: str, span: tuple[int, int] | None = None, previous_end: int = 0,
                     *, line_index=None):
    schedules = listing_schedules(body, title, span, previous_end, line_index=line_index)
    return schedules[0] if len(schedules) == 1 else None


def listing_schedules(body: str, title: str, span: tuple[int, int] | None = None, previous_end: int = 0,
                      *, line_index=None, calendar_day=None):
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
            if not day and calendar_day and index:
                previous = lines[index - 1]
                if any(c.isdecimal() for c in previous) and listing_start(previous) is None:
                    if (research_source_day(_absolute_schedule_label(previous)) or parse_research_date(previous, reference_day=calendar_day)) != calendar_day:
                        return ()
            day = day or _calendar_heading(lines, index) or calendar_day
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
def _calendar_boundary(label, heading=None, *, relative=False):
    from dateparser import DateDataParser

    # Interpret ambiguous abbreviations in the schedule heading's locale.
    settings = {'PARSERS': ['absolute-time', 'relative-time'] if relative else ['absolute-time']}
    parser = DateDataParser(settings=settings)
    if heading and (locale := parser.get_date_data(heading).locale):
        parser = DateDataParser(settings=settings, locales=[locale])
    return bool(parser.get_date_data(label).date_obj)


def _calendar_heading(lines, before, *, shared=False):
    import regex

    for i in range(before - 1, -1, -1):
        line = lines[i]
        if not line:
            break
        if not any(c.isdecimal() for c in line):
            # A weekday without a date also starts a new section. A parser
            # default is useful as a boundary only, never as a calendar day.
            day_label = regex.sub(r'^[\p{P}\s]+|[\p{P}\s]+$', '', line)
            if day_label and _calendar_boundary(day_label, relative=shared):
                break
            continue
        if listing_start(line):
            continue
        if day := research_source_day(_absolute_schedule_label(line)):
            return (i, day) if shared else day
        if shared:
            # Relative parsing also accepts bare unit codes and signed
            # counters as durations. Neither establishes a new section.
            relative = not line.startswith(('+', '-')) and sum(c.isalpha() for c in line) > 1
            if _calendar_boundary(line, relative=relative):
                break
            continue
        if not i or not listing_start(lines[i - 1]):
            break  # Ambiguous date. Only a previous event title may be skipped.
    return None


def listing_calendar_day(line_index, offset, title):
    """Attach a dated section to a body row without assigning any clocks to it."""
    from bisect import bisect_right

    lines, offsets, positions = line_index
    i = bisect_right(offsets, offset) - 1
    if i < 1 or i + 1 >= len(lines) or (i, offset) not in positions.get(lines[i], ()):
        return None
    label = lines[i]
    if label != title and not (label.startswith(title + ' ') and _YEAR.fullmatch(label[len(title)+1:])):
        return None
    section = _calendar_heading(lines, i, shared=True)
    if not section:
        return None
    if listing_start(lines[i + 1]) is not None:
        return section[1]

    def credited_row(j):
        # Avoid treating a neighbouring title as a credit on an isolated row.
        return (j + 2 < len(lines) and _YEAR.fullmatch(lines[j].rsplit(' ', 1)[-1])
                and lines[j + 1] and not any(c.isdecimal() for c in lines[j + 1])
                and listing_start(lines[j + 2]) is not None
                and not _calendar_boundary(lines[j + 1], relative=True))

    if credited_row(i):
        for j in range(section[0] + 1, len(lines) - 2):
            if j != i and credited_row(j):
                if _calendar_heading(lines, j, shared=True) == section:
                    return section[1]
                break
    return None
