"""Find the recorded fields behind the numbers of an answer."""

from collections.abc import Mapping
from datetime import date, datetime
from functools import lru_cache
from itertools import islice
import re

_LINK = re.compile(r'\]\([^)\s]*\)|<?https?://\S+')
_CHOICE_NUMBER = re.compile(r'(?m)^\s*\d{1,2}[.)]\s')
_VALUE = re.compile(r'(?P<sign>(?:(?<!\S)|(?<=\())[-−–])?(?P<number>\d+(?:[.,:]\d+)*)(?:\s?(?P<half>[ap])\.?m\b\.?)?',
                    re.IGNORECASE)
# What stands around a number that can be the day or month of a date, in any language.
_UNIT_AFTER = re.compile(r'\s?[^\W\d_]|\s?[°%$€£¥]')
_CLOCK_AFTER = re.compile(r'\s\w+\s\d{1,2}(?::\d\d|\s?[ap]\.?m)', re.IGNORECASE)
_WORD_BEFORE = re.compile(r'[^\W\d_][.,]?\s$')
_DATE_BEFORE, _DATE_AFTER = re.compile(r'\d[/.\-,]\s?$'), re.compile(r'[/.\-]\s?\d')
# A field that is one value as a whole. Numbers inside a title or a note are only text.
_ONE_VALUE = re.compile(r'\s*[-−–]?\d+(?:[.,:]\d+)*\s?(?:[ap]\.?m\.?|[°%$€£¥]?[^\W\d_]{0,3})\s*', re.IGNORECASE)
_MAX_FIELDS = 5_000
# A day before its month's name, as in "4 de marzo" or "4. März 2031". A library knows the names in every language.
_WRITTEN_DATE = re.compile(r'(?<![\w.,:/-])\d{1,2}\.?(?:\s[^\W\d_]+\.?){1,3}(?:\s\d{4})?(?!\w)')


@lru_cache(maxsize=256)
def _month(text):
    """The month of a written date, or None for other words after a number."""
    from dateparser import parse

    words = text.split()
    # "4 de marzo a": the word after the month belongs to the sentence.
    # "9 de la mañana" is a time. The library takes "9 de" for December. In Latin letters no month
    # is that short, but in Hindi May is.
    found = (parse(' '.join(words[:end]), settings={'REQUIRE_PARTS': ['day', 'month'], 'PARSERS': ['absolute-time']})
             for end in range(len(words), 1, -1)
             if len(words[end - 1].rstrip('.')) > 2 or not words[end - 1].isascii())
    return next((moment.month for moment in found if moment and moment.day == int(words[0].rstrip('.'))), None)


def _minutes(text, half):
    parts = text.split(':')
    if len(parts) > 3 or not all(part.isascii() and part.isdecimal() for part in parts):
        return None
    hour, minute = int(parts[0]), int(parts[1]) if len(parts) > 1 else 0
    if half:
        if not 1 <= hour <= 12:
            return None
        hour = hour % 12 + (12 if half.lower() == 'p' else 0)
    return hour * 60 + minute if hour < 24 and minute < 60 else None


def _values(text):
    """The times and numbers in a text as (kind, value, digits after the point, parts of a date it can be)."""
    dates = []
    for match in _WRITTEN_DATE.finditer(text):
        if month := _month(match.group()):
            dates.append(match.span())
            yield 'month', month, 0, ()
    for match in _VALUE.finditer(text):
        number, half = match['number'], match['half']
        if half or ':' in number:
            yield 'time', _minutes(number, half), 0, ()
        elif re.fullmatch(r'\d{1,3}(,\d{3})+(\.\d+)?|\d+(\.\d+)?', number):
            plain = number.replace(',', '')
            before, after = text[:match.start()], text[match.end():]
            in_date = bool(_DATE_BEFORE.search(before) or _DATE_AFTER.match(after))
            parts = ()
            if not match['sign'] and plain.isdecimal() and (not _UNIT_AFTER.match(after) or _CLOCK_AFTER.match(after)):
                parts = ('year', 'month', 'day') if in_date else ('year', 'day') if _WORD_BEFORE.search(before) else ()
            if not parts and plain.isdecimal() and any(start <= match.start() < end for start, end in dates):
                parts = ('year', 'day')
            yield 'number', float(plain) * (-1 if match['sign'] else 1), len(plain.partition('.')[2]), parts
        else:
            yield 'other', None, 0, ()


def clock_times(text):
    """The minutes of the day of every time written as one, as in 7:00 or 7 AM. Unreadable ones are None."""
    return {value for kind, value, _, _ in _values(_LINK.sub(' ', text)) if kind == 'time'}


def _fields(value, pointer=''):
    if isinstance(value, Mapping):
        for key, member in value.items():
            yield from _fields(member, pointer + '/' + str(key).replace('~', '~0').replace('/', '~1'))
    elif isinstance(value, (list, tuple)):
        for index, member in enumerate(value):
            yield from _fields(member, f'{pointer}/{index}')
    elif isinstance(value, (int, float)) and not isinstance(value, bool) or isinstance(value, str) and '://' not in value:
        yield pointer, value


def _held(field, zone):
    """The values a field holds as a whole. The parts of a date are kept apart, so they never prove a measurement."""
    if not isinstance(field, str):
        return [('number', field)]
    if _ONE_VALUE.fullmatch(field):
        return [(kind, value) for kind, value, _, _ in _values(field) if value is not None]
    try:
        moment = datetime.fromisoformat(field.strip())
        if moment.tzinfo is not None and (zone is None or moment.astimezone(zone).utcoffset() != moment.utcoffset()):
            return []  # Another clock than the person's, such as a stored UTC time.
        held = [('year', moment.year), ('month', moment.month), ('day', moment.day)]
        date.fromisoformat(field.strip()[:10])
    except (ValueError, OverflowError):
        return []
    return held if len(field.strip()) <= 10 else [*held, ('time', moment.hour * 60 + moment.minute)]


def stated_fields(answer, output, *, zone=None, hours=False):
    """The fields that hold every number and time stated in the answer.

    Nothing (None) if one of them is missing, and an empty mapping if the answer states none. A number may be
    rounded, as in 48° for 48.1, but keeps its sign. Links and the numbers of offered choices state nothing.
    A time with an offset counts only on the clock of `zone`. Numbers inside free text prove nothing, but an
    answer may repeat such a text word for word, as in a reminder's own words or a shown date.
    With `hours`, the text is a request: a whole number also stands for that full hour, as in "at 9" for 9:00,
    and a repeated text proves nothing.
    """
    text = _CHOICE_NUMBER.sub(' ', _LINK.sub(' ', answer))
    fields = list(islice(_fields(output), _MAX_FIELDS))
    found = {}
    if not hours:
        texts = [(pointer, field.strip()) for pointer, field in fields
                 if isinstance(field, str) and re.search(r'\d', field) and re.search(r'[^\W\d_]{2}', field)
                 and not _ONE_VALUE.fullmatch(field) and not re.match(r'\s*\d{4}-\d\d-\d\d', field)]
        for pointer, field in sorted(texts, key=lambda row: -len(row[1])):
            shorter = re.sub(rf'(?<!\w){re.escape(field)}(?!\w|[.,:]\d|(?i:\s?[ap]\.?m\b))', ' ', text)
            if shorter != text:
                text = shorter
                found[pointer] = next(value for key, value in fields if key == pointer)
    stated = set(_values(text))
    if not stated:
        return {}  # A repeated text alone shows nothing about the rest of the answer.
    if any(value is None for _, value, _, _ in stated):
        return None
    records = {}
    for pointer, field in fields:
        held = _held(field, zone)
        for wanted in stated:
            kind, value, places, parts = wanted
            if any(own == kind and (content == value or kind == 'number' and abs(content - value) <= .5 * 10 ** -places)
                   or own in parts and content == value
                   or hours and (kind, own, places) == ('number', 'time', 0) and content % 60 == 0
                   and value in {content // 60, content // 60 % 12 or 12} for own, content in held):
                records.setdefault(pointer.rpartition('/')[0], {}).setdefault(wanted, (pointer, field))
    while stated:
        # The record that holds most of the open values is the one the answer is about.
        best = max(records.values(), key=lambda held: len(stated & held.keys()), default={})
        if not (matched := stated & best.keys()):
            return None
        found.update(best[value] for value in matched)
        stated -= matched
    return found
