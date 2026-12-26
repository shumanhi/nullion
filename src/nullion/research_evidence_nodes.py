"""Request-local LlamaIndex nodes for itemized publication."""


import re
from calendar import isleap
from collections import Counter
from csv import DictReader, QUOTE_NONE, Error as CsvError
from datetime import date
from functools import lru_cache
from itertools import accumulate
from unicodedata import category
from urllib.parse import urlsplit


def publication_subject_key(capture_id, record_scope):
    """Use the producer's subject, record or document ID for a reviewed item."""
    if record_scope[:1] == ('section',) and len(record_scope) == 4:
        return 'publisher_record', record_scope[3]
    if len(record_scope) >= 3 and record_scope[0] != 'title_excerpt':
        return 'captured_record', record_scope
    return 'captured_document', capture_id, record_scope


def displayed_table_lines(document, text, start=0, end=None):
    """Yield complete native lines even when projection stripped the last newline."""
    stop = len(text) if end is None else min(end, len(text))
    native = document.get('table_text', text)
    lines = text[start:stop].splitlines(keepends=True)
    if (lines and stop < len(native) and native[stop] not in '\r\n'
            and not lines[-1].endswith(('\r', '\n'))):
        lines.pop()
    return lines


def _window_spans(windows):
    from datetime import date

    return tuple((date.fromisoformat(window['start']), date.fromisoformat(window['end'])) for window in windows
                 if window.get('start') and window.get('end') and not window.get('match'))


def dated_listing_records(document, windows):
    """Map each table record dated inside a requested window to its own links."""
    return {name: links for _, name, links in dated_listing_rows(document, windows)}


def dated_listing_rows(document, windows):
    """Find the table rows dated inside a requested window, with offset, name and links.

    A linked cell names its record. A row without links is named by its first
    cell that is not a date, and may have no links at all.

    This orders reads and packet space only. A yearless day takes the window's
    year, so publication still has to prove the date from the cited record.
    Schedules and opening hours have their own calendar evidence.
    """
    from .research_dates import _localized_weekday, shows_day_within

    spans = _window_spans(windows)
    if not spans or not isinstance(document.get('table_text'), str):
        return ()
    rows, labels, plain = {}, {}, {}
    for index, link in enumerate(document.get('links') or ()):
        if not isinstance(link, dict) or not isinstance(link.get('text'), str) or not link['text'].strip():
            continue
        plain.setdefault(link['text'].strip(), set()).add(index)
        if link.get('table_cell') is not None:
            rows.setdefault(link.get('table_row'), set()).add(index)
            labels.setdefault(link['text'], set()).add(link.get('table_row'))
    records, misses, dates = [], {}, set()
    table = tuple(displayed_table_rows(document, document['table_text']))
    # Without links, a repeated service or category does not name the record.
    # Use the first column that mostly tells its rows apart.
    values = {}
    for _, row in table:
        for column, value in row.items():
            if isinstance(value, str) and any(character.isalpha() for character in value) and (
                    _localized_weekday(value.strip()) is None):
                values.setdefault(column, []).append(value.strip())
    distinct = {column: len(set(seen)) / len(seen) for column, seen in values.items()}
    for offset, row in table:
        cells = {column: value for column, value in row.items() if isinstance(value, str) and value.strip()}
        names = [value for value in cells.values() if value in labels]
        if len(names) > 1:
            continue
        for column, value in cells.items():
            # Reading a date is slow. A column whose first cells are not dates
            # is a description or a count, and is not read any further.
            if value in names or column not in dates and misses.get(column, 0) >= 3:
                continue
            inside = shows_day_within(value, spans)
            if inside is None:
                misses[column] = misses.get(column, 0) + 1
            else:
                dates.add(column)
            if inside:
                if names:
                    records.append((offset, names[0], frozenset().union(*(rows[key] for key in labels[names[0]]))))
                elif named := [key for key, text in cells.items()
                               if key != column and key in distinct and shows_day_within(text, spans) is None]:
                    name = cells[next((key for key in named if distinct[key] >= .8),
                                      max(named, key=distinct.get))].strip()
                    records.append((offset, name, frozenset(plain.get(name, ()))))
                break
    return tuple(records)


def dated_record_sections(document, windows):
    """Index the page sections headed by an in-window record, or by an in-window day."""
    from .evidence_alignment import title_key
    from .research_dates import _YEAR, shows_day_within

    spans = _window_spans(windows)
    names = [title_key(name) for name in dated_listing_records(document, windows)]
    chosen, misses = [], Counter()
    for index, section in enumerate(document.get('section_records') or () if spans else ()):
        heading = title_key(section['title']) if isinstance(section, dict) and isinstance(
            section.get('title'), str) else ''
        if any(name and heading.startswith(name) and not heading[len(name):len(name) + 1].isalnum()
               for name in names):
            chosen.append(index)
        # Reading a date is slow. Stop once a page's numbered headings turn out
        # to be episodes or steps. A heading that states a year gets more tries.
        elif heading and misses[dated := bool(_YEAR.search(section['title']))] < (10 if dated else 3):
            inside = shows_day_within(section['title'].strip(), spans)
            if inside:
                chosen.append(index)
            elif inside is None and any(character.isdigit() for character in heading):
                misses[dated] += 1
    return tuple(chosen)


def text_list_starts(document):
    """Find where the records of a plain text list start.

    A captured heading link, or a link that covers several lines, starts each
    record. Returns the text's lines as (words, start, end), and the link index
    of each record by the number of its first line.
    """
    text = document.get('text')
    if not isinstance(text, str) or document.get('atomic_text_capture') is not True:
        return (), {}
    lines, at = [], 0
    for line in text.split('\n'):
        if words := ' '.join(line.split()):
            lines.append((words, at, at + len(line)))
        at += len(line) + 1
    positions = {}
    for number, (words, _, _) in enumerate(lines):
        positions.setdefault(words, []).append(number)
    starts, cursor = {}, 0
    # A card often links its picture and its name to the same page.
    twice = Counter((link.get('text'), link.get('url')) for link in document.get('links') or ()
                    if isinstance(link, dict) and isinstance(link.get('url'), str) and isinstance(link.get('text'), str))
    for index, link in enumerate(document.get('links') or ()):
        if not isinstance(link, dict) or not isinstance(link.get('text'), str) or link.get('url') == document.get('url'):
            continue
        label = [' '.join(line.split()) for line in link['text'].splitlines() if line.strip()]
        if not label or not (link.get('listing_heading_link') is True or len(label) > 1
                             or twice[link['text'], link.get('url')] > 1):
            continue
        # Links and text share the page's order. A label seen earlier is navigation.
        found = next((number for number in positions.get(label[0], ()) if number >= cursor
                      and [words for words, _, _ in lines[number:number + len(label)]] == label), None)
        if found is not None:
            starts[found] = index
            cursor = found + len(label)
    return (lines, starts) if len(starts) >= 3 else ((), {})


# Fewer names than this can be a menu or a few related pages.
MIN_LISTED_NAMES = 6
# How far apart two bare labels can be and still belong to one row of unnamed pictures.
LABEL_RUN_GAP = 4


def listed_name_records(document):
    """The records of a list that shows little more than each item's name and a label, linked to the item.

    The browser's own record boundaries come first, else an evenly spaced text list. A name that
    leads to several pages, or that another record shows as its label, says nothing about one item.
    Returns (start, end, link index).
    """
    from nullion.evidence_alignment import unique_literal_offset
    from nullion.source_context_projection import native_detail_title, native_research_sections

    text, links = document.get('text'), document.get('links')
    if (not isinstance(text, str) or not isinstance(links, list) or document.get('atomic_text_capture') is not True
            or document.get('publisher_article') is True or document.get('table_text')
            or native_detail_title(document) is not None):
        return ()
    cards = [(title, detail, indices[0]) for index, title, detail in native_research_sections(document)
             if (indices := document['section_records'][index].get('listing_link_indices'))
             and type(indices[0]) is int and 0 <= indices[0] < len(links)]
    labels = {line.strip().casefold() for title, detail, _ in cards for line in detail.splitlines()
              if line.strip() and line.strip().casefold() != title.casefold()}
    pages = {}
    for title, _, link in cards:
        pages.setdefault(title.casefold(), set()).add(urlsplit(str(links[link].get('url'))).path)
    # Pictures without a text name leave only their labels, in one run.
    unnamed = [at for at, (title, _, _) in enumerate(cards)
               if title.casefold() in labels or len(pages[title.casefold()]) > 1]
    skipped = {at for first, last in zip(unnamed, unnamed[1:]) if last - first <= LABEL_RUN_GAP
               for at in range(first, last)} | set(unnamed)
    records, used = [], set()
    for at, (title, detail, link) in enumerate(cards):
        if at in skipped or title.casefold() in used:
            continue
        # A bare name can also be part of another line. Its own line is still clear.
        start = unique_literal_offset(f'\n{text}\n', f'\n{detail}\n')
        if start is not None:
            used.add(title.casefold())
            records.append((start, start + len(detail), link))
    if len(records) >= MIN_LISTED_NAMES:
        return tuple(records)
    return named_text_records(document)


# A date line or a line of short details, never a sentence that happens to hold a year.
DATE_LINE_CHARS = 60
# Trying a word in every language is slow. A page with more different words beside numbers is no list of dates.
MAX_DATE_WORDS = 200
_ONE_YEAR = re.compile(r'(?<!\d)(?:19|20)\d{2}(?!\d)')


@lru_cache(maxsize=1)
def _weekday_words():
    """The words that name a weekday in more languages than a month, such as "Sat" but not "Mar"."""
    from calendar import day_name, month_name
    from dateparser.languages import default_loader

    counts = Counter()
    for locale in default_loader.get_locales():
        for sign, keys in ((1, day_name), (-1, month_name)):
            counts.update({name: sign for name in {name.casefold() for key in keys if key
                                                   for name in locale.info.get(key.casefold(), ())}})
    return frozenset(name for name, more in counts.items() if more > 0)


@lru_cache(maxsize=4096)
def _month_word(word):
    """Whether a word next to a day number makes a calendar day, in any language."""
    from nullion.research_dates import parse_research_date

    return (word.casefold() not in _weekday_words()
            and parse_research_date(f'1 {word}', reference_day=date(2024, 1, 1), period='day') is not None)


def _day_words(line):
    """The words of a line that could be one calendar day, or None. A length or an age such as "2y" is no day."""
    if (len(line) > 30 or len(re.findall(r'\d+', line)) != 1 + len(_ONE_YEAR.findall(line))
            or re.search(r'\d[^\W\d_]|[^\W\d_]\d', line)):
        return None
    words = [word for word in re.findall(r'[^\W\d_]+', line) if word.casefold() not in _weekday_words()]
    # Without a year, any other word could be a unit or a name.
    return words if words and (len(words) == 1 or _ONE_YEAR.search(line)) else None


@lru_cache(maxsize=4096)
def _line_day(line, today):
    """The one calendar day that a line shows and nothing else, or None. Without a year it is the closest such day."""
    from nullion.research_dates import parse_research_date

    if not (words := _day_words(line)) or not any(map(_month_word, words)):
        return None
    if _ONE_YEAR.search(line):
        return parse_research_date(line, period='day')
    if not (day := parse_research_date(line, reference_day=date(2024, 1, 1), period='day')):
        return None
    years = [day.replace(year=year) for year in (today.year - 1, today.year, today.year + 1)
             if (day.month, day.day) != (2, 29) or isleap(year)]
    return min(years, key=lambda near: abs(near - today), default=None)


def _line_year(line):
    """The year that opens or ends a short line, or None. Beside a currency it is a price."""
    words = re.findall(r'\w+', line) if len(line) <= DATE_LINE_CHARS else ()
    if not words or len(years := _ONE_YEAR.findall(line)) != 1 or any(category(char) == 'Sc' for char in line):
        return None
    return ('end', int(years[0])) if words[-1] == years[0] else ('start', int(years[0])) if words[0] == years[0] else None


def _card_date(details, today):
    """Where a card shows its date and what it says. A full day says more than a year, which can mean something else."""
    days = [(line, day) for line, words in enumerate(details) if (day := _line_day(words, today))]
    if days:
        return ((days[0][0], 'day'), (days[0][1].year, days[0][1].month, days[0][1].day)) if len(days) == 1 else None
    years = [(line, year) for line, words in enumerate(details) if (year := _line_year(words))]
    return ((years[0][0], years[0][1][0]), (years[0][1][1], 0, 0)) if len(years) == 1 else None


def dated_name_records(document, *, today):
    """The items of a page's list that each show a date or year of their own, whatever kind of page it is.

    Either one link holds the name and a short line with the date, or a line that is only a day
    stands above or below each linked name. Only a clean start and end of the list show which one
    it is. Returns (start, end, link index, (year, month, day)), with zeros for a year alone. These
    dates only order what to show. They are never a fact about the item.
    """
    text, links = document.get('text'), document.get('links')
    if not isinstance(text, str) or not isinstance(links, list) or document.get('atomic_text_capture') is not True:
        return ()
    lines, at = [], 0
    for line in text.split('\n'):
        if words := ' '.join(line.split()):
            lines.append((words, at, at + len(line)))
        at += len(line) + 1
    if len({word for words, _, _ in lines for word in _day_words(words) or ()}) > MAX_DATE_WORDS:
        return ()
    positions, cards, names, cursor = {}, [], {}, 0
    for number, (words, _, _) in enumerate(lines):
        positions.setdefault(words, []).append(number)
    for index, link in enumerate(links):
        if not isinstance(link, dict) or not isinstance(link.get('text'), str) or not isinstance(link.get('url'), str):
            continue
        label = [' '.join(line.split()) for line in link['text'].splitlines() if line.strip()]
        if len(label) == 1:
            names.setdefault(label[0].casefold(), {}).setdefault(link['url'], index)
        elif label and (dated := _card_date(label[1:], today)):
            # Links and text share the page's order.
            found = next((number for number in positions.get(label[0], ()) if number >= cursor
                          and [words for words, _, _ in lines[number:number + len(label)]] == label), None)
            if found is not None:
                cursor = found + len(label)
                cards.append(((lines[found][1], lines[cursor - 1][2], index, dated[1]), dated[0]))
    # Cards of one list show the date in one place. A year elsewhere is part of a text.
    places = Counter(place for _, place in cards)
    if cards and (usual := places.most_common(1)[0])[1] >= 3:
        return tuple(card for card, place in cards if place == usual[0])
    dates = {number: day for number, (words, _, _) in enumerate(lines) if (day := _line_day(words, today))}
    # The same day twice in a row is the heading of a group and its first item. Two different days say nothing.
    # Once can also be the day a page was published and changed.
    doubled = {number for number in dates if dates[number] == dates.get(number + 1)}
    beside = {at for number in dates if number + 1 in dates and number not in doubled for at in (number, number + 1)}
    dates = {number: day for number, day in dates.items() if number not in doubled | beside}
    if len(dates) < MIN_LISTED_NAMES:
        return ()

    def linked(number):
        """The link of a line that is only the name of one destination, and stands on the page once."""
        words = lines[number][0]
        found = names.get(words.casefold(), {})
        return next(iter(found.values())) if len(found) == 1 and len(positions[words]) == 1 else None

    title = ' '.join(str(document.get('document_title') or '').split()).casefold()

    def outside(number):
        """Whether a line clearly is no item: nothing at all, a sentence, or the page's own title."""
        return (not 0 <= number < len(lines) or len(lines[number][0]) > DATE_LINE_CHARS
                or lines[number][0].casefold() in title and lines[number][0].casefold() not in names)

    order = sorted(dates)
    gaps = sorted(last - first for first, last in zip(order, order[1:]))
    usual = gaps[len(gaps) // 2]
    # The day a page was published stands far from its list.
    runs = [[order[0]]]
    for last, number in zip(order, order[1:]):
        if number - last > 4 * usual:
            runs.append([])
        runs[-1].append(number)
    order = max(runs, key=len)
    if len(order) < MIN_LISTED_NAMES:
        return ()
    between = [[at for at in range(first + 1, last) if linked(at) is not None] for first, last in zip(order, order[1:])]
    first = [at for at in range(max(0, order[0] - usual + 1), order[0]) if linked(at) is not None]
    last = [at for at in range(order[-1] + 1, min(len(lines), order[-1] + usual)) if linked(at) is not None]
    # Every item ends with the same words, such as its kind, so an item stands before the first date too.
    ends = [lines[number - 1][0] for number in order if number]
    begun = len(ends) == len(order) and 2 * ends.count(ends[0]) > len(ends)
    records = []
    # A list with dates above ends with a name, and one with dates below starts with a name.
    # A sentence that stands before the other dates too belongs to an item.
    told = 2 * sum(outside(number - 1) for number in order[1:]) > len(order) - 1
    above = order[0] - 1 in doubled and len(doubled) > 1 or bool(last) and outside(order[0] - 1) and (not order[0] or not told)
    if above and not first and not begun:
        records = [(number, number + 1, dates[number]) for number in order
                   if number + 1 < len(lines) and linked(number + 1) is not None]
    elif first and not last and not doubled and (begun or outside(order[-1] + 1)):
        # Two names before one date leave open which one it is for.
        above = False
        records = [(found[0], number, dates[number]) for found, number in zip((first, *between), order) if len(found) == 1]
    return tuple((lines[start][1], lines[end][2], linked(end if above else start), (day.year, day.month, day.day))
                 for start, end, day in records)


def _entry_end(number, following, usual):
    """Where a list entry stops. Entries vary a little in length.

    An entry without a link starts no record, so a much longer gap can hold one.
    """
    return following if following - number <= usual * 3 // 2 else number + usual


def named_text_records(document, *, limit=300):
    """Find a plain text list whose records have names but no dates.

    Keep the longest run of evenly spaced records with their own names. Menus and
    repeated buttons also start with links, but not in such a run.
    Returns (start, end, link index), each cut at a line end within the limit.
    """
    lines, starts = text_list_starts(document)
    order = sorted(starts)
    if not order:
        return ()
    names = [lines[number][0].casefold() for number in order]
    gaps = [after - before for before, after in zip(order, order[1:])]
    usual = sorted(gaps)[len(gaps) // 2]
    runs = [[]]
    for at, number in enumerate(order):
        if names.count(names[at]) > 1 or sum(map(str.isalpha, names[at])) < 2:
            runs.append([])
            continue
        if runs[-1] and number - runs[-1][-1] > 2 * usual:
            runs.append([])
        runs[-1].append(number)
    run = max(runs, key=len)
    # A menu gives each entry one line. A list describes its entries.
    if len(run) < 6 or usual < 2:
        return ()
    records = []
    for number, following in zip(run, [*run[1:], run[-1] + usual]):
        start, end = lines[number][1:]
        for _, _, line_end in lines[number + 1:_entry_end(number, following, usual)]:
            if line_end - start > limit:
                break
            end = line_end
        records.append((start, end, starts[number]))
    return tuple(records)


def dated_record_links(document, windows):
    """Index the links captured in an in-window record's own row or section."""
    records = dated_listing_records(document, windows)
    sections = document.get('section_records') or ()
    return records, frozenset().union(*records.values(), *(
        sections[index].get('listing_link_indices') or () for index in dated_record_sections(document, windows)))


def displayed_table_rows(document, text):
    """Index Crawl4AI's tab-separated records by the original capture offset."""
    headers = document.get('table_headers') or ()
    for index, header in enumerate(headers):
        if not isinstance(header, dict):
            continue
        columns = header.get('columns')
        # Row headers are values, not a first row of column names. Supply
        # internal keys only to the evidence index, never to list rendering.
        attributes = False
        if attributes:
            columns = ['attribute', 'value']
        elif not columns:
            continue
        start = header.get('offset')
        if not isinstance(columns, list) or not all(isinstance(key, str) and key.strip() for key in columns):
            continue
        following = headers[index + 1] if index + 1 < len(headers) else {'offset': len(text)}
        end = following.get('offset') if isinstance(following, dict) else None
        if not isinstance(start, int) or not isinstance(end, int) or not 0 <= start < end:
            continue
        lines = displayed_table_lines(document, text, start, end)
        rows = DictReader(lines, fieldnames=columns if attributes else None, dialect='excel-tab', quoting=QUOTE_NONE)
        try:
            if rows.fieldnames != columns or len(set(columns)) != len(columns):
                continue
            starts = tuple(accumulate(map(len, lines), initial=start))
            for row in rows:
                if None not in row and None not in row.values():
                    yield starts[rows.line_num - 1], row
        except CsvError:
            continue


def _number(text):
    """One number however it is written, such as 1,099 and 1099 or 2.0 and 2."""
    whole = re.sub(r',(?=\d{3}(?!\d))', '', text).replace(',', '.')
    return whole.rstrip('0').rstrip('.') if whole.count('.') == 1 else whole


def pdf_page_ranges(document, start, stop):
    """Map PDF page boundaries to the retained slice, including blank-page gaps."""
    shift = document.get('captured_text_offset', 0)
    for number, left, right in document.get('pdf_page_spans', ()):
        if left >= stop + shift:
            break
        if right > start + shift:
            left, right = left - shift, right - shift
            text = document['text']
            lead = text[left:min(right, left + 221)].partition('\n')[0] if left >= 0 else ''
            if len(lead) > 220 or (right > len(text) and left + len(lead) == len(text)):
                lead = ''
            yield number, left, right, lead
