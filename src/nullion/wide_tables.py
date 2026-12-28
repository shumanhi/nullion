"""Show a wide table with a number for every column, so nobody has to count empty cells to see what belongs together."""
from collections import Counter, defaultdict
from itertools import groupby, pairwise
import re

MIN_COLUMNS = 12
NOTE = ('(A wide table follows. [n] is the column of a value, and values with the same [n] belong together, such as the stops of one '
        'train. A heading can also cover the columns after its own. Empty columns are left out. The numbers are only for reading and '
        'never belong in an answer.)')
_CELL = re.compile(r'\[(\d{1,3})\] ([^|\[\n]*)')


def _columns(line):
    """The cells of a row as a PDF table writes it, with a dash for an empty one."""
    cells = line.split('|')
    return cells if len(cells) >= MIN_COLUMNS else ()


def has_wide_table(text):
    """Whether a page is or holds a table like a timetable, whose columns are what the answer lists."""
    return any(width and len(rows := list(lines)) >= 3 and any('-' in _columns(row) for row in rows)
               for width, lines in groupby(text.split('\n'), key=lambda line: len(_columns(line))))


def with_column_numbers(text):
    """The same text, with every wide table that has empty cells written by column number."""
    shown = []
    for width, rows in groupby(text.split('\n'), key=lambda line: len(_columns(line))):
        rows = list(rows)
        if not width or len(rows) < 3 or not any('-' in _columns(row) for row in rows):
            shown += rows
            continue
        shown.append(NOTE)
        shown += ['|'.join(f'[{number}] {cell}' for number, cell in enumerate(_columns(row), 1) if cell != '-') for row in rows]
    return '\n'.join(shown)


def as_on_the_page(quote, texts):
    """A quote with column numbers as the page writes it, one piece in a line, or None when a value is not in its column."""
    pieces = []
    for line in re.sub(r'\.\.\.|…', '|', quote).split('\n'):
        wanted = [(int(number), value.strip()) for number, value in _CELL.findall(line) if value.strip()]
        if wanted:
            row = next((row for text in texts for row in text.split('\n') if (cells := _columns(row))
                        and all(number <= len(cells) and _same(cells[number - 1], value) for number, value in wanted)), None)
            if row is None:
                return None
            pieces.append(row)
        # Words beside the numbered values have to be on the page too.
        pieces.append((_CELL.sub('', line) if wanted else line).strip(' |:,-'))
    return '\n'.join(filter(None, pieces))


def _same(cell, value):
    """A name can be cut short, such as Croton-Harmon for Croton-Harmon Lv. A number cannot."""
    return cell == value or cell.startswith(f'{value} ') and not any(map(str.isdigit, value))


_ENTRY = re.compile(r'\s*(?:\||[-*•] |\d+[.)] )')
_VALUE = re.compile(r'\d+(?:[:.,/]\d+)*')
# A value in more cells than this, such as a rating, does not say which rows an answer means.
_TELLING_CELLS = 40
_EMPTY = {'', '-', '–', '—'}


def _digits(text):
    return re.sub(r'\D', '', text)


def split_values(answer, texts):
    """The values that an entry of the answer puts side by side although the table doesn't show them where the others are.

    Other entries show which two rows the answer reads: at least two of them, and most, take both values from one column.
    Then a value of the first row next to one that is not in its column is named. So are two values of one column if one of
    them stands in another row than for most entries, and that row is empty there: the entry took the nearest value instead.
    A list whose entries are the rows is read the same way. Any other values that share a column or a row anywhere count as
    right. The answer itself stays: two columns can belong together, such as a change on the way.
    """
    entries = {}
    for line in answer.splitlines():
        if mark := _ENTRY.match(line):
            for place, (one, two) in enumerate(pairwise(_VALUE.findall(line[mark.end():]))):
                if _digits(one) != _digits(two):
                    entries.setdefault((place, _digits(one), _digits(two)), f'{one} and {two}')
    known, read, first, together = set(), defaultdict(Counter), defaultdict(set), defaultdict(set)
    tables = list(_tables(texts))
    for number, table in enumerate(tables):
        at = defaultdict(set)
        for row, cells in enumerate(table):
            for column, cell in enumerate(cells):
                if digits := _digits(cell):
                    at[digits].add((row, column))
        for entry in entries:
            place, one, two = entry
            ones, twos = at.get(one, set()), at.get(two, set())
            if any(not {cell[axis] for cell in ones}.isdisjoint(cell[axis] for cell in twos) for axis in (0, 1)):
                known.add(entry)
            if max(len(ones), len(twos)) > _TELLING_CELLS:
                together[entry].add(None)
                continue
            first[entry].update((number, row) for row, _ in ones)
            read[place].update((number, row, other) for row, column in ones for other, beside in twos
                               if row != other and column == beside)
            # Which line both values share, and where each stands in it. Lines are the columns (0) or the rows (1).
            together[entry].update((number, axis, here[1 - axis], here[axis], there[axis]) for here in ones for there in twos
                                   for axis in (0, 1) if here[1 - axis] == there[1 - axis] and here[axis] != there[axis])
    # How many entries read each pair of places, and how many read each place at all.
    pairs, places = Counter(), Counter()
    for (place, *_), shared in together.items():
        for where in {(place, number, axis, one, two) for number, axis, _, one, two in filter(None, shared)}:
            pairs[where] += 1
            places.update([(*where[:3], 0, where[3]), (*where[:3], 1, where[4])])

    def beside_a_gap(place, number, axis, line, *own):
        """Whether most entries that read one of these places read it with another one, which is empty in this line."""
        for (*of, one, two), count in pairs.items():
            same = [at for at, other in enumerate((one, two)) if other == own[at]]
            if of != [place, number, axis] or len(same) != 1 or count < 2 or 2 * count <= places[place, number, axis, same[0], own[same[0]]]:
                continue
            missing = (one, two)[1 - same[0]]
            row, column = (missing, line) if axis == 0 else (line, missing)
            if column < len(tables[number][row]) and tables[number][row][column].strip() in _EMPTY:
                return True
        return False

    named = []
    for entry, shown in entries.items():
        if entry in known:
            if together[entry] and all(shared and beside_a_gap(entry[0], *shared) for shared in together[entry]):
                known.discard(entry)
                named.append((entry[0], shown))
            continue
        rows = {(number, row) for (number, row, _), count in read[entry[0]].items() if count > 1}
        if first[entry] & rows:
            named.append((entry[0], shown))
    right = Counter(place for place, _, _ in known)
    return [shown for place, shown in named if right[place] > sum(other == place for other, _ in named)]


def _tables(texts):
    """The cells of each table, row by row."""
    for text in texts:
        for is_table, lines in groupby(text.split('\n'), key=lambda line: line.count('|') > 1):
            if is_table:
                yield [line.split('|') for line in lines]
