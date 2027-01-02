"""Whose price or rating it is: which item a value on a page belongs to."""
from bisect import bisect_left, bisect_right
from collections import Counter
from decimal import Decimal
from functools import cached_property
import re
from typing import NamedTuple
import unicodedata
from urllib.parse import urlsplit

CARD_CHARS = 400

_SAME = str.maketrans({'’': "'", '‘': "'", '“': '"', '”': '"', '–': '-', '—': '-',
                       # Invisible inside a word, so no reader can copy them.
                       **dict.fromkeys('\xad\u200b\u200c\u200d\u2060\ufeff')})

# Beside a name, not part of it, but it can stand between two words. NFKC would turn ™ into the letters TM.
_MARKS = str.maketrans('', '', '®™℠')
_MARKS_BETWEEN = re.compile(r'(?<=\w)[®™℠]+(?=\w)')

# The number of a footnote right before a word, as in ¹Meets. After a word or a number it can be a power, as in m².
_RAISED = frozenset('⁰¹²³⁴⁵⁶⁷⁸⁹')

# A search page marks the words it found. The marks are no words of the page.
FOUND_MARK = re.compile(r'\[Highlight (?:start|end)\]')


def without_full_stop(text):
    """A detail behind its label ends without a full stop. The last dot of p.m., p. m. or U.S. belongs to the word."""
    return re.sub(r'(?<!\.[^\W\d_])(?<!\.\s[^\W\d_])\.+$', '', text)


def plain(value):
    return ' '.join(unicodedata.normalize('NFKC', _MARKS_BETWEEN.sub(' ', FOUND_MARK.sub(' ', str(value or ''))).translate(_MARKS)).translate(_SAME).casefold().split())


class _Text:
    """Text that can be searched in plain form and still be cited in its own characters."""

    def __init__(self, raw):
        chars, places, space = [], [], True
        gaps = {match.start() for match in _MARKS_BETWEEN.finditer(raw)}
        for match in re.finditer(FOUND_MARK.pattern + r'|.[\u0300-\u036f\u3099\u309a]*', raw, re.S):
            place = match.start()
            for shown in unicodedata.normalize('NFKC', ' ' if place in gaps or FOUND_MARK.fullmatch(match.group()) else match.group().translate(_MARKS)).translate(_SAME).casefold():
                blank = shown.isspace()
                if blank and space:
                    continue
                chars.append(' ' if blank else shown)
                places.append(place)
                space = blank
        self.raw, self.plain, self.places = raw, ''.join(chars), places

    def _after_note_number(self, at):
        start = place = self.places[at]
        while start and self.raw[start - 1] in _RAISED:
            start -= 1
        return start < place and not (start and re.match(r'\w', self.raw[start - 1]))

    @cached_property
    def amounts(self):
        return _amounts(self.plain)

    def span(self, start, end):
        """The place of a plain span in the original text."""
        last = self.places[end - 1] + 1
        while last < len(self.raw) and unicodedata.combining(self.raw[last]):
            last += 1
        return self.places[start], last

    def finds(self, quote):
        """Every place of a quote. Whole words come first, so 5 is never found inside 15."""
        words = plain(quote)
        if not words:
            return []
        found = [match.span() for match in re.finditer(re.escape(words), self.plain)]
        def whole(span):
            before, after = self.plain[max(0, span[0] - 1):span[0]], self.plain[span[1]:span[1] + 1]
            return not (before.isalnum() and words[0].isalnum() and before.isascii()
                        and not self._after_note_number(span[0])
                        or after.isalnum() and words[-1].isalnum() and after.isascii())
        return [span for span in found if whole(span)]

    def finds_quote(self, quote):
        """Every place of a passage. A page can glue two fields together, as in Upper West SideOpen until 11:00 PM."""
        if found := self.finds(quote):
            return found
        def parted(at):
            before, after = (self.raw[self.places[place]] for place in (at - 1, at))
            return before.islower() and after.isupper()
        words = plain(quote)
        if len(words.split()) < 3:
            return []
        return [(start, end) for start, end in (match.span() for match in re.finditer(re.escape(words), self.plain))
                if (not start or not self.plain[start - 1].isalnum() or parted(start))
                and (end == len(self.plain) or not self.plain[end].isalnum() or parted(end))]

    def finds_name(self, name):
        """Every place of a name, whatever signs stand between its words."""
        if found := self.finds(name):
            return found
        words = re.findall(r'\w+', plain(name))
        return [match.span() for match in re.finditer(r'\b' + r'[^\w\n]{1,4}'.join(map(re.escape, words)) + r'\b', self.plain)] if len(words) > 1 else []


class Card(NamedTuple):
    """A place where a page shows the name of one of its links."""
    at: int
    name: str
    url: str

    def beside(self, address, *, numbered=False):
        """Whether both addresses lie in one folder, as two products or two events of one site do.

        With `numbered`, a folder with a number belongs to the one item, as in /product/C12611/boots or /2026/12/26/concert."""
        def folder(url):
            parts = url.path.rstrip('/').split('/')[:-1]
            while numbered and len(parts) > 2 and re.search(r'\d', parts[-1]):
                parts.pop()
            return '/'.join(parts)
        one, two = urlsplit(self.url), urlsplit(address)
        shared = folder(one)
        return one.hostname == two.hostname and shared == folder(two) and (
            bool(shared) or len(_words(self.name)) > 2)


# Currency signs of every country, their codes and the short forms that shops write.
_CURRENCY = ''.join(chr(code) for code in range(0x24, 0x20d0) if unicodedata.category(chr(code)) == 'Sc')
_DOLLARS = {'us$': 'usd', 'c$': 'cad', 'ca$': 'cad', 'a$': 'aud', 'au$': 'aud', 'nz$': 'nzd', 's$': 'sgd', 'hk$': 'hkd', 'mx$': 'mxn', 'nt$': 'twd'}
_CURRENCY_NAMES = {
    **_DOLLARS, **{code: code for code in _DOLLARS.values()}, 'dollar': '$', 'dollars': '$',
    'eur': '€', 'euro': '€', 'euros': '€', 'gbp': '£', 'inr': '₹', 'rs': '₹', 'jpy': '¥', 'cny': '¥', 'rmb': '¥', '円': '¥', '元': '¥',
    'krw': '₩', 'chf': 'chf', 'fr': 'chf', 'sek': 'kr', 'nok': 'kr', 'dkk': 'kr', 'kr': 'kr', 'pln': 'zł', 'zł': 'zł', 'czk': 'kč', 'kč': 'kč',
    'huf': 'ft', 'ft': 'ft', 'try': '₺', 'tl': '₺', 'r$': 'r$', 'brl': 'r$', 'zar': 'zar', 'aed': 'aed', 'sar': 'sar', 'thb': '฿',
    'php': '₱', 'vnd': '₫', 'rub': '₽', 'руб': '₽', 'uah': '₴', 'грн': '₴',
}
# A label for screen readers writes the currency out, as in 330 US dollars. These are the names that browsers give, by country, so the dollars
# of two countries stay apart. A word that is also a weight, such as pounds, counts only with its country.
_CURRENCY_NAMES |= {f'{country} {word}': unit for countries, words, unit in (
    (('us', 'u.s.'), ('dollar', 'dollars'), 'usd'), (('canadian',), ('dollar', 'dollars'), 'cad'), (('australian',), ('dollar', 'dollars'), 'aud'),
    (('new zealand',), ('dollar', 'dollars'), 'nzd'), (('singapore',), ('dollar', 'dollars'), 'sgd'), (('hong kong',), ('dollar', 'dollars'), 'hkd'),
    (('new taiwan',), ('dollar', 'dollars'), 'twd'), (('mexican',), ('peso', 'pesos'), 'mxn'), (('philippine',), ('peso', 'pesos'), '₱'),
    (('british',), ('pound', 'pounds'), '£'), (('indian',), ('rupee', 'rupees'), '₹'), (('japanese',), ('yen',), '¥'), (('chinese',), ('yuan',), '¥'),
    (('south korean',), ('won',), '₩'), (('swiss',), ('franc', 'francs'), 'chf'), (('swedish',), ('krona', 'kronor'), 'kr'),
    (('norwegian', 'danish'), ('krone', 'kroner'), 'kr'), (('polish',), ('zloty', 'zlotys'), 'zł'), (('czech',), ('koruna', 'korunas'), 'kč'),
    (('hungarian',), ('forint', 'forints'), 'ft'), (('turkish',), ('lira',), '₺'), (('brazilian',), ('real', 'reals'), 'r$'),
    (('south african',), ('rand',), 'zar'), (('thai',), ('baht',), '฿'), (('vietnamese',), ('dong',), '₫'), (('russian',), ('ruble', 'rubles'), '₽'),
    (('ukrainian',), ('hryvnia', 'hryvnias'), '₴'),
) for country in countries for word in words}
_SCALES = {**dict.fromkeys(('k', 'thousand', 'thousands', 'tausend'), 3), 'lakh': 5, 'lakhs': 5, 'crore': 7, 'crores': 7, '万': 4, '億': 8, '亿': 8,
           **dict.fromkeys(('m', 'mn', 'mio', 'million', 'millions', 'millionen', 'millones', 'milioni', 'milhões'), 6),
           **dict.fromkeys(('b', 'bn', 'mrd', 'billion', 'billions', 'milliarden', 'milliards', 'miliardi'), 9), 'trillion': 12}


# Behind an amount with one of these, a point parts the decimals: $74.355 billion. €1.234 Mio. can be thousands.
_ENGLISH_SCALES = {'million', 'millions', 'billion', 'billions', 'trillion', 'bn'}


def _either(words):
    return '|'.join(map(re.escape, sorted(words, key=len, reverse=True)))


_UNIT = (rf'(?:(?<![^\W\d_])(?:{_either(name for name in _CURRENCY_NAMES if name[-1] == "$")})|[{re.escape(_CURRENCY)}円元]'
         rf'|(?<![^\W\d_])(?:{_either(name for name in _CURRENCY_NAMES if name[-1].isalpha() and name not in "円元")})\b\.?)')
_SCALE = rf'(?:(?P<%s>[kmb]|bn|mn)\b|\s?(?P<%s>{_either(word for word in _SCALES if len(word) > 2 or not word.isascii())})(?![^\W\d_]))?'
_NUMBER = r"\d{1,9}(?:[.,']\d{1,3}){0,4}(?!\d)"
_SPACED = r'\d{1,3}(?: \d{3}){1,3}(?:,\d\d)?(?!\d)'
# A shop often sets the cents apart, as in $ 1,109 .99, which its page writes on three lines.
_CENTS_APART = r"\d{1,9}(?:[.,']\d{3}){0,3} [.,]\d\d(?![\d.,]*\d)"
_MONEY = re.compile(
    # Where thousands are written with a space, the sign is no dollar: $5 299 reviews is five dollars.
    rf'(?P<before>{_UNIT})\s?(?P<first>(?<=[€£r.] )(?<!£ ){_SPACED}|(?<=€){_SPACED}|{_CENTS_APART}|{_NUMBER}){_SCALE % ("short", "long")}'
    rf'(?:\s?-\s?(?P<second>{_NUMBER})(?!\s?{_UNIT}))?'
    rf'|(?<![\d.,])(?:(?P<low>{_NUMBER})\s?-\s?)?(?P<high>{_SPACED}|{_NUMBER})(?:[.,]-)?{_SCALE % ("brief", "full")}\s?(?P<after>{_UNIT})(?!\d)')


def _number(text):
    """The value of a written number. Two digits behind the last sign are cents, three are thousands."""
    whole, sign, cents = text.replace(' ', '').rpartition(max('.,', key=text.rfind)) if re.search(r'[.,]', text) else (text, '', '')
    if sign and len(cents) == 3:
        whole, cents = whole + cents, ''
    return Decimal((re.sub(r'\D', '', whole) or '0') + '.' + (cents or '0')).normalize()


def _money(match):
    """The prices of one match, each with its currency."""
    unit = (match['before'] or match['after']).rstrip('.')
    word = match['short'] or match['long'] or match['brief'] or match['full']
    scale = 10 ** _SCALES.get(word, 0)
    def number(value):
        if match['before'] and word in _ENGLISH_SCALES and re.fullmatch(r'\d{1,3}\.\d{3}', value):
            return Decimal(value)
        return _number(value)
    return {(_CURRENCY_NAMES.get(unit, unit), (number(value) * scale).normalize())
            for value in (match['first'], match['second'], match['low'], match['high']) if value}


def _amounts(text):
    return {price for match in _MONEY.finditer(text) for price in _money(match)}


def _among(price, shown):
    """Whether a price is one of the shown ones. A bare dollar sign can stand for any dollar."""
    dollars = {'$', *_DOLLARS.values()}
    return price in shown or price[0] in dollars and any(
        value == price[1] and unit in dollars and '$' in (unit, price[0]) for unit, value in shown)


def _missing(prices, shown):
    """The prices that are neither shown nor the difference of two shown ones, such as $4 more."""
    return {price for price in prices if not _among(price, shown)
            and not any(unit == other == price[0] and abs(one - two) == price[1] for unit, one in shown for other, two in shown)}


_SCORE = re.compile(r'(?<![\d.,:/-])(?:(\d{1,3}[.,]\d)(?![\d.,:-]\d|\d)|(\d{1,2})(?=\s?/\s?(?:5|10)(?![\d/.])))')


def _scores(text):
    """Numbers such as a rating of 4.9 or 9/10. They belong to one item, just as a price does."""
    return {_number(match[1] or match[2]) for match in _SCORE.finditer(_MONEY.sub(' ', text))}


def _tokens(name):
    return [word for word in re.findall(r'\w+', plain(name)) if len(word) > 2 or word.isdigit() or not word.isascii()]


def _words(name):
    return [word for word in _tokens(name) if not word.isdigit()]


def names_same(first, second):
    """Two names of one item: nearly every word of the shorter is in the longer, and every number."""
    short, long = sorted((set(_tokens(first)), set(_tokens(second))), key=len)
    if not short or len(short) < 2 and short != long:
        return False
    # Model S and Model X differ in nothing but a short word.
    one, two = (set(re.findall(r'\w+', plain(name))) for name in (first, second))
    if len(one) == len(two) and (one - two) and all(len(word) < 3 for word in one ^ two):
        return False
    return len(short & long) >= .8 * len(short) and not ({word for word in short if word.isdigit()} - long)


def _names_exactly(name, label):
    return re.findall(r'\w+', plain(name)) == re.findall(r'\w+', plain(label))


def is_site_of(name, page, names=()):
    """Whether a page is on the site of an item that is a place, such as a store, an airline or a booking site."""
    from nullion.search_coverage import is_results_page

    if is_results_page(page.url):
        return False
    words = re.findall(r'\w+', plain(name))
    whole, parts = ''.join(words), re.split(r'\s[-–—|·]\s|\s?[|:]\s', page.title)
    labels = (urlsplit(page.url).hostname or '').removeprefix('www.').split('.')
    # The site's own label. A shop. or store. in front of it is anybody's, and co.uk is no name.
    site = next((label for label in reversed(labels[:-1]) if len(label) > 3), (labels[-2:-1] or [''])[0])
    # An address in the own network can be one word without an ending. It names no site.
    addresses = (site, site + ''.join(labels[labels.index(site) + 1:])) if site else ()
    if any(_names_exactly(name, part) for part in parts[-1:] if len(parts) > 1) or whole in addresses:
        return bool(whole)
    # United Airlines is at united.com. A brand with several items, such as two phones, is no place.
    # Nordmarkt.com is not at nordmarkt.de.
    if re.search(r'\w\.\w', name):
        return False
    runs = {''.join(words[:last]) for last in range(1, len(words) + 1)}
    own = {site} if len(site) > 2 and site in runs else set()
    return any(not any(label in ''.join(re.findall(r'\w+', plain(other))) for other in names if plain(other) != plain(name)) for label in own)


class _Mark(NamedTuple):
    """One place where a page names a thing."""
    at: int
    end: int
    label: str
    # The submitted name that stands here, if any.
    name: str = ''
    # The next words on its line, such as Pro or from.
    rest: tuple[str, ...] = ()
    url: str = ''


class Values:
    """The prices and ratings of one text, each with the name it stands with. Computed once for all submitted items."""

    def __init__(self, text, names, *, cards=(), headings=(), title='', address=''):
        self.text, self.names, self.address, self.title, self.linked = text, names, address, title, bool(cards)
        self.headings = headings
        prices, end, low = [], 0, None
        for match in _MONEY.finditer(text.plain):
            value, start = _money(match), match.start()
            one = next(iter(value)) if len(value) == 1 else None
            # Both ends of a range, such as $25-$38, are one price of one item. A former price and its saving, or two
            # cells of a table, are not.
            if low and one and low[0] == one[0] and low[1] < one[1] and re.fullmatch(
                    r'[ \xa0]?[-–—~][ \xa0]?', text.raw[text.places[end - 1] + 1:text.places[start]]):
                prices[-1], low = (prices[-1][0], frozenset({low, one})), None
            else:
                prices.append((start, frozenset(value)))
                low = one
            end = match.end()
        scores = [(match.start(), _number(match[1] or match[2])) for match in _SCORE.finditer(text.plain)]
        self.kinds = {'price': prices, 'score': scores}
        self.marks = self._without_badges(self._marks(cards), prices)
        self.starts = [mark.at for mark in self.marks]
        self.owned, self.own, self.matched = {}, {}, {}

    def _before(self, at):
        index = bisect_right(self.starts, at) - 1
        return self.marks[index] if index >= 0 else None

    def _inside(self, at):
        mark = self._before(at)
        return bool(mark and at < mark.end)

    def _marks(self, cards):
        text, found = self.text, {}
        for card in cards:
            # A linked rating or price is a value, not a name.
            if not (_SCORE.match(card.name) or _MONEY.match(card.name)):
                found[card.at] = _Mark(card.at, card.at + len(card.name), card.name, url=card.url)
        for name in sorted(self.names, key=len):
            for start, end in (*text.finds_name(name), *self._without_brand(name)):
                old = found.get(start)
                if old and not old.name and old.end > end:
                    continue  # The link says more than this name. Its own words count.
                line = plain(re.split(r'\n|\t|\|', text.raw[text.places[end - 1] + 1:][:80])[0])
                rest = tuple(re.findall(r'\w+', _MONEY.split(line)[0]))
                found[start] = _Mark(start, end, text.plain[start:end], name, rest[:3], old.url if old else '')
        marks, stop = [], -1
        for at in sorted(found):
            if at >= stop:
                marks.append(found[at])
                stop = found[at].end
        return marks

    def _without_badges(self, marks, prices):
        """Drop the words of a menu link, such as Outlet or Top rated, that a list repeats in the cards of its items.

        The items have links of their own, which lie together. A link from elsewhere on the site is no item if it stands
        on a line of its own under at least two items and never has a price of its own."""
        own = [mark.url for mark in marks if mark.name and mark.url]
        near = {mark.url: any(Card(0, mark.label, mark.url).beside(url, numbered=True) for url in own) for mark in marks if mark.url}
        if not any(near[mark.url] for mark in marks if mark.url and not mark.name):
            return marks  # Without the links of the other items, those words may be all that parts them.
        host, repeats = urlsplit(self.address).hostname, Counter(mark.label for mark in marks)
        def can_be_badge(mark):
            return not mark.name and mark.url and not near[mark.url] and urlsplit(mark.url).hostname == host and repeats[mark.label] > 2
        items = [mark.at for mark in marks if mark.name or near.get(mark.url)]
        places = [at for at, _ in prices]
        def priced(first, last):
            return bisect_left(places, first) < bisect_left(places, last)
        raw, spots = self.text.raw, self.text.places
        def alone(mark):
            first, last = spots[mark.at], spots[mark.end - 1] + 1
            return not raw[raw.rfind('\n', 0, first) + 1:first].strip() and not raw[last:].partition('\n')[0].strip()
        priced_too, under = set(), {}
        for mark in filter(can_be_badge, marks):
            # A filter or a banner above the first item can stand among prices too.
            index = bisect_left(items, mark.at)
            if index and alone(mark):
                under.setdefault(mark.label, set()).add(items[index - 1])
            if index and priced(items[index - 1], mark.at) and priced(mark.end, items[index] if index < len(items) else len(self.text.plain)):
                priced_too.add(mark.label)
        return [mark for mark in marks if not can_be_badge(mark) or mark.label in priced_too or len(under.get(mark.label, ())) < 2]

    def _without_brand(self, name):
        """The heading of the item's own page can leave out the first word of a long name, the brand."""
        _, _, short = name.partition(' ')
        if len(_words(short)) < 4 or not names_same(name, self.title):
            return []
        raw, places = self.text.raw, self.text.places
        return [(start, end) for start, end in self.text.finds(short)[:1]
                if not raw[raw.rfind('\n', 0, places[start]) + 1:places[start]].strip()]

    @cached_property
    def _fillers(self):
        """Words that follow several names, such as from, say nothing about the item."""
        behind = {}
        for mark in self.marks:
            for word in mark.rest:
                behind.setdefault(word, set()).add(mark.label)
        return {word for word, labels in behind.items() if len(labels) > 1}

    @cached_property
    def _tables(self):
        """Rows under a line of several names, with one column for each: start, end, and the name of every column."""
        raw, text, lines, tables = self.text.raw, self.text, {}, []
        offset, spans = 0, []
        for line in raw.split('\n'):
            spans.append((offset, offset + len(line), line))
            offset += len(line) + 1
        firsts = [span[0] for span in spans]
        for mark in self.marks:
            place = text.places[mark.at]
            lines.setdefault(bisect_right(firsts, place) - 1, []).append((place, mark))
        for index, marks in lines.items():
            start, _, line = spans[index]
            sign = '\t' if '\t' in line else '|'
            columns = {}
            for place, mark in marks:
                columns.setdefault(line.count(sign, 0, place - start), mark)
            # One name is a column too, if it has cells below it and no value beside it.
            if len(columns) < 2 and (0 in columns or sign not in line or _MONEY.search(plain(line))):
                continue
            for row, (first, last, below) in enumerate(spans[index + 1:], index + 1):
                if not below.strip():
                    continue
                if row in lines or sign not in below:
                    break
                # The header can leave out the cell above the row labels.
                shift = below.count(sign) - line.count(sign)
                tables.append((first, last, sign, {column + shift: mark for column, mark in columns.items()}
                               if shift == 0 or shift == 1 and 0 in columns else {}))
        return tables

    def _column(self, at):
        """The name above a value in a table with one column for each name. False outside of such a table."""
        place = self.text.places[at]
        index = bisect_right(self._tables, place, key=lambda row: row[0]) - 1
        if index < 0 or place > self._tables[index][1]:
            return False
        first, _, sign, columns = self._tables[index]
        return columns.get(self.text.raw.count(sign, first, place))

    def _row(self, at):
        """The only name in a table row, wherever it stands in it."""
        raw, place = self.text.raw, self.text.places[at]
        start, end = raw.rfind('\n', 0, place) + 1, raw.find('\n', place)
        if '\t' not in raw[start:end if end >= 0 else len(raw)]:
            return None
        places = self.text.places
        first = bisect_left(places, start)
        last = bisect_left(places, end) if end >= 0 else len(places)
        marks = self.marks[bisect_left(self.starts, first):bisect_left(self.starts, last)]
        return marks[0] if len(marks) == 1 else None

    @cached_property
    def _price_first(self):
        """Some shelves show the price first and the name below it. The two ends of the shelf tell which."""
        raw, places = self.text.raw, self.text.places
        said, line, end, words = {}, 0, -1, ()
        for at, _ in self.kinds['price']:
            if self._inside(at):
                continue
            if places[at] >= end:
                line, end = raw.rfind('\n', 0, places[at]) + 1, raw.find('\n', places[at])
                end = end if end >= 0 else len(raw)
                rest = _MONEY.sub(' ', plain(raw[line:end]))
                first, last = bisect_left(places, line), bisect_left(places, end)
                for mark in self.marks[bisect_left(self.starts, first):bisect_left(self.starts, last)]:
                    rest = rest.replace(mark.label, ' ')
                words = tuple(_words(rest))
            said[at] = words
        # Free shipping over $50 is no price of an item. The usual wording of the prices here, such as per night, is no banner.
        counts = Counter(said.values())
        prices = [at for at, words in said.items() if len(words) < 2 or counts[words] > 2]
        if len(self.marks) < 2 or not prices:
            return False
        index = bisect_left(self.starts, prices[-1])
        above, below = self._before(prices[0]), self.marks[index] if index < len(self.marks) else None
        if below is None:
            return False
        inner = self.marks[bisect_left(self.starts, prices[0]):index]
        # The submitted items tell best where on the site items lie.
        inner = [mark for mark in inner if mark.name] or inner
        def an_item(mark):
            # A menu link lies elsewhere on the site than the items between the prices.
            return bool(mark.name) or bool(mark.url) and any(other.url and Card(0, mark.label, mark.url).beside(other.url) for other in inner)
        return above is None and (an_item(below) or not inner) or above is not None and not an_item(above) and an_item(below)

    @cached_property
    def _owners(self):
        """The mark that each value stands with, and the values of each mark in page order."""
        owner, under = {}, {}
        for kind, values in self.kinds.items():
            for at, _ in values:
                mark = self._column(at)
                if mark is False:
                    if row := self._row(at):
                        mark = row
                    elif self._price_first and kind == 'price' and not self._inside(at):
                        index = bisect_left(self.starts, at)
                        mark = self.marks[index] if index < len(self.marks) else None
                    else:
                        mark = self._before(at)
                owner[kind, at] = mark
                # A number inside a name, such as 1.75 mm, is no value of its own.
                if not self._inside(at):
                    under.setdefault((kind, mark and mark.at), []).append(at)
        return owner, under

    def _own_marks(self, name):
        if name not in self.own:
            self.own[name] = self._find_own_marks(name)
        return self.own[name]

    def _find_own_marks(self, name):
        _, under = self._owners
        exact = [mark for mark in self.marks if mark.name == name or not mark.name and _names_exactly(name, mark.label)]
        known = self._fillers.union(set.intersection(*(set(mark.rest) for mark in exact)) if len(exact) > 1 else ())
        bare = [mark for mark in exact if not set(mark.rest) - known]
        if any((kind, mark.at) in under for mark in bare for kind in self.kinds):
            return bare
        # Pro behind Phone 16 can be another model. Other words are only a remark.
        same = [mark for mark in exact if mark in bare or names_same(name, ' '.join((mark.label, *mark.rest)))]
        words = set(re.findall(r'\w+', name))
        return same + [mark for mark in self.marks if not mark.name and mark not in exact and names_same(name, mark.label)
                       # Where the page writes the full name, a shorter one is a different model.
                       and not (exact and set(re.findall(r'\w+', mark.label)) < words)
                       and not any(_names_exactly(other, mark.label) for other in self.names)]

    def of(self, name):
        """The places of every price and rating that belong to this item."""
        name = plain(name)
        if name not in self.owned:
            own, (owner, under) = set(self._own_marks(name)), self._owners
            own_page = names_same(name, self.title)
            header = min((mark.at for mark in own), default=0)
            self.owned[name] = {kind: {at for at, _ in values if self._belongs(kind, at, owner[kind, at], own, own_page, header)}
                                for kind, values in self.kinds.items()}
        return self.owned[name]

    def addresses(self, name, start, end):
        """The links under this item's name with which its values between two places stand. A number inside the name is no value."""
        own, (owner, _) = self.of(name), self._owners
        return {mark.url for kind, values in self.kinds.items() for at, _ in values
                if start <= at < end and at in own[kind] and not self._inside(at) and (mark := owner[kind, at]) in self._own_marks(plain(name)) and mark.url}

    def former(self, name, price, quoted):
        """Whether a quote takes a former price or a saving together with this item's price, right beside which they stand.

        The saving taken from the former price is just that price, and no name stands between them.
        """
        prices, own, (owner, _) = self.kinds['price'], self.of(name)['price'], self._owners
        for index, (at, value) in enumerate(prices):
            if at in own and len(value) == 1:
                near = {next(iter(row)) for other, row in prices[max(0, index - 6):index + 7]
                        if len(row) == 1 and abs(other - at) < 120 and owner['price', other] is owner['price', at]}
                (unit, now), = value
                if any(one == two == unit and high - less == now and price in ((one, high), (two, less))
                       and len({(one, high), (two, less), (unit, now)} & quoted) > 1 for one, high in near for two, less in near):
                    return True
        return False

    def _belongs(self, kind, at, mark, own, own_page, header):
        _, under = self._owners
        if self._column(at) is not False or self._inside(at):
            return mark in own
        if own_page and at in self._first_below(kind, header):
            # The first price and the first rating under the name on its own page are its own, whatever button stands between.
            return not (mark and mark.name and mark not in own)
        if mark in own:
            # Without links or headings the next name is unknown. Words between two values can be one.
            return bool(mark.url or self._price_first or own_page and self.linked) or self._one_block(under[kind, mark.at][0], at, headed=kind == 'price' and not own_page and self._under_heading(mark, at))
        if not own_page or mark and mark.name:
            return False
        if mark is None:
            return self.linked or not under.get((kind, None)) or self._one_block(under[kind, None][0], at)
        if at - mark.at > CARD_CHARS:
            return self.linked
        # Its own page has menus and buttons around the item. A name right above a later price is another item's.
        return len(_words(mark.label)) < 5 and not Card(mark.at, mark.label, mark.url).beside(self.address) and at - mark.end > 40

    def _first_below(self, kind, header):
        places = [at for at, _ in self.kinds[kind] if not self._inside(at)]
        index = bisect_left(places, header)
        return places[index:index + 1]

    def _under_heading(self, mark, at):
        """Whether the page itself puts a value under this name: it is a heading, and the next heading stands below the value."""
        index = bisect_right(self.headings, mark.at, key=lambda row: row[0]) - 1
        return 0 <= index < len(self.headings) - 1 and mark.at < self.headings[index][1] and self.headings[index][2] and at < self.headings[index + 1][0]

    def _one_block(self, first, at, headed=False):
        """Whether no other name can stand between two values.

        Under the item's own heading, a line names nothing new if it only repeats prices from above, or if the value is
        what a saving leaves of a former price that stands there twice. A line with words and no price can be a name.
        """
        if at <= first:
            return True
        same_line, *lines = self.text.raw[self.text.places[first]:self.text.places[at]].split('\n')
        if not lines and re.search(r'[\t|,;]|[.!?]\s', _MONEY.sub(' ', same_line)):
            return False
        above, left = _amounts(plain(same_line)), headed and self._is_left(first, at)
        for line in map(plain, lines):
            prices = _amounts(line)
            if re.search(r'[^\W\d_]{2}', _MONEY.sub(' ', line)) and not (
                    headed and prices and (left or all(_among(price, above) for price in prices))):
                return False
            above |= prices
        return True

    def _is_left(self, first, at):
        """Whether a price is what remains of a former one after a saving. Shops write the former one twice, crossed out and in words."""
        rows = [(place, *row) for place, row in self.kinds['price'] if first <= place <= at and len(row) == 1]
        between = Counter(price for place, price in rows if place < at)
        return any(place == at and one == two == unit and high - less == now and between[one, high] > 1
                   for place, (unit, now) in rows for one, high in between for two, less in between)

    def matching(self, name, kind, value, said):
        """The places that show a value, and those of them that are this item's. In page order."""
        key = plain(name), kind, value, said
        if key not in self.matched:
            shown = [at for at, own in self.kinds[kind] if (_among(value, own) if kind == 'price' else value == own)]
            own = self.of(name)[kind]
            self.matched[key] = shown, [at for at in shown if at in own or self.labelled(name, kind, at, said)]
        return self.matched[key]

    def undecided(self, name, kind, value, start, end, *, home=False):
        """Whether a value beside a quote can be this item's, although the page does not show it clearly.

        A menu entry or the link of a venue can stand between a name and its price. Such a link lies elsewhere on the
        same site than the items. A link to another site can be an item. The nearest name above that is no such link has to be this item's. At `home`, on the site
        of a place, its own name says nothing. An item with a price of its own on the page takes no other one. A number
        with a decimal can also be a distance or a size, so there a page whose links tell its items apart is enough. The kind `number` is a price without a currency.
        """
        name = plain(name)
        own = self._own_marks(name)
        if kind != 'number' and self.of(name)[kind] and (kind == 'price' or not self.linked) or kind == 'price' and self._price_first:
            return False

        def part(url):
            """The part of a site, such as /events/ or /venues/. A date further down in the address does not change it."""
            parts = urlsplit(url)
            first, _, deeper = parts.path.strip('/').partition('/')
            return parts.hostname, first if deeper else ''

        here, host, items = urlsplit(self.address)[:3], urlsplit(self.address).hostname, {part(url) for url in (self.address, *(mark.url for mark in self.marks if mark.name or mark in own)) if url}

        def can_be_own(at):
            if self._column(at) is not False:
                return False
            above = self._row(at) or next((mark for mark in reversed(self.marks[:bisect_left(self.starts, at)])
                                           if mark.name or not mark.url or mark in own or urlsplit(mark.url).hostname != host
                                           or urlsplit(mark.url)[:3] != here and part(mark.url) in items), None)
            return above in own or (home and above.name == name if above else home or not own)

        shown = [start + number.start() for number in re.finditer(_NUMBER, self.text.plain[start:end]) if _number(number[0]) == value
                 ] if kind == 'number' else self.matching(name, kind, value, '')[0]
        near = [at for at in shown if start <= at < end] or [at for at in shown if start - 200 < at < end + 200]
        return bool(near) and all(map(can_be_own, near))

    def denies(self, name, kind, value):
        """Whether a table gives this item another value in its own column, and this one under other names only."""
        shown, own = self.matching(name, kind, value, '')
        mine = set(self._own_marks(plain(name)))
        return bool(shown and not own) and all(self._column(at) is not False for at in shown) and any(
            self._column(at) in mine for at, _ in self.kinds[kind])

    def labelled(self, name, kind, at, said):
        """Whether the writer names what this value is for, as the page does: an upper bowl seat or another size."""
        if self._owners[0][kind, at] not in self._own_marks(plain(name)):
            return False
        place = self.text.places[at]
        lines = [line for line in self.text.raw[max(0, place - 120):place].split('\n')[-2:] if line.strip()]
        words = set(_words(_MONEY.sub(' ', plain(lines[-1])))) if lines else set()
        return bool(words) and len(words & set(_words(said))) >= len(words) / 2

    def in_another_column(self, name, start, end):
        """Whether a quote takes one of several values that a comparison table shows side by side, and not this item's."""
        raw, places = self.text.raw, self.text.places
        last = places[end - 1]
        line_start, line_end = raw.rfind('\n', 0, last) + 1, raw.find('\n', last)
        cells = raw[line_start:line_end if line_end >= 0 else len(raw)].split('\t')
        column = raw.count('\t', line_start, last)
        shapes = [re.sub(r'\d+', '0', re.sub(r'\s', '', plain(cell))) for cell in cells]
        # Prices are decided elsewhere. Equal values fit every column.
        if (not re.search(r'\d', cells[column]) or _MONEY.search(plain(cells[column])) or shapes.count(shapes[column]) < 3
                or len({plain(cell) for cell, shape in zip(cells, shapes) if shape == shapes[column]}) < 2
                or raw.count('\t', max(line_start, places[start]), last) > 1):
            return False
        if mark := self._column(end - 1) or self._row(end - 1):
            return mark not in self._own_marks(plain(name))
        # Dates and times in a row are those of one thing.
        if re.search(r'[:/]|\d{4}-\d|\d\s?(?:[ap]\.?m\b|uhr\b|[年月日時点시])|\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)', plain(cells[column])):
            return False
        # A row with labels above it says what each column is, such as a size or a day. The writer sees them.
        above = [line for line in raw[max(0, line_start - 2000):line_start].split('\n') if line.strip()][-3:]
        tables = [line for line in above if abs(line.count('\t') - len(cells) + 1) < 2]
        return not (above and above[-1] in tables or any(not re.search(r'\d', line) for line in tables))

    def quoted(self, name, start, end):
        """Whether a passage names exactly one thing, and it is this item."""
        inside = self.marks[bisect_left(self.starts, start):bisect_left(self.starts, end)]
        return len(inside) == 1 and inside[0] in self._own_marks(plain(name))
