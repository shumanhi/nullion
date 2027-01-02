"""Locate quoted text in one captured evidence field."""

from functools import lru_cache
from typing import NamedTuple


PRICE_AMOUNT_PATTERN = r"\d(?:[\d\s.,'’٬٫]*\d)?"


def currency_amount(value):
    """A complete monetary field with an explicit Unicode currency symbol."""
    import regex

    return bool(regex.fullmatch(rf"(?:\p{{Sc}}\s*{PRICE_AMOUNT_PATTERN}|{PRICE_AMOUNT_PATTERN}\s*\p{{Sc}})", value))


@lru_cache(maxsize=1)
def _title_normalizer():
    from tokenizers import Regex, normalizers

    return normalizers.Sequence([
        # A mark beside a name is not part of it. It can stand between two words. NFKC would turn ™ into the letters TM.
        normalizers.Replace(Regex(r"(?<=\w)[®™℠]+(?=\w)"), " "), normalizers.Replace(Regex("[®™℠]"), ""),
        normalizers.NFKC(), normalizers.Replace(Regex("[‘’]"), "'"),
        normalizers.Replace(Regex(r"\s*:\s*"), ":"), normalizers.Replace(Regex(r"\s+"), " "),
    ])


def title_key(value):
    return _title_normalizer().normalize_str(value).strip().casefold()


def matches_page_title(subject, title):
    """Require the whole leading title segment so the variant stays intact."""
    from nullion.source_context_projection import TITLE_SEPARATORS

    name, heading = title_key(subject), title_key(title[0:])
    return bool(name and (heading == name or heading.startswith(tuple(
        f'{name} {separator} ' for separator in TITLE_SEPARATORS))))


def _title_capture(text):
    from tokenizers import PreTokenizedString

    capture = PreTokenizedString(text)
    capture.normalize(_title_normalizer().normalize)
    return capture, capture.get_splits()[0][0]


def _original_span(capture, text, key, start, end):
    capture.split(lambda _, value: [value[start:end]])
    offsets = capture.get_splits()[0][1]
    return offsets if title_key(text[slice(*offsets)]) == key else None


def title_span(title, text, *, identifier=False):
    """Match a complete name and return original character offsets, even after normalization."""
    import regex

    if not isinstance(text, str) or not text or not (key := title_key(title)):
        return None
    capture, normalized = _title_capture(text)
    match = regex.search(r'(?:(?<!\w)|\b)' + regex.escape(key) + r'(?:(?!\w)|\b)', normalized,
                         regex.I | regex.FULLCASE | (0 if identifier else regex.WORD))
    if not match:
        return None
    return _original_span(capture, text, key, *match.span())


def requested_names(subjects, text):
    """Use whole identifiers for named comparisons, including contiguous CJK text."""
    matches = []
    for subject in subjects:
        key = subject['evidence_name']
        if title_span(key, text, identifier=True):
            matches.append(subject['name'])
            continue
        # Only the planner's distinct identifier can have a compact spelling.
        # Preserve boundaries so a longer product code cannot match a prefix.
        compact = ''.join(key.split())
        if compact != key and key != subject['name'] and title_span(compact, text, identifier=True):
            matches.append(subject['name'])
    return matches


def named_sources_of(sources, url: str, *titles: str, ) -> tuple[str, ...]:
    """The services or sites the user named that a page is about: by its address, else its title, else its list.

    ``sources`` are the plan's own entries. A title can name several. A list counts when most of
    its rows name the source. Other page text never counts, because it can mention any service in passing.
    """
    names = {source['name']: (source['name'], source['quote']) for source in sources}
    owned = tuple(name for name, words in names.items() if url and any(publisher_domain_matches(url, word) for word in words))
    def naming(texts):
        return {name: sum(any(title_span(word, text) for word in words) for text in texts if text)
                for name, words in names.items()}

    titled = tuple(name for name, count in naming(titles).items() if count)
    return owned or titled or tuple(name for name, count in naming(()).items() if count * 2 > 0)


def unique_literal_offset(text: str, quote: str) -> int | None:
    """Return the one exact position, accounting for overlapping matches."""
    start = text.find(quote)
    return start if quote and start >= 0 and start == text.rfind(quote) else None


def event_names_item(event: object, *names: str) -> bool:
    """Whether a page's saved event can be this item. An event without a saved name can.

    Accents and punctuation differ between pages, but one name has to hold every word of the other.
    """
    if not event or not isinstance(event, str):
        return True

    def words(name):
        import re
        from unicodedata import combining, normalize

        plain = ''.join(char for char in normalize('NFKD', name) if not combining(char))
        return set(re.findall(r'\w+', plain.casefold()))

    saved = words(event)
    return any(saved <= shown or shown <= saved or title_span(event, name) or title_span(name, event)
               for name in names if (shown := words(name)))


class QuoteMatch(NamedTuple):
    span: tuple[int, int] | None
    issue: str | None = None


@lru_cache(maxsize=1)
def _quote_analyzer():
    import tantivy

    # Include separators so the token stream covers every source character.
    return tantivy.TextAnalyzerBuilder(tantivy.Tokenizer.regex(r"[\p{L}\p{M}]+|\p{N}+|\s+|.")).build()


def _quote_offsets(text, start, end, *, folded):
    """Translate normalized positions to original code points at whole token boundaries."""
    from itertools import groupby

    raw = pos = 0
    left = None
    # A repeated symbol run is one token, e.g. C++ cannot prove C+.
    for _, run in groupby(_quote_analyzer().analyze(text)):
        token = "".join(run)
        if token.isspace():
            width = int(pos > 0)
        else:
            width = len(token.casefold() if folded else token)
            if pos == start:
                left = raw
        raw += len(token)
        pos += width
        if pos >= end:
            return (left, raw) if pos == end and left is not None else None
    return None


def match_displayed_quote(text: str, quote: str, *, prose: bool = False, scalar_title: bool = False,
                          item_title: bool = False) -> QuoteMatch:
    """Locate a passage within one displayed node, retaining the source spelling."""
    if scalar_title and (span := title_span(quote, text)):
        return QuoteMatch(span)
    # Align each quote in one representation. Only titles allow typographic
    # normalization. Facts and quantities must preserve the captured spelling.
    capture = None
    if item_title and not scalar_title and text.strip() and quote.strip():
        original = text
        capture, text = _title_capture(text)
        quote = _title_normalizer().normalize_str(quote).strip()
    normalized = ' '.join(quote.split())
    if not normalized:
        return QuoteMatch(None, 'quote_outside_capture')
    passage = ' '.join(text.split())
    key = normalized.casefold() if capture is not None else normalized
    body = passage.casefold() if capture is not None else passage
    start = body.find(key)
    if start >= 0 and start != body.rfind(key):
        return QuoteMatch(None, 'quote_ambiguous')
    if scalar_title or start < 0:
        return QuoteMatch(None, 'quote_outside_capture' if start < 0 else 'quote_alignment_failed')
    if capture is None and prose and (offset := text.find(quote)) >= 0:
        return QuoteMatch((offset, offset + len(quote)))

    span = _quote_offsets(text, start, start + len(key), folded=capture is not None)
    if span is not None:
        if capture is not None:
            span = _original_span(capture, original, key, *span)
        elif ' '.join(text[slice(*span)].split()) != normalized:
            span = None
    return QuoteMatch(span) if span else QuoteMatch(None, 'quote_alignment_failed')


def displayed_quote_span(text: str, quote: str, *, prose: bool = False) -> tuple[int, int] | None:
    return match_displayed_quote(text, quote, prose=prose).span


@lru_cache(maxsize=1)
def _publisher_domains():
    from tldextract import TLDExtract

    return TLDExtract(suffix_list_urls=(), cache_dir=None, include_psl_private_domains=True)


def publisher_key(url):
    from urllib.parse import urlsplit

    return _publisher_domains()(url).top_domain_under_public_suffix or urlsplit(url).hostname


def site_label(url):
    """The name of a site without its subdomain and ending, such as library for www.library.example."""
    from urllib.parse import urlsplit

    parts = _publisher_domains()(url)
    labels = (urlsplit(url).hostname or '').split('.')
    return parts.domain if parts.suffix else labels[-2] if len(labels) > 1 else ''


def same_publisher(source, destination):
    left = publisher_key(source)
    return bool(left and left == publisher_key(destination))


def one_publisher(urls):
    """Whether these addresses belong to one publisher, which can also have a part of its site hosted under its own name,
    such as library.example and library.catalogs.example. Another publisher can use that name too, so this never says
    that a source can be trusted.
    """
    if len({publisher_key(url) for url in urls}) == 1:
        return True
    addresses = [_publisher_domains()(url) for url in urls]
    return any(all(
        address.top_domain_under_public_suffix == own.top_domain_under_public_suffix or own.domain in address.subdomain.split('.')
        for address in addresses) for own in addresses if own.domain and own.suffix)


def publisher_domain_matches(url, name):
    domain = _publisher_domains()(url)
    return bool(domain.suffix and not domain.is_private and domain.domain == ''.join(title_key(name).split()))
