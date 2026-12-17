"""Locate quoted text in one captured evidence field."""

from functools import lru_cache
from typing import NamedTuple


@lru_cache(maxsize=1)
def _title_normalizer():
    from tokenizers import Regex, normalizers

    return normalizers.Sequence([
        normalizers.NFKC(), normalizers.Replace(Regex("[‘’]"), "'"),
        normalizers.Replace(Regex(r"\s*:\s*"), ":"), normalizers.Replace(Regex(r"\s+"), " "),
    ])


def title_key(value):
    return _title_normalizer().normalize_str(value).strip().casefold()


def matches_page_title(subject, title):
    """Require the whole leading title segment so the variant stays intact."""
    from nullion.source_context_projection import TITLE_SEPARATORS

    name, heading = title_key(subject), title_key(title)
    return bool(name and (heading == name or heading.startswith(tuple(
        f'{name} {separator} ' for separator in TITLE_SEPARATORS))))


def matches_display_title(subject, title):
    """A display quotation may select a whole delimited segment, never a partial variant."""
    if matches_page_title(subject, title):
        return True
    name = title_key(subject)
    return bool(name and name in title_key(title).split(' | ')[1:-1] and title_span(subject, title))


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


def unique_literal_offset(text: str, quote: str) -> int | None:
    """Return the one exact position, accounting for overlapping matches."""
    start = text.find(quote)
    return start if quote and start >= 0 and start == text.rfind(quote) else None


class QuoteMatch(NamedTuple):
    span: tuple[int, int] | None
    issue: str | None = None


def match_displayed_quote(text: str, quote: str, *, prose: bool = False, scalar_title: bool = False,
                          item_title: bool = False) -> QuoteMatch:
    """Locate a passage within one displayed node, retaining the source spelling."""
    if scalar_title and (span := title_span(quote, text)):
        return QuoteMatch(span)
    normalized = ' '.join(quote.split())
    if not normalized:
        return QuoteMatch(None, 'quote_outside_capture')
    passage = ' '.join(text.split())
    start = passage.find(normalized)
    if start < 0 and not item_title:
        return QuoteMatch(None, 'quote_outside_capture')
    if start >= 0 and start != passage.rfind(normalized):
        return QuoteMatch(None, 'quote_ambiguous')
    if scalar_title:
        return QuoteMatch(None, 'quote_outside_capture' if start < 0 else 'quote_alignment_failed')
    if prose and (offset := text.find(quote)) >= 0:
        return QuoteMatch((offset, offset + len(quote)))

    from langextract import data
    from langextract.resolver import Resolver

    # Normalize title typography before token alignment. Tokenizers maps
    # normalized character positions back to the exact captured spelling.
    capture = None
    if item_title:
        original = text
        capture, text = _title_capture(text)
        quote = _title_normalizer().normalize_str(quote).strip()
        key, body = quote.casefold(), text.casefold()
        if not key or key not in body:
            return QuoteMatch(None, 'quote_outside_capture')
        if unique_literal_offset(body, key) is None:
            return QuoteMatch(None, 'quote_ambiguous')

    extraction = data.Extraction(extraction_class='quote', extraction_text=quote)
    match, = Resolver().align(
        [extraction], text, token_offset=0, enable_fuzzy_alignment=item_title, accept_match_lesser=False,
    )
    span = match.char_interval
    if span is not None:
        captured = text[span.start_pos:span.end_pos]
        if capture is not None:
            if offsets := _original_span(capture, original, key, span.start_pos, span.end_pos):
                return QuoteMatch(offsets)
        if capture is None and ' '.join(captured.split()) == normalized:
            return QuoteMatch((span.start_pos, span.end_pos))
    return QuoteMatch(None, 'quote_outside_capture' if start < 0 else 'quote_alignment_failed')


def displayed_quote_span(text: str, quote: str, *, prose: bool = False) -> tuple[int, int] | None:
    return match_displayed_quote(text, quote, prose=prose).span


@lru_cache(maxsize=1)
def _publisher_domains():
    from tldextract import TLDExtract

    return TLDExtract(suffix_list_urls=(), cache_dir=None, include_psl_private_domains=True)


def same_publisher(source, destination):
    from urllib.parse import urlsplit

    left, right = (_publisher_domains()(url).top_domain_under_public_suffix or urlsplit(url).hostname
                   for url in (source, destination))
    return bool(left and left == right)


def publisher_domain_matches(url, name):
    domain = _publisher_domains()(url)
    return bool(domain.suffix and not domain.is_private and domain.domain == ''.join(title_key(name).split()))


@lru_cache(maxsize=1)
def _model_tokenizer():
    from tokenizers import normalizers, pre_tokenizers

    return (normalizers.Sequence([normalizers.Lowercase(), normalizers.Replace('-', '')]),
            pre_tokenizers.BertPreTokenizer().pre_tokenize_str)


def model_identifiers(text):
    normalize, tokenize = _model_tokenizer()
    return {token for token, _ in tokenize(normalize.normalize_str(text))
            if token.isalnum() and not token.isalpha() and not token.isnumeric()}


@lru_cache(maxsize=512)
def spaced_model_code(name):
    """Tokenizers separates the letters and numbers of one complete model ID."""
    from tokenizers import pre_tokenizers

    key = title_key(name)
    codes = model_identifiers(key)
    if len(codes) != 1:
        return None
    code, = codes
    # Do not erase an edition or other qualifier after the identifier.
    if not _model_tokenizer()[0].normalize_str(key).endswith(code):
        return None
    return " ".join(token for token, _ in pre_tokenizers.Digits().pre_tokenize_str(code))


def publisher_identifier(title, source, destination, heading):
    """Find a single shared alphanumeric identifier in a publisher's own manual."""
    from urllib.parse import unquote, urlsplit

    if not same_publisher(source, destination):
        return False
    codes = model_identifiers(title)
    if len(codes) != 1:
        return False
    heading_codes = model_identifiers(heading)
    if heading_codes:
        return codes == heading_codes
    return codes <= model_identifiers(unquote(urlsplit(destination).path))
