"""Local BM25 scoring for evidence retrieval and research discovery."""

from datetime import date
from unicodedata import normalize
from urllib.parse import urlsplit

from more_itertools import unique_everseen


_ABSOLUTE_DATE_SETTINGS = {"STRICT_PARSING": True, "PARSERS": ["absolute-time"]}


def search_site(term):
    """Parse an explicit search operator, preserving URL-prefix scope."""
    operator, _, address = term.partition(':')
    if operator.lower() == 'site' and address:
        try:
            site = urlsplit(address if '://' in address else '//' + address)
            if site.hostname:
                return site
        except ValueError:
            pass
    return None


def _source_constrained(request, *, listed_items=False):
    from nullion.task_frames import extract_url_target

    return (not request or (not listed_items and extract_url_target(request))
            or any(search_site(term) for term in request.split()))


def discovery_query(query, request, *, listed_items=False, named_fact=None, named_comparison=False):
    """Keep generated site searches on the domain without inventing directory restrictions."""
    from shlex import split

    if 'site:' not in query.casefold() or _source_constrained(request, listed_items=listed_items):
        return query
    try:
        terms = split(query, posix=False)
    except ValueError:
        return query
    if len(terms) < 2:
        return query
    # Compound filters can distinguish products only by their paths.
    sites = [(i, site) for i, term in enumerate(terms) if (site := search_site(term))]
    if len(sites) != 1:
        return query
    (i, site), = sites
    # A model-proposed domain and guessed answer can exclude the very
    # evidence we need. Use the existing typed fact lookup, without a retry.
    if named_fact and not listed_items:
        subject, label = named_fact
        lookup = f'{subject} {label}'
        if len(lookup) <= 500:
            return lookup
    from nullion.evidence_alignment import _publisher_domains

    # A public suffix alone identifies no publisher. Preserve explicit scope
    # and listed-item lookups, including restrictions such as site:org.
    if not listed_items and (named_comparison or not _publisher_domains()(site.hostname).domain):
        return ' '.join(terms[:i] + terms[i + 1:]) or query
    if not site.path or site.username is not None or site.password is not None:
        return query
    terms[i] = 'site:' + site.netloc
    return ' '.join(terms)


def search_query_key(query):
    """Fold ordinary search terms without merging case-sensitive URL paths."""
    return ' '.join(term if '/' in term else term.casefold() for term in query.split())


def discovery_arguments(arguments, request, *, named_comparison=False):
    """Apply the same site scope to model-issued searches as planned discovery."""
    result = arguments.copy()
    if isinstance(query := result.get('query'), str):
        result['query'] = discovery_query(query, request, named_comparison=named_comparison)
    if isinstance(queries := result.get('queries'), list):
        normalized = [discovery_query(q, request, named_comparison=named_comparison)
                      if isinstance(q, str) else q for q in queries]
        if all(isinstance(q, str) for q in normalized):
            # Colliding normalized arguments describe one provider lookup.
            # Never restore a guessed path to make the batch look distinct.
            result['queries'] = list(unique_everseen(normalized, key=search_query_key))
    return result


def independent_discovery_queries(queries, request):
    """Keep one independent query in a pair of planner-scoped site lookups."""
    normalized = discovery_arguments({'queries': queries}, request)['queries']
    return independent_query_pair(normalized, request)


def independent_query_pair(queries, request):
    """Consider an independent second search after per-query normalization."""
    if len(queries) != 2 or _source_constrained(request):
        return queries
    first, second = queries
    parts = second.split(None, 1)
    if (len(parts) != 2 or not search_site(parts[0]) or not search_site(first.partition(' ')[0])
            or any(search_site(term) for term in parts[1].split())):
        return queries
    return [first, parts[1]]


def research_text_scores(texts, query):
    """Score text in source order without assuming a particular language."""
    from bm25s import BM25, tokenize

    options = {'lower': False, 'stopwords': None, 'token_pattern': r'[^\W_]+', 'show_progress': False}
    tokens = tokenize([normalize('NFKC', text).casefold() for text in texts], **options)
    if not tokens.vocab:
        return None
    terms, = tokenize([normalize('NFKC', query).casefold()], return_ids=False, **options)
    if not terms:
        return None
    index = BM25()
    index.index(tokens, show_progress=False)
    return index.get_scores(terms)


def rank_dated_candidates(candidates, query, date_windows, *, date_priority=None):
    """Rank resolved date hits first, then lexical relevance in provider order."""
    from dateparser.search import search_dates

    windows = {(date.fromisoformat(row['start']), date.fromisoformat(row['end']))
               for row in date_windows}
    texts = [' '.join(value for key in ('title', 'snippet')
                      if isinstance(value := candidate.get(key), str)) for candidate in candidates]
    scores = research_text_scores(texts, query)

    def ranking(index):
        candidate = candidates[index]
        url = candidate.get('canonical_url') or candidate['url']
        path = urlsplit(url).path
        # Titles and dated URLs are discovery hints. The opened page still owns the evidence.
        title = candidate.get('title')
        clues = ' '.join((title if isinstance(title, str) else '', path.replace('/', ' ')))
        dates = search_dates(clues, settings=_ABSOLUTE_DATE_SETTINGS) or ()
        if isinstance(snippet := candidate.get("snippet"), str) and snippet:
            dates = (*dates, *(search_dates(snippet[:300], settings=_ABSOLUTE_DATE_SETTINGS) or ()))
        matches = any(start <= parsed.date() <= end for _, parsed in dates for start, end in windows)
        # An explicit different date is weaker than an undated listing.
        # This only affects retrieval order. Never discard a candidate here.
        priority = 1 if matches else -1 if dates else 0
        if date_priority is not None:
            date_priority[url] = max(priority, date_priority.get(url, priority))
        return priority, float(scores[index]) if scores is not None else 0

    return [candidates[index] for index in sorted(range(len(candidates)), key=ranking, reverse=True)]


def dated_search_query(query: str, window: dict[str, str]) -> str:
    """Add the typed calendar date while preserving the provider query verbatim."""
    if window["start"] != window["end"]:
        return query
    day = date.fromisoformat(window["start"]).isoformat()
    return query if day in query.split() else f"{query} {day}"
