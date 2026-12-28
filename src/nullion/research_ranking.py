"""Local BM25 scoring for evidence retrieval and research discovery."""

from datetime import date
from functools import lru_cache
import re
from unicodedata import normalize
from urllib.parse import unquote, urlsplit

from more_itertools import unique_everseen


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


def _host(name):
    """One spelling of a host name, or None if it is not a plain name."""
    name = (name or '').rstrip('.').removeprefix('*').removeprefix('.').removeprefix('www.').lower()
    # Older and newer rules spell a host with this letter differently.
    if 'ß' in name or not all(part.replace('-', '').replace('_', '').isalnum() for part in name.split('.')):
        return None
    try:
        return name.encode('idna').decode()
    except UnicodeError:
        return None


def _path(path):
    return unquote(path).casefold()


def requested_sites(query):
    """The (host, path) limits of a query, or none if any of them is not certain.

    A limit that is read wrongly would discard correct results.
    """
    terms = [term.strip('()[]{},;').rstrip('.') for term in query.split()]
    limited = [term.partition(':')[0].lower() == 'site' for term in terms]
    if '-(' in query or 'NOT' in terms:
        return []
    if any(term in {'OR', '|', '||'} and len(set(limited[max(0, i - 1):i] + limited[i + 1:i + 2])) > 1
           for i, term in enumerate(terms)):
        return []  # Another alternative has no limit.
    sites = []
    for term in (term for term, limit in zip(terms, limited) if limit):
        site = search_site(term)
        if site is None or not (host := _host(site.hostname)):
            return []
        prefix = site.path.rstrip('*').rstrip('/')
        if '*' in prefix:
            return []
        sites.append((host, _path(prefix)))
    return sites


def on_requested_site(url, sites):
    try:
        destination = urlsplit(url)
        name, path = _host(destination.hostname), _path(destination.path)
    except (ValueError, TypeError, AttributeError):
        return False
    return bool(name) and any((name == host or name.endswith('.' + host)) and path.startswith(prefix)
                              for host, prefix in sites)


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


@lru_cache(maxsize=1)
def passage_analyzer():
    import tantivy

    return tantivy.TextAnalyzerBuilder(tantivy.Tokenizer.simple()).filter(tantivy.Filter.lowercase()).build()


@lru_cache(maxsize=1)
def _word_analyzer():
    import tantivy

    return tantivy.TextAnalyzerBuilder(tantivy.Tokenizer.regex(r"[\p{L}\p{N}]+")).filter(tantivy.Filter.lowercase()).build()


class PassageIndex:
    """One in-memory Tantivy snapshot. Hits identify input positions, never new evidence."""

    def __init__(self, passages, *, metadata=None):
        import tantivy

        self.analyzer = passage_analyzer()
        self.index = tantivy.Index(tantivy.SchemaBuilder().add_text_field("body", tokenizer_name="native")
                                   .add_unsigned_field("row", stored=True).build())
        self.index.register_tokenizer("native", self.analyzer)
        self.index.config_reader("Manual")
        writer = self.index.writer(num_threads=1)
        self.size = 0
        for row, text in enumerate(passages):
            doc = tantivy.Document()
            doc.add_unsigned("row", row)
            doc.add_text("body", normalize("NFKC", text).casefold())
            writer.add_document(doc)
            self.size += 1
        if metadata is not None:
            saved = tuple(metadata)
            if len(saved) != self.size:
                raise ValueError("Passage metadata count must match indexed passages")
            self.metadata = saved
        else:
            self.metadata = None
        writer.commit()
        self.index.reload()
        self.searcher = self.index.searcher()

    def search_metadata(self, query, limit=None):
        """Return (metadata, score) pairs when caller provenance was supplied."""
        if self.metadata is None:
            raise ValueError("PassageIndex has no provenance metadata")
        return [(self.metadata[row], score) for row, score in self.search(query, limit=limit).items()]

    def search(self, query, limit=None):
        if not self.size:
            return {}
        if isinstance(query, str):
            query = self.index.parse_query(query, ["body"])
        hits = self.searcher.search(query, limit=limit or self.size).hits
        from nullion.research_budget import current_budget

        if budget := current_budget():
            with budget.lock:
                budget.tantivy_queries += 1
        return {self.searcher.doc(address)["row"][0]: score for score, address in hits}

    def scores(self, text, *, phrase=False):
        """Build typed queries. Untrusted page text cannot introduce query operators."""
        import tantivy

        words = self.analyzer.analyze(normalize("NFKC", text).casefold())
        if not words:
            return {}
        if phrase and len(words) > 1:
            return self.search(tantivy.Query.phrase_query(self.index.schema, "body", words))
        return self.search(tantivy.Query.boolean_query([
            (tantivy.Occur.Should, tantivy.Query.term_query(self.index.schema, "body", term))
            for term in dict.fromkeys(words)]))


def inspection_passages(windows, focus_terms, diagnostics=None):
    """Rank every inspected paragraph once per batch, scoped to its exact source window."""
    texts = {i: w["content"] for i, w in enumerate(windows)
             if w.get("encoding") == "text" and w.get("evidence_blocks")
             and (focus_terms or w.get("matched_literal"))}
    literals = {i: w["matched_literal"] for i, w in enumerate(windows) if w.get("matched_literal")}
    return ranked_passages(texts, focus_terms, (), literals=literals, diagnostics=diagnostics)


def ranked_passages(texts, focus_terms, subjects, *, literals=None, diagnostics=None):
    """Prioritize a passage per pending subject within each native source. Never assign proof."""
    from collections import defaultdict
    from nullion.plugins.browser_plugin.browser_research import passage_spans

    inspection = literals is not None
    literals = literals or {}
    spans = [(i, a, b) for i, text in texts.items() for a, b in passage_spans(text)]
    if not spans:
        return {}
    try:
        index = PassageIndex(texts[i][a:b] for i, a, b in spans)
        focus = index.scores(" ".join(sorted(focus_terms)))
        phrases = {term: index.scores(term, phrase=True)
                   for term in set(literals.values()).union(subjects) if term}
        # Only use lexical near matches for local passage retrieval. Literal
        # inspections and the downstream citation binder still require proof.
        fields = subjects if isinstance(subjects, dict) else {}
        field_scores = {label: index.scores(label) for label in
                        {value for labels in fields.values() for value in labels}}
        if not inspection:
            for name in fields:
                if not phrases.get(name):
                    scores = index.scores(name)
                    if scores:
                        best = max(scores.values())
                        phrases[name] = {i: score for i, score in scores.items() if score == best}
    except (ImportError, OSError, RuntimeError, ValueError):
        # Ranking is optional. The caller still has the original bounded windows.
        if diagnostics is not None:
            diagnostics["tantivy_unavailable"] = True
        if inspection:
            return {}
        # Fall back to a native paragraph when the index cannot be built.
        first = {}
        for i, a, b in spans:
            first.setdefault(i, [(a, b)])
        return first
    hits = defaultdict(list)
    for subject in subjects:
        for row in phrases.get(subject, ()):
            hits[row].append(subject)
    ranked = defaultdict(list)
    for row, (i, a, b) in enumerate(spans):
        term = literals.get(i)
        if term:
            if term.casefold() not in texts[i][a:b].casefold():
                continue
        elif row not in hits and not (inspection and row in focus):
            continue
        ranked[i].append((row, a, b))
    if diagnostics is not None:
        diagnostics["tantivy_passages"] = len(spans)
        diagnostics["tantivy_ranked_windows"] = len(ranked)
    result = {}
    for i, rows in ranked.items():
        matches = phrases.get(literals.get(i), {})
        rows.sort(
            key=lambda hit: (
                hit[0] in matches,
                max((phrases.get(subject, {}).get(hit[0], 0) for subject in hits.get(hit[0], ())), default=0),
                focus.get(hit[0], 0),
                matches.get(hit[0], 0),
            ),
            reverse=True,
        )
        # Round-robin over subjects, then over their outstanding fields.
        # Repeated navigation text must not crowd out the next record.
        by_subject = defaultdict(list)
        for row, a, b in rows:
            for subject in hits.get(row, ()):
                by_subject[subject].append((row, a, b))
        from more_itertools import roundrobin
        queues = []
        for subject, group in by_subject.items():
            subject_scores = phrases.get(subject, {})
            ordered = sorted(
                group,
                key=lambda hit: (subject_scores.get(hit[0], 0), focus.get(hit[0], 0)),
                reverse=True,
            )
            winners = []
            for label in sorted(fields.get(subject, ())):
                scores = field_scores[label]
                best = max(ordered, key=lambda hit: scores.get(hit[0], 0))
                if best[0] in scores:
                    winners.append(best)
            queues.append(winners or ordered[:1])
        result[i] = list(unique_everseen((a, b) for _, a, b in (*roundrobin(*queues), *rows)))
    return result


def research_text_scores(texts, query):
    """Return scores in native order. Keep all candidates eligible when ranking fails."""
    if not texts or not query:
        return None
    try:
        hits = PassageIndex(texts).scores(query)
    except (ImportError, OSError, RuntimeError, ValueError):
        return None
    import numpy as np

    return np.fromiter((hits.get(i, 0.) for i in range(len(texts))), dtype=np.float32)


def rank_list_records(document, records, query):
    """Put the rows of a page's list with the words of the request first, such as a label that calls an item new.

    Each line is scored against all lines of the page, so a label repeated all over it counts little.
    Ties keep the page's order. This orders what to show or open, and never proves anything.
    """
    text = document['text']
    if not isinstance(query, str):
        query = ' '.join(sorted(query or ()))
    every = [line for line in text.split('\n') if line.strip()]
    scores = research_text_scores(every, query)
    if scores is None:
        return tuple(records)
    values = dict(zip(every, map(float, scores)))
    return tuple(sorted(records, key=lambda row: -sum(
        values.get(line, 0) for line in text[row[0]:row[1]].split('\n'))))


def in_date_order(rows, order, *, today, when):
    """Newest first or soonest first, from each row's (year, month, day). What has not happened yet is not new.

    A year alone does not say that this year's item is over, so it stays ahead of the past.
    """
    now, this_year = (today.year, today.month, today.day), (today.year, 0, 0)
    if order == 'newest_first':
        def key(row):
            day = when(row)
            return day > now, tuple(day) if day > now else tuple(-part for part in day)
    else:
        def key(row):
            day = when(row)
            return (0, tuple(day)) if day >= now else (1, ()) if day == this_year else (2, tuple(-part for part in day))
    return sorted(rows, key=key)


def character_pairs(text):
    """Chinese and Japanese put no spaces between words, so their characters are compared in pairs."""
    return re.sub(r'[\u3040-\u30ff\u3400-\u9fff\uf900-\ufaff]{2,}',
                  lambda run: f" {' '.join(map(''.join, zip(run[0], run[0][1:])))} ", text)


def word_beginnings(text):
    """Each word and its beginning, so that "trees" also finds "tree". It needs no word list of any language."""
    return re.sub(r'\w{5,}', lambda word: f'{word[0]} {word[0][:4]}', character_pairs(text))


def rank_evidence(texts, query, *, matches_only=False):
    """Preserve capture order for ties and retain nonmatches for ordinary previews."""
    if not isinstance(query, str):
        query = ' '.join(sorted(query)) if query else ''
    positions = range(len(texts))
    scores = research_text_scores(texts, query) if len(texts) > 1 or matches_only else None
    if scores is None:
        return [] if matches_only else list(positions)
    if matches_only:
        positions = (i for i in positions if scores[i] > 0)
    return sorted(positions, key=scores.__getitem__, reverse=True)


def diverse_passage_indices(texts, query, limit):
    """Allocate a crowded view to relevant, complementary excerpts. Never merge records."""
    import numpy as np
    from langchain_core.vectorstores.utils import maximal_marginal_relevance

    analyzer = _word_analyzer()
    vocab = {}
    token_ids = []
    for text in (query, *texts):
        ids = [vocab.setdefault(term, len(vocab)) for term in analyzer.analyze(normalize('NFKC', text).casefold())]
        token_ids.append(ids)
    # Only local term counts. These vectors are never used as evidence IDs.
    if not token_ids[0] or not any(token_ids[1:]):
        return range(limit)
    vectors = np.array([np.bincount(ids, minlength=len(vocab)) for ids in token_ids], dtype=np.float32)
    return maximal_marginal_relevance(vectors[0], vectors[1:], k=limit)


def required_publishers(plans):
    from nullion.evidence_alignment import title_key

    labels = [field.get("label") for plan in plans for field in plan.get("fields", ())
              if field.get("required", True) and field.get("kind") == "source_link"
              and field.get("link_authority") == "publisher" and field.get("label")]
    return {token for label in labels for token in title_key(label).split()}


def requested_publisher_leads(candidates, plans, query):
    """Find the first lead per requested publisher without changing search rank."""
    from nullion.evidence_alignment import publisher_domain_matches, title_key

    names = required_publishers(plans)
    names.intersection_update(title_key(query).split())
    for url in candidates:
        if not names:
            break
        if publisher := next((name for name in names if publisher_domain_matches(url, name)), None):
            names.remove(publisher)
            yield url


def rank_listing_links(rows, query, windows, *, publishers=(), observed_titles=(), requirements=None):
    """Use one local index for unranked links. Date hints never verify a record."""
    if not rows or (len(rows) < 2 and not requirements) or not (query or windows or publishers):
        return rows
    days = {window["start"] for window in windows if window.get("start") and window["start"] == window.get("end")}
    starts = [{stamp["value"][:10] for stamp in row.get("timestamps", ())
               if stamp.get("property") == "startDate" and stamp.get("value")} for row in rows]
    try:
        index = PassageIndex(" ".join((row.get("title") or "", row.get("snippet") or "",
                                       urlsplit(row["url"]).path if days else "")) for row in rows)
        scores = index.scores(query)
        dated = {i for day in days for i in index.scores(day, phrase=True)}
    except (ImportError, OSError, RuntimeError, ValueError):
        return rows
    from nullion.evidence_alignment import matches_page_title, publisher_domain_matches

    def priority(i):
        row = rows[i]
        publisher = any(publisher_domain_matches(row["url"], name) for name in publishers)
        # A title also seen on another read is a navigation lead only.
        name = row.get("record_title") or row.get("title")
        corroborated = publisher and name and any(matches_page_title(name, title) for title in observed_titles)
        record = bool(row.get("record_title") or corroborated)
        # A card's own start takes precedence over a date in its URL or snippet.
        day_hint = 2 * bool(days & starts[i]) if starts[i] else int(i in dated)
        return day_hint, record, bool(corroborated), publisher, scores.get(i, 0)

    order = sorted(range(len(rows)), key=priority, reverse=True)
    ranked = [rows[i] for i in order]
    if not requirements:
        return ranked
    # Use the same snapshot for every field. These are leads, never evidence.
    try:
        matches = {key: index.scores(field["label"]) for key, field in requirements.items()
                   if field.get("label")}
    except (ImportError, OSError, RuntimeError, ValueError):
        matches = {}
    names = {key: required_publishers([{"fields": [field]}]) for key, field in requirements.items()}
    for pos, i in enumerate(order):
        hints = {key: (any(publisher_domain_matches(rows[i]["url"], name) for name in names[key]),
                           matches.get(key, {}).get(i, 0)) for key in requirements}
        ranked[pos] = dict(rows[i], field_hints=hints)
    return ranked


def public_subject(query, request, fields):
    """Rank public subject terms, keeping the original query as a separate lead."""
    from nullion.llama_research import native_sentence_spans

    labels = [field.get("label") for field in fields if (field.get("qualifies_item") or field.get("presentation") == "item_identity") and field.get("label")]
    sentences = [text for _, text in native_sentence_spans(request)] if labels else []
    if len(sentences) > 1:
        try:
            index = PassageIndex(sentences)
            focus = set()
            for label in labels:
                if scores := index.scores(label):
                    focus.update(index.analyzer.analyze(sentences[max(scores, key=scores.get)]))
            # Retrieval may only narrow terms admitted by the public plan.
            query = " ".join(term for term in query.split() if term in focus) or query
        except (ImportError, OSError, RuntimeError, ValueError):
            pass
    return query


def public_search_queries(query, request, fields):
    """Separate independent publisher needs using only approved public terms."""
    subject = public_subject(query, request, fields)
    yield query
    admitted = set(query.split())
    for field in fields:
        if (field.get("kind") == "source_link" and field.get("link_authority") == "publisher"
                and field.get("required", True) and field.get("label")):
            try:
                label = passage_analyzer().analyze(field["label"])
            except (ImportError, OSError, RuntimeError, ValueError):
                break
            extra = [term for term in label if term in admitted and term not in subject.split()]
            yield " ".join([subject, *extra])
    if any(field.get("order_by_date") == "newest_first" for field in fields):
        yield f"{subject} {date.today():%Y-%m}"


def dated_search_query(query: str, window: dict[str, str]) -> str:
    """Add the typed calendar date while preserving the provider query verbatim."""
    if window["start"] != window["end"]:
        return query
    day = date.fromisoformat(window["start"]).isoformat()
    return query if day in query.split() else f"{query} {day}"
