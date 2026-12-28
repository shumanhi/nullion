"""The full-text index behind the old-chat search, kept in memory between searches.

Building it was most of the time of a search, although hardly any turn changes between two of
them. Each search hands over every turn it may read. Only rows whose content changed are added
or removed first, so a deleted, reset or edited turn can never be found by its old text.
"""
from __future__ import annotations

from collections import Counter, OrderedDict
from collections.abc import Iterable
from contextlib import contextmanager
from datetime import date
from hashlib import blake2b
import re
import sqlite3
import threading
from typing import NamedTuple

from nullion.recall_text import has_uncased_letters, normalize_search_text, search_tokens

_MIN_SEARCH_TOKEN_CHARS = 2
_MAX_KEPT_INDEXES = 4
_ISO_DATE = re.compile(r"(?<![0-9])[0-9]{4}-[0-9]{2}-[0-9]{2}(?![0-9])")
_TEXT_COLUMNS = "{request reply artifacts terms}"


class HistoryRow(NamedTuple):
    request: str
    reply: str
    artifacts: str
    refs: str
    structured: bool
    recalled: bool


def history_tokens(value: object) -> tuple[str, ...]:
    return tuple(token for token in search_tokens(value)
                 if len(token) >= _MIN_SEARCH_TOKEN_CHARS or has_uncased_letters(token))


def history_dates(text: str) -> set[date]:
    dates = set()
    for value in _ISO_DATE.findall(text):
        try:
            dates.add(date.fromisoformat(value))
        except ValueError:
            continue
    return dates


def _expression(tokens: Iterable[str], separator: str = " OR ") -> str:
    return separator.join('"' + token.replace('"', '""') + '"' for token in tokens)


def _day_tokens(dates: set[date]) -> list[str]:
    return [day.strftime("d%Y%m%d") for day in sorted(dates)]


class HistoryIndex:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._db = sqlite3.connect(":memory:", check_same_thread=False)
        self._db.execute(
            "CREATE VIRTUAL TABLE history_search USING fts5("
            "request, reply, artifacts, refs, terms, dates, structured UNINDEXED, recalled UNINDEXED,"
            "tokenize='unicode61 remove_diacritics 2')")
        self._db.create_function("normalize_history_text", 1, normalize_search_text, deterministic=True)
        self._rowids: dict[bytes, int] = {}
        self._literals = False
        self._last_rowid = 0
        self._positions: dict[int, int] = {}

    def close(self) -> None:
        self._db.close()

    def update(self, rows: Iterable[HistoryRow]) -> None:
        """Make the index hold exactly these rows, and remember the position of each."""
        seen: Counter[bytes] = Counter()
        current: dict[bytes, int] = {}
        added: list[tuple[int, HistoryRow]] = []
        positions: dict[int, int] = {}
        last = self._last_rowid
        for position, row in enumerate(rows):
            digest = blake2b(repr(tuple(row)).encode("utf-8", "surrogatepass"), digest_size=16).digest()
            seen[digest] += 1
            # The same turn can be saved twice. Each copy keeps its own row.
            key = digest + seen[digest].to_bytes(4, "big")
            rowid = self._rowids.get(key)
            if rowid is None:
                last += 1
                rowid = last
                added.append((rowid, row))
            current[key] = rowid
            positions[rowid] = position
        removed = [(rowid,) for key, rowid in self._rowids.items() if key not in current]
        with self._db:
            tables = ("history_search", "history_literals") if self._literals else ("history_search",)
            for table in tables:
                self._db.executemany(f"DELETE FROM {table} WHERE rowid = ?", removed)
            self._db.executemany(
                "INSERT INTO history_search(rowid, request, reply, artifacts, refs, terms, dates, structured, recalled) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ((rowid, row.request, row.reply, row.artifacts, row.refs,
                  " ".join(history_tokens(" ".join((row.request, row.reply, row.artifacts)))),
                  " ".join(_day_tokens(history_dates(row.request + "\n" + row.reply))),
                  row.structured, row.recalled) for rowid, row in added))
            if self._literals and added:
                self._add_literals(added[0][0])
        self._rowids, self._positions, self._last_rowid = current, positions, last

    def _add_literals(self, first_rowid: int) -> None:
        self._db.execute(
            "INSERT INTO history_literals(rowid, body) "
            "SELECT rowid, normalize_history_text(request || char(10) || reply || char(10) || artifacts) "
            "FROM history_search WHERE rowid >= ?", (first_rowid,))

    def search(self, query: str, *, structured_limit: int) -> tuple[list[tuple], list[tuple]]:
        """Return (direct, structured) matches as (score, position, excerpt), best first."""
        # Normalize identifiers and preserve existing uncased-script segmentation
        # for retrieval. The original fields supply excerpts and exact-turn reads.
        query = normalize_search_text(query)
        dates = history_dates(query)
        terms = history_tokens(_ISO_DATE.sub(" ", query) if dates else query)[:64]
        date_filter = _expression(_day_tokens(dates))
        subject_filter = _expression(terms)
        if not self._positions or not subject_filter and not date_filter:
            return [], []
        subject_match = f"{_TEXT_COLUMNS} : ({subject_filter})" if subject_filter else f"dates : ({date_filter})"
        exact_dates = set()
        if date_filter and terms:
            full_subject = _expression(terms, separator=" AND ")
            dated_subject = f"{_TEXT_COLUMNS} : ({full_subject}) AND dates : ({date_filter})"
            exact_dates = {rowid for rowid, in self._db.execute(
                "SELECT rowid FROM history_search WHERE history_search MATCH ?", (dated_subject,))}
        direct = self._db.execute(
            "SELECT rowid, bm25(history_search, 3, 1, 4, 0, 1, 0), recalled,"
            "snippet(history_search, 1, '', '', ' … ', 36) "
            "FROM history_search WHERE history_search MATCH ?", (subject_match,)).fetchall()
        # FTS5's trigram tokenizer also locates a literal identifier inside a
        # script run, e.g. 317 in 受付番号317. Main ranking remains Unicode BM25.
        if len(terms) == 1 and len(terms[0]) >= 3 and query.strip() == terms[0]:
            if not self._literals:
                with self._db:
                    self._db.execute("CREATE VIRTUAL TABLE history_literals USING fts5(body, tokenize='trigram')")
                    self._add_literals(0)
                self._literals = True
            seen = {row[0] for row in direct}
            direct.extend((rowid, score, recalled, None) for rowid, score, recalled in self._db.execute(
                "SELECT history_literals.rowid, bm25(history_literals), history_search.recalled "
                "FROM history_literals JOIN history_search ON history_search.rowid = history_literals.rowid "
                "WHERE history_literals MATCH ?", (subject_filter,)) if rowid not in seen)
        structured = []
        if structured_limit:
            structured_query = f"({subject_match}) OR refs : ({subject_filter})" if terms else subject_match
            structured = self._db.execute(
                "SELECT rowid, bm25(history_search, 3, 1, 4, 6, 1, 0), recalled, NULL "
                "FROM history_search WHERE history_search MATCH ? AND structured = 1", (structured_query,)).fetchall()

        def ranked(rows):
            # Keep relevance comparable for the existing positive integer score
            # contract. An exact date within the full topic takes precedence.
            rows = [(row[0] not in exact_dates, row[1] / (4 if row[2] else 1), -self._positions[row[0]], row[3])
                    for row in rows]
            rows.sort(key=lambda row: row[:3])
            return [(max(2, round(-rank * 1000)), -position, excerpt) for _, rank, position, excerpt in rows]

        return ranked(direct), ranked(structured)[:structured_limit]


_kept: OrderedDict[object, HistoryIndex] = OrderedDict()
_kept_lock = threading.Lock()


def forget_history_indexes() -> None:
    """Drop every kept index, so the text of a deleted chat does not stay in memory."""
    with _kept_lock:
        _kept.clear()


@contextmanager
def history_index(key: object | None):
    """The kept index for this key, for one search at a time. Without a key it is made for this search only."""
    if key is None:
        index = HistoryIndex()
        try:
            yield index
        finally:
            index.close()
        return
    with _kept_lock:
        index = _kept.setdefault(key, None) or HistoryIndex()
        _kept[key] = index
        _kept.move_to_end(key)
        while len(_kept) > _MAX_KEPT_INDEXES:
            _kept.popitem(last=False)  # A search still using it finishes; then it is freed.
    with index.lock:
        try:
            yield index
        except sqlite3.Error:
            with _kept_lock:
                if _kept.get(key) is index:
                    del _kept[key]
            raise
