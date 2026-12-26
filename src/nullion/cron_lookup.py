"""Full-text discovery of workspace-scoped scheduled tasks."""

from contextlib import closing
from difflib import SequenceMatcher
import logging
import re
import sqlite3
import unicodedata

logger = logging.getLogger(__name__)
_MAX_CHOICES = 10


def _words(text):
    """Words in any script, without accents, case or punctuation."""
    plain = "".join(char for char in unicodedata.normalize("NFKD", str(text or "").casefold())
                    if not "\u0300" <= char <= "\u036f")
    plain = unicodedata.normalize("NFC", plain)
    return list(dict.fromkeys("".join(
        char if char.isalnum() or unicodedata.category(char).startswith("M") else " " for char in plain).split()))


def _starts(word, term):
    return word == term or (len(term) >= 3 and word.startswith(term))


def _resembles(word, term):
    return _starts(word, term) or (
        min(len(word), len(term)) >= 5 and SequenceMatcher(None, word, term, autojunk=False).ratio() >= 0.85)


def only_named_cron(reference, jobs):
    """The one job whose name has every word of the reference. None when no job or several have them."""
    terms = _words(reference[:512])[:24]
    fits = [job for job in jobs if terms and all(
        any(_starts(word, term) for word in _words(job.name)) for term in terms)]
    return fits[0] if len(fits) == 1 else None


def loosely_named_crons(reference, jobs):
    """Jobs that share the most words with the reference. Names count before instructions.

    One shared word is enough only when it is the whole reference; otherwise at least two and half of
    them. A single letter or a number tells similar jobs apart ("Test A", "Test B"), so it must fit.
    """
    terms = _words(reference[:512])[:24]
    for text in (lambda job: job.name, lambda job: f"{job.name} {job.task}"):
        found = []
        for job in jobs:
            words = _words(text(job))
            missing = [term for term in terms if not any(_resembles(word, term) for word in words)]
            if not any(len(term) == 1 or any(char.isdigit() for char in term) for term in missing):
                found.append((len(terms) - len(missing), job))
        best = max((count for count, _ in found), default=0)
        if best and (best == len(terms) or best >= 2 and best * 2 >= len(terms)):
            return [job for count, job in found if count == best]
    return []


def closest_cron_names(reference, jobs, limit=5):
    """Names to show when no job fits. They are never a match."""
    def pairs(text):
        joined = " ".join(_words(text))
        return {joined[at:at + 2] for at in range(max(1, len(joined) - 1))}

    wanted = pairs(reference[:512])
    ranked = sorted(jobs, key=lambda job: -len(wanted & pairs(job.name)) / (len(wanted | pairs(job.name)) or 1))
    return [job.name for job in ranked[:limit]]


def search_cron_names(reference, jobs):
    """Rank candidates for display. Only a saved ID or exact name can start a run."""
    if not jobs:
        return []
    terms = re.findall(r"[^\W_]+", reference[:512])[:24]
    query = " OR ".join(f'"{term}"*' for term in dict.fromkeys(terms))
    if query:
        try:
            with closing(sqlite3.connect(":memory:")) as index:
                index.execute("CREATE VIRTUAL TABLE cron_names USING fts5(name, task, tokenize='unicode61 remove_diacritics 2')")
                index.executemany("INSERT INTO cron_names(rowid, name, task) VALUES (?, ?, ?)",
                                  ((row, job.name, job.task) for row, job in enumerate(jobs, start=1)))
                matches = index.execute(
                    "SELECT rowid FROM cron_names WHERE cron_names MATCH ? "
                    "ORDER BY bm25(cron_names, 5, 1), rowid LIMIT ?", (query, _MAX_CHOICES),
                ).fetchall()
            if matches:
                return [jobs[rowid - 1] for rowid, in matches]
        except sqlite3.OperationalError:
            logger.debug("Cron full-text search unavailable", exc_info=True)
    return jobs[:_MAX_CHOICES]


def only_target(items, id_key, kind, actions):
    """Typed evidence that a list holds exactly one item a change can apply to."""
    if len(items) != 1:
        return {}
    return {"only_target": {"id": items[0][id_key], "kind": kind, "note":
        f"This list holds only {kind}s. If the message, or what it refers to, is about a {kind}, this is the only one a "
        f"request to {actions} can mean: use its id without asking which one, and name it in the answer. If the user "
        f"names or describes a different one, this is not the target. If nothing shows that a {kind} is meant, check the "
        "other kinds (live trackers, scheduled jobs, reminders) first, and ask if more than one item fits. "
        "Approval rules still apply."}}
