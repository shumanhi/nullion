"""Full-text discovery of workspace-scoped scheduled tasks."""

from contextlib import closing
import logging
import re
import sqlite3

logger = logging.getLogger(__name__)
_MAX_CHOICES = 10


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
