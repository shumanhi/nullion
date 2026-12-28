"""What was read in full, for a while, in memory only.

A saved answer holds a short piece of each source. Whoever saved it can put the whole source here and take it back later
under the same key. How long it stays depends on its kind (`time_to_keep`). Nothing is written to disk, a restart empties
it, and a full memory lets go of what was used longest ago. A caller must be ready to find nothing.
"""

from __future__ import annotations

from copy import deepcopy
import json
import threading

from cachetools import TLRUCache

MINUTE, HOUR = 60, 60 * 60
PRICED, NEWS, PAGE, PDF = 10 * MINUTE, 30 * MINUTE, 6 * HOUR, 72 * HOUR
MAX_CHARS = 16_000_000
# One source may take this much, so that a single huge one can't push out all others.
MAX_SOURCE_CHARS = MAX_CHARS // 8


def time_to_keep(output: dict) -> int:
    """How long the pages of one read stay true enough, in seconds. The shortest time of its pages counts.

    Only the page's own data and the file type decide, never words in the text. A price or a timetable that only the
    text shows is therefore an ordinary page.
    """
    from nullion.plugins.browser_plugin.page_metadata import PUBLICATION_DATE_LABEL

    def one(page):
        if page.get("pdf_pages"):
            return PDF
        labels = {row.get("label") for row in page.get("structured_metadata") or () if isinstance(row, dict)}
        return PRICED if labels & {"Price", "Availability"} else NEWS if PUBLICATION_DATE_LABEL in labels else PAGE

    return min((one(page) for key in ("documents", "details") for page in output.get(key) or () if isinstance(page, dict)),
               default=PAGE)


class KeptReads:
    """Sources by owner and key. An owner never gets the source of another one."""

    def __init__(self, *, max_chars=MAX_CHARS, max_source_chars=MAX_SOURCE_CHARS, **clock):
        self._rows = TLRUCache(max_chars, ttu=lambda _, row, now: now + row[2], getsizeof=lambda row: row[1], **clock)
        self._max_source_chars, self._lock = max_source_chars, threading.Lock()

    def keep(self, owner: str, key, source: dict, seconds: int) -> bool:
        size = len(json.dumps(source, ensure_ascii=False, default=str))
        if not owner or size > self._max_source_chars:
            return False
        with self._lock:
            self._rows[(owner, key)] = (deepcopy(source), size, seconds)
        return True

    def find(self, owner: str, key) -> dict | None:
        with self._lock:
            row = self._rows.get((owner, key))
        return deepcopy(row[0]) if row else None


kept_reads = KeptReads()
