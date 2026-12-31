"""IDs that only Nullion itself uses. A person never gets to see one."""

from __future__ import annotations

import re
from collections.abc import Iterable
from urllib.parse import urlsplit

_HEX = r"[0-9a-f]"
_UUID = rf"{_HEX}{{8}}(?:-{_HEX}{{4}}){{3}}-{_HEX}{{12}}"
# Requests and steps carry these names. Nothing else is written like this.
_OWN = rf"approval-resume:{_UUID}|turn-(?:[a-z]+-)?{_HEX}{{12,32}}|orchestrator-{_HEX}{{32}}"
# The form of a source ID (`request_sources.source_id`). An ordinary word can have it too, so the sources decide.
_SOURCE = r"[A-Z][a-z2-7]{6}"
_ID = re.compile(rf"(?<![\w/=:.#?&-])(?:{_OWN}|{_SOURCE})(?![\w/=-])")


def without_internal_ids(reply: str, results: Iterable, user_message: str | None = None) -> str:
    """The reply without IDs of Nullion's own steps and sources. One that the user wrote stays."""
    found = set(_ID.findall(reply))
    if short := {name for name in found if re.fullmatch(_SOURCE, name)}:
        from nullion.request_sources import request_sources

        found -= short - {source.id for source in request_sources(results)}
    found -= {name for name in found if name in str(user_message or "")}
    if not found:
        return reply
    one = rf"`?(?:{'|'.join(map(re.escape, sorted(found, key=len, reverse=True)))})`?"
    # A link keeps its address, under the name of its site.
    reply = re.sub(rf"\[{one}\]\((https?://[^\s)]+)\)", lambda link: f"[{urlsplit(link[1]).hostname}]({link[1]})", reply)
    several = rf"{one}(?:\s*[,;、，]\s*{one})*"
    reply = re.sub(rf"[ \t]*(?:\({several}\)|\[{several}\](?!\()|（{several}）)", "", reply)
    return re.sub(rf"[ \t]*(?<![\w/=:.#?&-]){several}(?![\w/=-])", "", reply)
