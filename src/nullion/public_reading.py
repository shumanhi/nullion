"""Which part of a plan is public reading.

Two questions look alike and must not share one check:

- `reads_public_pages`: public pages are one part of the plan. This is enough to start, follow and back up its reads.
- `only_reads_public_pages`: nothing else is. Only then may research own the turn: end it, choose its tools,
  record it, or treat everything found as public evidence. A weather lookup, a reminder, a file or an account
  read beside the pages still needs its own step and its own tools.
"""
from collections.abc import Mapping

_CAPABILITY_ALIASES = {
    "browser": "web",
    "browser_tools": "web",
    "browser_interaction": "web",
}


def normalize_capability(value: object) -> str:
    capability = str(value or "").strip().lower()
    return _CAPABILITY_ALIASES.get(capability, capability)


def _capabilities(scope: Mapping) -> set[str]:
    values = scope.get("capabilities")
    return {normalize_capability(value) for value in values if isinstance(value, str)} if isinstance(
        values, (list, tuple, set, frozenset)) else set()


def reads_public_pages(scope: Mapping) -> bool:
    return "web" in _capabilities(scope)


def only_reads_public_pages(scope: Mapping) -> bool:
    return _capabilities(scope) == {"web"}
