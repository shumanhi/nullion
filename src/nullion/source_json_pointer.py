"""Resolve RFC 6901 paths inside captured JSON values."""

from collections.abc import Mapping

from jsonpointer import JsonPointer, JsonPointerException


def walk_source_pointer(value, pointer: str):
    """Yield each resolved JSON member so diagnostics share the reader's exact path."""
    try:
        for part in JsonPointer(pointer).parts:
            if not isinstance(value, (Mapping, list)) or isinstance(value, list) and part == "-":
                raise ValueError("An exact output field is required")
            value = value[JsonPointer.get_part(value, part)]
            yield part, value
    except JsonPointerException:
        raise ValueError("An exact output field is required") from None


def resolve_source_pointer(value, pointer: str):
    """Resolve recorded members and keep missing fields distinct from invalid paths."""
    for _, member in walk_source_pointer(value, pointer):
        value = member
    return value
