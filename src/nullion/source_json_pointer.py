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


def captured_pointer(output, pointer):
    """Return the path inside a captured output.

    A program sees a tool result with its content under `output`, so models also put that
    step in front of a path into the content. It is dropped only when the content has no
    field of that name and the rest of the path exists.
    """
    if (not isinstance(pointer, str) or pointer != "/output" and not pointer.startswith("/output/")
            or isinstance(output, Mapping) and "output" in output):
        return pointer
    inner = pointer.removeprefix("/output")
    try:
        resolve_source_pointer(output, inner)
    except (IndexError, KeyError, ValueError):
        return pointer
    return inner
