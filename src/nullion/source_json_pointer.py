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


def missing_field_message(output, pointer: str) -> str:
    """Name the part of a path that does not exist and what stands there instead. No values are repeated."""
    reached, value = "", output
    try:
        for part, value in walk_source_pointer(output, pointer):
            reached += "/" + part.replace("~", "~0").replace("/", "~1")
    except (IndexError, KeyError, ValueError):
        pass
    if isinstance(value, Mapping):
        there = "fields: " + ", ".join(str(key)[:60] for key in list(value)[:24]) if value else "no fields"
    elif isinstance(value, list):
        there = f"entries 0 to {len(value) - 1}" if value else "an empty list"
    else:
        there = "a plain value without fields"
    return f"The result has no {pointer}. {reached or 'Its top level'} has {there}"


def captured_pointer(output, pointer):
    """Return the path inside a captured output.

    A program sees a tool result with its content under `output`, and a message carries it
    under `content`, so models also put that step in front of a path into the content. It is
    dropped only when the content has no field of that name and the rest of the path exists.
    """
    if not isinstance(pointer, str):
        return pointer
    for step in ("output", "content"):
        if pointer != f"/{step}" and not pointer.startswith(f"/{step}/"):
            continue
        if isinstance(output, Mapping) and step in output:
            return pointer
        inner = pointer.removeprefix(f"/{step}")
        try:
            resolve_source_pointer(output, inner)
        except (IndexError, KeyError, ValueError):
            return pointer
        return inner
    return pointer
