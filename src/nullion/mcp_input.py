"""What a person sees of the input of a connection's tool before they allow it.

Everything here comes from the model or the service. Values are quoted and stay on one line, so none can look like
another field or like words of Nullion.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping

from nullion.redaction import redact_text

_FIELDS_SHOWN, _VALUE_SHOWN, _NAME_SHOWN, _OTHER_NAMES_SHOWN = 8, 80, 40, 600
_WORDS = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")
_SECRET_WORDS = frozenset({
    "pwd", "passphrase", "passcode", "otp", "jwt", "bearer", "authorization", "cookie", "credential", "credentials",
    "apikey", "accesskey", "privatekey", "secretkey"})
_SECRET_ENDINGS = ("token", "secret", "password", "passwd")  # Also when written as one word, such as dbpassword.
# A "key" alone also names a column, a shortcut or a place in a list.
_SECRET_KEYS = frozenset({"api", "access", "private", "secret", "signing", "encryption", "auth", "client", "service",
                          "account", "master", "license", "ssh"})


def plain_line(value: object) -> str:
    """Text from outside on one line, without signs that nobody can see."""
    return " ".join("".join(char if char.isprintable() else " " for char in str(value or "")).split())


def shorten_middle(text: str, limit: int = _NAME_SHOWN) -> str:
    """Both ends stay visible: two long names often differ only at the end."""
    if len(text) <= limit:
        return text
    end = (limit - 1) // 2
    return f"{text[:limit - 1 - end]}…{text[-end:]}"


def _one_line(text: str) -> str:
    return "".join(char if char.isprintable() else f"\\u{ord(char):04x}" for char in text)


def _json(value: object) -> str:
    return _one_line(json.dumps(value, ensure_ascii=False, default=str))


def _names_a_secret(name: str) -> bool:
    words = [word.lower() for word in _WORDS.findall(name)]
    return bool(words) and (words[-1] in _SECRET_WORDS or words[-1].endswith(_SECRET_ENDINGS)
                            or len(words) > 1 and words[-1] == "key" and words[-2] in _SECRET_KEYS)


class _Hidden(str):
    """Says that a value was left out, and why. It is no text of the input, so it has no quotes."""


def _masked(value: object, hide: bool = False) -> object:
    if hide and value != "" and isinstance(value, (str, int, float)) and not isinstance(value, bool):
        return _Hidden(f"hidden because of its name, {len(str(value)):,} characters")
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, Mapping):
        return {str(key): _masked(item, hide or _names_a_secret(str(key))) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_masked(item, hide) for item in value]
    return value


def _name(name: str) -> str:
    return shorten_middle(name if re.fullmatch(r"[\w.-]+", name) else _json(name))


def _value(value: object) -> str:
    if value is None:
        return "empty"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, _Hidden):
        return str(value)
    shown = _json(value)
    if len(shown) <= _VALUE_SHOWN:
        return shown
    first = shown[:_VALUE_SHOWN]
    if isinstance(value, str):
        return f"text, {len(value):,} characters, starts with {first}…"
    if isinstance(value, (Mapping, list)):
        kind = "group" if isinstance(value, Mapping) else "list"
        return f"{kind} of {len(value)}, {len(shown):,} characters, starts with {first}…"
    return f"number, {len(shown):,} digits, starts with {first}…"


def field_lines(arguments: object) -> list[str]:
    """One line for each field, and the names of the fields beyond the first ones."""
    fields = _masked(arguments) if isinstance(arguments, Mapping) else {}
    lines = [f"• {_name(name)}: {_value(value)}" for name, value in list(fields.items())[:_FIELDS_SHOWN]]
    if others := [_name(name) for name in list(fields)[_FIELDS_SHOWN:]]:
        shown = []
        for name in others:
            if sum(map(len, shown)) + len(name) > _OTHER_NAMES_SHOWN:
                break
            shown.append(name)
        missing = len(others) - len(shown)
        lines.append(f"• Also sent: {', '.join(shown)}" + (f" and {missing} more" if missing else ""))
    return lines


def full_input(store, approval) -> tuple[str, bool]:
    """The whole input with its keys masked, and whether it really is all of it.

    It comes from the paused request and counts only if it is exactly what the card asks about.
    """
    from nullion.connector_mcp import tool_input_digest

    context = getattr(approval, "context", None) or {}
    asked = str(context.get("target") or "").partition("#")[2]
    held = store.get_suspended_turn(approval.approval_id)
    for row in (getattr(held, "pending_tool_calls", None) or ()):
        given = row.get("arguments") if isinstance(row, Mapping) else None
        message = given.get("json") if isinstance(given, Mapping) else None
        params = message.get("params") if isinstance(message, Mapping) else None
        if asked and isinstance(params, Mapping) and tool_input_digest(params) == asked:
            whole = json.dumps(_masked(params.get("arguments") or {}), ensure_ascii=False, indent=2, default=str)
            return "\n".join(map(_one_line, whole.split("\n"))), True
    return "\n".join(context.get("mcp_fields") or ()), False


def full_input_text(store, approval) -> str:
    from nullion.approval_display import approval_display_from_request

    text, complete = full_input(store, approval)
    title = approval_display_from_request(approval).title
    note = "This is everything it sends, except keys and passwords." if complete else (
        "Nullion can't show the whole input here, only this part.")
    return f"{title}\n{note}\n\n{as_block(text or 'No input')}"


def as_block(text: str) -> str:
    """Chats show this exactly as written. A run of backquotes inside would end the block early."""
    return "```\n" + re.sub("`{3,}", lambda run: "\\u0060" * len(run[0]), text) + "\n```"
