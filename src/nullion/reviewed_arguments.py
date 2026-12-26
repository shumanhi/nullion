"""Bind an approval to the exact arguments, including the parts that it hides.

Approvals keep a masked copy of the arguments, so a password never appears on
a card. Two calls can look the same once masked. A salted fingerprint of the
real arguments tells them apart without saving the hidden text again.
"""

from __future__ import annotations

from collections.abc import Mapping
import hashlib
import hmac
import json
from typing import Any

from nullion.redaction import REDACTION, redact_value

FINGERPRINT_KEY = "arguments_fingerprint"
_POLICY_NETWORK_KEYS = ("network_mode", "approved_targets")


def requested_arguments(tool_name: str, arguments: Any) -> Any:
    """The arguments without the network setting that policy adds to terminal commands.

    Use this only to find which saved call an approval belongs to. The executor
    still compares the whole reviewed version, so a call whose network setting
    changed while it waited asks again instead of running.
    """
    if tool_name != "terminal_exec" or not isinstance(arguments, Mapping):
        return arguments
    return {key: value for key, value in arguments.items() if key not in _POLICY_NETWORK_KEYS}


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _hides_text(arguments: Any) -> bool:
    return REDACTION in _canonical(redact_value(arguments))


def _fingerprint(tool_name: str, arguments: Any, salt: str) -> str:
    # The network setting is never masked, so the visible copy already covers it.
    text = _canonical(requested_arguments(tool_name, arguments))
    return hmac.new(salt.encode("utf-8"), text.encode("utf-8", "surrogatepass"), hashlib.sha256).hexdigest()


def reviewed_arguments_context(tool_name: str, arguments: Mapping[str, Any] | None, *, salt: str) -> dict[str, object]:
    """What an approval saves about a call: the masked copy, and a fingerprint when something is hidden."""
    arguments = dict(arguments or {})
    context: dict[str, object] = {"tool_arguments": redact_value(arguments)}
    if _hides_text(arguments):
        context[FINGERPRINT_KEY] = f"{salt}.{_fingerprint(tool_name, arguments, salt)}"
    return context


def _same_hidden_text(context: Mapping[str, Any], tool_name: str, arguments: Any) -> bool:
    saved = context.get(FINGERPRINT_KEY)
    if not isinstance(saved, str):
        # Approvals saved before fingerprints existed can't prove what they hide.
        return not _hides_text(arguments)
    salt, _, digest = saved.rpartition(".")
    return hmac.compare_digest(digest, _fingerprint(tool_name, arguments, salt))


def same_reviewed_arguments(context: Mapping[str, Any], tool_name: str, arguments: Any) -> bool:
    """Whether these are the reviewed arguments, including the hidden parts and any network setting."""
    return (context.get("tool_arguments") == redact_value(arguments)
            and _same_hidden_text(context, tool_name, arguments))


def same_requested_arguments(context: Mapping[str, Any], tool_name: str, arguments: Any) -> bool:
    """Whether an approval belongs to this saved request. The executor still checks the network setting."""
    return (requested_arguments(tool_name, context.get("tool_arguments"))
            == redact_value(requested_arguments(tool_name, arguments))
            and _same_hidden_text(context, tool_name, arguments))


def _restore(masked: Any, original: Any) -> Any:
    if isinstance(masked, Mapping) and isinstance(original, Mapping):
        return {key: _restore(value, original[key]) if key in original else value for key, value in masked.items()}
    if isinstance(masked, (list, tuple)) and isinstance(original, (list, tuple)) and len(masked) == len(original):
        return type(masked)(_restore(value, source) for value, source in zip(masked, original, strict=True))
    return original if isinstance(masked, str) and redact_value(original) == masked else masked


def approved_arguments(context: Mapping[str, Any], tool_name: str, originals=()) -> dict[str, Any] | None:
    """The exact approved arguments, or None if their hidden parts can't be restored.

    ``originals`` are the unmasked arguments of the calls saved with the
    request. Nothing may run with the mask in place of the real text.
    """
    masked = context.get("tool_arguments")
    if not isinstance(masked, Mapping):
        return None
    if FINGERPRINT_KEY not in context and REDACTION not in _canonical(masked):
        return dict(masked)
    for original in (masked, *originals):
        if isinstance(original, Mapping):
            restored = _restore(masked, original)
            if same_reviewed_arguments(context, tool_name, restored):
                return restored
    return None


__all__ = ["FINGERPRINT_KEY", "approved_arguments", "requested_arguments", "reviewed_arguments_context",
           "same_requested_arguments", "same_reviewed_arguments"]
