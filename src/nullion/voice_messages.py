"""Voice messages in every chat app: turn the speech into the request, and show what was understood."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import logging
import re
from uuid import uuid4

from nullion.chat_attachments import is_supported_audio_attachment, normalize_chat_attachments
from nullion.tools import ToolInvocation

logger = logging.getLogger(__name__)

# The event loop keeps only weak references to its tasks.
_notices: set[asyncio.Task] = set()


# A recognizer puts sounds without words into brackets, such as [BLANK_AUDIO].
_ONLY_SOUNDS = re.compile(r"(?:\s*(?:\[[^\]]*\]|\([^)]*\)))+\s*")


def can_hear_voice(registry: object | None) -> bool:
    """Whether speech can be turned into text at all."""
    try:
        return registry.get_spec("audio_transcribe") is not None
    except Exception:
        return False


class NotHeard(Exception):
    """The transcription didn't work. That says nothing about what is in the sound, so another try can help."""


def transcribed(path: str, *, registry: object | None, principal_id: str) -> str | None:
    """The words in this sound, or None if it holds none."""
    try:
        result = registry.invoke(
            ToolInvocation(
                invocation_id=f"voice-message-{uuid4().hex[:12]}",
                tool_name="audio_transcribe",
                principal_id=principal_id,
                arguments={"path": path},
            )
        )
    except Exception as error:
        raise NotHeard from error
    output = getattr(result, "output", None)
    if str(getattr(result, "status", "") or "").strip().lower() != "completed" or not isinstance(output, dict):
        raise NotHeard(getattr(result, "error", None))
    words = str(output.get("text") or output.get("transcript") or "").strip()
    return None if not words or _ONLY_SOUNDS.fullmatch(words) else words


def voice_message_text(
    attachments: list[dict[str, str]] | tuple[dict[str, str], ...] | None,
    *,
    registry: object | None,
    principal_id: str = "telegram_chat",
) -> str | None:
    """Return the words of a single recorded voice message. An uploaded audio file stays an attachment."""
    if not attachments or len(attachments) != 1:
        return None
    raw_attachment = attachments[0]
    if not isinstance(raw_attachment, dict) or str(raw_attachment.get("source_kind") or "") != "voice":
        return None
    normalized = normalize_chat_attachments([raw_attachment])
    if len(normalized) != 1 or not is_supported_audio_attachment(normalized[0]):
        return None
    if not callable(getattr(registry, "invoke", None)) or not can_hear_voice(registry):
        return None
    try:
        return transcribed(normalized[0].path, registry=registry, principal_id=principal_id)
    except NotHeard:
        logger.debug("Voice message transcription failed", exc_info=True)
        return None


def show_voice_message_text(words: str, send: Callable[[str], Awaitable[object]]) -> asyncio.Task:
    """Send the understood words beside the work on the answer. It never delays or fails the request."""

    async def deliver() -> None:
        try:
            await send(f"🎤 “{words}”")
        except Exception:
            logger.warning("Could not show the text of a voice message", exc_info=True)

    task = asyncio.create_task(deliver())
    _notices.add(task)
    task.add_done_callback(_notices.discard)
    return task


__all__ = ["NotHeard", "can_hear_voice", "show_voice_message_text", "transcribed", "voice_message_text"]
