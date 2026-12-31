"""Voice messages in every chat app: turn the speech into the request, and show what was understood."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import logging
from uuid import uuid4

from nullion.chat_attachments import is_supported_audio_attachment, normalize_chat_attachments
from nullion.tools import ToolInvocation

logger = logging.getLogger(__name__)

# The event loop keeps only weak references to its tasks.
_notices: set[asyncio.Task] = set()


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
    if registry is None or not callable(getattr(registry, "invoke", None)):
        return None
    try:
        registry.get_spec("audio_transcribe")
    except Exception:
        return None
    try:
        result = registry.invoke(
            ToolInvocation(
                invocation_id=f"voice-message-{uuid4().hex[:12]}",
                tool_name="audio_transcribe",
                principal_id=principal_id,
                arguments={"path": normalized[0].path},
            )
        )
    except Exception:
        logger.debug("Voice message transcription failed", exc_info=True)
        return None
    if str(getattr(result, "status", "") or "").strip().lower() != "completed":
        return None
    output = getattr(result, "output", None)
    if not isinstance(output, dict):
        return None
    return str(output.get("text") or output.get("transcript") or "").strip() or None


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


__all__ = ["show_voice_message_text", "voice_message_text"]
