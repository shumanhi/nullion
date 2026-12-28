"""Shared formatting for user-facing tips."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import logging
import sqlite3

TIP_EMOJI = "💡"
SETUP_TIP_LABEL = "Setup tip"
_STOP_TIPS = "To stop these tips, ask me to turn off setup tips."
SEARCH_REFUSED_TIP = (
    "The search engines gave Nullion no results this time. Web search works without a key, but a search API key makes it "
    f"faster and more reliable. Providers can charge for it. Add one in Settings under Setup, Web search. {_STOP_TIPS}"
)
SEARCH_KEY_MISSING_TIP = (
    "The search provider you chose has no API key yet, so Nullion searches in the browser. Add the key in Settings "
    f"under Setup, Web search, or choose the built-in search there. {_STOP_TIPS}"
)
SETUP_TIP_PAUSE = timedelta(days=14)
_log = logging.getLogger(__name__)
IMAGE_GENERATION_SETUP_TIP = "configure an image generation provider in Settings for better generated images."
MEDIA_PROVIDER_SETUP_TIP = (
    "enable media_plugin with a local provider binding, then configure the matching media provider in Settings "
    "or set NULLION_AUDIO_TRANSCRIBE_COMMAND, NULLION_IMAGE_OCR_COMMAND, or NULLION_IMAGE_GENERATE_COMMAND as needed."
)


def format_tip(text: str, *, label: str = "Tip") -> str:
    normalized_label = str(label or "Tip").strip().rstrip(":") or "Tip"
    body = str(text or "").strip()
    return f"{TIP_EMOJI} {normalized_label}: {body}" if body else f"{TIP_EMOJI} {normalized_label}:"


def format_setup_tip(text: str) -> str:
    return format_tip(text, label=SETUP_TIP_LABEL)


def claim_setup_tip(database, name: str) -> bool:
    """Whether this tip may show now. Every process shares the pause, and a tip never holds up an answer."""
    now = datetime.now(UTC)
    from nullion.sqlite_connections import sqlite_connection

    try:
        with sqlite_connection(database, timeout=0.2) as connection:
            connection.execute("CREATE TABLE IF NOT EXISTS setup_tips (name TEXT PRIMARY KEY, shown_at TEXT NOT NULL)")
            return connection.execute(
                "INSERT INTO setup_tips VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET shown_at = excluded.shown_at "
                "WHERE setup_tips.shown_at < ?", (name, now.isoformat(), (now - SETUP_TIP_PAUSE).isoformat())).rowcount == 1
    except sqlite3.Error:
        _log.debug("Setup tip skipped", exc_info=True)
        return False


__all__ = [
    "IMAGE_GENERATION_SETUP_TIP",
    "MEDIA_PROVIDER_SETUP_TIP",
    "SEARCH_KEY_MISSING_TIP",
    "SEARCH_REFUSED_TIP",
    "SETUP_TIP_LABEL",
    "TIP_EMOJI",
    "claim_setup_tip",
    "format_setup_tip",
    "format_tip",
]
