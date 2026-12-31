"""Persistent chat history for the Nullion web UI.

SQLite database at the active Nullion home, e.g. ~/.nullion/chat_history.db.

Schema
------
conversations
    id              TEXT PRIMARY KEY   -- matches the web conversation_id
    created_at      TEXT NOT NULL      -- ISO-8601
    last_message_at TEXT               -- ISO-8601, updated on each new message
    title           TEXT               -- auto-set from first user message (truncated)
    status          TEXT DEFAULT 'active'  -- 'active' | 'archived' | 'cleared'
    channel         TEXT NOT NULL DEFAULT 'web'   -- machine ID e.g. 'web', 'telegram:123456789'
    channel_label   TEXT NOT NULL DEFAULT 'Web'   -- human display name e.g. 'Web', 'Telegram · Himan'

messages
    id              INTEGER PRIMARY KEY AUTOINCREMENT
    conversation_id TEXT NOT NULL REFERENCES conversations(id)
    role            TEXT NOT NULL      -- 'user' | 'bot'
    text            TEXT NOT NULL
    metadata        TEXT               -- encrypted JSON for attachments/artifacts
    is_error        INTEGER DEFAULT 0  -- 1 if this is an error bubble
    created_at      TEXT NOT NULL      -- ISO-8601

Usage
-----
    from nullion.chat_store import ChatStore
    store = ChatStore()
    store.save_message(conv_id, 'user', 'Hello!')
    msgs = store.load_messages(conv_id)
"""
from __future__ import annotations

from nullion.sqlite_connections import sqlite_connection, storage_busy_error

import json
import logging
import os
import sqlite3
import threading
from collections.abc import Callable, Collection
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from typing import Any, Iterable, Iterator
from zoneinfo import ZoneInfo

from cryptography.fernet import Fernet, InvalidToken

from nullion.redaction import redact_text
from nullion.secure_storage import (
    KEYCHAIN_ACCOUNT,
    KEYCHAIN_SERVICE,
    _keychain_get,
    configured_key_storage,
    load_or_create_fernet_key,
)

log = logging.getLogger(__name__)

def _nullion_home() -> Path:
    configured = str(os.environ.get("NULLION_HOME") or "").strip()
    return Path(configured).expanduser() if configured else Path.home() / ".nullion"


def _default_db_path() -> Path:
    return _nullion_home() / "chat_history.db"


def _default_key_path() -> Path:
    return _nullion_home() / "chat_history.key"


def encrypted_history_sample(db_path: Path) -> str | None:
    """One saved text that only the existing key opens."""
    if not db_path.exists():
        return None
    with sqlite_connection(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table, column in (("messages", "text"), ("conversations", "title")):
            row = table in tables and conn.execute(
                f"SELECT {column} FROM {table} WHERE {column} LIKE ? ORDER BY rowid DESC LIMIT 1",
                (_ENCRYPTED_PREFIX + "%",)).fetchone()
            if row:
                return row[0].removeprefix(_ENCRYPTED_PREFIX)
    return None


_ENCRYPTED_PREFIX = "enc:v1:"
CHAT_SQLITE_MEASURE_ENABLED = os.environ.get("NULLION_SQLITE_MEASURE", "").lower() in {"1", "true", "yes"}
_INTERNAL_SCHEDULED_TASK_PREFIXES = (
    "[Scheduled task: ",
    "[Manual scheduled task run: ",
)


def _is_internal_scheduled_task_context(text: str) -> bool:
    stripped = str(text or "").lstrip()
    return any(stripped.startswith(prefix) for prefix in _INTERNAL_SCHEDULED_TASK_PREFIXES)
CHAT_SQLITE_SLOW_MS = float(os.environ.get("NULLION_SQLITE_SLOW_MS", "250"))

_DDL = """
CREATE TABLE IF NOT EXISTS conversations (
    id              TEXT PRIMARY KEY,
    created_at      TEXT NOT NULL,
    last_message_at TEXT,
    title           TEXT,
    status          TEXT NOT NULL DEFAULT 'active',
    channel         TEXT NOT NULL DEFAULT 'web',
    channel_label   TEXT NOT NULL DEFAULT 'Web'
);

CREATE TABLE IF NOT EXISTS messages (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    conversation_id TEXT NOT NULL REFERENCES conversations(id),
    role            TEXT NOT NULL,
    text            TEXT NOT NULL,
    metadata        TEXT,
    is_error        INTEGER NOT NULL DEFAULT 0,
    created_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_conv
    ON messages (conversation_id, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_conv_id
    ON messages (conversation_id, id);
CREATE INDEX IF NOT EXISTS idx_messages_created_conv
    ON messages (created_at, conversation_id);
CREATE INDEX IF NOT EXISTS idx_conversations_status
    ON conversations (status, last_message_at);
CREATE TABLE IF NOT EXISTS background_publication_receipts (
    turn_id TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    failed INTEGER NOT NULL,
    published_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS history_projection_cursors (
    source TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    item_key TEXT NOT NULL,
    PRIMARY KEY (source, conversation_id)
);
"""

_POST_MIGRATION_DDL = """
CREATE INDEX IF NOT EXISTS idx_messages_runtime_reply
    ON messages (conversation_id, role, runtime_turn_id);
CREATE INDEX IF NOT EXISTS idx_conversations_channel
    ON conversations (channel, last_message_at);
CREATE INDEX IF NOT EXISTS idx_conversations_status_channel_last
    ON conversations (status, channel, last_message_at);
"""

_MAX_TITLE_LEN = 60

# Columns added via migration (not present in older DBs)
_CONVERSATION_MIGRATION_COLUMNS = [
    ("channel", "TEXT NOT NULL DEFAULT 'web'"),
    ("channel_label", "TEXT NOT NULL DEFAULT 'Web'"),
]
_MESSAGE_MIGRATION_COLUMNS = [
    ("metadata", "TEXT"),
    ("runtime_turn_id", "TEXT"),
]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _log_chat_sqlite_timing(
    operation: str,
    started_at: float,
    path: Path,
    *,
    rows: int | None = None,
) -> None:
    if not CHAT_SQLITE_MEASURE_ENABLED:
        return
    elapsed_ms = (perf_counter() - started_at) * 1000
    row_suffix = "" if rows is None else f" rows={rows}"
    try:
        size = path.stat().st_size
    except OSError:
        size = 0
    message = (
        "chat SQLite %s took %.1fms path=%s size_bytes=%s%s"
        % (operation, elapsed_ms, path.name, size, row_suffix)
    )
    if elapsed_ms >= CHAT_SQLITE_SLOW_MS:
        log.warning(message)
    else:
        log.debug(message)


def _make_title(text: str) -> str:
    text = text.strip()
    if len(text) <= _MAX_TITLE_LEN:
        return text
    return text[:_MAX_TITLE_LEN].rsplit(" ", 1)[0] + "…"


def _metadata_weight(metadata: Any) -> int:
    if not metadata:
        return 0
    try:
        return len(json.dumps(metadata, separators=(",", ":"), sort_keys=True))
    except Exception:
        return 1


def _history_revision(value: object) -> datetime:
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return datetime.min.replace(tzinfo=timezone.utc)


# How far apart the two records of one reply can be.
_SAME_REPLY = timedelta(minutes=2)


def _collapse_adjacent_duplicate_bot_messages(messages: list[dict]) -> list[dict]:
    collapsed: list[dict] = []
    unnamed: dict[str, list[datetime]] = {}
    for message in messages:
        if message.get("role") == "bot":
            # A reply can be saved by the app that sent it, and once more later from the record of the request.
            text, moment = str(message.get("text")), _history_revision(message.get("created_at"))
            if not message.get("runtime_turn_id"):
                unnamed.setdefault(text, []).append(moment)
            elif (message.get("metadata") or {}).get("_runtime_history_projection_at"):
                twin = next((at for at in unnamed.get(text, ()) if abs(at - moment) <= _SAME_REPLY), None)
                if twin is not None:
                    unnamed[text].remove(twin)
                    continue
        if (
            collapsed
            and message.get("role") == "bot"
            and collapsed[-1].get("role") == "bot"
            and message.get("text") == collapsed[-1].get("text")
            and (not message.get("runtime_turn_id") or not collapsed[-1].get("runtime_turn_id")
                 or message["runtime_turn_id"] == collapsed[-1]["runtime_turn_id"])
            and bool(message.get("is_error")) == bool(collapsed[-1].get("is_error"))
            and not ((message.get("metadata") or {}).get("live_notice_id")
                     and (collapsed[-1].get("metadata") or {}).get("live_notice_id")
                     and message["metadata"]["live_notice_id"] != collapsed[-1]["metadata"]["live_notice_id"])
        ):
            if _metadata_weight(message.get("metadata")) > _metadata_weight(collapsed[-1].get("metadata")):
                collapsed[-1] = {**collapsed[-1], "metadata": message.get("metadata")}
            continue
        collapsed.append(message)
    return collapsed


def _artifact_metadata_from_runtime_turn(turn: dict) -> dict[str, Any] | None:
    from nullion.artifacts import ARTIFACT_DELIVERY_ROLES, artifact_paths_from_output_descriptors, output_has_artifact_descriptors, filter_source_artifact_paths
    paths: list[str] = []

    def add_path(value: object) -> None:
        if not isinstance(value, str) or not value.strip():
            return
        candidate = Path(value).expanduser()
        try:
            if not candidate.is_file():
                return
        except OSError:
            return
        paths.append(str(candidate))

    from nullion.artifact_lifecycle import delivery_manifest, filter_delivery_paths
    manifest = delivery_manifest(turn.get("tool_results") or ())
    if manifest is not None:
        for path in manifest:
            add_path(path)
        selected = filter_delivery_paths(paths, turn.get("tool_results") or ())
        # An empty manifest is authoritative too. Absence of an optional
        # artifact_paths field must never resurrect drafts during hydration.
        return {"artifacts": [{"path": path} for path in selected]}

    # A completed turn already selected its delivery package. Reconstructing it
    # from every tool path also publishes file_read inputs and intermediate files.
    if isinstance(turn.get("artifact_paths"), (list, tuple)):
        for path in turn["artifact_paths"]:
            add_path(path)
        selected = filter_source_artifact_paths(list(dict.fromkeys(paths)), turn.get("tool_results") or ())
        return {"artifacts": [{"path": path} for path in selected]} if selected else None

    for result in turn.get("tool_results") or ():
        if not isinstance(result, dict):
            continue
        output = result.get("output")
        if not isinstance(output, dict):
            continue
        if output_has_artifact_descriptors(output):
            for path in artifact_paths_from_output_descriptors(output, roles=ARTIFACT_DELIVERY_ROLES):
                add_path(path)
            continue
        for key in ("path", "artifact_path", "output_path"):
            add_path(output.get(key))
        for key in ("artifact_paths", "created_paths", "files"):
            values = output.get(key)
            if isinstance(values, (list, tuple)):
                for value in values:
                    if isinstance(value, dict):
                        add_path(value.get("path"))
                    else:
                        add_path(value)
    deduped = filter_source_artifact_paths(list(dict.fromkeys(paths)), turn.get("tool_results") or ())
    if not deduped:
        return None
    return {"artifacts": [{"path": path} for path in deduped]}


def _channel_label_for_conversation(conversation_id: str) -> str:
    if conversation_id == "web" or conversation_id.startswith("web:"):
        return "Web"
    if conversation_id.startswith("telegram:"):
        return f"Telegram · {conversation_id.removeprefix('telegram:')}"
    from nullion.users import parse_messaging_chat

    if (chat := parse_messaging_chat(conversation_id)) is not None and chat.place is not None:
        return f"{chat.channel.title()} channel · {chat.place}"
    if conversation_id.startswith("slack:"):
        return f"Slack · {conversation_id.removeprefix('slack:')}"
    if conversation_id.startswith("discord:"):
        return f"Discord · {conversation_id.removeprefix('discord:')}"
    if conversation_id.startswith("phone:"):
        from nullion.users import display_name_for_user_id

        return f"Phone · {display_name_for_user_id(chat.person if chat else conversation_id)}"
    return conversation_id


def _channel_for_conversation(conversation_id: str) -> str:
    if conversation_id == "web" or conversation_id.startswith("web:"):
        return "web"
    from nullion.users import parse_messaging_chat, phone_chat_id

    if (chat := parse_messaging_chat(conversation_id)) is not None and chat.chat is not None:
        return phone_chat_id(chat.person)        # All chats of one person in the phone app are one channel.
    return conversation_id


def _is_internal_history_conversation(conversation_id: str) -> bool:
    return conversation_id.startswith("web:live-stage-contract:")


def _local_history_timezone() -> timezone | ZoneInfo:
    try:
        from nullion.preferences import detect_system_timezone, load_preferences

        configured = str(getattr(load_preferences(), "timezone", "") or "").strip()
        name = configured or detect_system_timezone(default="UTC")
        return ZoneInfo(name)
    except Exception:
        return timezone.utc


def _parse_iso_datetime(value: object) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def _local_date_for_timestamp(value: object, tz: timezone | ZoneInfo | None = None) -> str | None:
    parsed = _parse_iso_datetime(value)
    if parsed is None:
        return None
    return parsed.astimezone(tz or _local_history_timezone()).date().isoformat()


def _month_bounds(year_month: str) -> tuple[str, str]:
    year, month = (int(part) for part in year_month.split("-", 1))
    if month == 12:
        next_year, next_month = year + 1, 1
    else:
        next_year, next_month = year, month + 1
    return f"{year:04d}-{month:02d}-01", f"{next_year:04d}-{next_month:02d}-01"


@dataclass(frozen=True)
class BackgroundPublicationReceipt:
    message_id: int
    failed: bool
    published_at: str


def _background_publication_receipt(row: sqlite3.Row) -> BackgroundPublicationReceipt:
    return BackgroundPublicationReceipt(int(row["message_id"]), bool(row["failed"]), row["published_at"])


class ChatStore:
    """Thread-safe SQLite-backed chat history store.

    A single instance is safe to share across threads — each operation
    acquires a reentrant lock and opens its own short-lived connection.
    """

    def __init__(
        self,
        db_path: Path | str | None = None,
        *,
        key_path: Path | str | None = None,
        timeout_seconds: float = 10,
    ) -> None:
        self._path = Path(db_path) if db_path else _default_db_path()
        self._key_path = Path(key_path) if key_path else _default_key_path()
        primary_key = self._load_or_create_key()
        self._cipher = Fernet(primary_key)
        self._decrypt_ciphers = [self._cipher]
        for key in self._alternate_decryption_keys(primary_key):
            try:
                self._decrypt_ciphers.append(Fernet(key))
            except Exception:
                log.warning("Ignoring invalid alternate chat-history key.")
        self._lock = threading.RLock()
        self._init_db(timeout_seconds=timeout_seconds)

    # ── Internal ──────────────────────────────────────────────────────────────

    def _load_or_create_key(self) -> bytes:
        """Load the configured chat-history encryption key.

        The SQLite database stores encrypted message/title fields. This key stays
        outside SQLite so a copied database is not directly readable.
        """
        return load_or_create_fernet_key(
            self._key_path, encrypted_sample=lambda: encrypted_history_sample(self._path))

    def _alternate_decryption_keys(self, primary_key: bytes) -> list[bytes]:
        """Return legacy keys that may decrypt older chat rows.

        Some early installs wrote chat rows with the local key while later runs
        used Keychain, or vice versa. New rows use the configured primary key,
        but reads should tolerate either key so history does not turn into
        placeholder text after a storage migration.
        """
        candidates: list[bytes] = []
        if self._key_path.exists():
            try:
                os.chmod(self._key_path, 0o600)
                candidates.append(self._key_path.read_bytes().strip())
            except OSError:
                log.warning("Could not read local chat-history key fallback: %s", self._key_path)
        if configured_key_storage() != "keychain":
            try:
                keychain_value = _keychain_get(service=KEYCHAIN_SERVICE, account=KEYCHAIN_ACCOUNT)
                if keychain_value:
                    candidates.append(keychain_value.encode("ascii"))
            except Exception:
                log.debug("Could not read Keychain chat-history fallback.", exc_info=True)
        unique: list[bytes] = []
        seen = {primary_key}
        for key in candidates:
            if key and key not in seen:
                seen.add(key)
                unique.append(key)
        return unique

    def _encrypt_text(self, text: str | None) -> str | None:
        if text is None:
            return None
        if text.startswith(_ENCRYPTED_PREFIX):
            return text
        token = self._cipher.encrypt(text.encode("utf-8")).decode("ascii")
        return _ENCRYPTED_PREFIX + token

    def _decrypt_text(self, text: str | None) -> str | None:
        if text is None:
            return None
        if not text.startswith(_ENCRYPTED_PREFIX):
            return text
        token = text.removeprefix(_ENCRYPTED_PREFIX).encode("ascii")
        for cipher in self._decrypt_ciphers:
            try:
                return cipher.decrypt(token).decode("utf-8")
            except InvalidToken:
                continue
        log.error("Could not decrypt chat history field; key may not match the database.")
        return "[encrypted: unreadable]"

    def encrypt(self, text: str) -> str:
        """Protect a secret of another small store with the key of the chat history."""
        return self._encrypt_text(text)

    def decrypt(self, text: str) -> str:
        for cipher in self._decrypt_ciphers:
            try:
                return cipher.decrypt(text.removeprefix(_ENCRYPTED_PREFIX).encode("ascii")).decode("utf-8")
            except InvalidToken:
                continue
        raise ValueError("The key of the chat history does not open this.")

    def _decrypt_row(self, row: sqlite3.Row | dict) -> dict:
        data = dict(row)
        if "title" in data:
            data["title"] = self._decrypt_text(data.get("title"))
        if "text" in data:
            data["text"] = self._decrypt_text(data.get("text")) or ""
        if "metadata" in data:
            raw_metadata = self._decrypt_text(data.get("metadata"))
            try:
                data["metadata"] = json.loads(raw_metadata) if raw_metadata else {}
            except json.JSONDecodeError:
                data["metadata"] = {}
        return data

    def _init_db(self, *, timeout_seconds: float = 10) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect(timeout=timeout_seconds) as conn:
            conn.executescript(_DDL)
            # Migrate: add channel / channel_label columns if missing
            existing_columns = {
                row[1]
                for row in conn.execute("PRAGMA table_info(conversations)").fetchall()
            }
            for col_name, col_def in _CONVERSATION_MIGRATION_COLUMNS:
                if col_name not in existing_columns:
                    conn.execute(
                        f"ALTER TABLE conversations ADD COLUMN {col_name} {col_def}"
                    )
                    log.info("Migrated conversations: added column %s", col_name)
            existing_message_columns = {
                row[1]
                for row in conn.execute("PRAGMA table_info(messages)").fetchall()
            }
            for col_name, col_def in _MESSAGE_MIGRATION_COLUMNS:
                if col_name not in existing_message_columns:
                    conn.execute(f"ALTER TABLE messages ADD COLUMN {col_name} {col_def}")
                    log.info("Migrated messages: added column %s", col_name)
            conn.executescript(_POST_MIGRATION_DDL)
            self._encrypt_existing_plaintext(conn)

    def _encrypt_existing_plaintext(self, conn: sqlite3.Connection) -> None:
        """Encrypt legacy plaintext message/title fields in-place."""
        message_rows = conn.execute(
            "SELECT id, text FROM messages WHERE text NOT LIKE ?",
            (_ENCRYPTED_PREFIX + "%",),
        ).fetchall()
        for row in message_rows:
            conn.execute(
                "UPDATE messages SET text = ? WHERE id = ?",
                (self._encrypt_text(row["text"]), row["id"]),
            )

        existing_message_columns = {
            row[1]
            for row in conn.execute("PRAGMA table_info(messages)").fetchall()
        }
        if "metadata" in existing_message_columns:
            metadata_rows = conn.execute(
                "SELECT id, metadata FROM messages WHERE metadata IS NOT NULL AND metadata NOT LIKE ?",
                (_ENCRYPTED_PREFIX + "%",),
            ).fetchall()
            for row in metadata_rows:
                conn.execute(
                    "UPDATE messages SET metadata = ? WHERE id = ?",
                    (self._encrypt_text(row["metadata"]), row["id"]),
                )

        title_rows = conn.execute(
            "SELECT id, title FROM conversations WHERE title IS NOT NULL AND title NOT LIKE ?",
            (_ENCRYPTED_PREFIX + "%",),
        ).fetchall()
        for row in title_rows:
            conn.execute(
                "UPDATE conversations SET title = ? WHERE id = ?",
                (self._encrypt_text(row["title"]), row["id"]),
            )

    @contextmanager
    def _connect(self, *, timeout: float = 10) -> Iterator[sqlite3.Connection]:
        if not self._lock.acquire(timeout=timeout):
            raise storage_busy_error()
        try:
            with sqlite_connection(str(self._path), timeout=timeout) as conn:
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA foreign_keys=ON")
                yield conn
        finally:
            self._lock.release()

    # ── Conversation management ───────────────────────────────────────────────

    def ensure_conversation(
        self,
        conv_id: str,
        *,
        channel: str = "web",
        channel_label: str = "Web",
    ) -> None:
        """Create a conversation record if it doesn't exist yet."""
        with self._connect() as conn:
            conn.execute(
                """INSERT OR IGNORE INTO conversations
                   (id, created_at, channel, channel_label)
                   VALUES (?, ?, ?, ?)""",
                (conv_id, _now(), channel, channel_label),
            )

    def get_conversation(self, conv_id: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM conversations WHERE id = ?", (conv_id,)
            ).fetchone()
            return self._decrypt_row(row) if row else None

    def list_conversations(
        self,
        status: str = "archived",
        limit: int = 100,
        *,
        channel: str | None = None,
    ) -> list[dict]:
        """Return conversations with the given status, newest first.

        Optionally filter by ``channel`` (e.g. ``'web'`` or ``'telegram:123'``).
        """
        started_at = perf_counter()
        with self._connect() as conn:
            if channel is None:
                rows = conn.execute(
                    """SELECT c.*, COUNT(m.id) AS message_count, MAX(m.id) AS latest_message_id
                       FROM conversations c
                       LEFT JOIN messages m ON m.conversation_id = c.id
                       WHERE c.status = ? AND c.id NOT LIKE 'web:live-stage-contract:%'
                       GROUP BY c.id
                       ORDER BY COALESCE(MAX(m.id), 0) DESC, COALESCE(c.last_message_at, c.created_at) DESC
                       LIMIT ?""",
                    (status, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """SELECT c.*, COUNT(m.id) AS message_count, MAX(m.id) AS latest_message_id
                       FROM conversations c
                       LEFT JOIN messages m ON m.conversation_id = c.id
                       WHERE c.status = ?
                         AND c.id NOT LIKE 'web:live-stage-contract:%'
                         AND (c.channel = ? OR (? = 'web' AND c.channel LIKE 'web:%'))
                       GROUP BY c.id
                       ORDER BY COALESCE(MAX(m.id), 0) DESC, COALESCE(c.last_message_at, c.created_at) DESC
                       LIMIT ?""",
                    (status, channel, channel, limit),
                ).fetchall()
            results = [self._decrypt_row(r) for r in rows]
            _log_chat_sqlite_timing("list_conversations", started_at, self._path, rows=len(results))
            return results

    def list_channels(self) -> list[dict]:
        """Return distinct channels with metadata, ordered by most-recently active.

        Each entry contains:
            channel            -- machine ID (e.g. 'web', 'telegram:123456789')
            channel_label      -- human display name (e.g. 'Web', 'Telegram · Himan')
            conversation_count -- number of non-cleared conversations on this channel
            last_message_at    -- ISO-8601 timestamp of the most recent message
        """
        started_at = perf_counter()
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT CASE WHEN channel = 'web' OR channel LIKE 'web:%' THEN 'web' ELSE channel END AS channel,
                          CASE WHEN channel = 'web' OR channel LIKE 'web:%' THEN 'Web' ELSE channel_label END AS channel_label,
                          COUNT(DISTINCT c.id) AS conversation_count,
                          MAX(c.last_message_at) AS last_message_at
                   FROM conversations c
                   WHERE c.status != 'cleared'
                     AND c.id NOT LIKE 'web:live-stage-contract:%'
                   GROUP BY CASE WHEN channel = 'web' OR channel LIKE 'web:%' THEN 'web' ELSE channel END
                   ORDER BY last_message_at DESC"""
            ).fetchall()
            results = [self._decrypt_row(r) for r in rows]
            _log_chat_sqlite_timing("list_channels", started_at, self._path, rows=len(results))
            return results

    def calendar_days(self, channel: str, year_month: str) -> dict[str, int]:
        """Return a map of ``'YYYY-MM-DD'`` → message count for the given channel/month.

        ``year_month`` must be in ``'YYYY-MM'`` format.  The result can be used
        to highlight days on a calendar widget.
        """
        import re as _re
        if not _re.fullmatch(r"\d{4}-\d{2}", year_month):
            raise ValueError(f"year_month must be in YYYY-MM format, got {year_month!r}")
        started_at = perf_counter()
        start_date, end_date = _month_bounds(year_month)
        expanded_start = (datetime.fromisoformat(start_date) - timedelta(days=1)).date().isoformat()
        expanded_end = (datetime.fromisoformat(end_date) + timedelta(days=1)).date().isoformat()
        tz = _local_history_timezone()
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT m.created_at AS created_at
                   FROM messages m
                   JOIN conversations c ON c.id = m.conversation_id
                   WHERE (c.channel = ? OR (? = 'web' AND c.channel LIKE 'web:%'))
                     AND c.id NOT LIKE 'web:live-stage-contract:%'
                     AND m.created_at >= ? AND m.created_at < ?
                   ORDER BY m.created_at ASC""",
                (channel, channel, expanded_start, expanded_end),
            ).fetchall()
            results: dict[str, int] = {}
            for row in rows:
                day = _local_date_for_timestamp(row["created_at"], tz)
                if day and start_date <= day < end_date:
                    results[day] = results.get(day, 0) + 1
            _log_chat_sqlite_timing("calendar_days", started_at, self._path, rows=len(results))
            return results

    def list_conversations_for_channel_date(
        self, channel: str, date: str
    ) -> list[dict]:
        """Return conversations on ``channel`` that have at least one message on ``date``.

        ``date`` must be in ``'YYYY-MM-DD'`` format.  Each entry includes a
        ``message_count`` field reflecting the number of messages on that day.
        """
        started_at = perf_counter()
        # Validate the date shape while keeping local-date grouping in Python.
        target_date = datetime.strptime(date, "%Y-%m-%d")
        expanded_start = (target_date - timedelta(days=1)).date().isoformat()
        expanded_end = (target_date + timedelta(days=2)).date().isoformat()
        tz = _local_history_timezone()
        with self._connect() as conn:
            candidate_rows = conn.execute(
                """SELECT c.id, c.title, c.channel, c.channel_label,
                          c.created_at, c.last_message_at,
                          m.created_at AS message_created_at
                   FROM conversations c
                   JOIN messages m ON m.conversation_id = c.id
                   WHERE c.id NOT LIKE 'web:live-stage-contract:%'
                     AND (c.channel = ? OR (? = 'web' AND c.channel LIKE 'web:%'))
                     AND m.created_at >= ? AND m.created_at < ?
                   ORDER BY m.created_at ASC""",
                (channel, channel, expanded_start, expanded_end),
            ).fetchall()
            grouped: dict[str, dict[str, Any]] = {}
            for row in candidate_rows:
                if _local_date_for_timestamp(row["message_created_at"], tz) != date:
                    continue
                item = grouped.get(row["id"])
                if item is None:
                    item = self._decrypt_row(row)
                    item.pop("message_created_at", None)
                    item["message_count"] = 0
                    grouped[row["id"]] = item
                item["message_count"] = int(item.get("message_count") or 0) + 1
            results = list(grouped.values())
            _log_chat_sqlite_timing(
                "list_conversations_for_channel_date",
                started_at,
                self._path,
                rows=len(results),
            )
            return results

    def archive_conversation(self, conv_id: str) -> bool:
        """Mark a conversation as archived. Returns True if it existed."""
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE conversations SET status = 'archived' WHERE id = ? AND status = 'active'",
                (conv_id,),
            )
            return cur.rowcount > 0

    def clear_conversation(self, conv_id: str) -> bool:
        """Delete all messages and mark conversation as cleared.

        The conversation record is kept so that the conv_id is not reused.
        Returns True if conversation existed.
        """
        with self._connect() as conn:
            conn.execute("DELETE FROM messages WHERE conversation_id = ?", (conv_id,))
            cur = conn.execute(
                "UPDATE conversations SET status = 'cleared', title = NULL WHERE id = ?",
                (conv_id,),
            )
            return cur.rowcount > 0

    def delete_conversation_permanently(self, conv_id: str) -> bool:
        """Hard-delete messages and the conversation record. Irreversible."""
        with self._connect() as conn:
            conn.execute("DELETE FROM messages WHERE conversation_id = ?", (conv_id,))
            cur = conn.execute("DELETE FROM conversations WHERE id = ?", (conv_id,))
            return cur.rowcount > 0

    def _forget_quotes(self, conn: sqlite3.Connection, deleted: Collection[sqlite3.Row]) -> None:
        """The words of a deleted message don't stay above the replies to it."""
        ids = {row["id"] for row in deleted}
        for conv_id in {row["conversation_id"] for row in deleted}:
            rows = conn.execute("SELECT id, metadata FROM messages WHERE conversation_id = ? AND role = 'user' AND metadata IS NOT NULL", (conv_id,))
            for row in rows.fetchall():
                metadata = self._decrypt_row({"metadata": row["metadata"]})["metadata"]
                quote = metadata.get("reply_to") if isinstance(metadata, dict) else None
                if isinstance(quote, dict) and quote.get("id") in ids:
                    del metadata["reply_to"]
                    conn.execute("UPDATE messages SET metadata = ? WHERE id = ?",
                                 (self._encrypt_text(json.dumps(metadata, ensure_ascii=False)), row["id"]))

    def delete_messages(
        self, belongs: Callable[[datetime], bool], *, channel: str | None = None,
        gone: Collection[tuple[str, str]] = (), kept: Collection[tuple[str, str]] = (),
    ) -> tuple[int, list[str]]:
        """Hard-delete messages by their time. Return how many, and the chats that are empty now and gone too.

        A saved turn decides for its messages: those in ``gone`` go and those in ``kept`` stay, so that a question
        and its answer are never separated.
        """
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                """SELECT m.id, m.conversation_id, m.created_at, m.runtime_turn_id
                   FROM messages m JOIN conversations c ON c.id = m.conversation_id
                   WHERE c.id NOT LIKE 'web:live-stage-contract:%'
                     AND (? IS NULL OR c.channel = ? OR (? = 'web' AND c.channel LIKE 'web:%'))""",
                (channel, channel, channel),
            ).fetchall()
            chosen = []
            for row in rows:
                turn = row["conversation_id"], row["runtime_turn_id"]
                moment = _parse_iso_datetime(row["created_at"])
                if turn in gone or turn not in kept and moment is not None and belongs(moment):
                    chosen.append(row)
            conn.executemany("DELETE FROM messages WHERE id = ?", [(row["id"],) for row in chosen])
            self._forget_quotes(conn, chosen)
            empty = []
            for conv_id in dict.fromkeys(row["conversation_id"] for row in chosen):
                last = conn.execute("SELECT MAX(created_at) FROM messages WHERE conversation_id = ?", (conv_id,)).fetchone()[0]
                if last is None:
                    conn.execute("DELETE FROM conversations WHERE id = ?", (conv_id,))
                    empty.append(conv_id)
                    continue
                first = conn.execute("SELECT text FROM messages WHERE conversation_id = ? AND role = 'user' "
                                     "ORDER BY created_at, id LIMIT 1", (conv_id,)).fetchone()
                # The title was the start of the first question, which may be gone.
                title = self._encrypt_text(_make_title(self._decrypt_text(first["text"]) or "")) if first else None
                conn.execute("UPDATE conversations SET title = ?, last_message_at = ? WHERE id = ?", (title, last, conv_id))
            return len(chosen), empty

    # ── Message management ────────────────────────────────────────────────────

    def save_message(
        self,
        conv_id: str,
        role: str,
        text: str,
        *,
        is_error: bool = False,
        metadata: dict[str, Any] | None = None,
        channel: str = "web",
        channel_label: str = "Web",
    ) -> int:
        """Save a message and return its row id.

        Automatically creates the conversation record if needed, and
        sets the conversation title from the first user message.
        ``channel`` and ``channel_label`` are applied only when the
        conversation is first created.
        """
        if not text or not text.strip():
            return -1
        started_at = perf_counter()
        safe_text = redact_text(text)
        if isinstance(metadata, dict):
            metadata = dict(metadata)
            metadata.pop('_runtime_history_projection_at', None)
        metadata_text = None
        if metadata:
            metadata_text = json.dumps(metadata, separators=(",", ":"), sort_keys=True)
        terminal_identity = (metadata.get('runtime_turn_id') if role == 'bot' and isinstance(metadata, dict)
            and metadata.get('history_message_kind') == 'terminal_reply' else None)
        terminal_identity = terminal_identity if isinstance(terminal_identity, str) and terminal_identity else None
        now = _now()
        with self._connect() as conn:
            if terminal_identity:
                # One final publication may reach history from both runtime
                # import and the browser. Serialize this receipt upsert; ordinary
                # status, multipart and follow-up messages retain append semantics.
                conn.execute('BEGIN IMMEDIATE')
            # Upsert conversation (channel columns set only on first insert)
            conn.execute(
                """INSERT OR IGNORE INTO conversations
                   (id, created_at, channel, channel_label)
                   VALUES (?, ?, ?, ?)""",
                (conv_id, now, channel, channel_label),
            )
            # Auto-title from first user message
            if role == "user":
                existing_title = conn.execute(
                    "SELECT title FROM conversations WHERE id = ?", (conv_id,)
                ).fetchone()
                if existing_title and not existing_title["title"]:
                    conn.execute(
                        "UPDATE conversations SET title = ? WHERE id = ?",
                        (self._encrypt_text(_make_title(safe_text)), conv_id),
                    )
            if terminal_identity:
                owned = conn.execute('SELECT id, metadata FROM messages WHERE conversation_id = ? '
                    'AND role = ? AND runtime_turn_id = ? ORDER BY id LIMIT 1',
                    (conv_id, role, terminal_identity)).fetchone()
                if owned is not None:
                    previous = self._decrypt_row(owned)['metadata'] or {}
                    if previous.get('_runtime_history_projection_at') or previous.get("web_publication_id"):
                        # A delayed client save has no native revision authority
                        # to replace a completed producer's text or package.
                        return owned['id']
                    merged = {**previous, **metadata}
                    conn.execute('UPDATE messages SET text = ?, metadata = ?, is_error = ? WHERE id = ?',
                        (self._encrypt_text(safe_text), self._encrypt_text(json.dumps(merged,
                            separators=(',', ':'), sort_keys=True)), int(is_error), owned['id']))
                    conn.execute('UPDATE conversations SET last_message_at = ? WHERE id = ?', (now, conv_id))
                    return owned['id']
            latest = conn.execute(
                """SELECT id, role, text, metadata, is_error, runtime_turn_id
                   FROM messages
                   WHERE conversation_id = ?
                   ORDER BY id DESC
                   LIMIT 1""",
                (conv_id,),
            ).fetchone()
            if latest is not None:
                latest_metadata = self._decrypt_text(latest["metadata"]) if latest["metadata"] else None
                different_notice = False
                if metadata and metadata.get("live_notice_id") and latest_metadata:
                    previous_notice = (json.loads(latest_metadata) or {}).get("live_notice_id")
                    different_notice = bool(previous_notice and previous_notice != metadata["live_notice_id"])
                # The same words sent again are a new question, with a request and an answer of its own.
                request = metadata.get("runtime_turn_id") if role == "user" and metadata else None
                asked_again = bool(request) and request != latest["runtime_turn_id"] and request != (
                    (json.loads(latest_metadata) or {}).get("runtime_turn_id") if latest_metadata else None)
                if (
                    latest["role"] == role
                    and not asked_again
                    and (self._decrypt_text(latest["text"]) or "") == safe_text
                    and bool(latest["is_error"]) == bool(is_error)
                    and not different_notice
                    and not (terminal_identity and latest['runtime_turn_id']
                        and latest['runtime_turn_id'] != terminal_identity)
                ):
                    if latest_metadata == metadata_text or (
                        latest_metadata and (json.loads(latest_metadata) or {}).get("web_publication_id")
                    ):
                        return latest["id"]
                    if role == "bot":
                        # Web turns can first arrive from the runtime event log
                        # without artifacts/activity metadata, then from the
                        # browser with the same final text plus rich metadata.
                        # Treat that as one delivered reply and keep the richer
                        # row data instead of rendering two identical bubbles.
                        preferred_metadata = metadata_text or latest_metadata
                        conn.execute(
                            "UPDATE messages SET metadata = ?, runtime_turn_id = COALESCE(?, runtime_turn_id) WHERE id = ?",
                            (
                                self._encrypt_text(preferred_metadata) if preferred_metadata else None,
                                terminal_identity,
                                latest["id"],
                            ),
                        )
                        conn.execute(
                            "UPDATE conversations SET last_message_at = ? WHERE id = ?",
                            (now, conv_id),
                        )
                        return latest["id"]
                    return latest["id"]
            # Insert message
            cur = conn.execute(
                "INSERT INTO messages (conversation_id, role, text, metadata, is_error, created_at, runtime_turn_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    conv_id,
                    role,
                    self._encrypt_text(safe_text),
                    self._encrypt_text(metadata_text) if metadata_text else None,
                    1 if is_error else 0,
                    now,
                    terminal_identity,
                ),
            )
            # Update last_message_at
            conn.execute(
                "UPDATE conversations SET last_message_at = ? WHERE id = ?",
                (now, conv_id),
            )
            message_id = cur.lastrowid  # type: ignore[assignment]
            _log_chat_sqlite_timing("save_message", started_at, self._path, rows=1)
            return message_id  # type: ignore[return-value]

    def background_publication_receipt(self, conv_id: str, turn_id: str) -> BackgroundPublicationReceipt | None:
        with self._connect(timeout=0.1) as conn:
            row = conn.execute(
                "SELECT message_id, failed, published_at FROM background_publication_receipts WHERE turn_id=? AND conversation_id=?",
                (turn_id, conv_id),
            ).fetchone()
            return _background_publication_receipt(row) if row else None

    def save_background_publication(
        self, conv_id: str, turn_id: str, text: str, *, metadata: dict[str, Any],
        failed: bool = False,
    ) -> tuple[BackgroundPublicationReceipt, bool]:
        """Commit the public row and its permanent receipt in one transaction."""
        now = datetime.now(timezone.utc).isoformat()
        safe_text = self._encrypt_text(redact_text(text))
        safe_metadata = self._encrypt_text(json.dumps(metadata, separators=(",", ":"), sort_keys=True))
        with self._connect(timeout=0.1) as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT message_id, failed, published_at FROM background_publication_receipts WHERE turn_id=? AND conversation_id=?",
                (turn_id, conv_id),
            ).fetchone()
            if existing:
                return _background_publication_receipt(existing), False
            conn.execute(
                "INSERT OR IGNORE INTO conversations (id, created_at, channel, channel_label) VALUES (?, ?, 'web', 'Web')",
                (conv_id, now),
            )
            row = conn.execute(
                """INSERT INTO messages (conversation_id, role, text, metadata, is_error, created_at, runtime_turn_id)
                   VALUES (?, 'bot', ?, ?, ?, ?, ?)""",
                (conv_id, safe_text, safe_metadata, int(failed), now, turn_id),
            )
            message_id = int(row.lastrowid)
            conn.execute("UPDATE conversations SET last_message_at=? WHERE id=?", (now, conv_id))
            conn.execute("INSERT INTO background_publication_receipts VALUES (?,?,?,?,?)",
                         (turn_id, conv_id, message_id, int(failed), now))
            return BackgroundPublicationReceipt(message_id, failed, now), True

    def has_terminal_projection(self, turn: dict) -> bool:
        with self._connect(timeout=0.1) as conn:
            row = conn.execute('SELECT metadata FROM messages WHERE conversation_id=? AND role=? '
                'AND runtime_turn_id=? ORDER BY id LIMIT 1',
                (turn['conversation_id'], 'bot', turn['turn_id'])).fetchone()
        metadata = self._decrypt_row(row)['metadata'] if row is not None else {}
        return bool(metadata and metadata.get('_runtime_history_projection_at') == turn.get('created_at'))

    def terminal_projection_cursor(self, source: str, conversation_id: str) -> tuple[str, str]:
        with self._connect(timeout=0.1) as conn:
            row = conn.execute('SELECT created_at,item_key FROM history_projection_cursors '
                'WHERE source=? AND conversation_id=?', (source, conversation_id)).fetchone()
        return (row['created_at'], row['item_key']) if row is not None else ('', '')

    def save_terminal_projection_cursor(self, source: str, conversation_id: str, position: tuple[str, str]) -> None:
        with self._connect(timeout=0.1) as conn:
            conn.execute('INSERT INTO history_projection_cursors(source,conversation_id,created_at,item_key) VALUES(?,?,?,?) '
                'ON CONFLICT(source,conversation_id) DO UPDATE SET created_at=excluded.created_at,item_key=excluded.item_key',
                (source, conversation_id, *position))

    def import_runtime_chat_turns(self, turns: Iterable[dict], *, timeout_seconds: float = 10,
                                _exact_terminal_identity: bool = False) -> int:
        """Import messaging chat turns from the runtime event log.

        Older web/Slack/Discord/Telegram turns may exist in ``runtime-store.json``
        but predate the unified web history database. This importer backfills
        those turns while avoiding obvious duplicates from adapters that already
        persisted directly to ``chat_history.db``.
        """
        imported = 0
        existing_by_conversation: dict[str, dict[tuple[str, str], list[dict[str, Any]]]] = {}
        existing_by_identity: dict[str, dict[tuple[str, str], dict[str, Any]]] = {}
        sorted_turns = sorted(
            (turn for turn in turns if isinstance(turn, dict)),
            key=lambda turn: str(turn.get("created_at") or ""),
        )
        if _exact_terminal_identity and (len(sorted_turns) != 1 or sorted_turns[0].get('history_state') != 'terminal'):
            raise ValueError('Exact projection requires one native terminal event')
        with self._connect(timeout=timeout_seconds) as conn:
            conn.execute('BEGIN IMMEDIATE')
            for turn in sorted_turns:
                conversation_id = str(turn.get("conversation_id") or "").strip()
                if not conversation_id.startswith(("web:", "telegram:", "slack:", "discord:")):
                    continue
                if _is_internal_history_conversation(conversation_id) or turn.get("web_publication_id"):
                    # Web scheduled publications already own a durable history
                    # row. A user may have intentionally removed that row.
                    continue
                created_at = str(turn.get("created_at") or "").strip() or _now()
                user_message = str(turn.get("user_message") or "").strip()
                if turn.get("source") == "cron" or _is_internal_scheduled_task_context(user_message):
                    user_message = ""
                assistant_reply = str(turn.get("assistant_reply") or "").strip()
                if not user_message and not assistant_reply:
                    continue

                runtime_identity = str(turn.get("turn_id") or turn.get("event_id") or "")
                if not runtime_identity:
                    import hashlib
                    runtime_identity = hashlib.sha256(json.dumps(
                        [conversation_id, created_at, user_message, assistant_reply], ensure_ascii=False,
                    ).encode()).hexdigest()
                if conversation_id not in existing_by_conversation:
                    if _exact_terminal_identity:
                        # Two identity-bound rows plus a small legacy tail,
                        # never the full transcript on a selected history read.
                        owned = [row for role in ('user', 'bot') for row in conn.execute(
                            'SELECT id,role,text,metadata,runtime_turn_id FROM messages '
                            'WHERE conversation_id=? AND role=? AND runtime_turn_id=? ORDER BY id LIMIT 1',
                            (conversation_id, role, runtime_identity)).fetchall()]
                        tail = conn.execute('SELECT id,role,text,metadata,runtime_turn_id FROM messages '
                            'WHERE conversation_id=? ORDER BY id DESC LIMIT 8', (conversation_id,)).fetchall()
                        # The app that sent the reply saved it then, without this identity. The chat may have moved on since.
                        moment = _history_revision(created_at)
                        near = [] if moment.year == 1 else conn.execute(
                            'SELECT id,role,text,metadata,runtime_turn_id FROM messages WHERE conversation_id=? '
                            'AND runtime_turn_id IS NULL AND created_at BETWEEN ? AND ? ORDER BY id LIMIT 40',
                            (conversation_id, *(edge.isoformat() for edge in (moment - _SAME_REPLY, moment + _SAME_REPLY)))).fetchall()
                        rows = sorted({row['id']:row for row in [*owned,*tail,*near]}.values(), key=lambda row:row['id'])
                    else:
                        rows = conn.execute(
                        """SELECT id, role, text, metadata, runtime_turn_id FROM messages
                           WHERE conversation_id = ?
                           ORDER BY id ASC""",
                        (conversation_id,),
                        ).fetchall()
                    existing_by_conversation[conversation_id] = {}
                    existing_by_identity[conversation_id] = {}
                    for row in rows:
                        metadata = self._decrypt_row(row)["metadata"]
                        if not isinstance(metadata, dict):
                            metadata = {}
                        key = (str(row["role"]), self._decrypt_text(row["text"]) or "")
                        record = {"id": int(row["id"]), "metadata": metadata, "runtime_turn_id": row["runtime_turn_id"]}
                        existing_by_conversation[conversation_id].setdefault(key, []).append(record)
                        if row['runtime_turn_id']:
                            existing_by_identity[conversation_id].setdefault((row['role'], row['runtime_turn_id']), record)

                channel = _channel_for_conversation(conversation_id)
                channel_label = _channel_label_for_conversation(conversation_id)
                conn.execute(
                    """INSERT OR IGNORE INTO conversations
                       (id, created_at, channel, channel_label)
                       VALUES (?, ?, ?, ?)""",
                    (conversation_id, created_at, channel, channel_label),
                )

                for role, raw_text in (("user", user_message), ("bot", assistant_reply)):
                    if not raw_text:
                        continue
                    safe_text = redact_text(raw_text)
                    key = (role, safe_text)
                    metadata = dict((_artifact_metadata_from_runtime_turn(turn) if role == "bot" else None) or {})
                    terminal_projection = role == 'bot' and turn.get('history_state') == 'terminal'
                    if terminal_projection:
                        metadata.update(history_message_kind='terminal_reply',
                            _runtime_history_projection_at=created_at)
                    candidates = existing_by_conversation[conversation_id].get(key, [])
                    existing = (existing_by_identity[conversation_id].get((role, runtime_identity))
                        if role == 'bot' else None)
                    if existing is None:
                        existing = next((row for row in candidates if row["runtime_turn_id"] == runtime_identity), None)
                    if existing is None:
                        existing = next((row for row in candidates if not row["runtime_turn_id"]), None)
                    if existing is not None:
                        projected_at = existing['metadata'].get('_runtime_history_projection_at')
                        if projected_at:
                            # Native terminal state wins over provisional/older
                            # imports, including their obsolete artifact package.
                            if not terminal_projection or _history_revision(created_at) <= _history_revision(projected_at):
                                continue
                        if terminal_projection:
                            # It may take the place of a page's own error, such as a lost connection.
                            conn.execute('UPDATE messages SET text=?,metadata=?,runtime_turn_id=?,created_at=?,is_error=0 WHERE id=?',
                                (self._encrypt_text(safe_text), self._encrypt_text(json.dumps(metadata,
                                    separators=(',', ':'), sort_keys=True)), runtime_identity, created_at, existing['id']))
                            existing.update(metadata=metadata, runtime_turn_id=runtime_identity)
                            existing_by_identity[conversation_id][(role, runtime_identity)] = existing
                            conn.execute('UPDATE conversations SET last_message_at = CASE '
                                'WHEN last_message_at IS NULL OR last_message_at < ? THEN ? ELSE last_message_at END WHERE id=?',
                                (created_at, created_at, conversation_id))
                            continue
                        # Bind a legacy row to one runtime turn without exposing
                        # internal identity through client artifact metadata.
                        merged = ({**existing["metadata"], **metadata}
                                  if _metadata_weight(metadata) >= _metadata_weight(existing["metadata"])
                                  else {**metadata, **existing["metadata"]})
                        if merged != existing["metadata"] or existing["runtime_turn_id"] != runtime_identity:
                            conn.execute(
                                "UPDATE messages SET metadata = ?, runtime_turn_id = ? WHERE id = ?",
                                (self._encrypt_text(json.dumps(merged, separators=(",", ":"), sort_keys=True))
                                 if merged else None, runtime_identity, existing["id"]),
                            )
                            existing["metadata"] = merged
                            existing["runtime_turn_id"] = runtime_identity
                        existing_by_identity[conversation_id][(role, runtime_identity)] = existing
                        continue
                    metadata_text = json.dumps(metadata, separators=(",", ":"), sort_keys=True) if metadata else None
                    if role == "user":
                        existing_title = conn.execute(
                            "SELECT title FROM conversations WHERE id = ?", (conversation_id,)
                        ).fetchone()
                        if existing_title and not existing_title["title"]:
                            conn.execute(
                                "UPDATE conversations SET title = ? WHERE id = ?",
                                (self._encrypt_text(_make_title(safe_text)), conversation_id),
                            )
                    conn.execute(
                        "INSERT INTO messages (conversation_id, role, text, metadata, is_error, created_at, runtime_turn_id) "
                        "VALUES (?, ?, ?, ?, 0, ?, ?)",
                        (
                            conversation_id,
                            role,
                            self._encrypt_text(safe_text),
                            self._encrypt_text(metadata_text) if metadata_text else None,
                            created_at,
                            runtime_identity,
                        ),
                    )
                    conn.execute(
                        """UPDATE conversations
                           SET last_message_at = CASE
                               WHEN last_message_at IS NULL OR last_message_at < ? THEN ?
                               ELSE last_message_at
                           END
                           WHERE id = ?""",
                        (created_at, created_at, conversation_id),
                    )
                    record = {"id": int(conn.execute("SELECT last_insert_rowid()").fetchone()[0]),
                        "metadata": metadata, "runtime_turn_id": runtime_identity}
                    existing_by_conversation[conversation_id].setdefault(key, []).append(record)
                    existing_by_identity[conversation_id][(role, runtime_identity)] = record
                    imported += 1
        return imported

    def load_messages(
        self,
        conv_id: str,
        limit: int = 300,
        *,
        local_date: str | None = None,
        _include_runtime_identity: bool = False,
    ) -> list[dict]:
        """Return the last ``limit`` messages in ascending chronological order.

        When ``local_date`` is provided, messages are filtered by the user's
        configured local date rather than by UTC date.
        """
        target_date: datetime | None = None
        if local_date:
            target_date = datetime.strptime(local_date, "%Y-%m-%d")
        started_at = perf_counter()
        with self._connect() as conn:
            if target_date is not None:
                expanded_start = (target_date - timedelta(days=1)).date().isoformat()
                expanded_end = (target_date + timedelta(days=2)).date().isoformat()
                rows = conn.execute(
                    """SELECT id, role, text, metadata, is_error, created_at, runtime_turn_id
                       FROM messages
                       WHERE conversation_id = ?
                         AND created_at >= ? AND created_at < ?
                       ORDER BY id ASC
                       LIMIT ?""",
                    (conv_id, expanded_start, expanded_end, limit),
                ).fetchall()
            else:
                rows = self._newest_message_rows(conn, conv_id, limit)
            results = self._readable_messages(rows)
            if local_date:
                tz = _local_history_timezone()
                results = [
                    row
                    for row in results
                    if _local_date_for_timestamp(row.get("created_at"), tz) == local_date
                ]
            results = _collapse_adjacent_duplicate_bot_messages(results)
            if not _include_runtime_identity:
                for row in results:
                    row.pop("runtime_turn_id", None)
            for row in results:
                if isinstance(row.get('metadata'), dict):
                    row['metadata'].pop('_runtime_history_projection_at', None)
            _log_chat_sqlite_timing("load_messages", started_at, self._path, rows=len(results))
            return results

    @staticmethod
    def _newest_message_rows(conn: sqlite3.Connection, conv_id: str, limit: int) -> list[sqlite3.Row]:
        # A negative limit reads all of them.
        return conn.execute(
            """SELECT id, role, text, metadata, is_error, created_at, runtime_turn_id
               FROM (
                   SELECT * FROM messages
                   WHERE conversation_id = ?
                   ORDER BY id DESC
                   LIMIT ?
               ) sub
               ORDER BY id ASC""",
            (conv_id, limit),
        ).fetchall()

    def message_page(self, conv_id: str, limit: int, *, before: int | None = None,
                     after: int | None = None) -> tuple[list[dict], int | None]:
        """Up to ``limit`` messages next to one message, oldest first. The newest ones without ``before`` and ``after``.

        Also the message to go on from in the same direction, or None at the end of the chat.
        """
        newer = after is not None
        with self._connect() as conn:
            rows = conn.execute(
                f"""SELECT id, role, text, metadata, is_error, created_at, runtime_turn_id FROM messages
                    WHERE conversation_id = ? AND id {'>' if newer else '<'} ? ORDER BY id {'ASC' if newer else 'DESC'} LIMIT ?""",
                (conv_id, after if newer else 2**63 - 1 if before is None else before, limit + 1)).fetchall()
        more = rows[limit - 1]["id"] if len(rows) > limit else None
        rows = rows[:limit] if newer else rows[:limit][::-1]
        return _collapse_adjacent_duplicate_bot_messages(self._readable_messages(rows)), more

    def _readable_messages(self, rows: Iterable[sqlite3.Row]) -> list[dict]:
        return [
            row
            for row in (self._decrypt_row(r) for r in rows)
            if not (row.get("role") == "user" and _is_internal_scheduled_task_context(str(row.get("text") or "")))
        ]

    def load_many_messages(self, conv_ids: Iterable[str], limit: int | None = None) -> dict[str, list[dict]]:
        """`load_messages` with the runtime identity for many conversations, through one connection.

        A search reads every conversation. Opening the file for each one took longer than reading it.
        """
        started_at = perf_counter()
        newest = -1 if limit is None else limit
        with self._connect() as conn:
            rows = {conv_id: self._newest_message_rows(conn, conv_id, newest) for conv_id in conv_ids}
        results = {
            conv_id: _collapse_adjacent_duplicate_bot_messages(self._readable_messages(found))
            for conv_id, found in rows.items()
        }
        _log_chat_sqlite_timing("load_many_messages", started_at, self._path, rows=sum(map(len, results.values())))
        return results

    def message_count(self, conv_id: str) -> int:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM messages WHERE conversation_id = ?", (conv_id,)
            ).fetchone()
            return row[0] if row else 0


# ── Module-level singleton ────────────────────────────────────────────────────

_store: ChatStore | None = None
_store_lock = threading.Lock()


def get_chat_store(*, timeout_seconds: float = 10) -> ChatStore:
    """Return (and lazily initialise) the module-level ChatStore singleton."""
    global _store
    if _store is None:
        if not _store_lock.acquire(timeout=timeout_seconds):
            raise storage_busy_error()
        try:
            if _store is None:
                _store = ChatStore(timeout_seconds=timeout_seconds)
        finally:
            _store_lock.release()
    return _store
