"""Read chat turns whose text is encrypted inside the runtime database.

Only the fields that SQL uses to find a turn are readable in such a row. Everything else is in one
encrypted value, and the key is the one that protects saved memory. This version reads these rows but
does not write them, so that the version that starts writing them has one before it to go back to.
"""
from __future__ import annotations

from collections.abc import Iterable, Iterator
from hashlib import sha256
import json
import logging
from pathlib import Path
import sqlite3

from cryptography.fernet import Fernet, InvalidToken

from nullion.sqlite_connections import table_exists

logger = logging.getLogger(__name__)

_FIELD = "encrypted_text_v1"
_MARK = f'"{_FIELD}": "'
_ciphers: dict[str, tuple[object, Fernet]] = {}
# Which readable row a stored one stands for, as fingerprints. A save compares every row, and opening one costs more.
_opened: dict[bytes, bytes] = {}


class UnreadableChatRow(ValueError):
    """The row is damaged or needs another key than the saved one."""


def _cipher(path: Path) -> Fernet:
    """A missing or locked key raises KeyStorageError, as for saved memory."""
    from nullion.runtime_persistence import _runtime_memory_cipher_for, _runtime_memory_key_path

    key_path = _runtime_memory_key_path(path)
    try:
        stat = key_path.stat()
        version = stat.st_ino, stat.st_size, stat.st_mtime_ns
    except OSError:
        version = None  # The key is in the system's own key storage.
    known = _ciphers.get(str(key_path))
    if known is None or known[0] != version:
        known = _ciphers[str(key_path)] = version, _runtime_memory_cipher_for(path)
    return known[1]


def _fingerprint(raw: str) -> bytes:
    return sha256(raw.encode("utf-8", "surrogatepass")).digest()


def is_encrypted_chat_row(raw: str) -> bool:
    # The text search is only a quick first check. A tool result could hold a field of the same name.
    if _MARK not in raw:
        return False
    row = json.loads(raw)
    return isinstance(row, dict) and isinstance(row.get(_FIELD), str)


def decrypt_chat_row(path: str | Path, raw: str) -> str:
    """Return the row as it was before encryption. Readable rows come back unchanged."""
    if not is_encrypted_chat_row(raw):
        return raw
    row = json.loads(raw)
    try:
        text = json.loads(_cipher(Path(path)).decrypt(row.pop(_FIELD).encode("ascii", "replace")))
    except (InvalidToken, ValueError) as exc:
        raise UnreadableChatRow("The saved key does not open this chat turn.") from exc
    readable = json.dumps({**row, **text}, sort_keys=True)
    _opened[_fingerprint(raw)] = _fingerprint(readable)
    return readable


def same_chat_row(path: str | Path, stored: str | None, readable: str | None) -> bool:
    """Whether a stored row already holds this content. An encrypted one is opened only the first time."""
    if stored == readable:
        return True
    if stored is None or readable is None or _MARK not in stored:
        return False
    known = _opened.get(_fingerprint(stored))
    return known == _fingerprint(readable) if known else readable_or_stored(path, stored) == readable


def readable_or_stored(path: str | Path, raw: str) -> str:
    """A row that cannot be opened stays as stored, so it is never taken for an empty turn."""
    try:
        return decrypt_chat_row(path, raw)
    except ValueError:
        return raw


def read_chat_rows(path: str | Path, payloads: Iterable[str]) -> Iterator[dict]:
    """Decode saved conversation rows and leave out those that the key does not open."""
    for raw in payloads:
        try:
            yield json.loads(decrypt_chat_row(path, raw))
        except UnreadableChatRow:
            logger.warning("A saved chat turn could not be decrypted; it stays in the database")


def encrypted_chat_sample(conn: sqlite3.Connection) -> str | None:
    """One saved value that only the existing key opens."""
    for table in ("conversation_events", "runtime_suspended_turns"):
        if not table_exists(conn, table):
            continue
        for raw, in conn.execute(
                f"SELECT payload FROM {table} WHERE instr(payload, ?) ORDER BY rowid DESC", (_MARK,)):
            if is_encrypted_chat_row(raw):
                return json.loads(raw)[_FIELD]
    return None
