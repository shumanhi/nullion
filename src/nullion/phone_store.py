"""What this installation knows about its phones: its own key, who has which phone, and what still has to reach them.

The web page, the scheduler and the phone service are separate programs, so they meet in this small database. It
holds no messages. Those are in the encrypted chat history, and a row here only names them. The private key and the
token of the meeting room are encrypted like the chat history.
"""
from __future__ import annotations

from contextlib import contextmanager
from collections.abc import Callable, Collection
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import json
import mimetypes
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import time

from nullion.chat_store import get_chat_store
from nullion.phone_envelopes import b64, load_private_key, new_private_key, public_text
from nullion.runtime_home import nullion_runtime_home
from nullion.sqlite_connections import sqlite_connection
from nullion.users import phone_chat_id

CODE_SECONDS = 600
LINK_SECONDS = 86400            # For somebody who isn't here to scan a code.
FILE_DAYS = 30
MAX_FILE = 25 * 1024 * 1024
_MAX_UPLOADS = 5 * MAX_FILE     # Per phone, for files whose message has not come yet.
_MAX_WAITING = 20
_MAX_KEPT = 40 * MAX_FILE       # Copies per person. The oldest go first.
_SCHEMA = """
CREATE TABLE IF NOT EXISTS installation (id INTEGER PRIMARY KEY CHECK (id = 1), private_key TEXT NOT NULL, token TEXT NOT NULL,
    push_key TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS own_server (id INTEGER PRIMARY KEY CHECK (id = 1), address TEXT NOT NULL, name TEXT NOT NULL,
    account TEXT NOT NULL, key TEXT);
CREATE TABLE IF NOT EXISTS service (id INTEGER PRIMARY KEY CHECK (id = 1), online INTEGER NOT NULL, at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS phones (
    phone TEXT PRIMARY KEY, user_id TEXT NOT NULL, name TEXT NOT NULL, paired_at REAL NOT NULL, seen_at REAL,
    push TEXT, announced INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS codes (id TEXT PRIMARY KEY, secret TEXT NOT NULL, user_id TEXT NOT NULL, expires_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS changes (
    id INTEGER PRIMARY KEY AUTOINCREMENT, user_id TEXT NOT NULL, message_id INTEGER, at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS files (
    id TEXT PRIMARY KEY, user_id TEXT NOT NULL, chat TEXT NOT NULL, name TEXT NOT NULL, media_type TEXT NOT NULL, at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS chats (user_id TEXT PRIMARY KEY, chat TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS requests (id TEXT PRIMARY KEY, user_id TEXT NOT NULL, open INTEGER NOT NULL, at REAL NOT NULL, approval TEXT);
CREATE TABLE IF NOT EXISTS told (request TEXT PRIMARY KEY, at REAL NOT NULL);
"""
# Columns that an older file doesn't have, with the value for what is already in it.
_ADDED = (("phones", "announced", "INTEGER NOT NULL", "1"), ("files", "chat", "TEXT NOT NULL", "''"))

_UPLOAD_ID = re.compile(r"[0-9a-f-]{36}")
_PHONE = "phone, user_id, name, paired_at, seen_at"
_DEVICES = frozenset({"iPhone", "iPad", "Android phone", "Browser"})  # What the page calls the device it runs on.


@dataclass(frozen=True, slots=True)
class Phone:
    phone: str      # Its public key.
    user_id: str
    name: str
    paired_at: float
    seen_at: float | None

    def __post_init__(self):
        if self.name not in _DEVICES:
            object.__setattr__(self, "name", "Phone")


_SOUNDS, _UPLOADS = "phone-sounds", "phone-uploads"


class PhoneStore:
    def __init__(self, home: Path | None = None):
        self.home = home or nullion_runtime_home()
        self.path = self.home / "phone.db"
        self.files = self.home / "phone-files"
        self.uploads = self.home / _UPLOADS
        self.sounds = self.home / _SOUNDS      # Voice messages while they become words.
        if not self.path.exists():
            self.home.mkdir(parents=True, exist_ok=True)
            os.close(os.open(self.path, os.O_WRONLY | os.O_CREAT, 0o600))
        with self._db() as db:
            db.executescript(_SCHEMA)
            for table, column, kind, known in _ADDED:
                if column not in {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}:
                    db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {kind} DEFAULT {known}")

    @contextmanager
    def _db(self):
        with sqlite_connection(self.path, timeout=10) as db:
            db.row_factory = sqlite3.Row
            yield db

    # ── This installation ──────────────────────────────────────────────────
    def installation(self) -> tuple[object, str]:
        """The private key, and the token that owns the room at the meeting server."""
        return self._keys()[:2]

    def push_key(self):
        """The key that signs alerts. It has no other use."""
        return self._keys()[2]

    def _keys(self) -> tuple[object, str, object]:
        history = get_chat_store()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT private_key, token, push_key FROM installation").fetchone()
            if row is None:
                kept = new_private_key(), secrets.token_urlsafe(32), new_private_key()
                db.execute("INSERT INTO installation VALUES (1, ?, ?, ?)", tuple(map(history.encrypt, kept)))
            else:
                kept = tuple(map(history.decrypt, row))
        return load_private_key(kept[0]), kept[1], load_private_key(kept[2])

    # ── A server in the person's own Cloudflare account ────────────────────
    def own_server(self) -> dict | None:
        with self._db() as db:
            row = db.execute("SELECT address, name, account, key FROM own_server").fetchone()
        return {**dict(row), "key": get_chat_store().decrypt(row["key"]) if row["key"] else ""} if row else None

    def keep_own_server(self, address: str, name: str, account: str, key: str = "") -> None:
        """``key`` only if the person wants Nullion to update the server by itself."""
        with self._db() as db:
            db.execute("INSERT OR REPLACE INTO own_server VALUES (1, ?, ?, ?, ?)",
                       (address, name, account, get_chat_store().encrypt(key) if key else None))

    def forget_own_server(self) -> None:
        with self._db() as db:
            db.execute("DELETE FROM own_server")

    def pairing_address(self, server: str, user_id: str, seconds: float = CODE_SECONDS) -> str:
        """The address behind the QR code, or the link to send. It pairs one phone with one person, once and in time."""
        key, token = self.installation()
        secret = b64(secrets.token_bytes(24))
        with self._db() as db:
            # A new code replaces the one that person had. Its secret is of no use after its time or one phone.
            db.execute("DELETE FROM codes WHERE user_id = ? OR expires_at < ?", (user_id, time.time()))
            db.execute("INSERT INTO codes VALUES (?, ?, ?, ?)",
                       (_code_id(secret), get_chat_store().encrypt(secret), user_id, time.time() + seconds))
        return f"{server.rstrip('/')}/#{room_of(token)}.{public_text(key)}.{secret}"

    def waiting_codes(self) -> dict[str, float]:
        """Who has a code or link that still works, and until when."""
        with self._db() as db:
            return {row["user_id"]: row["expires_at"] for row in db.execute(
                "SELECT user_id, expires_at FROM codes WHERE expires_at > ?", (time.time(),))}

    def withdraw_code(self, user_id: str) -> None:
        with self._db() as db:
            db.execute("DELETE FROM codes WHERE user_id = ?", (user_id,))

    def forget_phones(self) -> None:
        """For another server: a phone keeps what it knows per address, so every phone is paired again there."""
        with self._db() as db:
            db.execute("DELETE FROM phones")
            db.execute("DELETE FROM codes")
        self.clean_files(())

    def move(self, token: str) -> None:
        """Another room at the meeting server. Who knows the old one, such as a lost phone, can't even knock any more."""
        self.installation()
        with self._db() as db:
            db.execute("UPDATE installation SET token = ?", (get_chat_store().encrypt(token),))
        self.forget_phones()

    def open_codes(self) -> list[tuple[str, str]]:
        with self._db() as db:
            rows = db.execute("SELECT secret, user_id FROM codes WHERE expires_at > ?", (time.time(),)).fetchall()
        return [(get_chat_store().decrypt(row["secret"]), row["user_id"]) for row in rows]

    def pair(self, secret: str, phone: str, name: str) -> Phone | None:
        """Use up a code. None if another phone was faster or the code ran out."""
        now = time.time()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("DELETE FROM codes WHERE id = ? AND expires_at > ? RETURNING user_id", (_code_id(secret), now)).fetchone()
            if row is None:
                return None
            paired = Phone(phone, row["user_id"], name, now, None)
            db.execute("INSERT OR REPLACE INTO phones (phone, user_id, name, paired_at, announced) VALUES (?, ?, ?, ?, 0)",
                       (phone, paired.user_id, paired.name, now))
        return paired

    # ── Phones ─────────────────────────────────────────────────────────────
    def phones(self, user_id: str | None = None) -> list[Phone]:
        with self._db() as db:
            return [Phone(**row) for row in db.execute(
                f"SELECT {_PHONE} FROM phones WHERE ? IS NULL OR user_id = ? ORDER BY paired_at", (user_id, user_id))]

    def phone(self, phone: str) -> Phone | None:
        with self._db() as db:
            row = db.execute(f"SELECT {_PHONE} FROM phones WHERE phone = ?", (phone,)).fetchone()
        return Phone(**row) if row else None

    def unannounced(self) -> list[Phone]:
        """Phones of other people that the owner hasn't been told about."""
        with self._db() as db:
            return [Phone(**row) for row in db.execute(f"SELECT {_PHONE} FROM phones WHERE NOT announced AND user_id != 'admin'")]

    def announced(self, phone: Phone) -> None:
        with self._db() as db:
            db.execute("UPDATE phones SET announced = 1 WHERE phone = ? AND paired_at = ?", (phone.phone, phone.paired_at))

    def seen(self, phone: str) -> None:
        with self._db() as db:
            db.execute("UPDATE phones SET seen_at = ? WHERE phone = ?", (time.time(), phone))

    def remove(self, phone: str) -> bool:
        with self._db() as db:
            removed = db.execute("DELETE FROM phones WHERE phone = ?", (phone,)).rowcount > 0
        self.clean_files({phone.user_id for phone in self.phones()})
        shutil.rmtree(self._upload_folder(phone), ignore_errors=True)
        return removed

    # ── Chats ──────────────────────────────────────────────────────────────
    def current_chat(self, user_id: str) -> str:
        """The conversation that the person's phones show and that everything new goes to."""
        with self._db() as db:
            row = db.execute("SELECT chat FROM chats WHERE user_id = ?", (user_id,)).fetchone()
        return row["chat"] if row else phone_chat_id(user_id)

    def use_chat(self, user_id: str, chat: str) -> None:
        with self._db() as db:
            db.execute("INSERT OR REPLACE INTO chats VALUES (?, ?)", (user_id, chat))

    def set_push(self, phone: str, subscription: dict | None) -> None:
        """Where alerts for this phone go while its app is closed."""
        saved = get_chat_store().encrypt(json.dumps(subscription)) if subscription else None
        with self._db() as db:
            db.execute("UPDATE phones SET push = ? WHERE phone = ?", (saved, phone))

    def push(self, phone: str) -> dict | None:
        with self._db() as db:
            row = db.execute("SELECT push FROM phones WHERE phone = ?", (phone,)).fetchone()
        return json.loads(get_chat_store().decrypt(row["push"])) if row and row["push"] else None

    # ── The state of the phone service, for the Settings page ──────────────
    def report(self, online: bool) -> None:
        with self._db() as db:
            db.execute("INSERT OR REPLACE INTO service VALUES (1, ?, ?)", (online, time.time()))

    def reported(self) -> tuple[bool, float]:
        with self._db() as db:
            row = db.execute("SELECT online, at FROM service").fetchone()
        return (bool(row["online"]), row["at"]) if row else (False, 0.0)

    # ── What still has to reach a phone ────────────────────────────────────
    def announce(self, user_id: str, message_id: int | None = None) -> None:
        """Tell the phone service about a new message, or without one about a new request for the person's OK."""
        with self._db() as db:
            db.execute("INSERT INTO changes (user_id, message_id, at) VALUES (?, ?, ?)", (user_id, message_id, time.time()))
            db.execute("DELETE FROM changes WHERE at < ?", (time.time() - 7 * 86400,))

    def last_change(self) -> int:
        with self._db() as db:
            return db.execute("SELECT COALESCE(MAX(id), 0) FROM changes").fetchone()[0]

    def changes(self, after: int) -> list[sqlite3.Row]:
        with self._db() as db:
            return db.execute("SELECT id, user_id, message_id FROM changes WHERE id > ? ORDER BY id", (after,)).fetchall()

    # ── Requests, so that a message sent twice is answered once ────────────
    def known(self, request: str) -> bool:
        with self._db() as db:
            return db.execute("SELECT 1 FROM requests WHERE id = ?", (request,)).fetchone() is not None

    def begin(self, request: str, user_id: str) -> bool:
        with self._db() as db:
            for table in ("requests", "told"):
                db.execute(f"DELETE FROM {table} WHERE at < ?", (time.time() - 30 * 86400,))
            return db.execute("INSERT OR IGNORE INTO requests VALUES (?, ?, 2, ?, NULL)", (request, user_id, time.time())).rowcount > 0

    # Until its message is saved (2), only the phone has it. Then it is open (1), and in the end done (0).
    def saved(self, request: str) -> None:
        with self._db() as db:
            db.execute("UPDATE requests SET open = 1 WHERE id = ? AND open = 2", (request,))

    def is_saved(self, request: str) -> bool:
        with self._db() as db:
            return db.execute("SELECT 1 FROM requests WHERE id = ? AND open < 2", (request,)).fetchone() is not None

    # A message that can't be saved comes again with every connection. The person hears of it once.
    def is_told(self, request: str) -> bool:
        with self._db() as db:
            return db.execute("SELECT 1 FROM told WHERE request = ?", (request,)).fetchone() is not None

    def tell(self, request: str) -> None:
        with self._db() as db:
            db.execute("INSERT OR IGNORE INTO told VALUES (?, ?)", (request, time.time()))

    def forget_unsaved(self) -> None:
        """At the start: nobody works on these any more. The phone sends its messages again, and the sounds were only copies."""
        with self._db() as db:
            db.execute("DELETE FROM requests WHERE open = 2")
        shutil.rmtree(self.sounds, ignore_errors=True)

    def finish(self, request: str) -> None:
        with self._db() as db:
            db.execute("DELETE FROM requests WHERE id = ? AND open = 2", (request,))
            db.execute("UPDATE requests SET open = 0 WHERE id = ?", (request,))

    def wait_for_approval(self, request: str, approval: str) -> None:
        """Remember which card a request ended with, so that a typed number can answer it."""
        with self._db() as db:
            db.execute("UPDATE requests SET approval = ? WHERE id = ?", (approval, request))

    def approval_of(self, request: str | None) -> str | None:
        with self._db() as db:
            row = db.execute("SELECT approval FROM requests WHERE id = ?", (request,)).fetchone()
        return row["approval"] if row else None

    def open_requests(self, user_id: str | None = None) -> list[tuple[str, str]]:
        with self._db() as db:
            return [tuple(row) for row in db.execute(
                "SELECT id, user_id FROM requests WHERE open > 0 AND (? IS NULL OR user_id = ?) ORDER BY at", (user_id, user_id))]

    # ── Files ──────────────────────────────────────────────────────────────
    def keep_file(self, user_id: str, source: Path, chat: str | None = None) -> dict[str, str]:
        """Keep a copy until the phone fetches it, because the original can change or go."""
        self.files.mkdir(mode=0o700, exist_ok=True)
        name, file = source.name, secrets.token_urlsafe(18)
        media_type = mimetypes.guess_type(name)[0] or "application/octet-stream"
        with source.open("rb") as original, os.fdopen(
                os.open(self.files / file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as copy:
            shutil.copyfileobj(original, copy)
        with self._db() as db:
            db.execute("INSERT INTO files (id, user_id, chat, name, media_type, at) VALUES (?, ?, ?, ?, ?, ?)",
                       (file, user_id, chat or self.current_chat(user_id), name, media_type, time.time()))
            self._keep_within_limit(db, user_id)
        return {"id": file, "name": name, "media_type": media_type, "size": source.stat().st_size}

    def _keep_within_limit(self, db, user_id: str) -> None:
        kept = 0
        for row in db.execute("SELECT id FROM files WHERE user_id = ? ORDER BY at DESC, rowid DESC", (user_id,)).fetchall():
            path = self.files / row["id"]
            kept += path.stat().st_size if path.is_file() else 0
            if kept > _MAX_KEPT:
                db.execute("DELETE FROM files WHERE id = ?", (row["id"],))
                path.unlink(missing_ok=True)

    def file(self, user_id: str, file: str) -> Path | None:
        """The file, only for the person it was sent to."""
        with self._db() as db:
            row = db.execute("SELECT id FROM files WHERE id = ? AND user_id = ?", (file, user_id)).fetchone()
        path = self.files / row["id"] if row else None
        return path if path is not None and path.is_file() else None

    # Files from a phone come in parts and wait here for the message they belong to.
    def _upload_folder(self, phone: str) -> Path:
        return self.uploads / _code_id(phone)[:32]

    def upload(self, phone: str, file: object) -> Path | None:
        """Where a file of this phone is or will be. The phone chooses the ID, so it can't be anything else."""
        return self._upload_folder(phone) / file if isinstance(file, str) and _UPLOAD_ID.fullmatch(file) else None

    def add_to_upload(self, phone: str, file: object, size: object, at: object, part: bytes) -> int | None:
        """Take the next part. Returns how much is here, so the phone knows where to go on, or None if it can't be taken."""
        path = self.upload(phone, file)
        if path is None or type(size) is not int or not 0 < size <= MAX_FILE:
            return None
        self.uploads.mkdir(mode=0o700, exist_ok=True)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        waiting = [other.stat().st_size for other in path.parent.iterdir() if other != path]
        if len(waiting) >= _MAX_WAITING:
            return None
        here = path.stat().st_size if path.exists() else 0
        if sum(waiting) + here + len(part) > _MAX_UPLOADS or here + len(part) > size:
            return None                  # Before the file is made, so nothing is left of a refused one.
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600), "ab") as target:
            return here + target.write(part) if at == here else here

    def drop_uploads(self, phone: str, files: Collection[str]) -> None:
        for file in files:
            if path := self.upload(phone, file):
                path.unlink(missing_ok=True)

    def forget_files(self, belongs: Callable[[datetime], bool], chats: Collection[str] | None = None) -> None:
        """Somebody deleted chats. The copies of the files that were in them go too."""
        with self._db() as db:
            for row in db.execute("SELECT id, chat, at FROM files").fetchall():
                if (chats is None or row["chat"] in chats) and belongs(datetime.fromtimestamp(row["at"], UTC)):
                    db.execute("DELETE FROM files WHERE id = ?", (row["id"],))
                    (self.files / row["id"]).unlink(missing_ok=True)

    def clean_files(self, user_ids: Collection[str]) -> None:
        """Keep copies only for these people, only for some weeks, and none that nothing names any more."""
        now = time.time()
        with self._db() as db:
            for row in db.execute("SELECT id, user_id, at FROM files").fetchall():
                if row["user_id"] not in user_ids or row["at"] < now - FILE_DAYS * 86400:
                    db.execute("DELETE FROM files WHERE id = ?", (row["id"],))
            named = {row["id"] for row in db.execute("SELECT id FROM files")}
        for path in self.files.iterdir() if self.files.is_dir() else ():
            # A new copy is there before its name is.
            if path.name not in named and (path.stat().st_mtime < now - 3600 or not user_ids):
                path.unlink(missing_ok=True)
        _clear_uploads(self.uploads, 86400 if user_ids else None)


def _code_id(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


def room_of(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _database_exists() -> bool:
    return (nullion_runtime_home() / "phone.db").exists()


def users_with_phones(settings=None) -> frozenset[str]:
    """Whose phones can be reached: nobody's while the phone app is off. Without a phone nothing is created here."""
    if not _database_exists():
        return frozenset()
    if settings is None:
        from nullion.config import load_settings

        settings = load_settings()
    if not getattr(getattr(settings, "phone", None), "enabled", False):
        return frozenset()
    return frozenset(phone.user_id for phone in PhoneStore().phones())


def forget_files_of_chats(belongs: Callable[[datetime], bool], conversation_ids: Collection[str] | None = None) -> None:
    """For deleted chats, whichever app they are from."""
    if _database_exists():
        PhoneStore().forget_files(belongs, conversation_ids)


def _clear_uploads(uploads: Path, older_than: float | None) -> None:
    """Files whose message never came."""
    for path in uploads.glob("*/*"):
        try:
            if older_than is None or path.stat().st_mtime < time.time() - older_than:
                path.unlink(missing_ok=True)
        except FileNotFoundError:
            pass            # Its message came just now.


def clear_leftovers() -> None:
    """What a crash or an unfinished message left behind, also while the phone app is off. Something newer may still be in use."""
    _clear_uploads(nullion_runtime_home() / _UPLOADS, 86400)
    for place in (nullion_runtime_home() / _SOUNDS).glob("*"):
        try:
            if place.stat().st_mtime < time.time() - 3600:
                shutil.rmtree(place, ignore_errors=True)
        except FileNotFoundError:
            pass            # It was finished just now.


def own_server_address() -> str:
    if not _database_exists():
        return ""
    with PhoneStore()._db() as db:
        row = db.execute("SELECT address FROM own_server").fetchone()
    return row["address"] if row else ""
