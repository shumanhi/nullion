"""One stored result for everything Nullion sends on its own, shown in every app its person uses.

A job report, a reminder, a tracker alert or a notice is stored here once, with its files. Each app of the person then
gets that same text and those same files, and has its own state: an app that can't be reached catches up later, and the
others don't wait for it. What was sent once is never sent again, also after a restart in the middle of sending. Once no
app waits any more, the text and the copies of the files are removed. The chats have them.

An app is one place a person reads: "telegram:<chat>", "slack:<user>", "discord:<channel>", "phone:<person>" or "web".
A new app needs an entry in ``apps_of_person`` and a way to send in ``AppDeliveries._send``. Nothing else here knows single apps.
"""
from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import sqlite3
import time

from cryptography.fernet import Fernet, InvalidToken

from nullion.artifacts import artifact_format_extension, artifact_root_for_principal, file_digest
from nullion.delivery_acknowledgement import UnconfirmedDelivery
from nullion.sqlite_connections import is_storage_busy, sqlite_connection

logger = logging.getLogger(__name__)

WEB = "web"
ADMIN = "telegram_chat"  # How messaging_delivery_targets_for_workspace names the owner, on every platform.
APP_NAMES = {WEB: "the web app", "telegram": "Telegram", "slack": "Slack", "discord": "Discord", "phone": "the phone app"}
_SAVES_ITS_OWN_CHAT = frozenset({"phone"})  # The delivery itself puts the message into the chat.

DELIVERED, OPEN, REFUSED_FILES, UNKNOWN = "delivered", "open", "refused_files", "unknown"
DEFERRED = "deferred"  # The web chat's own publication has it and saves it as soon as the history is free.
_FIRST_STATE = {DELIVERED: "sent", DEFERRED: "publishing", OPEN: "pending", REFUSED_FILES: "text_only", UNKNOWN: "unconfirmed"}
_WAITING = ("pending", "text_only")
_FIRST_PAUSE, _LONGEST_PAUSE = 30, 30 * 60
_GIVE_UP_AFTER = 3 * 24 * 3600
_KEEP_RECORDS = 30 * 24 * 3600
_SAY_IT_IS_LATE_AFTER = 10 * 60
_IS_BEING_SENT = 3600  # After so long a started message counts as broken off.
_IS_HELD = 600  # For so long only the process that stored a message may send it.
_CARD_IS_TAPPED = 60
_WEB_IS_THERE = 90
_STILL_RUNS = 120  # Its program says so every few seconds. Without that it broke off.
_DISCORD_UPLOAD_LIMIT = 10 * 1024 * 1024
_SEALED_FOLDER = ".app-deliveries"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS results (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
    created_at REAL NOT NULL, workspace_id TEXT NOT NULL, payload TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS results_open ON results (id) WHERE done=0;
CREATE TABLE IF NOT EXISTS app_states (result_id TEXT NOT NULL, app TEXT NOT NULL, state TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0, retry_at REAL NOT NULL DEFAULT 0, conversation_id TEXT,
    alerted INTEGER NOT NULL DEFAULT 0, sent_at REAL, sender TEXT, PRIMARY KEY (result_id, app));
CREATE INDEX IF NOT EXISTS app_states_open ON app_states (state, retry_at) WHERE state IN ('pending','text_only');
CREATE TABLE IF NOT EXISTS cards (kind TEXT NOT NULL, record_id TEXT NOT NULL, app TEXT NOT NULL, message_id TEXT NOT NULL,
    created_at REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, retry_at REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (kind, record_id, app, message_id));
CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, app TEXT NOT NULL, payload TEXT NOT NULL,
    seen_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS web_process (id INTEGER PRIMARY KEY CHECK (id=1), seen_at REAL NOT NULL);
"""
_IS_OPEN = "EXISTS (SELECT 1 FROM app_states a WHERE a.result_id=results.id AND a.state IN ('pending','text_only','sending'))"


def app_name(app: str) -> str:
    channel = app.partition(":")[0]
    return APP_NAMES.get(channel, channel.title())


def app_of_chat(chat_id: object) -> str:
    """Return the app a conversation belongs to. Every web chat is the web app."""
    from nullion.users import parse_messaging_chat

    if (chat := parse_messaging_chat(chat_id)) is not None:
        return f"{chat.channel}:{chat.target_id}"
    text = str(chat_id or "").strip()
    return WEB if text == WEB or text.startswith("web:") else f"telegram:{text}" if text and ":" not in text else text


def deliveries_path(runtime_path: object) -> Path | None:
    from nullion.runtime_persistence import RUNTIME_SQLITE_SUFFIXES

    path = Path(str(runtime_path or ""))
    if path.suffix.lower() not in RUNTIME_SQLITE_SUFFIXES:
        return None
    return path.with_name(f"{path.stem}.app-deliveries.db")


@dataclass(frozen=True)
class SharedResult:
    """What a person gets. ``kind`` and ``facts`` are typed and say how a chat keeps it."""
    id: str
    workspace_id: str
    text: str
    kind: str  # report, reminder, tracker, notice or approval
    files: tuple[str, ...] = ()
    principal_id: str = ""  # Whose files these are.
    facts: Mapping[str, object] = field(default_factory=dict)
    expected_digests: Mapping[str, str] | None = None


def _connected(target, settings) -> bool:
    from nullion.reminder_delivery import _target_has_delivery_credentials

    switch = {"telegram": "chat_enabled"}.get(target.channel, "enabled")
    return (_target_has_delivery_credentials(target, settings)
            and bool(getattr(getattr(settings, target.channel, None), switch, False)))


def _private(target, settings) -> bool:
    """Only a chat that nobody else reads. A Discord ID says nothing about that, so ``_send`` asks Discord."""
    from nullion.users import is_same_persons_private_chat

    # A phone is paired with one person, and its ID is that person.
    return target.channel in {"discord", "phone"} or is_same_persons_private_chat(
        f"{target.channel}:{target.target_id}", settings, principal_id=target.principal_id)


def apps_of_person(workspace_id: str, settings, *, came_from: str = "") -> tuple[str, ...]:
    """Return every app of the person a result is for. ``came_from`` is the app or chat it was made for."""
    from nullion.users import messaging_delivery_targets_for_workspace

    targets = messaging_delivery_targets_for_workspace(workspace_id, settings=settings)
    asked = next((t.principal_id for t in targets if f"{t.channel}:{t.target_id}" == came_from), None)
    people = {target.principal_id for target in targets}
    # Two people can share a workspace. Without a chat that says whose result it is, it goes to neither.
    person = asked or (ADMIN if workspace_id == "workspace_admin" else people.pop() if len(people) == 1 else None)
    if person is None:
        return ()
    apps = [f"{target.channel}:{target.target_id}" for target in targets
            if target.principal_id == person and _connected(target, settings) and _private(target, settings)]
    # Members have no web chat of their own.
    return (*([WEB] if person == ADMIN and workspace_id == "workspace_admin" else []), *dict.fromkeys(apps))


def _upload_limit(channel: str) -> int | None:
    from nullion.messaging_adapters import telegram_attachment_upload_limit_bytes

    return {"telegram": telegram_attachment_upload_limit_bytes(), "discord": _DISCORD_UPLOAD_LIMIT}.get(channel)


class AppDeliveries:
    """Store results and bring them to every app. Any process may store. The web process sends what is open, and without
    one the others do (``stand_in_for_web``)."""

    def __init__(self, runtime, *, load_settings: Callable[[], object], save_web: Callable[..., str] | None = None,
                 alert_web: Callable[[dict], None] | None = None):
        self.runtime = runtime
        self.path = deliveries_path(getattr(runtime, "checkpoint_path", None))
        self.load_settings = load_settings
        self.save_web = save_web
        self.alert_web = alert_web
        self._ready = False

    def _connect(self):
        if not self._ready or not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with sqlite_connection(self.path, timeout=10) as db:
                db.executescript(_SCHEMA)
            os.chmod(self.path, 0o600)
            self._ready = True
        return sqlite_connection(self.path, timeout=10)

    @staticmethod
    def _cipher() -> Fernet:
        from nullion.web_cron_publication import WebCronPublication

        return WebCronPublication._cipher()

    # Storing

    def share(self, result: SharedResult, *, came_from: str, state: str, settled: Mapping[str, str] | None = None,
              conversation_id: str | None = None, always: bool = False) -> bool:
        """Store a result for the other apps of its person and return whether one of them has it or surely gets it.

        ``came_from`` is the app that was tried first and ``state`` what became of it. ``settled`` names further apps
        that were already tried. With an open first app and nobody else, nothing is stored: the caller still decides.
        With ``always`` the caller sends nothing itself, so every open app gets it from here, the first one too.
        """
        if self.path is None or not result.text.strip():
            return False
        try:
            return self._share(result, app_of_chat(came_from), state, dict(settled or {}), conversation_id, always)
        except Exception:
            # The first app keeps its own way. A copy must never break it.
            logger.warning("Could not store a result for the other apps", exc_info=True)
            return False

    def _share(self, result, came_from, state, settled, conversation_id, always=False) -> bool:
        settings = self.load_settings()
        states = {app: "pending" for app in apps_of_person(result.workspace_id, settings, came_from=came_from)}
        others = [app for app in states if app != came_from and app not in settled]
        states.update({app: _FIRST_STATE[was] for app, was in settled.items()})
        states[came_from] = _FIRST_STATE[state]
        already = DELIVERED in settled.values()
        if not others and not already and not always and state in (OPEN, UNKNOWN):
            return False
        waiting = [app for app, value in states.items() if value in _WAITING]
        if not waiting and WEB not in states:
            return False
        # Saving in the web app needs no other server, so it surely arrives while the web app runs.
        surely = already or (WEB in others and self.web_is_there())
        ask_now = not surely and not always and state not in (DELIVERED, DEFERRED) and bool(others)
        now = time.time()
        payload = {"text": result.text, "kind": result.kind, "facts": dict(result.facts), "came_from": came_from,
                   "principal_id": result.principal_id, "files": self._describe(result, waiting)}
        sealed = self._seal(payload)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            stored = db.execute("INSERT OR IGNORE INTO results(id,created_at,workspace_id,payload) VALUES (?,?,?,?)",
                                (result.id, now, result.workspace_id, sealed)).rowcount
            # Tried before without success: the apps that got nothing then are added again, the others keep their state.
            added = db.executemany(
                "INSERT OR IGNORE INTO app_states(result_id,app,state,conversation_id,retry_at,sent_at,sender) VALUES (?,?,?,?,?,?,?)",
                [(result.id, app, value, conversation_id if app == came_from == WEB else None,
                  now + _IS_HELD if ask_now else 0, now if value in ("sent", "publishing") else None, self._sender)
                 for app, value in states.items()]).rowcount
            if added and not stored:
                db.execute("UPDATE results SET payload=?, done=0 WHERE id=?", (sealed, result.id))
            # The same result again, and an app that still waited here has it by now, or may have it.
            db.executemany("UPDATE app_states SET state=?, sent_at=? WHERE result_id=? AND app=? AND state IN ('pending','text_only')",
                           [(value, now if value == "sent" else None, result.id, app)
                            for app, value in states.items() if value != "pending"])
        if not ask_now:
            self._finish(result.id, payload)
            return surely or bool(others)
        try:
            return self._send_now(result, state, payload)
        except Exception:
            # It is stored and goes out later, so the caller must not send it as well.
            logger.warning("Could not send a stored result at once", exc_info=True)
            return True

    def _send_now(self, result: SharedResult, state: str, payload: dict) -> bool:
        """Try every app of a result at once, because its sender has to know whether anybody has it."""
        self.deliver_due(only=result.id)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            # One that is just being sent counts too. If that fails, it is tried again from here.
            somebody = db.execute("SELECT 1 FROM app_states WHERE result_id=? AND state IN ('sent','sending') LIMIT 1",
                                  (result.id,)).fetchone() is not None
            if somebody or state != OPEN:
                db.execute("UPDATE app_states SET retry_at=0 WHERE result_id=? AND attempts=0 AND state IN ('pending','text_only')",
                           (result.id,))
            else:
                # Nobody has it, so the caller goes its own way. What may have arrived stays noted and isn't repeated.
                db.execute("DELETE FROM app_states WHERE result_id=? AND state IN ('pending','text_only')", (result.id,))
        self._finish(result.id, payload)
        return somebody

    def _finish(self, result_id: str, payload: dict | None) -> None:
        """Once no app waits, keep only what an open page is told: the first line, and which files came with it.

        This is tidying up. If it fails, ``clean_up`` does it later, and what was sent or stored stays true.
        """
        try:
            self._tidy_up(result_id, payload)
        except Exception:
            logger.warning("Could not tidy up after a result", exc_info=True)

    def _tidy_up(self, result_id: str, payload: dict | None) -> None:
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM app_states WHERE result_id=? AND state IN ('pending','text_only','sending') LIMIT 1",
                          (result_id,)).fetchone():
                return
            apps = {app for (app,) in db.execute("SELECT app FROM app_states WHERE result_id=?", (result_id,))}
            if not apps:
                db.execute("DELETE FROM results WHERE id=?", (result_id,))
            else:
                rest = self._brief(payload) if payload and WEB in apps else {}
                db.execute("UPDATE results SET payload=?, done=1 WHERE id=? AND done=0", (self._seal(rest), result_id))
        self._remove_copies(result_id, payload)

    def _remove_copies(self, result_id: str, payload: dict | None) -> None:
        if payload and payload.get("files"):
            shutil.rmtree(self._folder(result_id, payload["principal_id"]), ignore_errors=True)

    @staticmethod
    def _brief(payload: dict) -> dict:
        if "text" not in payload:
            return payload
        line = next((part for row in payload["text"].splitlines() if (part := row.replace("**", "").strip(" *#"))), "")
        return {"title": line[:160], "kind": payload["kind"], "file_names": [entry["name"] for entry in payload["files"]]}

    def _seal(self, payload: dict) -> str:
        return self._cipher().encrypt(json.dumps(payload).encode()).decode("ascii")

    def forget_chats(self, belongs: Callable[[datetime], bool], *, conversation_ids: Collection[str] | None = None) -> None:
        """Somebody deleted chats, or what came into them at certain times. Then nothing of its text stays here either,
        and an app that still waits for it gets nothing."""
        if self.path is None or not self.path.exists():
            return
        with self._connect() as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA secure_delete=ON")
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("SELECT a.result_id, a.app, a.state, COALESCE(a.conversation_id,a.app) AS chat, a.sent_at, r.payload "
                              "FROM app_states a JOIN results r ON r.id=a.result_id").fetchall()
            gone = {}
            for row in rows:
                if conversation_ids is not None and row["chat"] not in conversation_ids:
                    continue
                if row["state"] in ("sent", "publishing") and belongs(datetime.fromtimestamp(row["sent_at"], UTC)):
                    gone[row["result_id"]] = row
                elif row["app"] == WEB and row["state"] in _WAITING and conversation_ids is not None:
                    db.execute("UPDATE app_states SET conversation_id=NULL WHERE result_id=? AND app='web'", (row["result_id"],))
            for result_id in gone:
                db.execute("UPDATE app_states SET state='obsolete' WHERE result_id=? AND state IN ('pending','text_only')", (result_id,))
                db.execute("UPDATE results SET payload=?, done=1 WHERE id=?", (self._seal({}), result_id))
        for result_id, row in gone.items():
            self._remove_copies(result_id, self._load(row))

    def wait_for(self, app: str, result: SharedResult) -> None:
        """Keep one message for one app that can't be reached now."""
        if self.path is None:
            return
        payload = {"text": result.text, "kind": result.kind, "facts": dict(result.facts), "came_from": app,
                   "principal_id": result.principal_id, "files": []}
        with self._connect() as db:
            if db.execute("INSERT OR IGNORE INTO results(id,created_at,workspace_id,payload) VALUES (?,?,?,?)",
                          (result.id, time.time(), result.workspace_id, self._seal(payload))).rowcount:
                db.execute("INSERT INTO app_states(result_id,app,state,retry_at) VALUES (?,?,'pending',?)",
                           (result.id, app, time.time() + _FIRST_PAUSE))

    def _describe(self, result: SharedResult, waiting: list[str]) -> list[dict]:
        """Keep a private copy of each file for as long as an app waits. The next run may replace the original."""
        paths = [Path(path).resolve() for path in dict.fromkeys(result.files)]
        if not paths:
            return []
        folder = self._folder(result.id, result.principal_id)
        shared = Path(os.path.commonpath([path.parent for path in paths]))  # A page keeps its pictures beside it.
        limits = [_upload_limit(app.partition(":")[0]) for app in waiting if app != WEB]
        described = []
        for path in paths:
            described.append(entry := {"path": str(path), "name": path.name, "copy": None, "digest": None, "size": 0})
            try:
                entry.update(size=path.stat().st_size, digest=file_digest(path))
                expected = (result.expected_digests or {}).get(str(path))
                if expected and expected != entry["digest"]:
                    entry["digest"] = None  # Not the checked file any more.
                elif any(limit is None or entry["size"] <= limit for limit in limits):
                    copy = folder / path.relative_to(shared)
                    copy.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(path, copy)
                    entry["copy"] = str(copy)
            except OSError:
                logger.warning("Could not keep a copy of a file for the other apps", exc_info=True)
        return described

    @staticmethod
    def _folder(result_id: str, principal_id: str) -> Path:
        name = hashlib.sha256(result_id.encode()).hexdigest()[:20]
        return artifact_root_for_principal(principal_id or None) / _SEALED_FOLDER / name

    def _load(self, row) -> dict | None:
        try:
            return json.loads(self._cipher().decrypt(row["payload"].encode()))
        except (InvalidToken, ValueError):
            logger.warning("Could not read a stored result", exc_info=True)
            return None

    @staticmethod
    def _allowed_apps(row, payload: dict, settings) -> tuple[str, ...]:
        """The person may have disconnected an app or left since then. The owner's job may also report to a channel."""
        apps = apps_of_person(row["workspace_id"], settings, came_from=payload["came_from"])
        return (*apps, payload["came_from"]) if row["workspace_id"] == "workspace_admin" else apps

    # Sending

    def recover(self) -> None:
        """After a restart nobody knows whether a message this process had started arrived. It isn't sent again.
        What it had only stored goes out now. Other processes may still be running, so theirs is left alone."""
        if self.path is not None and self.path.exists():
            with self._connect() as db:
                db.execute("UPDATE app_states SET retry_at=0 WHERE sender=? AND attempts=0 AND state IN ('pending','text_only')",
                           (self._sender,))
            self._give_up_broken_sends("sender=?", self._sender)

    def _give_up_broken_sends(self, condition: str, value: object) -> None:
        with self._connect() as db:
            db.execute("UPDATE app_states SET state=CASE WHEN app='web' THEN 'pending' ELSE 'unconfirmed' END, retry_at=0 "
                       f"WHERE state='sending' AND {condition}", (value,))
        self._finish_all()

    def _finish_all(self) -> None:
        with self._connect() as db:
            db.row_factory = sqlite3.Row
            rows = db.execute(f"SELECT id, payload FROM results WHERE done=0 AND NOT {_IS_OPEN}").fetchall()
        for row in rows:
            self._finish(row["id"], self._load(row))

    @property
    def _sender(self) -> str:
        return "web" if self.save_web is not None else "other"

    def web_runs(self) -> None:
        """The web process says that it is there. Nullion can also run with a chat app alone."""
        if self.path is not None:
            with self._connect() as db:
                db.execute("INSERT OR REPLACE INTO web_process VALUES (1,?)", (time.time(),))

    def web_is_there(self) -> bool:
        if self.save_web is not None:
            return True
        with self._connect() as db:
            seen = db.execute("SELECT seen_at FROM web_process").fetchone()
        return seen is not None and time.time() - seen[0] < _WEB_IS_THERE

    def stand_in_for_web(self) -> None:
        """Without the web app, the process that sends reminders also brings the other apps what they still miss."""
        if self.path is None or not self.path.exists() or self.web_is_there():
            return
        self.deliver_due(web=False)
        self.show_runs()
        self.close_answered_cards(settled_cards(self.runtime), partial(edit_card, self))
        self.clean_up()

    def deliver_due(self, *, only: str | None = None, web: bool | None = None) -> int:
        """Send what is open and due. ``web`` picks the web app or all others, so that a slow upload holds up no chat."""
        if self.path is None or not self.path.exists():
            return 0
        with self._connect() as db:
            db.row_factory = sqlite3.Row
            rows = db.execute(
                "SELECT a.*, r.payload, r.created_at, r.workspace_id FROM app_states a JOIN results r ON r.id=a.result_id "
                "WHERE a.state IN ('pending','text_only') AND (a.retry_at<=? OR a.result_id=?) AND (? IS NULL OR a.result_id=?) "
                "AND (? IS NULL OR (a.app='web')=?) ORDER BY r.seq LIMIT 20",
                (time.time(), only, only, only, web, web)).fetchall()
        sent = 0
        for row in rows:
            if row["app"] == WEB and self.save_web is None:
                continue  # Only the web process saves there and shows it at once.
            sent += self._deliver(row)
        return sent

    def _deliver(self, row) -> bool:
        result_id, app, was = row["result_id"], row["app"], row["state"]
        with self._connect() as db:
            if not db.execute("UPDATE app_states SET state='sending', attempts=attempts+1, retry_at=?, sender=? "
                              "WHERE result_id=? AND app=? AND state=? AND attempts=?",
                              (time.time() + _IS_BEING_SENT, self._sender, result_id, app, was, row["attempts"])).rowcount:
                return False
        state, payload = was, None
        try:
            payload = self._load(row)
            settings = self.load_settings()
            if payload is None or "text" not in payload or app not in self._allowed_apps(row, payload, settings):
                state = "obsolete"
            elif app == WEB:
                # Chosen once. The receipt that makes repeating safe counts for one chat only.
                conversation = row["conversation_id"] or newest_web_chat()
                with self._connect() as db:
                    db.execute("UPDATE app_states SET conversation_id=? WHERE result_id=? AND app='web'", (conversation, result_id))
                self.save_web(f"shared-{result_id}", payload, conversation)
                state = "sent"
            else:
                state = self._send(app, payload, settings, row, with_files=was == "pending")
        except UnconfirmedDelivery as exc:
            state = "text_only" if exc.status == "failed" and was == "pending" else "unconfirmed"
        except Exception as exc:
            # Saving in the web app is safe to repeat. A send that broke off may have arrived.
            state = was if app == WEB else "unconfirmed"
            if not is_storage_busy(exc):
                logger.warning("Could not bring a result to %s (try %d)", app_name(app), row["attempts"] + 1,
                               exc_info=not row["attempts"])
        if state in _WAITING and time.time() - row["created_at"] > _GIVE_UP_AFTER:
            state = "expired"
        first = 1 if app == WEB else _FIRST_PAUSE
        pause = 0 if state == "text_only" != was else min(first * 2 ** min(row["attempts"], 11), _LONGEST_PAUSE)
        now = time.time()
        with self._connect() as db:
            db.execute("UPDATE app_states SET state=?, retry_at=?, sent_at=? WHERE result_id=? AND app=?",
                       (state, now + pause, now if state == "sent" else None, result_id, app))
        self._finish(result_id, payload)
        return state == "sent"

    def _send(self, app: str, payload: dict, settings, row, *, with_files: bool) -> str:
        from nullion.users import MessagingDeliveryTarget
        from nullion.workspace_notifications import deliver_text_to_target, send_waiting_approval

        channel, _, target_id = app.partition(":")
        target = MessagingDeliveryTarget(channel=channel, target_id=target_id, principal_id=payload["principal_id"],
                                         workspace_id=row["workspace_id"], user_id=target_id, display_name="")
        if channel == "discord" and app != payload["came_from"] and not (private := discord_chat_is_private(target_id, settings)):
            return "obsolete" if private is False else "pending"
        if payload["kind"] == "approval":
            return send_waiting_approval(self, target, payload["facts"]["approval_id"], settings=settings)
        text, paths = payload["text"], ()
        if payload["files"]:
            paths, reason = self._files_for(channel, payload["files"]) if with_files else ((), "not accepted there")
            if reason:
                text += "\n\n" + self._where_the_files_are(row["result_id"], app, payload["files"], reason)
        if time.time() - row["created_at"] > _SAY_IT_IS_LATE_AFTER:
            from nullion.reminders import format_reminder_due_at

            made = format_reminder_due_at(datetime.fromtimestamp(row["created_at"], UTC))
            text += f"\n\nThis is from {made}. It could not be sent to {app_name(app)} before."
        if not deliver_text_to_target(target, text, settings=settings, exact_artifact_paths=paths,
                                      chat_metadata=payload["facts"].get("chat_metadata")):
            return "pending" if with_files else "text_only"
        self._keep_in_chat(app, payload, text)
        return "sent"

    @staticmethod
    def _files_for(channel: str, files: list[dict]) -> tuple[tuple[str, ...], str]:
        """Return the files to upload, or why they can't go there. A set belongs together, so all go or none."""
        from nullion.messaging_adapters import _max_automatic_attachment_batch

        limit = _upload_limit(channel)
        if limit is not None and any(entry["size"] > limit for entry in files):
            return (), "too big"
        if channel != WEB and len(files) > _max_automatic_attachment_batch():
            return (), "too many at once"
        for source in ("path", "copy"):
            try:
                if all(entry[source] and entry["digest"] and file_digest(Path(entry[source])) == entry["digest"] for entry in files):
                    return tuple(entry[source] for entry in files), ""
            except OSError:
                continue
        return (), "changed or removed since then"

    def _where_the_files_are(self, result_id: str, app: str, files: list[dict], reason: str) -> str:
        with self._connect() as db:
            elsewhere = [other for (other,) in db.execute(
                "SELECT app FROM app_states WHERE result_id=? AND app<>? AND (state='sent' OR app='web') ORDER BY app<>'web'",
                (result_id, app))]
        names = ", ".join(entry["name"] for entry in files)
        note = f"Files not attached in {app_name(app)} ({reason}): {names}."
        return f"{note} You find them in {app_name(elsewhere[0])}." if elsewhere else note

    def _keep_in_chat(self, app: str, payload: dict, text: str) -> None:
        """Keep the copy in that app's own chat, so that an answer there knows what it is about."""
        facts = payload["facts"]
        try:
            if payload["kind"] == "report":
                # The original text names its files, so a later question finds them.
                record_report_turn(self.runtime, app, payload, facts.get("context_text") or text)
                return
            from nullion.chat_store import get_chat_store

            channel = app.partition(":")[0]
            if channel in _SAVES_ITS_OWN_CHAT:
                return
            get_chat_store().save_message(app, "bot", text, channel=channel, channel_label=channel.title(),
                                          metadata=dict(facts.get("chat_metadata") or {}))
        except Exception:
            logger.warning("A result arrived, but the chat could not keep it", exc_info=True)

    # Telling the web page

    def alert_open_pages(self) -> None:
        """Tell open pages once about each result that is now in a web chat."""
        if self.path is None or self.alert_web is None or not self.path.exists():
            return
        self._note_published()
        for arrival in self._arrivals("a.alerted=0 AND a.sent_at>?", (time.time() - _SAY_IT_IS_LATE_AFTER,)):
            with self._connect() as db:
                fresh = db.execute("UPDATE app_states SET alerted=1 WHERE result_id=? AND app='web' AND alerted=0",
                                   (arrival["id"],)).rowcount
            if fresh:
                self.alert_web(arrival)

    def _note_published(self) -> None:
        """A page may be told about a report only when its chat shows it."""
        from nullion.web_cron_publication import web_cron_publication_status

        with self._connect() as db:
            waiting = [ident for (ident,) in db.execute("SELECT result_id FROM app_states WHERE state='publishing' LIMIT 20")]
        for ident in waiting:
            status = web_cron_publication_status(self.runtime.checkpoint_path, ident)
            if status not in (None, "pending"):
                with self._connect() as db:
                    db.execute("UPDATE app_states SET state=?, sent_at=? WHERE result_id=? AND state='publishing'",
                               ("sent" if status == "published" else "obsolete", time.time(), ident))

    def arrived(self, after: int, *, limit: int = 20) -> dict:
        """What came into the web chats after ``after``, for a page that was away. Start with ``latest``."""
        if self.path is None or not self.path.exists():
            return {"latest": 0, "arrived": []}
        rows = self._arrivals("r.seq>?", (after,), limit=limit)
        with self._connect() as db:
            latest = db.execute("SELECT COALESCE(MAX(r.seq),0) FROM results r JOIN app_states a ON a.result_id=r.id "
                                "WHERE a.app='web' AND a.state='sent'").fetchone()[0]
        return {"latest": latest, "arrived": rows}

    def _arrivals(self, condition: str, values: tuple, *, limit: int = 20) -> list[dict]:
        with self._connect() as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("SELECT r.*, a.conversation_id FROM results r JOIN app_states a ON a.result_id=r.id "
                              f"WHERE a.app='web' AND a.state='sent' AND a.conversation_id IS NOT NULL AND {condition} "
                              "ORDER BY r.seq LIMIT ?", (*values, limit)).fetchall()
        found = []
        for row in rows:
            if payload := self._load(row):
                brief = self._brief(payload)
                found.append({"id": row["id"], "seq": row["seq"], "conversation_id": row["conversation_id"],
                              "kind": brief["kind"], "title": brief["title"], "files": brief["file_names"],
                              "created_at": datetime.fromtimestamp(row["created_at"], UTC).isoformat()})
        return found

    # Cards that can be answered in several apps

    def remember_card(self, kind: str, record_id: str, app: str, message_id: object) -> None:
        if self.path is None or not message_id:
            return
        try:
            with self._connect() as db:
                db.execute("INSERT OR IGNORE INTO cards(kind,record_id,app,message_id,created_at) VALUES (?,?,?,?,?)",
                           (kind, record_id, app, str(message_id), time.time()))
        except Exception:
            logger.warning("Could not note where a card is shown", exc_info=True)

    def card_tapped(self, *card: object) -> None:
        """The app is about to show the result itself. If it can't, the card is closed like the others."""
        self._change_card("UPDATE cards SET retry_at=?", card, time.time() + _CARD_IS_TAPPED)

    def card_not_changed(self, *card: object) -> None:
        self._change_card("UPDATE cards SET retry_at=?", card, 0)

    def forget_card(self, *card: object) -> None:
        """This card shows what became of it."""
        self._change_card("DELETE FROM cards", card)

    def _change_card(self, change: str, card: tuple, *values: object) -> None:
        if self.path is None or not self.path.exists():
            return
        try:
            with self._connect() as db:
                db.execute(f"{change} WHERE kind=? AND record_id=? AND app=? AND message_id=?", (*values, *map(str, card)))
        except Exception:
            logger.warning("Could not note what became of a card", exc_info=True)

    # Jobs somebody started by hand, while they run
    def run_goes_on(self, run_id: str, *, workspace_id: str, came_from: str, text: str) -> None:
        """Say it again every few seconds. The app it was started from shows it itself, all others look here."""
        if self.path is None:
            return
        try:
            with self._connect() as db:
                db.execute("INSERT INTO runs(id,workspace_id,app,payload,seen_at) VALUES (?,?,?,?,?) "
                           "ON CONFLICT(id) DO UPDATE SET seen_at=excluded.seen_at",
                           (run_id, workspace_id, app_of_chat(came_from), self._seal({"text": text}), time.time()))
        except Exception:
            logger.warning("Could not note that a job runs", exc_info=True)

    def run_ended(self, run_id: str) -> None:
        if self.path is None or not self.path.exists():
            return
        try:
            with self._connect() as db:
                db.execute("DELETE FROM runs WHERE id=?", (run_id,))
        except Exception:
            logger.warning("Could not note that a job ended", exc_info=True)

    def is_running(self, run_id: str) -> bool:
        with self._connect() as db:
            return db.execute("SELECT 1 FROM runs WHERE id=? AND seen_at>?", (run_id, time.time() - _STILL_RUNS)).fetchone() is not None

    def _runs(self) -> list[tuple[str, str, tuple[str, ...]]]:
        """Each running job with its text and the apps that look here for it. A phone shows its own jobs this way too."""
        from nullion.run_activity import task_planner_feed_enabled

        # The setting for such cards holds for every app.
        if self.path is None or not self.path.exists() or not task_planner_feed_enabled():
            return []
        with self._connect() as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("SELECT * FROM runs WHERE seen_at>? ORDER BY rowid", (time.time() - _STILL_RUNS,)).fetchall()
        settings = self.load_settings() if rows else None
        return [(row["id"], payload["text"],
                 tuple(app for app in apps_of_person(row["workspace_id"], settings, came_from=row["app"])
                       if app != row["app"] or app.startswith("phone:")))
                for row in rows if (payload := self._load(row)) is not None]

    def running_in(self, app: str) -> dict[str, str]:
        """What an app that reads its state by itself shows now: the web app and the phone app."""
        return {run_id: text for run_id, text, apps in self._runs() if app in apps}

    def show_runs(self) -> None:
        """Tell Telegram. It is the only chat app where a sent message can be taken back here, by ``close_answered_cards``."""
        from nullion.users import MessagingDeliveryTarget
        from nullion.workspace_notifications import deliver_text_to_target

        for run_id, text, apps in self._runs():
            for app in (app for app in apps if app.startswith("telegram:")):
                with self._connect() as db:
                    db.execute("BEGIN IMMEDIATE")
                    if db.execute("SELECT 1 FROM cards WHERE kind='run' AND record_id=? AND app=?", (run_id, app)).fetchone():
                        continue
                    # Noted before it is sent. A message about work in progress is never sent twice.
                    db.execute("INSERT INTO cards(kind,record_id,app,message_id,created_at) VALUES ('run',?,?,'',?)",
                               (run_id, app, time.time()))
                target = MessagingDeliveryTarget(channel="telegram", target_id=app.partition(":")[2], principal_id=ADMIN,
                                                 workspace_id="", user_id="", display_name="")
                try:
                    deliver_text_to_target(
                        target, text, settings=self.load_settings(), exact_artifact_paths=(),
                        receipt_callback=lambda receipt, run_id=run_id, app=app: self.remember_card(
                            "run", run_id, app, getattr(receipt, "message_id", None)))
                except Exception:
                    logger.warning("Could not show a running job in %s", app_name(app), exc_info=True)

    def close_answered_cards(self, outcome: Callable[[str, str], str | None], edit: Callable[[str, str, str], bool]) -> None:
        """Close shown cards whose question is settled. ``outcome`` returns the closing line, or None while it is open."""
        if self.path is None or not self.path.exists():
            return
        with self._connect() as db:
            cards = db.execute("SELECT kind,record_id,app,message_id,attempts FROM cards WHERE retry_at<=? LIMIT 50",
                               (time.time(),)).fetchall()
        for kind, record_id, app, message_id, attempts in cards:
            try:
                line = outcome(kind, record_id)
            except Exception:
                logger.warning("Could not look up a card", exc_info=True)
                continue
            if line is None:
                continue
            key = (kind, record_id, app, message_id)
            with self._connect() as db:
                # Tapped in this moment: the app shows the result itself.
                if not db.execute("UPDATE cards SET attempts=attempts+1, retry_at=? WHERE kind=? AND record_id=? AND app=? "
                                  "AND message_id=? AND retry_at<=?",
                                  (time.time() + _FIRST_PAUSE * 2 ** min(attempts, 6), *key, time.time())).rowcount:
                    continue
            try:
                closed = edit(app, message_id, line)
            except Exception:
                logger.warning("Could not close a card in %s", app_name(app), exc_info=True)
                closed = False
            if closed or attempts >= 5:
                self.forget_card(*key)

    def clean_up(self) -> None:
        if self.path is None or not self.path.exists():
            return
        now = time.time()
        with self._connect() as db:
            db.execute("UPDATE app_states SET state='expired' WHERE state IN ('pending','text_only') AND result_id IN "
                       "(SELECT id FROM results WHERE created_at<?)", (now - _GIVE_UP_AFTER - _LONGEST_PAUSE,))
        self._give_up_broken_sends("retry_at<?", now)  # Also removes what nobody waits for any more.
        before = now - _KEEP_RECORDS
        with self._connect() as db:
            db.execute("DELETE FROM app_states WHERE result_id IN (SELECT id FROM results WHERE created_at<?)", (before,))
            db.execute("DELETE FROM results WHERE created_at<?", (before,))
            db.execute("DELETE FROM cards WHERE created_at<?", (before,))
            db.execute("DELETE FROM runs WHERE seen_at<?", (now - 24 * 3600,))


def app_deliveries_for(runtime) -> AppDeliveries:
    """Return the runtime's own store. The web process equips it with a way to save in web chats."""
    found = getattr(runtime, "app_deliveries", None)
    if not isinstance(found, AppDeliveries):
        from nullion.config import load_settings

        found = AppDeliveries(runtime, load_settings=load_settings)
        try:
            runtime.app_deliveries = found
        except AttributeError:
            pass
    return found


def share_cron_result(deliveries: AppDeliveries, job, result_id: str, text: str, *, conversation_id: str, outcome: str,
                      files: tuple[str, ...] | None = None, digests: Mapping[str, str] | None = None,
                      result: Mapping[str, object] | None = None) -> bool:
    """Bring what a scheduled job reports to the person's other apps, exactly as it was prepared for the first one."""
    from nullion.cron_delivery import cron_principal_id
    from nullion.messaging_adapters import prepare_reply_for_platform_delivery
    from nullion.plugins.browser_plugin.browser_config import browser_recovery_receipts

    try:
        principal = cron_principal_id(job, conversation_id)
        prepared = prepare_reply_for_platform_delivery(text, principal_id=principal, exact_artifact_paths=files)
        facts = {"job": {"id": str(getattr(job, "id", "") or ""), "name": str(getattr(job, "name", "") or ""),
                         "workspace_id": str(getattr(job, "workspace_id", "") or "")},
                 "context_text": text, "choices": browser_recovery_receipts((result or {}).get("tool_results"))}
        shared = SharedResult(
            id=result_id, workspace_id=str(getattr(job, "workspace_id", "") or "workspace_admin"), kind="report",
            text=prepared.text or ("Attached the requested file." if prepared.attachments else ""),
            files=tuple(map(str, prepared.attachments)), principal_id=principal, facts=facts, expected_digests=digests)
    except Exception:
        logger.warning("Could not prepare a report for the other apps", exc_info=True)
        return False
    return deliveries.share(shared, came_from=conversation_id, state=outcome, conversation_id=conversation_id)


def share_cron_progress(deliveries: AppDeliveries, job, run_id: str, *, conversation_id: str, text: str = "",
                        ended: bool = False, note: str = "", shown: bool = False) -> bool:
    """Show in the person's other apps that a job runs, until ``ended``. ``note`` says how it ended if no result came.
    ``shown`` means that the chat it was started in shows that already. A web page does, if it shows such cards at all.
    Returns whether the ``note`` was taken over for delivery."""
    from nullion.run_activity import task_planner_feed_enabled

    workspace = str(getattr(job, "workspace_id", "") or "workspace_admin")
    if not ended:
        deliveries.run_goes_on(run_id, workspace_id=workspace, came_from=conversation_id, text=text)
        return False
    taken = False
    if note:
        taken = deliveries.share(SharedResult(id=f"run:{run_id}", workspace_id=workspace, kind="notice", text=note),
                         came_from=conversation_id, always=True,
                         state=DELIVERED if shown or app_of_chat(conversation_id) == WEB and task_planner_feed_enabled() else OPEN)
    deliveries.run_ended(run_id)
    return bool(taken)


def newest_web_chat() -> str:
    """The web chat the person really uses: the one a newly opened page shows."""
    from nullion.chat_store import get_chat_store

    chats = get_chat_store().list_conversations(status="active", limit=25, channel=WEB)
    return next((str(chat["id"]) for chat in chats if int(chat.get("message_count") or 0) > 0), "web:operator")


def save_in_web_chat(turn_id: str, payload: dict, conversation: str, *, runtime, describe_artifacts, publish) -> None:
    """Save a stored result in a web chat and show it on open pages. Repeating it changes nothing."""
    from nullion.chat_store import get_chat_store
    from nullion.web_cron_publication import WebCronPublication

    facts, text = payload["facts"], payload["text"]
    paths, reason = AppDeliveries._files_for(WEB, payload["files"]) if payload["files"] else ((), "")
    artifacts = describe_artifacts(paths, principal_id=payload["principal_id"] or conversation,
                                   requested_extensions=tuple(map(artifact_format_extension, paths))) if paths else []
    if payload["files"] and len(artifacts) != len(paths) or reason:
        artifacts = []
        text += f"\n\nFiles not attached here: {', '.join(entry['name'] for entry in payload['files'])}."
    digests = dict(zip(paths, (entry["digest"] for entry in payload["files"])))
    artifacts = WebCronPublication._bound_artifact_links({"artifacts": artifacts, "file_digests": digests})
    metadata = {**(facts.get("chat_metadata") or {}), "web_publication_id": turn_id, "artifacts": artifacts}
    receipt, inserted = get_chat_store().save_background_publication(conversation, turn_id, text, metadata=metadata)
    if inserted:
        publish(conversation, text, artifacts=artifacts, publication_id=turn_id, failed=False, published_at=receipt.published_at)
    if payload["kind"] == "report":
        record_report_turn(runtime, conversation, payload, facts.get("context_text") or text, publication_id=turn_id,
                           published_at=receipt.published_at, artifacts=artifacts)


def record_report_turn(runtime, conversation_id: str, payload: dict, text: str, **publication) -> None:
    """A report is part of the chat in every app, so a question about it works wherever it is asked."""
    from types import SimpleNamespace

    from nullion.cron_delivery import checkpoint_cron_delivery_records, record_cron_delivery_chat_turn
    from nullion.users import parse_messaging_chat

    chat = parse_messaging_chat(conversation_id)
    event = record_cron_delivery_chat_turn(
        runtime.store, SimpleNamespace(**payload["facts"]["job"]), conversation_id=conversation_id,
        delivery_channel=chat.channel if chat else WEB, delivery_target=chat.target_id if chat else conversation_id,
        delivered_text=text, browser_recovery_choices=payload["facts"].get("choices") or (), **publication)
    if event is not None:
        checkpoint_cron_delivery_records(runtime, store=runtime.store, conversation_events=(event,))


def settled_cards(runtime) -> Callable[[str, str], str | None]:
    """Return a lookup that says how a card's question ended, from what every process saved. None means still open."""
    from nullion.approval_display import approval_display_from_request
    from nullion.doctor_notices import CLOSED_STATUSES, doctor_notice
    from nullion.runtime_persistence import list_saved_doctor_actions, read_approval_checkpoint

    path = runtime.checkpoint_path

    def outcome(kind: str, record_id: str) -> str | None:
        if kind == "run":
            return None if app_deliveries_for(runtime).is_running(record_id) else ""  # Nothing stays of it.
        if kind == "approval":
            approval = read_approval_checkpoint(path, record_id).get_approval_request(record_id)
            if approval is None:
                return "This request is no longer open."
            status = {"approved": "Allowed", "denied": "Denied"}.get(approval.status.value)
            display = approval_display_from_request(approval)
            return f"{display.title}\n{display.label}\n\n{status}." if status else None
        action = next((item for item in list_saved_doctor_actions(path) if item.get("action_id") == record_id), None)
        if action is None:
            return "This notice is closed."
        if str(action.get("status") or "").lower() not in CLOSED_STATUSES:
            return None
        return f"{doctor_notice(action).title}\n\nThis notice is closed."

    return outcome


def edit_card(deliveries: AppDeliveries, app: str, message_id: str, text: str) -> bool:
    channel, _, chat = app.partition(":")
    token = getattr(getattr(deliveries.load_settings(), channel, None), "bot_token", None)
    if channel != "telegram" or not token or not message_id:
        return True
    from nullion.telegram_transport import close_telegram_card
    from nullion.workspace_notifications import _run_delivery

    return _run_delivery(close_telegram_card(token, chat, message_id, text))


def discord_chat_is_private(channel_id: str, settings) -> bool | None:
    """Ask Discord whether only the person and Nullion read this channel. None means that it didn't answer."""
    import httpx

    try:
        response = httpx.get(f"https://discord.com/api/v10/channels/{channel_id}", timeout=15,
                             headers={"Authorization": f"Bot {settings.discord.bot_token}"})
        if response.status_code >= 500 or response.status_code == 429:
            return None
        return response.status_code == 200 and response.json().get("type") == 1
    except (httpx.HTTPError, ValueError):
        return None


__all__ = ["AppDeliveries", "SharedResult", "app_deliveries_for", "app_name", "app_of_chat", "apps_of_person", "deliveries_path",
           "edit_card", "save_in_web_chat", "settled_cards", "share_cron_result"]
