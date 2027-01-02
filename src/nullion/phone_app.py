"""The phone app of Nullion: answers the paired phones, each only with the chat of the person it belongs to."""
from __future__ import annotations

import argparse
import asyncio
import base64
from contextlib import suppress
from functools import partial
import hashlib
import logging
import os
from pathlib import Path
import re
import sys
import threading
import time

from nullion.app_deliveries import OPEN, SharedResult, app_deliveries_for
from nullion.chat_text import system_alert
from nullion.config import NullionSettings, load_settings
from nullion.entrypoint_guard import run_single_instance_entrypoint, run_user_facing_entrypoint, start_when_keys_open
from nullion.messaging_adapters import MessagingAdapterConfigurationError, MessagingAdapterDependencyError
from nullion.messaging_runtime import build_messaging_runtime_service_from_settings
from nullion import phone_history
from nullion.operator_commands import operator_command_suggestions
from nullion.pdf_preview import pdf_page_picture
from nullion.phone_chat import (
    Upload,
    close_interrupted_requests,
    decision_command,
    handle_phone_message,
    history,
    paused_choice,
    send_phone_platform_delivery,
)
from nullion.phone_envelopes import public_text
from nullion.phone_push import send_alert, valid_subscription
from nullion.phone_store import MAX_FILE, Phone, PhoneStore
from nullion.shared_location import SharedLocation
from nullion.users import display_name_for_user_id, is_authorized_messaging_identity, messaging_target

logger = logging.getLogger(__name__)
_DEFAULT_ENV_PATH = Path.home() / ".nullion" / ".env"
_DEFAULT_CHECKPOINT_PATH = Path.home() / ".nullion" / "runtime.db"
_LOOK_SECONDS = 1.0
_REFRESH_SECONDS = 60.0
_MAX_TEXT = 100_000
_MAX_FILES = 10
_MAX_UPLOAD_PART = 400_000        # Characters. The app sends about 260,000.
_FILE_PART = 24_000
_MOST_PAGES = 1000              # A file can claim any number of them.
_PAGE_WIDTH = 1400               # Sharp on a phone, also when enlarged.
_MOST_OF_A_PAGE = 650_000        # As a message it is a third longer, and 1,000,000 is the most a message can have.
_MEDIA_TYPE = re.compile(r"[a-z]+/[\w.+-]{1,100}")
_LOOKING_SECONDS = 45.0         # An open app says something every 20 seconds.
_REPORT_SECONDS = 10.0
_END_SECONDS = 20.0
_CLEAN_SECONDS = 86400.0
_ANNOUNCE_AGAIN_SECONDS = 30.0


class PhoneApp:
    """Connects the phones with their chats. Every message is checked against who the phone belongs to right now."""

    def __init__(self, service, settings: NullionSettings, store: PhoneStore):
        self.service, self.settings, self.store = service, settings, store
        self.link = None
        self.looking: dict[str, float] = {}     # Phones whose app is open and in front, with the last sign of it.
        self.known_cards: set[str] = set()
        self.running: dict[str, dict[str, str]] = {}    # Per person: the jobs started in another app that they see now.
        self.answered = asyncio.Event()
        self.sending: dict[str, asyncio.Lock] = {}
        self.taking: dict[str, asyncio.Lock] = {}
        self.searching: dict[str, asyncio.Lock] = {}
        self.newest_search: dict[str, object] = {}

    def _may(self, user_id: str) -> bool:
        """Whether this person may use Nullion now. It holds for what comes from a phone and for what goes to it."""
        return is_authorized_messaging_identity("phone", user_id, self.settings)

    def _allowed_phones(self) -> list:
        phones = self.store.phones()
        allowed = {user_id for user_id in {phone.user_id for phone in phones} if self._may(user_id)}
        return [phone for phone in phones if phone.user_id in allowed]

    def _connected(self, user_id: str | None = None) -> list:
        return [phone for phone in self.store.phones(user_id) if phone.phone in self.link.channels]

    async def show(self, user_id: str, event: dict) -> None:
        if not await asyncio.to_thread(self._may, user_id):
            return
        for phone in await asyncio.to_thread(self._connected, user_id):
            self.link.send(phone.phone, event)

    async def show_chat(self, user_id: str, ids=None, *, phone: str | None = None) -> None:
        """The whole chat, or with ``ids`` only these messages, and always what is still open."""
        event = await asyncio.to_thread(history, self.service.runtime, self.store, user_id, ids)
        if phone is not None:
            self.link.send(phone, event)
            if ids is None:
                for run, words in self.running.get(user_id, {}).items():
                    self.link.send(phone, {"t": "status", "turn": f"task:{run}", "text": words})
            return
        await self.show(user_id, event)
        if ids is None:
            await self._show_running(user_id, again=True)
        texts = [message["text"] for message in event["messages"] if message["role"] != "user"] if ids is not None else []
        cards = {card["approval"]: card["title"] for card in event["approvals"]}
        new = [approval for approval in cards if approval not in self.known_cards]
        self.known_cards |= cards.keys()
        if new:
            await self._alert(user_id, cards[new[-1]], new[-1])
        elif texts:
            await self._alert(user_id, texts[-1])

    async def _show_running(self, user_id: str, *, again: bool = False) -> None:
        """Show the jobs started in another app, until they end. The phone then takes the line away by itself."""
        runs = await asyncio.to_thread(app_deliveries_for(self.service.runtime).running_in, f"phone:{user_id}")
        before, self.running[user_id] = self.running.get(user_id, {}), runs
        for run in {**before, **runs}:
            if again or before.get(run) != runs.get(run):
                await self.show(user_id, {"t": "status", "turn": f"task:{run}", "text": runs.get(run, "")})

    async def _alert(self, user_id: str, text: str, request: str | None = None) -> None:
        """Tell the phones that don't have the app open."""
        if not await asyncio.to_thread(self._may, user_id):
            return
        now = time.monotonic()
        for phone in await asyncio.to_thread(self.store.phones, user_id):
            if phone.phone in self.link.channels and now - self.looking.get(phone.phone, float("-inf")) < _LOOKING_SECONDS:
                continue
            if subscription := await asyncio.to_thread(self.store.push, phone.phone):
                self.link.start(self._send_alert(phone.phone, subscription, text, request))

    async def _send_alert(self, phone: str, subscription: dict, text: str, request: str | None) -> None:
        if not await send_alert(subscription, await asyncio.to_thread(self.store.push_key), text, request):
            await asyncio.to_thread(self.store.set_push, phone, None)

    async def _refresh_approvals(self, seconds: float = 0.0) -> bool:
        """Read what other Nullion programs saved, such as the request of a scheduled job for an OK."""
        from nullion.telegram_app import _refresh_runtime_from_checkpoint

        return await asyncio.to_thread(partial(
            _refresh_runtime_from_checkpoint, self.service.runtime, min_interval_seconds=seconds, force=not seconds))

    async def watch(self) -> None:
        """Show what any Nullion program saved for a person, and drop phones that were removed or whose person was."""
        last = await asyncio.to_thread(self.store.last_change)
        reported, clean_at, announce_at, allowed = None, 0.0, 0.0, set()
        for user_id in {phone.user_id for phone in await asyncio.to_thread(self.store.phones)}:
            event = await asyncio.to_thread(history, self.service.runtime, self.store, user_id, ())
            self.known_cards |= {card["approval"] for card in event["approvals"]}
        while True:
            with suppress(TimeoutError):
                await asyncio.wait_for(self.answered.wait(), _LOOK_SECONDS)
            self.answered.clear()
            try:
                state = (self.link.online, int(time.monotonic() / _REPORT_SECONDS))
                if state != reported:
                    reported = state
                    await asyncio.to_thread(self.store.report, self.link.online)
                    allowed = {phone.phone for phone in await asyncio.to_thread(self._allowed_phones)}
                if time.monotonic() >= clean_at:
                    clean_at = time.monotonic() + _CLEAN_SECONDS
                    await asyncio.to_thread(self._clean)
                changes = await asyncio.to_thread(self.store.changes, last)
                if any(change["message_id"] is None for change in changes):
                    await self._refresh_approvals()
                for user_id in dict.fromkeys(change["user_id"] for change in changes):
                    await self.show_chat(user_id, {
                        change["message_id"] for change in changes if change["user_id"] == user_id})
                if changes:
                    last = changes[-1]["id"]
                known = await asyncio.to_thread(self.store.phones)
                for user_id in {phone.user_id for phone in known}:
                    await self._show_running(user_id)
                if any(phone.phone not in allowed for phone in known):       # A new one, or somebody is allowed again.
                    allowed = {phone.phone for phone in await asyncio.to_thread(self._allowed_phones)}
                for phone in set(self.link.channels) - ({phone.phone for phone in known} & allowed):
                    await self.link.drop(phone)
                if time.monotonic() >= announce_at:
                    told = [await asyncio.to_thread(self._tell_owner_about, phone)
                            for phone in await asyncio.to_thread(self.store.unannounced)]
                    announce_at = 0.0 if all(told) else time.monotonic() + _ANNOUNCE_AGAIN_SECONDS
            except Exception:
                logger.warning("Could not look for news for the phones", exc_info=True)

    def _tell_owner_about(self, phone: Phone) -> bool:
        """A link can be passed on, so the owner always learns that it was used, in every app and until one has it."""
        name = display_name_for_user_id(phone.user_id)
        told = app_deliveries_for(self.service.runtime).share(SharedResult(
            id=f"phone-connected:{hashlib.sha256(f'{phone.phone} {phone.paired_at}'.encode()).hexdigest()[:32]}",
            workspace_id="workspace_admin", kind="notice",
            text=system_alert(f"New phone connected for {name}", f"Device: {phone.name}.",
                              "If that wasn't them, remove it on your computer in Settings > Connections > Phone.")),
            came_from="phone:admin", state=OPEN)
        if told:
            self.store.announced(phone)
        return told

    def _clean(self) -> None:
        self.store.clean_files({phone.user_id for phone in self._allowed_phones()})

    # ── What a phone may ask for ───────────────────────────────────────────
    async def from_phone(self, phone: str, message: dict) -> None:
        owner = await asyncio.to_thread(self.store.phone, phone)
        if owner is None or not await asyncio.to_thread(self._may, owner.user_id):
            await self.link.drop(phone)
            return
        kind, user_id = message.get("t"), owner.user_id
        if kind == "away":
            self.looking.pop(phone, None)
            return
        self.looking[phone] = time.monotonic()
        if kind == "ping":
            self.link.send(phone, {"t": "pong"})
        elif kind == "alerts":
            await asyncio.to_thread(self.store.set_push, phone, valid_subscription(message.get("subscription")))
        elif kind == "hello":
            await asyncio.to_thread(self.store.seen, phone)
            await self.show_chat(user_id, phone=phone)
            self.link.send(phone, {"t": "commands", "commands": operator_command_suggestions(member=user_id != "admin")})
            self.link.send(phone, {"t": "alerts", "key": public_text(await asyncio.to_thread(self.store.push_key))})
            if await self._refresh_approvals(_REFRESH_SECONDS):
                await self.show_chat(user_id, (), phone=phone)
        elif kind == "say":
            await self._say(phone, user_id, message)
        elif kind == "put":
            await self._take_part(phone, message)
        elif kind == "drop" and isinstance(files := message.get("files"), list) and len(files) <= _MAX_FILES:
            await asyncio.to_thread(self.store.drop_uploads, phone, files)        # The person threw a recording away.
        elif kind in {"page", "chats", "search", "new", "delete"}:
            await self._look_back(phone, user_id, kind, message)
        elif kind == "decide":
            await self._decide(phone, user_id, message)
        elif kind == "view" and isinstance(message.get("file"), str):
            await self._send_page(phone, user_id, message["file"], message.get("page"))
        elif kind == "file" and isinstance(message.get("file"), str):
            await self._send_file(phone, user_id, message["file"])

    async def _say(self, phone: str, user_id: str, message: dict) -> None:
        request, text, files = message.get("id"), message.get("text"), message.get("files") or []
        if (not isinstance(request, str) or not isinstance(text, str) or not isinstance(files, list)
                or not request.startswith("phone:") or len(request) > 80 or len(text) > _MAX_TEXT or len(files) > _MAX_FILES):
            return
        text, location = text.strip(), SharedLocation.from_payload(message.get("location"))
        if not text and not files or len({str(file.get("file")) for file in files if isinstance(file, dict)}) != len(files):
            return
        voice = message.get("voice") is True
        if voice and (text or location is not None or len(files) != 1):
            return
        uploads = await asyncio.to_thread(self._uploads, phone, files)
        if uploads is None and not await asyncio.to_thread(self.store.known, request):
            self.link.send(phone, {"t": "missing", "id": request})      # Then the phone sends them again.
            return
        reply = message.get("reply") if type(message.get("reply")) is int else None
        picked = (await asyncio.to_thread(paused_choice, self.service.runtime, self.store, user_id, int(text))
                  if text.isdecimal() and len(text) == 1 and not files and location is None and reply is None else None)
        await self._handle(phone, user_id, request, picked or text, shown_text=text, uploads=uploads or (), location=location, reply=reply, voice=voice and bool(uploads),
                           sent=[file["file"] for file in files] if uploads else ())

    def _uploads(self, phone: str, files: list) -> tuple[Upload, ...] | None:
        """The files of a message, or None if one of them isn't here completely."""
        found = []
        for file in files:
            path = self.store.upload(phone, file.get("file")) if isinstance(file, dict) else None
            if path is None or not path.is_file() or path.stat().st_size != file.get("size"):
                return None
            name, media_type = file.get("name"), file.get("type")
            name = "".join(c for c in name if c.isprintable()).replace("\\", "/").rsplit("/", 1)[-1].strip(" .") if isinstance(name, str) else ""
            found.append(Upload(path, name[-120:] or "file", media_type if isinstance(media_type, str) and _MEDIA_TYPE.fullmatch(
                media_type) else "application/octet-stream"))
        return tuple(found)

    async def _take_part(self, phone: str, message: dict) -> None:
        file, part = message.get("file"), message.get("part")
        if not isinstance(file, str) or not isinstance(part, str) or len(part) > _MAX_UPLOAD_PART:
            return
        try:
            data = base64.b64decode(part, validate=True)
        except ValueError:
            return
        async with self.taking.setdefault(phone, asyncio.Lock()):       # Two parts at once would both go to the same place.
            here = await asyncio.to_thread(self.store.add_to_upload, phone, file, message.get("size"), message.get("at"), data)
        answer = {"have": here} if here is not None else {"error": "This file can't be sent. A file can have up to 25 MB."}
        self.link.send(phone, {"t": "put", "file": file[:80], **answer})

    # ── Earlier chats ──────────────────────────────────────────────────────
    async def _look_back(self, phone: str, user_id: str, kind: str, message: dict) -> None:
        runtime, chat = self.service.runtime, message.get("chat")
        if kind == "new":
            try:
                await asyncio.to_thread(phone_history.start_new_chat, runtime, self.store, user_id)
            except phone_history.ChatIsBusy:
                self.link.send(phone, {"t": "note", "text": "Nullion is still working in this chat. Start a new one when it's done."})
                return
            await self.show_chat(user_id)
        elif kind == "search":
            words = message.get("words")
            if isinstance(words, str) and 0 < len(words) <= 200:
                # It reads all saved chats, so one at a time, and while one runs only the newest waits.
                this = self.newest_search[phone] = object()
                async with self.searching.setdefault(phone, asyncio.Lock()):
                    if self.newest_search[phone] is this:
                        found = await asyncio.to_thread(phone_history.search, runtime, self.store, user_id, self.settings, words)
                        self.link.send(phone, {"t": "search", "words": words, "found": found})
        elif kind == "page":
            before, after = (value if type(value := message.get(side)) is int and value >= 0 else None for side in ("before", "after"))
            if isinstance(chat, str) and await asyncio.to_thread(phone_history.may_read, chat, user_id, self.settings):
                shown = await asyncio.to_thread(phone_history.page, chat, before=before, after=after)
                self.link.send(phone, {"t": "page", "chat": chat, "before": before, "after": after, **shown})
        else:
            if kind == "delete" and isinstance(chat, str):
                await asyncio.to_thread(phone_history.delete_chat, runtime, self.store, user_id, chat, self.settings)
            chats = await asyncio.to_thread(phone_history.chats, self.store, user_id, self.settings)
            self.link.send(phone, {"t": "chats", "chats": chats})

    async def _handle(self, phone: str, user_id: str, request: str, text: str, *, shown_text: str, uploads=(),
                      location: SharedLocation | None = None, reply: int | None = None, voice: bool = False, sent=()) -> None:
        loop = asyncio.get_running_loop()

        def accepted():
            # Only now the message is saved, so only now the phone may forget it.
            self.link.send(phone, {"t": "got", "id": request})
            self.store.drop_uploads(phone, sent)
            self.link.let_go()

        def unheard():
            self.store.drop_uploads(phone, sent)         # The phone has it, and sends it again if the person wants that.
            self.link.send(phone, {"t": "unheard", "id": request})

        await handle_phone_message(
            self.service, self.settings, self.store, user_id=user_id, request=request, text=text, shown_text=shown_text,
            uploads=uploads, location=location, reply=reply, voice=voice, accepted=accepted, unheard=unheard, show=lambda event: asyncio.run_coroutine_threadsafe(self.show(user_id, event), loop))
        self.answered.set()                  # The answer is saved. watch() shows it now instead of at its next look.
        await self.show_chat(user_id, ())

    async def _decide(self, phone: str, user_id: str, message: dict) -> None:
        approval, choice, request = message.get("approval"), message.get("choice"), message.get("id")
        if not isinstance(approval, str) or not isinstance(request, str) or not request.startswith("phone:") or len(request) > 80:
            return
        # It may have been decided in another chat since the card was shown.
        await self._refresh_approvals()
        decision = await asyncio.to_thread(decision_command, self.service.runtime, user_id, approval, choice)
        if decision is None:
            self.link.send(phone, {"t": "decided", "approval": approval, "text": "This question is no longer open."})
            await self.show_chat(user_id, (), phone=phone)
            return
        await self._handle(phone, user_id, request, decision.command, shown_text=decision.label)

    async def _send_page(self, phone: str, user_id: str, file: str, page: object) -> None:
        """One page of a PDF as a picture. An iPhone shows only the first page of a PDF inside an app."""
        if type(page) is not int or not 0 <= page < _MOST_PAGES:
            return
        async with self.sending.setdefault(phone, asyncio.Lock()):
            path = await asyncio.to_thread(self.store.file, user_id, file)
            answer = {"t": "view", "file": file, "page": page}
            try:
                if path is None or path.stat().st_size > MAX_FILE:
                    raise ValueError("Not available")
                picture, pages = await asyncio.to_thread(pdf_page_picture, path, page, width=_PAGE_WIDTH, most=_MOST_OF_A_PAGE)
                answer |= {"image": base64.b64encode(picture).decode(), "pages": min(pages, _MOST_PAGES), "of": pages}
            except Exception:                     # The file can hold anything.
                logger.info("A page of a PDF could not be shown", exc_info=True)
                answer["error"] = "This page can’t be shown here."
            channel = self.link.channels.get(phone)
            if channel is not None and await channel.wait_for_room():
                channel.send(answer)

    async def _send_file(self, phone: str, user_id: str, file: str) -> None:
        async with self.sending.setdefault(phone, asyncio.Lock()):       # One after the other, and never whole in memory.
            await self._send_next_file(phone, user_id, file)

    async def _send_next_file(self, phone: str, user_id: str, file: str) -> None:
        path = await asyncio.to_thread(self.store.file, user_id, file)
        if path is None or (size := path.stat().st_size) > MAX_FILE:
            self.link.send(phone, {"t": "file", "file": file, "error": "Not available" if path is None else "Too large"})
            return
        with path.open("rb") as source:
            for at in range(0, max(size, 1), _FILE_PART):
                channel = self.link.channels.get(phone)
                if channel is None or not await channel.wait_for_room():
                    return
                part = await asyncio.to_thread(source.read, _FILE_PART)
                channel.send({"t": "file", "file": file, "part": base64.b64encode(part).decode(), "last": at + _FILE_PART >= size})

    # ── Work that goes on beside the chat ──────────────────────────────────
    async def deliver(self, conversation_id: str, text: str, **kwargs) -> bool:
        """Results and progress of tasks that Nullion works on in the background."""
        channel, user_id = messaging_target(conversation_id)
        if channel != "phone" or not user_id:
            return False
        if kwargs.get("is_status"):
            await self.show(user_id, {"t": "status", "turn": f"task:{kwargs.get('group_id') or ''}",
                                      "text": "" if kwargs.get("terminal") else text})
            return True
        return await send_phone_platform_delivery(user_id=user_id, text=f"MEDIA:{text}" if kwargs.get("is_artifact") else text)

    async def send_reminder(self, chat_id: str, text: str) -> bool:
        channel, user_id = messaging_target(chat_id)
        return channel == "phone" and await send_phone_platform_delivery(user_id=user_id, text=text)


async def send_owner_message(settings: NullionSettings, text: str, tips: str = "") -> bool:
    """One message to the owner's phones, from a program that doesn't run the phone app itself."""
    return await send_phone_platform_delivery(
        user_id="admin", text="\n\n".join(filter(None, (text, tips))), message_only=True)


async def run_phone_app(
    *,
    checkpoint_path: str | Path = _DEFAULT_CHECKPOINT_PATH,
    env_path: str | Path | None = _DEFAULT_ENV_PATH,
    service_builder=build_messaging_runtime_service_from_settings,
    ended: threading.Event | None = None,
) -> None:
    from nullion.phone_libraries import PhoneLibrariesProblem, load_libraries

    try:
        load_libraries()
        from nullion.phone_link import PhoneLink
    except (ImportError, PhoneLibrariesProblem) as exc:
        raise MessagingAdapterDependencyError(str(exc)) from exc
    logging.getLogger("httpx").setLevel(logging.WARNING)     # It would log where a phone gets its alerts.
    settings = load_settings(env_path=env_path)
    if not settings.phone.enabled:
        raise MessagingAdapterConfigurationError("The phone app is off. Turn it on in Settings > Connections > Phone.")
    service = service_builder(checkpoint_path=checkpoint_path, env_path=env_path)
    store = PhoneStore()
    await asyncio.to_thread(close_interrupted_requests, store)
    app = PhoneApp(service, settings, store)
    app.link = PhoneLink(store, settings.phone.server, app.from_phone)
    from nullion.startup_warmup import schedule_chat_startup_warmup

    try:
        schedule_chat_startup_warmup(service.runtime, registry=getattr(service, "tool_registry", None), settings=settings,
                                     surface="phone", principal_ids=("telegram_chat",))
    except Exception:
        logger.debug("Could not prepare the phone app ahead of time", exc_info=True)
    orchestrator = service.agent_orchestrator
    if orchestrator is not None:
        orchestrator.set_deliver_fn(app.deliver)
        orchestrator.set_checkpoint_fn(service.runtime.checkpoint)

    from nullion.reminder_delivery import run_reminder_delivery_loop
    from nullion.runtime_checkpoints import drain_runtime_writes
    from nullion.update_notifications import run_update_notification_loop

    logger.info("Starting the Nullion phone app")
    beside = [asyncio.create_task(work) for work in (
        app.watch(),
        run_reminder_delivery_loop(service.runtime, send=app.send_reminder, settings=settings),
        run_update_notification_loop(service.runtime, channel="phone", target=lambda: "admin",
                                     send=lambda _target, text: send_owner_message(settings, text)))]
    if orchestrator is not None:
        beside.append(asyncio.create_task(orchestrator.run_delivery_recovery(service.runtime, surface="phone")))
    online = asyncio.create_task(app.link.stay_online())
    try:
        while not online.done() and not (ended and ended.is_set()):
            await asyncio.wait({online}, timeout=0.5 if ended else None)
        if online.done():
            online.result()
    finally:
        online.cancel()
        await app.link.close()
        await asyncio.to_thread(store.report, False)
        await drain_runtime_writes(service.runtime, *beside)


def main(*, checkpoint_path: str | Path = _DEFAULT_CHECKPOINT_PATH, env_path: str | Path | None = _DEFAULT_ENV_PATH,
         ended: threading.Event | None = None) -> None:
    start_when_keys_open(lambda: asyncio.run(run_phone_app(checkpoint_path=checkpoint_path, env_path=env_path, ended=ended)),
                         checkpoint_path=checkpoint_path, env_path=env_path)


def _end_with_input() -> threading.Event:
    """Set once the program that started this one closed the pipe or is gone."""
    ended = threading.Event()

    def wait() -> None:
        try:
            # Not through sys.stdin: Python can't end properly while a thread waits in it.
            while os.read(0, 1024):
                pass
        except (OSError, ValueError):
            pass
        ended.set()
        time.sleep(_END_SECONDS)         # Enough to save what is open, also while it only waited for the keys.
        os._exit(0)

    threading.Thread(target=wait, name="ends-with-input", daemon=True).start()
    return ended


def cli() -> None:
    def _run() -> None:
        parser = argparse.ArgumentParser(description="Run the Nullion phone app")
        parser.add_argument("--checkpoint", default=str(_DEFAULT_CHECKPOINT_PATH), help="Runtime checkpoint path")
        parser.add_argument("--env-file", default=str(_DEFAULT_ENV_PATH), help="Environment file path")
        parser.add_argument("--ends-with-input", action="store_true", help="End when the input is closed")
        args = parser.parse_args()
        ended = _end_with_input() if args.ends_with_input else None
        return run_single_instance_entrypoint(
            "phone", lambda: main(checkpoint_path=args.checkpoint, env_path=args.env_file, ended=ended),
            wait_seconds=1.0, description="nullion-phone")

    return run_user_facing_entrypoint(_run)


if __name__ == "__main__":
    cli()
