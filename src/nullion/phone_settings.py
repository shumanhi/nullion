"""Settings > Connections > Phone: switch the phone app on, pair phones, and choose the meeting server."""
from __future__ import annotations

from collections.abc import Callable
import hashlib
import logging
import os
import secrets
import threading
import time

from fastapi import Body, FastAPI
from fastapi.responses import JSONResponse

from nullion.config import load_settings, shared_phone_server
from nullion.phone_own_server import (
    KEY_PAGE,
    KEYS_PAGE,
    CloudflareAccount,
    CloudflareProblem,
    SeveralAccounts,
    page_is_unchanged,
    running_version,
    server_version,
    wait_until_it_runs,
)
from nullion.phone_service import PhoneService
from nullion.phone_libraries import fetch_libraries_ahead
from nullion.phone_store import CODE_SECONDS, LINK_SECONDS, PhoneStore, room_of
from nullion.users import is_authorized_messaging_identity, load_user_registry

logger = logging.getLogger(__name__)
_REPORT_IS_OLD_AFTER = 30.0
_one_change_at_a_time = threading.Lock()


def _short(phone: str) -> str:
    return hashlib.sha256(phone.encode()).hexdigest()[:16]


def _people(settings) -> list[dict[str, str]]:
    return [{"id": user.user_id, "name": user.display_name} for user in load_user_registry(settings=settings).users
            if user.active and is_authorized_messaging_identity("phone", user.user_id, settings)]


def update_own_server(store: PhoneStore, key: str = "") -> bool:
    """Bring the person's own server to the one of this Nullion version. False if it already is or no key is there."""
    own = store.own_server()
    key = key or (own or {}).get("key") or ""
    if not own or not key or running_version(own["address"]) == server_version():
        return False
    CloudflareAccount(key, own["account"]).upload(own["name"], room_of(store.installation()[1]))
    return wait_until_it_runs(own["address"])


def own_server_name(account: str, room: str) -> str:
    """The same one at every try, so an unfinished setup is replaced and nothing is left over in the account."""
    return f"nullion-phone-{hashlib.sha256(f'{account} {room}'.encode()).hexdigest()[:6]}"


def _delete_own_server(own: dict | None) -> bool:
    """Whether the server that is no longer used is gone. Without a kept key only the person can delete it."""
    if not own or not own["key"]:
        return False
    try:
        CloudflareAccount(own["key"], own["account"]).remove(own["name"])
        return True
    except CloudflareProblem as error:
        logger.warning("The own phone server could not be deleted: %s", error)
        return False


def add_phone_routes(app: FastAPI, service: PhoneService, *, save: Callable[[dict[str, str]], None],
                     settings_changed: Callable[[], None]) -> None:
    def set_values(**values: str) -> None:
        save(values)
        os.environ.update(values)
        settings_changed()

    def apply_server(address: str) -> None:
        """Phones know their computer by the address of the page, so with another one they are paired again."""
        store = PhoneStore()
        if load_settings().phone.server.rstrip("/") != address.rstrip("/"):
            store.forget_phones()
        set_values(NULLION_PHONE_SERVER=address)
        if load_settings().phone.enabled:        # Also when it was on without a server until now.
            service.restart()

    def state() -> dict:
        settings, store = load_settings(), PhoneStore()
        online, at = store.reported()
        own = store.own_server()
        people = _people(settings)
        names = {person["id"]: person["name"] for person in people}
        in_use = own is not None and own["address"] == settings.phone.server.rstrip("/")
        return {
            "ok": True, "available": bool(settings.phone.server), "shared_open": bool(shared_phone_server()),
            "enabled": settings.phone.enabled and bool(settings.phone.server), "running": service.running,
            "loading": service.loading, "problem": service.problem,
            "online": service.running and online and time.time() - at < _REPORT_IS_OLD_AFTER,
            "server": settings.phone.server, "own": {"address": own["address"], "keeps_key": bool(own["key"])} if in_use else None,
            "key_page": KEY_PAGE, "keys_page": KEYS_PAGE, "people": people,
            "links": [{"person": user_id, "name": names.get(user_id, user_id), "expires_at": until}
                      for user_id, until in store.waiting_codes().items() if user_id != "admin"],
            "phones": [{"id": _short(phone.phone), "name": phone.name, "person": names.get(phone.user_id, phone.user_id),
                        "paired_at": phone.paired_at, "seen_at": phone.seen_at} for phone in store.phones()]}

    def problem(text: str, status: int = 400) -> JSONResponse:
        return JSONResponse({"ok": False, "error": text}, status_code=status)

    @app.get("/api/phone")
    def phone_state():
        return state()

    @app.post("/api/phone/enabled")
    def switch_phone(payload: dict = Body(...)):
        wanted = payload.get("enabled") is True
        if wanted and not load_settings().phone.server:
            return problem("Set up your own Cloudflare account first.", 409)
        with _one_change_at_a_time:
            set_values(NULLION_PHONE_ENABLED="true" if wanted else "false")
            service.start() if wanted else service.stop()
        return state()

    @app.post("/api/phone/pair")
    def pair_phone(payload: dict = Body(...)):
        settings = load_settings()
        user_id = str(payload.get("user_id") or "")
        if user_id not in {person["id"] for person in _people(settings)}:
            return problem("Choose whose phone it is.")
        if not state()["online"]:
            return problem("The phone app isn't connected to Cloudflare yet. Try again in a moment.", 409)
        if payload.get("link") is True:
            if user_id == "admin":
                return problem("Your own phone is connected with the code on this screen.")
            return {"ok": True, "address": PhoneStore().pairing_address(settings.phone.server, user_id, LINK_SECONDS),
                    "seconds": LINK_SECONDS}
        import segno

        address = PhoneStore().pairing_address(settings.phone.server, user_id)
        return {"ok": True, "address": address, "seconds": CODE_SECONDS,
                "picture": segno.make(address, error="m").svg_inline(scale=5, border=3, dark="#000", light="#fff")}

    @app.delete("/api/phone/links/{user_id}")
    def withdraw_link(user_id: str):
        PhoneStore().withdraw_code(user_id)
        return state()

    @app.delete("/api/phone/phones/{phone_id}")
    def remove_phone(phone_id: str):
        store = PhoneStore()
        found = next((phone.phone for phone in store.phones() if _short(phone.phone) == phone_id), None)
        if found is None:
            return problem("This phone is already removed.", 404)
        store.remove(found)
        return state()

    @app.post("/api/phone/new-room")
    def move_to_new_room():
        """For a lost phone. It is out as soon as it is removed, but it still knows where to knock."""
        store, token = PhoneStore(), secrets.token_urlsafe(32)
        with _one_change_at_a_time:
            own = store.own_server()
            if own and own["address"] == load_settings().phone.server.rstrip("/"):
                if not own["key"]:
                    return problem("Your own Cloudflare account knows only the present place, and Nullion didn't keep the key to change that. "
                                   "Press “Use a new key” below, turn on “Keep the key for updates”, and then do this once more.")
                try:
                    CloudflareAccount(own["key"], own["account"]).upload(own["name"], room_of(token))
                except CloudflareProblem as error:
                    return problem(str(error))
            store.move(token)
            if service.wanted.is_set():
                service.restart()
        return state()

    # ── The person's own Cloudflare account ────────────────────────────────
    @app.post("/api/phone/own-server")
    def set_up_own_server(payload: dict = Body(...)):
        key, keep = str(payload.get("key") or "").strip(), payload.get("keep_key") is True
        if not key or len(key) > 400 or not key.isascii():
            return problem("Paste the key that Cloudflare showed you.")
        store, unchanged = PhoneStore(), " Nothing was changed in Nullion, and you can try again."
        own = store.own_server()
        with _one_change_at_a_time:
            room = room_of(store.installation()[1])
            try:
                cloudflare = CloudflareAccount(key, str(payload.get("account") or (own or {}).get("account") or ""))
                account = cloudflare.choose()
                name = own["name"] if own and own["account"] == account else own_server_name(account, room)
                address = cloudflare.upload(name, room)
            except SeveralAccounts as choice:
                return {"ok": True, "accounts": choice.accounts}
            except CloudflareProblem as error:
                return problem(str(error) + unchanged)
            if not wait_until_it_runs(address):
                return problem("Your new address at Cloudflare doesn't answer yet. That can take a few minutes. "
                               "Then press the button again with the same key." + unchanged, 504)
            store.keep_own_server(address, name, account, key if keep else "")
            apply_server(address)
        return state()

    @app.post("/api/phone/shared-server")
    def use_shared_server():
        with _one_change_at_a_time:
            store = PhoneStore()
            own = store.own_server()
            store.forget_own_server()
            if not shared_phone_server():
                service.stop()
                set_values(NULLION_PHONE_ENABLED="false")
            apply_server(shared_phone_server())
            deleted = _delete_own_server(own)
        return {**state(), "deleted": deleted}

    @app.get("/api/phone/own-server/check")
    def check_own_server():
        """Whether the server is the one of this version and hands out the page that was uploaded."""
        own = PhoneStore().own_server()
        if own is None:
            return problem("Nullion uses the shared service.", 404)
        version = running_version(own["address"])
        current = version == server_version()
        return {"ok": True, "reachable": version is not None, "current": current,
                "page_unchanged": page_is_unchanged(own["address"]) if current else None}

    def started() -> None:
        phone = load_settings().phone
        if not phone.enabled or not phone.server:
            fetch_libraries_ahead()
            return
        service.start()

        def update() -> None:
            try:
                if update_own_server(PhoneStore()):
                    logger.info("Updated the phone server in the person's own Cloudflare account")
            except Exception as error:
                logger.warning("The own phone server could not be updated (%s)", type(error).__name__)

        threading.Thread(target=update, name="phone-server-update", daemon=True).start()

    app.router.on_startup.append(started)
    app.router.on_shutdown.append(service.stop)
