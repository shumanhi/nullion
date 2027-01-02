"""Sets up and updates the meeting server for phones in the person's own Cloudflare account.

One key with the single permission "Workers Scripts: Edit" is enough. The server that is uploaded is the one that comes
with this version of Nullion, and it only serves this computer.
"""
from __future__ import annotations

import base64
import hashlib
import json
import mimetypes
from pathlib import Path
import secrets
import time
from urllib.parse import quote

import httpx

SERVER_FILES = Path(__file__).with_name("phone_server")
# A key of the account and not of the person, so it can never open a second account.
KEY_PAGE = "https://dash.cloudflare.com/?" + "&".join((
    "to=/:account/api-tokens",
    "permissionGroupKeys=" + quote(json.dumps([{"key": "workers_scripts", "type": "edit"}], separators=(",", ":"))),
    "name=Nullion%20phone%20service"))
KEYS_PAGE = "https://dash.cloudflare.com/?to=/:account/api-tokens"
_API = "https://api.cloudflare.com/client/v4"
_COMPATIBILITY_DATE = "2026-12-01"
_START_SECONDS = 90


class CloudflareProblem(Exception):
    """What went wrong, in words for the person."""


class SeveralAccounts(Exception):
    """The key opens more than one account, so the person has to choose."""

    def __init__(self, accounts: list[dict[str, str]]):
        super().__init__("Choose the Cloudflare account.")
        self.accounts = accounts


def page_files() -> dict[str, bytes]:
    public = SERVER_FILES / "public"
    return {f"/{path.name}": path.read_bytes() for path in sorted(public.iterdir()) if path.is_file() and path.name != "_headers"}


def server_version() -> str:
    """A fingerprint of everything that is uploaded. It tells whether a server is the one of this Nullion version."""
    whole = hashlib.sha256()
    for path in (SERVER_FILES / "worker.js", SERVER_FILES / "public" / "_headers"):
        whole.update(path.read_bytes())
    for name, content in page_files().items():
        whole.update(name.encode() + hashlib.sha256(content).digest())
    return whole.hexdigest()[:16]


class CloudflareAccount:
    def __init__(self, key: str, account: str = "", *, api: str = _API):
        self.account = account
        self.http = httpx.Client(base_url=api, timeout=40, headers={"Authorization": f"Bearer {key}"})

    def _call(self, method: str, path: str, *, missing_ok: bool = False, **options):
        try:
            reply = self.http.request(method, path, **options)
            body = reply.json()
        except (httpx.HTTPError, ValueError) as error:
            raise CloudflareProblem("Cloudflare didn't answer. Check the internet connection and try again.") from error
        if reply.status_code == 404 and missing_ok:
            return None
        if reply.status_code in (401, 403) or any(e.get("code") in (6003, 9109, 10000) for e in body.get("errors") or ()):
            if path != "/accounts":      # The key itself was accepted there.
                raise CloudflareProblem("Cloudflare doesn't allow this key to do that. Make a new one with the button above, so that it has "
                                        "the permission “Workers Scripts: Edit”.")
            raise CloudflareProblem("Cloudflare didn't accept this key. Make a new one with the button above and paste all of it.")
        if reply.status_code >= 400 or not body.get("success"):
            reason = "; ".join(str(e.get("message")) for e in body.get("errors") or ())[:300]
            raise CloudflareProblem(f"Cloudflare refused this step: {reason or f'status {reply.status_code}'}")
        return body.get("result")

    def choose(self) -> str:
        accounts = [{"id": row["id"], "name": str(row.get("name") or row["id"])} for row in self._call("GET", "/accounts") or ()]
        if self.account and any(row["id"] == self.account for row in accounts):
            return self.account
        if len(accounts) > 1:
            raise SeveralAccounts(accounts)
        if not accounts:
            raise CloudflareProblem("This key opens no Cloudflare account. Make a new one with the button above.")
        self.account = accounts[0]["id"]
        return self.account

    def _address(self) -> str:
        """The account's own part of the address. A new account has none yet."""
        path = f"/accounts/{self.account}/workers/subdomain"
        own = (self._call("GET", path, missing_ok=True) or {}).get("subdomain")
        return own or self._call("PUT", path, json={"subdomain": f"nullion-{secrets.token_hex(4)}"})["subdomain"]

    def upload(self, name: str, room: str) -> str:
        """Upload the server and return its address. Again under the same name, it replaces the older one."""
        try:
            return self._upload(name, room)
        except (KeyError, TypeError, AttributeError) as error:
            raise CloudflareProblem("Cloudflare's answer looks different from what this version of Nullion expects.") from error

    def _upload(self, name: str, room: str) -> str:
        address = self._address()
        script = f"/accounts/{self.account}/workers/scripts/{name}"
        files = page_files()
        hashes = {hashlib.sha256(path.encode() + content).hexdigest()[:32]: (path, content) for path, content in files.items()}
        session = self._call("POST", f"{script}/assets-upload-session", json={"manifest": {
            path: {"hash": digest, "size": len(content)} for digest, (path, content) in hashes.items()}})
        finished = session["jwt"]
        for bucket in session.get("buckets") or ():
            done = self._call("POST", f"/accounts/{self.account}/workers/assets/upload", params={"base64": "true"},
                headers={"Authorization": f"Bearer {session['jwt']}"},
                files=[(digest, (digest, base64.b64encode(hashes[digest][1]), _media_type(hashes[digest][0]))) for digest in bucket])
            finished = (done or {}).get("jwt") or finished
        metadata = {
            "main_module": "worker.js", "compatibility_date": _COMPATIBILITY_DATE,
            "exports": {"Room": {"type": "durable-object", "storage": "sqlite"}},
            "observability": {"enabled": False},
            "assets": {"jwt": finished, "config": {
                "run_worker_first": ["/meet/*"], "_headers": (SERVER_FILES / "public" / "_headers").read_text()}},
            "bindings": [
                {"type": "assets", "name": "ASSETS"},
                {"type": "durable_object_namespace", "name": "ROOM", "class_name": "Room"},
                {"type": "plain_text", "name": "ALLOWED_ROOMS", "text": room},
                {"type": "plain_text", "name": "VERSION", "text": server_version()}]}
        self._call("PUT", script, files={
            "metadata": (None, json.dumps(metadata), "application/json"),
            "worker.js": ("worker.js", (SERVER_FILES / "worker.js").read_bytes(), "application/javascript+module")})
        self._call("POST", f"{script}/subdomain", json={"enabled": True, "previews_enabled": False})
        return f"https://{name}.{address}.workers.dev"

    def remove(self, name: str) -> None:
        self._call("DELETE", f"/accounts/{self.account}/workers/scripts/{name}", params={"force": "true"}, missing_ok=True)


def _media_type(path: str) -> str:
    return "application/manifest+json" if path.endswith(".webmanifest") else mimetypes.guess_type(path)[0] or "application/octet-stream"


def running_version(address: str) -> str | None:
    """The fingerprint that a server names, or None while it can't be reached."""
    try:
        reply = httpx.get(f"{address}/meet/version", timeout=8)
        return reply.text.strip()[:40] if reply.status_code == 200 else None
    except httpx.HTTPError:
        return None


def wait_until_it_runs(address: str, *, seconds: float = _START_SECONDS) -> bool:
    """A new address takes a moment until it works everywhere."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if running_version(address) == server_version():
            return True
        time.sleep(2)
    return False


_PROTECTION = ("Content-Security-Policy", "Permissions-Policy")


def _policies() -> dict[str, dict[str, str]]:
    """The protection of the app page and of the frame for HTML files, as _headers says it."""
    policies, place = {}, ""
    for line in (SERVER_FILES / "public" / "_headers").read_text(encoding="utf-8").splitlines():
        if line.startswith("/"):
            place = line.strip().replace("*", "")
        elif (name := line.strip().split(":", 1)[0]) in _PROTECTION:
            policies.setdefault(place, {})[name] = line.split(":", 1)[1].strip()
    return policies


def page_is_unchanged(address: str) -> bool | None:
    """Whether the server hands out exactly the app page that was uploaded, with its protection. None if that can't be said now."""
    try:
        with httpx.Client(base_url=address, timeout=10) as http:
            return all(http.get(name.removesuffix("index.html").removesuffix(".html")).raise_for_status().content == content
                       for name, content in page_files().items()) and all(
                policy.items() <= {name: headers.get(name) for name in _PROTECTION}.items()
                for place, policy in _policies().items() for headers in (http.get(place).headers,))
    except httpx.HTTPError:
        return None
