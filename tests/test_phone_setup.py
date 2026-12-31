"""Starting the phone app, alerts while it is closed, and the server in a person's own Cloudflare account."""
import asyncio
import json
import os
from pathlib import Path
import struct
import time

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, utils
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest

from nullion.phone_envelopes import b64, public_text, unb64
from tests.test_phone_app import SETTINGS, ask, pair, phone_app, runtime, store  # noqa: F401


# ── Alerts ─────────────────────────────────────────────────────────────────
@pytest.fixture
def browser():
    key, auth = ec.generate_private_key(ec.SECP256R1()), os.urandom(16)
    return key, auth, {"endpoint": "https://web.push.apple.com/made-up", "keys": {"p256dh": public_text(key), "auth": b64(auth)}}


def opened(body, key, auth):
    """What the browser does with an alert, after RFC 8291."""
    salt, size = body[:16], body[20]
    sender = body[21:21 + size]
    assert struct.unpack("!I", body[16:20])[0] == 4096 and size == 65
    shared = key.exchange(ec.ECDH(), ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), sender))
    secret = HKDF(hashes.SHA256(), 32, auth, b"WebPush: info\0" + unb64(public_text(key)) + sender).derive(shared)
    part = lambda length, name: HKDF(hashes.SHA256(), length, salt, b"Content-Encoding: " + name + b"\0").derive(secret)  # noqa: E731
    plain = AESGCM(part(16, b"aes128gcm")).decrypt(part(12, b"nonce"), body[21 + size:], None)
    assert plain[-1:] == b"\x02"
    return json.loads(plain[:-1])


def test_an_alert_is_signed_and_only_the_phone_can_read_it(browser, monkeypatch):
    from nullion import phone_push

    key, auth, subscription = browser
    signer, sent = ec.generate_private_key(ec.SECP256R1()), []

    def answer(request):
        sent.append(request)
        return httpx.Response(410 if len(sent) == 2 else 201)
    client = httpx.AsyncClient
    monkeypatch.setattr(phone_push.httpx, "AsyncClient", lambda **options: client(transport=httpx.MockTransport(answer), **options))
    assert asyncio.run(phone_push.send_alert(subscription, signer, "**Rent** is due\n" + "x" * 300, "ask-1"))
    request = sent[0]
    alert = opened(request.content, key, auth)
    text = alert["text"]
    assert alert["request"] == "ask-1"
    assert text.startswith("Rent is due x") and len(text) == 180 and b"Rent" not in request.content
    token, public = request.headers["authorization"].removeprefix("vapid t=").split(", k=")
    head, claims, signature = token.split(".")
    raw = unb64(signature)
    signer.public_key().verify(utils.encode_dss_signature(int.from_bytes(raw[:32], "big"), int.from_bytes(raw[32:], "big")),
                               f"{head}.{claims}".encode(), ec.ECDSA(hashes.SHA256()))
    said = json.loads(unb64(claims))
    assert public == public_text(signer) and said["aud"] == "https://web.push.apple.com"
    assert 0 < said["exp"] - time.time() <= 86400 and "@" not in said["sub"]
    assert not asyncio.run(phone_push.send_alert(subscription, signer, "Again"))      # The phone wants none any more.


@pytest.mark.parametrize("endpoint", [
    "http://web.push.apple.com/x", "https://127.0.0.1/x", "https://push.apple.com.example.com/x", "https://evilpush.apple.com/x",
    "https://user@web.push.apple.com/x", "https://web.push.apple.com:8443/x", "file:///etc/passwd", "", None, 5])
def test_a_phone_cannot_name_just_any_address(browser, endpoint):
    from nullion.phone_push import valid_subscription

    assert valid_subscription({**browser[2], "endpoint": endpoint}) is None
    assert valid_subscription({**browser[2], "extra": 1}) == browser[2]


def test_only_phones_that_are_not_looked_at_get_alerts(runtime, store, browser, monkeypatch):  # noqa: F811
    from nullion import phone_app as module

    pair(store, "admin", "key-admin-2")
    app, alerts = phone_app(runtime, store), []

    async def send_alert(subscription, key, text, request=None):
        alerts.append((subscription["endpoint"][-1], text))
        return True
    monkeypatch.setattr(module, "send_alert", send_alert)

    async def run():
        works = []
        app.link.start = lambda work: works.append(asyncio.create_task(work))
        for number, phone in enumerate(("key-admin", "key-admin-2", "key-member_ana")):
            endpoint = {**browser[2], "endpoint": f"https://web.push.apple.com/{number}"}
            await app.from_phone(phone, {"t": "alerts", "subscription": endpoint})
        await app.from_phone("key-admin-2", {"t": "away"})
        from nullion.phone_chat import save_phone_message
        saved = await asyncio.to_thread(save_phone_message, store, "admin", "bot", "The report is here")
        await app.show_chat("admin", {saved})
        await app.show_chat("admin", {await asyncio.to_thread(save_phone_message, store, "admin", "user", "Thanks")})
        await asyncio.to_thread(ask, runtime, "telegram_chat")
        await app.show_chat("admin", ())
        await app.show_chat("admin", ())      # A card is announced once.
        await asyncio.gather(*works)
    asyncio.run(run())
    assert [number for number, _ in alerts] == ["1", "1"] and alerts[0][1] == "The report is here"
    assert b"push.apple.com" not in store.path.read_bytes()


# ── Start and stop ─────────────────────────────────────────────────────────
def test_the_phone_app_runs_beside_nullion_and_ends_with_it(tmp_path, monkeypatch):
    from nullion import phone_libraries
    from nullion.phone_service import PhoneService
    from tests.test_phone_libraries import PyPI
    from nullion.phone_store import PhoneStore

    home = tmp_path / "home"
    home.mkdir()
    env_file = home / ".env"
    env_file.write_text("NULLION_PHONE_ENABLED=true\nNULLION_PHONE_SERVER=http://127.0.0.1:9\n")
    env_file.chmod(0o600)
    monkeypatch.setenv("NULLION_HOME", str(home))
    monkeypatch.setenv("NULLION_PHONE_SERVER", "http://127.0.0.1:1")      # An older value of the web program.
    made_up = PyPI(tmp_path / "list.json")      # The packages without a download, here and in the other program.
    made_up.expect(aiortc="RTCConfiguration = RTCIceServer = RTCPeerConnection = RTCSessionDescription = object\n")
    client = httpx.Client
    monkeypatch.setattr(phone_libraries, "_LIST", made_up.path)
    monkeypatch.setattr(phone_libraries.httpx, "Client", lambda **options: client(transport=httpx.MockTransport(made_up), **options))
    (tmp_path / "start").mkdir()
    (tmp_path / "start" / "sitecustomize.py").write_text(
        f"from pathlib import Path\nimport nullion.phone_libraries as libraries\nlibraries._LIST = Path({str(made_up.path)!r})\n")
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(tmp_path / "start"), str(Path(phone_libraries.__file__).parents[1])]))
    service = PhoneService(checkpoint=home / "runtime.db", env_file=env_file)
    assert "NULLION_PHONE_SERVER" not in service._environment() and service._environment()["NULLION_HOME"] == str(home)
    service.start()

    def until(check, seconds):
        end = time.monotonic() + seconds
        while not check() and time.monotonic() < end:
            time.sleep(0.2)
        return check()
    try:
        assert until(lambda: PhoneStore().reported()[1] > 0, 60)
        first = service.process
        first.kill()                     # It comes back by itself.
        assert until(lambda: service.process is not first and service.running, 20)
    finally:
        started = time.monotonic()
        service.stop()
    assert not service.running and time.monotonic() - started < 30
    assert not service._thread.is_alive()


# ── The own Cloudflare account ─────────────────────────────────────────────
class Cloudflare:
    """Cloudflare's side, as its API describes it."""

    def __init__(self, accounts=1, address=None):
        self.accounts = [{"id": f"a{n}", "name": f"Account {n}"} for n in range(accounts)]
        self.address, self.calls, self.files, self.script = address, [], {}, None

    def __call__(self, request):
        path = request.url.path.removeprefix("/client/v4")
        self.calls.append((request.method, path))
        ok = lambda result, status=200: httpx.Response(status, json={"success": True, "errors": [], "result": result})  # noqa: E731
        fail = lambda status, code, text: httpx.Response(status, json={"success": False, "errors": [{"code": code, "message": text}]})  # noqa: E731
        if path.endswith("/assets/upload"):
            assert request.headers["authorization"] == "Bearer upload"
            for part in request.content.split(b"--" + request.headers["content-type"].split("boundary=")[1].encode())[1:-1]:
                head, body = part.strip(b"\r\n").split(b"\r\n\r\n", 1)
                self.files[head.split(b'name="')[1].split(b'"')[0].decode()] = (head, body)
            return ok({"jwt": "complete"}, 201)
        if request.headers["authorization"] != "Bearer good":
            return fail(403, 10000, "Authentication error")
        if path == "/accounts":
            return ok(self.accounts)
        if path.endswith("/workers/subdomain"):
            if request.method == "PUT":
                self.address = json.loads(request.content)["subdomain"]
            return ok({"subdomain": self.address}) if self.address else fail(404, 10007, "none")
        if path.endswith("/assets-upload-session"):
            manifest = json.loads(request.content)["manifest"]
            assert all(name.startswith("/") and len(entry["hash"]) == 32 for name, entry in manifest.items())
            return ok({"jwt": "upload", "buckets": [[entry["hash"] for entry in manifest.values()]]})
        if path.endswith("/subdomain"):
            return ok({"enabled": True})
        self.script = request.content
        return ok({})


@pytest.fixture
def account(monkeypatch):
    from nullion import phone_own_server

    cloudflare, client = Cloudflare(), httpx.Client
    monkeypatch.setattr(phone_own_server.httpx, "Client", lambda **options: client(transport=httpx.MockTransport(lambda r: cloudflare(r)), **options))
    return cloudflare


@pytest.fixture
def page(runtime, store, monkeypatch, tmp_path):  # noqa: F811
    from nullion import phone_settings

    class Service:
        running, loading, problem, log = False, False, "", []

        def __init__(self):
            import threading
            self.wanted, self.log = threading.Event(), []

        def start(self):
            self.wanted.set()
            self.running = True
            self.log.append("start")

        def stop(self):
            self.wanted.clear()
            self.running = False
            self.log.append("stop")

        def restart(self):
            self.log.append("restart")
    for name in ("NULLION_PHONE_ENABLED", "NULLION_PHONE_SERVER"):
        monkeypatch.setenv(name, "")
    monkeypatch.setattr("nullion.config.SHARED_PHONE_SERVER_IS_OPEN", True)
    monkeypatch.setattr(phone_settings, "wait_until_it_runs", lambda address: True)
    app, saved, service = FastAPI(), {}, Service()
    phone_settings.add_phone_routes(app, service, save=saved.update, settings_changed=lambda: None)
    client = TestClient(app)
    client.saved, client.service = saved, service
    return client


def test_switching_on_and_pairing_for_a_person(page, store):  # noqa: F811
    assert page.get("/api/phone").json()["enabled"] is False
    assert page.post("/api/phone/enabled", json={"enabled": True}).json()["enabled"] is True
    assert page.service.log == ["start"] and page.saved == {"NULLION_PHONE_ENABLED": "true"}
    assert page.post("/api/phone/pair", json={"user_id": "member_ana"}).status_code == 409     # Not connected yet.
    store.report(True)
    assert page.post("/api/phone/pair", json={"user_id": "member_old"}).status_code == 400
    made = page.post("/api/phone/pair", json={"user_id": "member_ana"}).json()
    assert made["address"].startswith("https://phone.nullion.ai/#") and made["picture"].startswith("<svg")
    assert [user for _, user in store.open_codes()] == ["member_ana"]
    link = page.post("/api/phone/pair", json={"user_id": "member_ana", "link": True}).json()       # It takes the code's place.
    assert link["seconds"] == 86400 and [link["address"].endswith(secret) for secret, _ in store.open_codes()] == [True]
    waiting, = page.get("/api/phone").json()["links"]
    assert waiting["name"] == "Ana" and link["address"] not in json.dumps(page.get("/api/phone").json())
    assert page.delete("/api/phone/links/member_ana").json()["links"] == [] and store.open_codes() == []
    assert page.post("/api/phone/pair", json={"user_id": "admin", "link": True}).status_code == 400
    phones = page.get("/api/phone").json()["phones"]
    assert "key-" not in json.dumps(phones)                 # The page needs no keys.
    first = next(phone for phone in phones if phone["person"] == "Ana")
    assert len(page.delete(f"/api/phone/phones/{first['id']}").json()["phones"]) == len(phones) - 1
    assert page.delete(f"/api/phone/phones/{first['id']}").status_code == 404


@pytest.mark.parametrize("enabled", [True, False])
def test_a_first_server_starts_the_app_only_if_it_is_on(page, store, account, monkeypatch, enabled):  # noqa: F811
    monkeypatch.setattr("nullion.config.SHARED_PHONE_SERVER_IS_OPEN", False)
    monkeypatch.setenv("NULLION_PHONE_ENABLED", str(enabled).lower())      # The installer can turn it on before there is a server.
    assert not page.service.wanted.is_set()
    assert page.post("/api/phone/own-server", json={"key": "good"}).json()["enabled"] is enabled
    assert page.service.log == (["restart"] if enabled else [])


def test_an_update_checks_the_phone_app_without_its_packages(tmp_path, monkeypatch):
    from nullion import updater
    from nullion.runtime_persistence import save_runtime_store
    from nullion.runtime_store import RuntimeStore

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_PHONE_ENABLED", "true")
    monkeypatch.setattr(updater, "_src_dir", lambda: Path(updater.__file__).parents[2])
    save_runtime_store(RuntimeStore(), tmp_path / "runtime.db")
    env = tmp_path / ".env"
    env.write_text("NULLION_PHONE_ENABLED=true\n")
    env.chmod(0o600)
    assert updater._probe_messaging_platform_bootstrap(env_path=env, checkpoint_path=tmp_path / "runtime.db", timeout=90)
    assert not (tmp_path / "phone-libraries").exists()


def test_an_own_server_is_set_up_with_one_key_that_is_forgotten(page, store, account):  # noqa: F811
    from nullion.phone_own_server import page_files
    from nullion.phone_store import room_of

    page.post("/api/phone/enabled", json={"enabled": True})
    assert store.phones()
    data = page.post("/api/phone/own-server", json={"key": " good "}).json()
    assert data["own"]["address"].endswith(f".{account.address}.workers.dev") and data["own"]["keeps_key"] is False
    assert data["phones"] == [] and page.service.log == ["start", "restart"]
    assert page.saved["NULLION_PHONE_SERVER"] == data["own"]["address"]
    assert store.own_server()["key"] == "" and b"good" not in store.path.read_bytes()
    room = room_of(store.installation()[1])
    assert room.encode() in account.script and b'"jwt": "complete"' in account.script and b"class Room" in account.script
    assert len(account.files) == len(page_files()) and any(b"Content-Type: text/html" in head for head, _ in account.files.values())
    # Again with a key that stays: the same server, and phones stay paired.
    pair(store, "admin")
    again = page.post("/api/phone/own-server", json={"key": "good", "keep_key": True}).json()
    assert again["own"] == {"address": data["own"]["address"], "keeps_key": True} and len(again["phones"]) == 1
    assert store.own_server()["key"] == "good" and b"good" not in store.path.read_bytes()
    # A lost phone: another room, and the own server learns it.
    before, name = store.installation(), store.own_server()["name"]
    moved = page.post("/api/phone/new-room").json()
    token = store.installation()[1]
    assert moved["phones"] == [] and token != before[1] and page.service.log[-1] == "restart"
    assert room_of(token).encode() in account.script and room_of(before[1]).encode() not in account.script
    shared = page.post("/api/phone/shared-server").json()
    assert shared["own"] is None and shared["phones"] == [] and store.own_server() is None
    assert shared["deleted"] is True and ("DELETE", f"/accounts/a0/workers/scripts/{name}") in account.calls


def test_without_a_shared_server_only_an_own_one_is_offered(page, store, account, monkeypatch):  # noqa: F811
    monkeypatch.setattr("nullion.config.SHARED_PHONE_SERVER_IS_OPEN", False)
    data = page.get("/api/phone").json()
    assert (data["available"], data["shared_open"], data["server"]) == (False, False, "")
    refused = page.post("/api/phone/enabled", json={"enabled": True})
    assert refused.status_code == 409 and "own Cloudflare" in refused.json()["error"] and page.service.log == [] and page.saved == {}
    data = page.post("/api/phone/own-server", json={"key": "good"}).json()
    assert data["available"] and data["own"] and page.post("/api/phone/enabled", json={"enabled": True}).json()["enabled"]
    stopped = page.post("/api/phone/shared-server").json()
    assert (stopped["available"], stopped["enabled"], stopped["own"]) == (False, False, None) and page.service.log[-1] == "stop"


def test_a_new_room_needs_the_key_of_an_own_server(page, store, account):  # noqa: F811
    token = store.installation()[1]
    assert page.post("/api/phone/new-room").json()["phones"] == [] and store.installation()[1] != token
    page.post("/api/phone/own-server", json={"key": "good"})
    pair(store, "admin")
    token = store.installation()[1]
    refused = page.post("/api/phone/new-room")
    assert refused.status_code == 400 and "key" in refused.json()["error"]
    assert store.installation()[1] == token and len(store.phones()) == 1
    assert page.post("/api/phone/shared-server").json()["deleted"] is False


def test_a_wrong_key_and_several_accounts_are_explained(page, store, account):  # noqa: F811
    wrong = page.post("/api/phone/own-server", json={"key": "bad"})
    assert wrong.status_code == 400 and "didn't accept this key" in wrong.json()["error"] and store.phones()
    assert page.post("/api/phone/own-server", json={"key": ""}).status_code == 400
    account.accounts = Cloudflare(accounts=2).accounts
    assert page.post("/api/phone/own-server", json={"key": "good"}).json()["accounts"] == account.accounts
    assert account.script is None and store.own_server() is None
    assert page.post("/api/phone/own-server", json={"key": "good", "account": "a1"}).json()["own"]
    assert ("PUT", f"/accounts/a1/workers/scripts/{store.own_server()['name']}") in account.calls


def test_a_failed_setup_says_why_changes_nothing_and_can_be_repeated(page, store, account, monkeypatch):  # noqa: F811
    from nullion import phone_settings

    page.post("/api/phone/enabled", json={"enabled": True})
    phones, saved, log = store.phones(), dict(page.saved), list(page.service.log)
    answers, broken = account.__call__, {}

    def cloudflare(request):
        for end, answer in broken.items():
            if request.url.path.endswith(end):
                return answer
        return answers(request)

    monkeypatch.setattr(Cloudflare, "__call__", lambda self, request: cloudflare(request))

    def refused(words, status=400):
        reply = page.post("/api/phone/own-server", json={"key": "good", "keep_key": True})
        assert reply.status_code == status and words in reply.json()["error"] and "Nothing was changed" in reply.json()["error"]
        assert store.own_server() is None and store.phones() == phones and page.saved == saved and page.service.log == log

    failure = {"success": False, "errors": [{"code": 10000, "message": "Authentication error"}]}
    broken["/workers/subdomain"] = httpx.Response(403, json=failure)
    refused("Workers Scripts: Edit")
    broken["/workers/subdomain"] = httpx.Response(400, json={"success": False, "errors": [{"code": 1, "message": "Please verify your email"}]})
    refused("Please verify your email")
    broken["/workers/subdomain"] = httpx.Response(200, json={"success": True, "result": {"subdomain": "mine"}})
    broken["/assets-upload-session"] = httpx.Response(200, json={"success": True, "result": {}})
    refused("looks different")
    broken["/assets-upload-session"] = httpx.Response(502, text="<html>")
    refused("didn't answer")
    broken.clear()
    monkeypatch.setattr(phone_settings, "wait_until_it_runs", lambda address: False)
    refused("doesn't answer yet", 504)
    monkeypatch.setattr(phone_settings, "wait_until_it_runs", lambda address: True)
    assert page.post("/api/phone/own-server", json={"key": "good"}).json()["own"]
    assert len({path for method, path in account.calls if method == "PUT" and "/scripts/" in path}) == 1      # One name, nothing left over.


def test_an_own_server_is_updated_only_when_it_is_older(store, account, monkeypatch):  # noqa: F811
    from nullion import phone_settings

    running = ["old"]
    monkeypatch.setattr(phone_settings, "running_version", lambda address: running[0])
    monkeypatch.setattr(phone_settings, "wait_until_it_runs", lambda address: True)
    store.keep_own_server("https://x.y.workers.dev", "x", "a0")
    assert not phone_settings.update_own_server(store) and not account.calls       # No key, nothing to do.
    account.address = "y"
    store.keep_own_server("https://x.y.workers.dev", "x", "a0", "good")
    assert phone_settings.update_own_server(store) and account.script
    running[0], account.script = phone_settings.server_version(), None
    assert not phone_settings.update_own_server(store) and account.script is None
