"""Browser tools stay away from Nullion's own pages and still open other local pages."""
from __future__ import annotations

import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from nullion.plugins.browser_plugin import own_pages
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, BrowserPolicyViolation


@pytest.fixture(autouse=True)
def nothing_remembered(monkeypatch):
    monkeypatch.setattr(own_pages, "_answers", {})
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "true")


@pytest.fixture
def server():
    servers = []

    def start(body=b"<h1>Local project</h1>", *, header=False, wait=None):
        class Page(BaseHTTPRequestHandler):
            def do_GET(self):
                if wait is not None:
                    wait.wait(10)
                self.send_response(200)
                if header:
                    self.send_header(own_pages.OWN_PAGE_HEADER, "1")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        running = ThreadingHTTPServer(("127.0.0.1", 0), Page)
        threading.Thread(target=running.serve_forever, daemon=True).start()
        servers.append(running)
        return running.server_port

    yield start
    for running in servers:
        running.shutdown()
        running.server_close()


SPELLINGS = ("localhost", "LOCALHOST", "localhost.", "127.0.0.1", "127.1", "2130706433", "0x7f.0.0.1", "0.0.0.0",
             "[::ffff:127.0.0.1]")


@pytest.mark.parametrize("host", SPELLINGS)
def test_every_spelling_of_this_computer_is_recognized(server, host):
    port = server(header=True)
    with pytest.raises(BrowserPolicyViolation, match="own pages"):
        BrowserPolicy().check_url(f"http://{host}:{port}/settings", allow_private_host=True)


def test_the_computers_own_name_is_recognized(server, monkeypatch):
    port = server(header=True)
    resolve = socket.getaddrinfo
    monkeypatch.setattr(socket, "getaddrinfo", lambda host, *args, **kwargs: resolve(
        "127.0.0.1" if host in {"my-computer", "my-computer.local"} else host, *args, **kwargs))
    for host in ("my-computer", "my-computer.local"):
        assert own_pages.own_page_refusal(f"http://{host}:{port}/")


def test_an_older_version_on_another_port_is_recognized(server):
    port = server(json.dumps({"ok": True, "csrf_token": "x"}).encode())
    assert own_pages.own_page_refusal(f"http://localhost:{port}/")


@pytest.mark.parametrize("host", SPELLINGS)
def test_other_local_pages_stay_available(server, host):
    port = server()
    BrowserPolicy().check_url(f"http://{host}:{port}/report", allow_private_host=True)


def test_a_server_that_does_not_answer_in_time_stays_closed(server, monkeypatch):
    monkeypatch.setattr(own_pages, "_ANSWER_SECONDS", .1)
    done = threading.Event()
    try:
        assert own_pages.own_page_refusal(f"http://127.0.0.1:{server(wait=done)}/") == own_pages.NO_ANSWER_MESSAGE
    finally:
        done.set()


@pytest.mark.asyncio
async def test_a_slow_local_page_does_not_hold_up_another_tab(server, monkeypatch):
    import asyncio

    from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend

    monkeypatch.setattr(own_pages, "_ANSWER_SECONDS", 2)

    class Tab:
        def __init__(self, url):
            self.url = url

        async def goto(self, url):
            self.url = url

    done = threading.Event()
    backend = PlaywrightBackend(headless=True)
    backend._pages = {"slow": Tab(f"http://127.0.0.1:{server(wait=done)}/"), "other": Tab("https://example.com/")}
    waiting = asyncio.create_task(backend._get_page("slow"))
    try:
        await asyncio.sleep(.1)
        assert await asyncio.wait_for(backend._get_page("other"), timeout=1) is backend._pages["other"]
        assert not waiting.done()
        with pytest.raises(BrowserPolicyViolation, match="did not answer in time"):
            await waiting
        # The tab stays as it is, so a half-filled form is not lost. A new address can still be opened in it.
        assert backend._pages["slow"].url.startswith("http://127.0.0.1:")
        assert await backend._get_page("slow", leaving=True) is backend._pages["slow"]
    finally:
        done.set()


def test_public_addresses_are_never_asked(monkeypatch):
    monkeypatch.setattr(own_pages, "_server_is_nullion", lambda *args: pytest.fail("asked a public server"))
    for url in ("https://example.com/", "http://93.184.216.34/", "http://[2606:2800:220:1::1]/", "about:blank", "file:///a.html"):
        assert own_pages.own_page_refusal(url) == ""


def test_nobody_listening_is_not_nullion():
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    assert own_pages.own_page_refusal(f"http://127.0.0.1:{port}/") == ""


def test_local_names_stay_closed_where_private_addresses_are_blocked():
    for host in ("localhost.", "app.localhost"):
        with pytest.raises(BrowserPolicyViolation, match="private/local host"):
            BrowserPolicy().check_url(f"http://{host}/")


def test_the_web_app_only_accepts_its_own_page_as_origin(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from starlette.websockets import WebSocketDisconnect

    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    app = create_app(bootstrap_persistent_runtime(tmp_path / "runtime.db"), orchestrator=None, registry=ToolRegistry())
    with TestClient(app, base_url="http://localhost:8742") as client:
        page = client.get("/").headers
        assert page[own_pages.OWN_PAGE_HEADER] == "1" and page["cache-control"] == "no-store"
        token = client.get("/api/session").json()["csrf_token"]
        for origin in ("http://localhost:8742", "http://127.0.0.1:8742"):
            assert client.get("/api/session", headers={"Origin": origin}).status_code == 200
            assert client.get("/api/session", headers={"Referer": origin + "/"}).status_code == 200
            assert client.post("/api/reject/unknown", headers={"Origin": origin}).status_code == 403
            assert client.post("/api/reject/unknown",
                               headers={"Origin": origin, "X-Nullion-CSRF": token}).status_code != 403
            with client.websocket_connect("ws://localhost:8742/ws/chat", headers={"Origin": origin}):
                pass
        assert client.get("/api/session").status_code == 200
        # A proxy on this computer can serve the page on the default ports.
        for scheme, socket_scheme in (("https", "wss"), ("http", "ws")):
            for name, origin in (("localhost", "127.0.0.1"), ("127.0.0.1", "localhost"), ("localhost", "localhost")):
                headers = {"Origin": f"{scheme}://{origin}"}
                assert client.get(f"{scheme}://{name}/api/session", headers=headers).status_code == 200
                with client.websocket_connect(f"{socket_scheme}://{name}/ws/chat", headers=headers):
                    pass
        for origin in ("http://localhost:3000", "https://example.com", "null", "http://localhost:x"):
            assert client.get("/api/session", headers={"Origin": origin}).status_code == 403
            with pytest.raises(WebSocketDisconnect):
                with client.websocket_connect("ws://localhost:8742/ws/chat", headers={"Origin": origin}):
                    pass


def test_the_recovery_server_names_itself():
    from fastapi.testclient import TestClient

    from nullion.recovery import create_recovery_app

    assert TestClient(create_recovery_app()).get("/health").headers[own_pages.OWN_PAGE_HEADER] == "1"


@pytest.mark.parametrize("address,closed", [
    ("https://phone.nullion.ai/", True), ("https://PHONE.nullion.ai:443/x?y=1", True), ("http://phone.nullion.ai./", True),
    ("https://mine.example.workers.dev/", True), ("https://nullion.ai/", False), ("https://phone.nullion.ai.example.com/", False)])
def test_the_page_of_the_phone_app_stays_closed(monkeypatch, address, closed):
    from nullion import phone_store

    monkeypatch.setattr(own_pages, "_phone_hosts", (float("-inf"), frozenset()))
    monkeypatch.setattr(phone_store, "own_server_address", lambda: "https://mine.example.workers.dev")
    assert bool(own_pages.own_page_refusal(address)) is closed
