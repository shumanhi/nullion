import pytest
from types import SimpleNamespace
from hypothesis import given, settings, strategies as st

from nullion.plugins.browser_plugin import desktop_restart
from nullion.plugins.browser_plugin.backends.cdp_backend import _RawCDPClient


@pytest.mark.parametrize("endpoint,owned_profile,processes,owned_listener,headless", [
    ("http://browser.example:9222", True, [(123, 9222)], True, False),
    ("http://127.0.0.1:9222", False, [(123, 9222)], True, False),
    ("http://127.0.0.1:9222", True, [(123, 9223)], False, False),
    ("http://127.0.0.1:9222", True, [(123, 9223), (124, 9224)], True, False),
    ("http://127.0.0.1:9222", True, [(123, 9222), (124, 9222)], True, False),
    ("http://127.0.0.1:9222", True, [(123, 9222)], False, False),
    ("http://127.0.0.1:9222", True, [(123, 9222)], True, True),
])
def test_full_restart_cannot_close_an_unverified_browser(
        monkeypatch, tmp_path, endpoint, owned_profile, processes, owned_listener, headless):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_BROWSER_CDP_URL", endpoint)
    monkeypatch.setenv("NULLION_BROWSER_HEADLESS", str(headless).lower())
    backend = desktop_restart.auto_backend
    profile = tmp_path / "browser-profiles" / "brave" if owned_profile else tmp_path / "other-profile"
    monkeypatch.setattr(backend, "_find_chrome", lambda: "/Applications/Brave")
    monkeypatch.setattr(backend, "_browser_profile_dir", lambda executable: str(profile))
    monkeypatch.setattr(backend, "_managed_profile_processes", lambda executable: processes)
    monkeypatch.setattr(desktop_restart, "_listener_is_owned", lambda pid, port: owned_listener)
    monkeypatch.setattr(desktop_restart, "_browser_socket", lambda endpoint: pytest.fail("Must not attach to this browser"))
    assert desktop_restart.restart_managed_desktop_browser() is False


def test_full_restart_uses_the_selected_profiles_verified_alternate_port(monkeypatch, tmp_path):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_BROWSER_CDP_URL", "http://127.0.0.1:9222")
    monkeypatch.delenv("NULLION_BROWSER_HEADLESS", raising=False)
    backend = desktop_restart.auto_backend
    profile = tmp_path / "browser-profiles" / "brave"
    monkeypatch.setattr(backend, "_find_chrome", lambda: "/Applications/Brave")
    monkeypatch.setattr(backend, "_browser_profile_dir", lambda executable: str(profile))
    processes = [(123, 9223)]
    monkeypatch.setattr(backend, "_managed_profile_processes", lambda executable: processes)
    monkeypatch.setattr(desktop_restart, "_listener_is_owned", lambda pid, port: (pid, port) in processes)
    monkeypatch.setattr(desktop_restart, "_process_exited", lambda pid: pid == 123)
    monkeypatch.setattr(backend, "_is_cdp_reachable_at", lambda host, port: False)
    monkeypatch.setattr(desktop_restart, "_browser_socket", lambda port: f"ws://127.0.0.1:{port}/" + str(processes[0][0]))

    def reopen(endpoint):
        assert endpoint == "http://127.0.0.1:9223"
        processes[:] = [(124, 9223)]
        return True

    cleared = []

    async def clear_tabs(socket, *, quit_browser):
        cleared.append((socket, quit_browser))

    monkeypatch.setattr(backend, "reopen_configured_desktop_browser", reopen)
    monkeypatch.setattr(desktop_restart, "_clear_tabs", clear_tabs)
    assert desktop_restart.restart_managed_desktop_browser()
    assert cleared == [("ws://127.0.0.1:9223/123", True), ("ws://127.0.0.1:9223/124", False)]


def test_full_restart_shares_the_same_lock_for_local_endpoint_aliases(monkeypatch, tmp_path):
    from portalocker.exceptions import LockException

    from nullion.plugins.browser_plugin.browser_use_adapter import cdp_resource_lease

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    with cdp_resource_lease("http://localhost:19226/"):
        with pytest.raises(LockException):
            with cdp_resource_lease("http://127.0.0.1:19226"):
                pytest.fail("A second alias must contend for the same browser lease")


def test_managed_browser_debugging_binds_to_loopback():
    from nullion.plugins.browser_plugin.backends.auto_backend import _managed_cdp_launch_flags

    assert _managed_cdp_launch_flags("127.0.0.1") == ["--remote-debugging-address=127.0.0.1"]
    assert _managed_cdp_launch_flags("remote.example") == []


@pytest.mark.asyncio
async def test_public_read_reports_browser_contention_without_connecting(monkeypatch, tmp_path):
    import playwright.async_api

    from nullion.plugins.browser_plugin.browser_use_adapter import cdp_resource_lease
    from nullion.plugins.browser_plugin.public_page_reads import execute_public_page_reads

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setattr(playwright.async_api, "async_playwright",
                        lambda: pytest.fail("The worker must wait for the existing browser lease"))
    url = "https://example.com/test"
    job = {
        "endpoint": "http://127.0.0.1:19226",
        "capture_deadline": desktop_restart.time.monotonic() + 0.25,
        "batch": {"pages": [{"url": url, "read_kind": "text"}]},
        "batch_execution": {"reused_pages": {}, "budget": 0.01},
        "policy": {"allowed_domains": [], "blocked_domains": [], "block_private": True},
    }

    with cdp_resource_lease("http://localhost:19226/"):
        result = await execute_public_page_reads(job, tmp_path / "result.json")

    pages, actions, documents = result["batch_result"]
    assert [(page["requested_url"], page["failure_reason"]) for page in pages] == [(url, "browser_busy")]
    assert pages[0]["browser_read_phase"] == "browser_lease"
    assert not actions and not documents


@pytest.mark.asyncio
async def test_public_read_reports_worker_exit_at_last_phase(monkeypatch, tmp_path):
    import asyncio
    from pathlib import Path
    from types import SimpleNamespace

    from nullion.plugins.browser_plugin import browser_use_adapter
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    from nullion.plugins.browser_plugin.public_page_reads import run_page_read_worker

    async def exited_worker(*command, **kwargs):
        result_path = Path(command[-1])
        result_path.with_name('phase.json').write_text('{"phase":"cdp_attach"}')
        return SimpleNamespace(returncode=1)

    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setattr(browser_use_adapter, 'browser_use_available', lambda: True)
    monkeypatch.setattr(browser_use_adapter, 'browser_use_python', lambda: '/fixture/stagehand-python')
    monkeypatch.setattr(asyncio, 'create_subprocess_exec', exited_worker)
    batch = PageReadBatch.model_validate({'pages': [{'url': 'https://example.com/notice', 'read_kind': 'text'}]})

    pages, reads, verified = await run_page_read_worker('http://127.0.0.1:19226', BrowserPolicy(), batch,
        principal_id='fixture', on_progress=lambda **_: None, parent_session='fixture', reused_pages={},
        budget=20)

    assert pages[0]['failure_reason'] == 'browser_read_worker_failed'
    assert pages[0]['browser_read_phase'] == 'cdp_attach'
    assert not reads and not verified


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True])
async def test_captured_pages_do_not_wait_for_the_worker_to_exit(monkeypatch, tmp_path, cancelled):
    import asyncio
    import sys
    import time

    from nullion.plugins.browser_plugin import browser_use_adapter, public_page_reads
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch

    closed = tmp_path / "closed"
    started = tmp_path / "started"
    worker = tmp_path / "worker"
    page = {"status": "completed", "requested_url": "https://example.com/notice"}
    worker.write_text(f"""#!{sys.executable}
import json, os, pathlib, sys, time
if "--prepared" in sys.argv: sys.exit()
pathlib.Path({str(started)!r}).touch()
if {cancelled}: time.sleep(30)
result = pathlib.Path(sys.argv[-1])
result.with_suffix(".part").write_text(json.dumps({{"batch_result": [[{page!r}], [], []]}}))
os.replace(result.with_suffix(".part"), result)
time.sleep(1)
pathlib.Path({str(closed)!r}).touch()
""")
    worker.chmod(0o700)
    home = tmp_path / "home"
    monkeypatch.setenv("NULLION_HOME", str(home))
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: str(worker))
    batch = PageReadBatch.model_validate({"pages": [{"url": page["requested_url"], "read_kind": "text"}]})
    read = asyncio.create_task(public_page_reads.run_page_read_worker(
        "http://127.0.0.1:19226", BrowserPolicy(), batch, principal_id="fixture",
        on_progress=lambda **_: None, parent_session="fixture", reused_pages={}, budget=20))
    while not started.exists():
        await asyncio.sleep(.02)
    if cancelled:
        read.cancel()
        with pytest.raises(asyncio.CancelledError):
            await read
    else:
        began = time.monotonic()
        pages, _, _ = await read
        assert pages[0]["status"] == "completed"
        assert time.monotonic() - began < .8 and not closed.exists()
        await asyncio.wait(set(public_page_reads._CLOSING_WORKERS), timeout=5)
        assert closed.exists()
    assert not public_page_reads._CLOSING_WORKERS
    assert not list((home / "browser-task-scratch").glob("run-*"))


@pytest.mark.asyncio
async def test_browser_cleanup_includes_unloaded_tabs_without_page_targets():
    class Browser:
        async def send(self, method, params, *, timeout):
            assert method == "Target.getTargets"
            assert {"type": "tab"} in params["filter"]
            return {"targetInfos": [
                {"targetId": "visible-page", "type": "page", "url": "about:blank"},
                {"targetId": "visible-container", "type": "tab", "url": "about:blank"},
                {"targetId": "unloaded", "type": "tab", "subtype": "unloaded", "url": "https://example.invalid"},
            ]}

    assert await desktop_restart._page_targets(Browser()) == {
        "visible-page": "about:blank", "unloaded": "https://example.invalid",
    }


@pytest.mark.parametrize("proxy_supported", [True, False])
@pytest.mark.asyncio
async def test_local_restart_websocket_does_not_use_proxy(monkeypatch, proxy_supported):
    import websockets

    class Socket:
        async def close(self):
            pass

    async def connect_with_proxy(url, *, max_size, proxy=True):
        assert proxy is None
        return Socket()

    async def connect_without_proxy(url, *, max_size):
        return Socket()

    monkeypatch.setattr(websockets, "connect", connect_with_proxy if proxy_supported else connect_without_proxy)
    client = _RawCDPClient("ws://127.0.0.1:9222/devtools/browser/test", direct_connection=True)
    try:
        await client.connect()
    finally:
        await client.close()


@settings(max_examples=12, deadline=None)
@given(st.booleans(), st.booleans(), st.integers(1, 3))
def test_tab_locks_share_reads_and_one_interaction_and_release_on_cancellation(wait, cancel, count):
    import asyncio
    from contextlib import ExitStack
    from tempfile import TemporaryDirectory
    from portalocker.exceptions import LockException
    from nullion.plugins.browser_plugin.browser_use_adapter import cdp_resource_lease, interaction_lease

    endpoint = 'http://127.0.0.1:31927'

    async def interact():
        async with interaction_lease(endpoint):
            with cdp_resource_lease(endpoint, shared_read=True):
                pass
            with pytest.raises(LockException):
                with cdp_resource_lease(endpoint):
                    pytest.fail('exclusive access during interaction')

    async def run():
        with ExitStack() as locks:
            for _ in range(count):
                locks.enter_context(cdp_resource_lease('http://localhost:31927/', shared_read=True))
            with pytest.raises(LockException):
                with cdp_resource_lease(endpoint):
                    pytest.fail('exclusive access during reads')
            # Another interaction holds the turn, so this one waits, with or without reads beside it.
            other = locks.enter_context(cdp_resource_lease(endpoint, name='-interaction'))
            assert other
            task = asyncio.create_task(interact())
            if wait:
                await asyncio.sleep(0)
                assert not task.done()
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        if not cancel:
            await asyncio.wait_for(task, 3)
        with cdp_resource_lease(endpoint):
            pass

    with TemporaryDirectory() as home, pytest.MonkeyPatch.context() as patch:
        patch.setenv('NULLION_HOME', home)
        asyncio.run(run())


@settings(deadline=None, max_examples=4)
@given(st.booleans(), st.booleans())
def test_browser_lock_is_enforced_between_workers(shared, second_shared):
    import subprocess
    import sys
    from tempfile import TemporaryDirectory
    from nullion.plugins.browser_plugin.browser_use_adapter import cdp_resource_lease

    attempt = """
from portalocker.exceptions import LockException
from nullion.plugins.browser_plugin.browser_use_adapter import cdp_resource_lease
import sys
try:
    with cdp_resource_lease('http://localhost:34876/', shared_read=sys.argv[1] == 'True'):
        pass
except LockException:
    raise SystemExit(17)
"""
    with TemporaryDirectory() as home, pytest.MonkeyPatch.context() as patch:
        patch.setenv('NULLION_HOME', home)
        with cdp_resource_lease('http://127.0.0.1:34876', shared_read=shared):
            child = subprocess.run([sys.executable, '-c', attempt, str(second_shared)], timeout=30)
            assert child.returncode == (0 if shared and second_shared else 17)


@pytest.mark.parametrize("own,unplaced,expected", [
    ([], [("GET", "other")], []),
    ([], [("GET", None)], []),
    ([], [("GET", "own")], ["GET"]),
    ([], [("GET", None), ("POST", None)], ["POST"]),
    (["GET"], [("POST", "own"), ("POST", "other")], ["GET", "POST"]),
])
def test_a_read_of_another_chat_never_proves_how_a_new_tab_was_opened(own, unplaced, expected):
    """An empty list counts as a form that may have been sent, so the page is not opened again."""
    from playwright.async_api import Error

    from nullion.plugins.browser_plugin.adaptive_browser import _tab_methods

    tabs = {"own": object(), "other": object()}

    class Request:
        def __init__(self, method, tab):
            self.method, self.tab = method, tab

        @property
        def frame(self):
            if self.tab is None:
                raise Error("Frame for this navigation request is not available")
            return SimpleNamespace(page=tabs[self.tab])

    assert _tab_methods(tabs["own"], {tabs["own"]: own} if own else {}, [Request(*row) for row in unplaced]) == expected
