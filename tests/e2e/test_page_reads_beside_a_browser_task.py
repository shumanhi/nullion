"""A question that only reads pages does not wait for the browser task of another chat."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Event, Thread
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

FORM = """<!doctype html><title>予約</title><main><input aria-label="出発">
<button onclick="document.querySelector('#out').textContent = '便 218 ' + document.querySelector('input').value">検索</button>
<p id="out"></p></main>"""


@pytest.mark.asyncio
async def test_pages_are_read_while_another_chat_fills_in_a_form(tmp_path, monkeypatch, record_property):
    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask, cdp_resource_lease
    from nullion.plugins.browser_plugin.public_page_reads import run_page_read_worker
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from portalocker.exceptions import LockException
    from tests.e2e.test_web_surface_contracts import _free_port

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    deciding, go_on = Event(), Event()

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write((FORM if self.path == "/form" else f"<main id='result'>開館 {self.path[1:]}</main>").encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "form-fixture"
        calls = 0

        def create(self, *, messages, tools, **_):
            self.calls += 1
            if self.calls == 1:
                # The model is still deciding about this form while the other chat asks its question.
                deciding.set()
                assert go_on.wait(40)
                rows = json.loads(messages[1]["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                  .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))
                ids = {row["name"]: row["target"] for row in rows}
                name, value = "browser_control_action", {"target": ids["出発"], "method": "fill", "arguments": ["JFK"],
                                                          "then": [{"target": ids["検索"], "method": "click"}]}
            else:
                found = "便 218 JFK" in json.dumps(messages, ensure_ascii=False)
                name, value = "record_browser_evidence", {
                    "goal_status": "answered" if found else "blocked", "next_action": "report",
                    "observations": [{"label": "便", "value": "218", "quote": "便 218 JFK"}] if found else []}
            return {"content": [{"type": "tool_use", "id": name, "name": name, "input": value}]}

    site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    Thread(target=site.serve_forever, daemon=True).start()
    base, port = f"http://127.0.0.1:{site.server_port}", _free_port()
    endpoint, policy = f"http://127.0.0.1:{port}", BrowserPolicy()
    policy.block_private = False
    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch_persistent_context(
                str(tmp_path / "profile"), channel="chromium", headless=True, args=[f"--remote-debugging-port={port}"])
            try:
                form = asyncio.create_task(asyncio.to_thread(lambda: asyncio.run(run_adaptive_browser_task(
                    BrowserTask(task="便を探す", url=base + "/form", max_steps=4), client=Provider(), principal_id="first",
                    policy=policy, browser_connection=(endpoint, False), timeout=60))))
                assert await asyncio.to_thread(deciding.wait, 30)
                with pytest.raises(LockException):
                    # Closing or restarting the browser still waits for both.
                    with cdp_resource_lease(endpoint):
                        pytest.fail("Maintenance must not start beside a browser task")
                waits = []
                for number in range(3):
                    started = time.monotonic()
                    pages, _, _ = await run_page_read_worker(endpoint, BrowserPolicy(), PageReadBatch.model_validate({
                        "independent_pages": True, "pages": [
                            {"url": f"{base}/{number}{part}", "read_kind": "text", "selector": "#result"} for part in "ab"]}),
                        principal_id="web:second", on_progress=lambda **_: None, parent_session="second",
                        invocation_id=f"read-{number}", reused_pages={}, allow_private=True, flow_context={}, budget=8)
                    waits.append(time.monotonic() - started)
                    assert [page["data"]["text"] for page in pages] == [f"開館 {number}a", f"開館 {number}b"], pages
                assert not form.done(), "The reads ran beside the task, not after it"
                go_on.set()
                out = await form
                assert out["report_status"] == "completed" and out["observations"][0]["value"] == "218", out
                record_property("read_average_seconds", sum(waits) / len(waits))
                assert sum(waits) / len(waits) < 6 and max(waits) < 8, waits
                assert len(browser.pages) == 1, "Each worker closed its own tabs only"
            finally:
                go_on.set()
                await browser.close()
    finally:
        site.shutdown()
        site.server_close()


@pytest.mark.asyncio
async def test_two_browser_tasks_still_take_turns(tmp_path, monkeypatch):
    from nullion.plugins.browser_plugin.browser_use_adapter import interaction_lease

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    order = []

    async def task(name):
        async with interaction_lease("http://127.0.0.1:19226"):
            order.append(name)
            await asyncio.sleep(0.4)
            order.append(name)

    await asyncio.wait_for(asyncio.gather(task("a"), task("b")), 10)
    assert order in (["a", "a", "b", "b"], ["b", "b", "a", "a"])
