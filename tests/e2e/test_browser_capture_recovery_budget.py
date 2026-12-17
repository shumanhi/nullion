"""The SDK browser runner bounds a stalled page capture and retains prior evidence."""
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest


@pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker browser SDK E2E")
@pytest.mark.parametrize("mode", ["capture_failure", "unchanged_page", "late_progress"])
def test_repeated_sdk_state_failures_return_partial_evidence(tmp_path, mode):
    worker = Path(os.environ.get("NULLION_BROWSER_USE_TEST_PYTHON", "/opt/nullion-browser-use/bin/python"))
    if not worker.is_file():
        pytest.skip("Installed browser SDK worker required")

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(b"<h1>Booking</h1><p>Party size required</p>")

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    script = r'''
import asyncio
import json
import sys
import time
from unittest.mock import patch

from browser_use.browser.session import BrowserSession
from browser_use.browser.views import BrowserStateSummary
from browser_use.dom.views import SerializedDOMState
from browser_use import Agent

from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
from tests.browser_sdk_comparison import run_browser_task

url, mode = sys.argv[1:]
original_state = BrowserSession.get_browser_state_summary
captures = 0
active_step = False
original_context = Agent._prepare_context
original_run = Agent.run

async def sdk_context(self, *args, **kwargs):
    global active_step
    active_step = True
    try:
        return await original_context(self, *args, **kwargs)
    finally:
        active_step = False

async def state_result(self, *args, **kwargs):
    global captures
    if active_step or kwargs.get("cached"):
        captures += 1
        if mode == "capture_failure" and captures > 1:
            await asyncio.sleep(0.15)
            return BrowserStateSummary(dom_state=SerializedDOMState(_root=None, selector_map={}),
                url=url, title="Booking", tabs=[], state_error="Simulated capture deadline")
    return await original_state(self, *args, **kwargs)

async def run_with_hydration(self, *args, on_step_end, **kwargs):
    async def finish_step(worker):
        if mode == "late_progress" and model.calls == 4:
            page = await self.browser_session.get_current_page()
            await page.evaluate("() => document.querySelector('p').textContent = 'Confirmed results: 37'")
        await on_step_end(worker)
    return await original_run(self, *args, on_step_end=finish_step, **kwargs)

class Provider:
    model = "browser-capture-test"
    calls = 0

    def create(self, **kwargs):
        self.calls += 1
        if self.calls == 1:
            action = {"record_observations": {
                "goal_status": "partial", "next_action": "alternative_source",
                "observations": [{"label": "Booking prerequisite", "value": "Party size required",
                    "quote": "Party size required", "source_url": url, "semantic_role": "attribute"}],
                "unknowns": ["Availability"], "blocker": None}}
        elif mode == "late_progress" and self.calls == 5:
            action = {"record_observations": {
                "goal_status": "answered", "next_action": "report",
                "observations": [{"label": "Results", "value": "Confirmed results: 37",
                    "quote": "Confirmed results: 37", "source_url": url, "semantic_role": "attribute"}],
                "unknowns": [], "blocker": None}}
        else:
            action = {"wait": {"seconds": 1}}
        value = {"evaluation_previous_goal": "Partial", "memory": "Booking page",
                 "next_goal": "Verify availability", "action": [action]}
        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": json.dumps(value)}]}

model = Provider()
start = time.monotonic()
with (patch.object(Agent, "_prepare_context", sdk_context), patch.object(Agent, "run", run_with_hydration),
      patch.object(BrowserSession, "get_browser_state_summary", state_result)):
    result = asyncio.run(run_browser_task(BrowserTask(task="¿Hay disponibilidad?", url=url, max_steps=12),
        client=model, principal_id="web:booking-stall", policy=BrowserPolicy(), timeout=24, browser_mode="headless"))
if mode == "capture_failure":
    assert captures == 3 and model.calls == 2, (captures, model.calls, result)
    assert result["failure_reason"] == "browser_page_capture_stalled", result
elif mode == "unchanged_page":
    assert model.calls == 4 and result["steps"] < 12, (captures, model.calls, result)
    assert result["failure_reason"] == "browser_interaction_stalled", result
    assert result["continuation"]["source_url"] == url, result
else:
    assert model.calls == 5 and result["report_status"] == "completed", result
    assert any(row["value"] == "Confirmed results: 37" for row in result["observations"]), result
if mode != "late_progress":
    assert result["report_status"] == "partial", result
    assert "browser_run_task" not in result["continuation"]["tool_names"], result
assert any(row["value"] == "Party size required" for row in result["observations"]), result
assert time.monotonic() - start < 16, result
'''
    env = {
        **os.environ, "NULLION_HOME": str(tmp_path), "NULLION_BROWSER_BACKEND": "playwright",
        "NULLION_BROWSER_BLOCK_PRIVATE": "false", "NULLION_BROWSER_USE_SANDBOX": "false",
        "NULLION_BROWSER_HEADLESS": "true", "ANONYMIZED_TELEMETRY": "false",
        "PYTHONPATH": os.pathsep.join(str(path) for path in sys.path if path),
        "NULLION_BROWSER_USE_EXECUTABLE_PATH": "/usr/local/bin/chromium",
    }
    for name in ("NULLION_BROWSER_CDP_URL", "NULLION_BROWSER_USE_CDP_URL"):
        env.pop(name, None)
    try:
        process = subprocess.run([str(worker), "-c", script, f"http://localhost:{server.server_port}/", mode],
                                 env=env, capture_output=True, text=True, timeout=40)
        assert process.returncode == 0, process.stdout + process.stderr
    finally:
        server.shutdown()
        server.server_close()
