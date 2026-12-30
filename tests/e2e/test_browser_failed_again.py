"""A site that fails after each new filter: the worker reports the first failure, and opens the later ones again itself."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


@pytest.mark.parametrize("kind", ["search", "background", "basket"])
def test_a_known_failure_after_another_filter_is_opened_again_without_a_decision(tmp_path, monkeypatch, kind):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from tests.e2e.sent_request_answers import judged

    visits, seen = [], []
    sent, following = kind == "background", "/cart?add-to-cart=1" if kind == "basket" else "/list?f=1"

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            visits.append(self.path)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            step = self.path.rpartition("=")[2]
            if self.path == "/":
                body = "<a href='/list?f=0' role=button>検索</a>"
            elif visits.count(self.path) == 1:
                body = "<p>結果なし</p><p>問題が発生しました</p>"
            else:
                post = "await fetch('/book', {method: 'POST'});" if sent else ""
                body = f"<a href='/fly/{int(step) + 7}?f={step}'>便 {int(step) + 7}</a><p>9 €</p>" + (
                    f"<button onclick=\"(async () => {{ {post} location.href = '{following}' }})()\">直行便</button>" if step == "0" else
                    "<h2>人気</h2><a href='/fly/8?ad=1'>便 8</a>")  # Shown once more, with another address.
            self.wfile.write(f"<!doctype html><title>便</title><main><h1>便</h1>{body}</main>".encode())

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *_):
            pass

    class Provider:
        model = "fails-again-fixture"

        def create(self, *, messages, tools, **_):
            if tools[0]["name"] == "judge_sent_requests":
                return judged(messages, "looks_up")
            blocks = [json.loads(m["content"].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1].rsplit(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0])
                      for m in messages if isinstance(m["content"], str) and UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START in m["content"]]
            view = next(row for row in reversed(blocks) if isinstance(row, dict))
            offered = {row["name"]: row["target"] for rows in blocks if isinstance(rows, list) for row in rows}
            rows = {row["text"]: row["index"] for row in reversed(view["page"]["text_lines"])}
            seen.append(next((text for text in ("問題が発生しました", "便 7", "便 8") if text in rows), "検索"))
            source = view["page"]["source_id"]
            if seen[-1] == "問題が発生しました":
                reply = "record_browser_evidence", {"goal_status": "blocked", "next_action": "report", "blocker": "x", "source_failed": "site_error",
                    "observations": [{"label": "状態", "text_selection": {"source_id": source, "start_line": rows["結果なし"], "end_line": rows[seen[-1]]}}]}
            elif seen[-1] == "便 8":
                reply = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "便", "semantic_role": "entity", "text_selection": {"source_id": source, "start_line": rows["便 8"], "end_line": rows["便 8"]}}]}
            else:
                reply = "browser_control_action", {"target": offered["検索" if seen[-1] == "検索" else "直行便"], "method": "click"}
            return {"content": [{"type": "tool_use", "id": str(len(seen)), "name": reply[0], "input": reply[1]}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="便を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=8),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    if sent:
        # Something was sent on the way. "/list?f=1" only sets another value of the search, so it may be read again too.
        assert visits.count("/list?f=1") == 2, (visits, out)
        return
    if kind == "basket":
        # An ordinary link led to an address that acts when it is opened. Nothing was sent in the background.
        assert visits.count(following) == 1, (visits, out)
        return
    assert seen == ["検索", "問題が発生しました", "便 7", "便 8"], (seen, visits, out)
    assert out["report_status"] == "completed" and out["observations"][0]["own_url"].endswith("/fly/8?f=1"), out
