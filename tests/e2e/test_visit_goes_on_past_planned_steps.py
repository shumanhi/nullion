"""The number of steps is a guess made before the site was seen. A campground's own page was one step away on 2026-12-28."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

# Each press shows the next view. The date only stands on the last one. On the second page no press does anything.
CHAIN = """<main><p id="out">一覧 0</p><button onclick="n += 1; out.textContent = n < 4 ? '一覧 ' + n : '予約開始 1月22日'">次へ</button></main>
    <script>let n = 0</script>"""
STUCK = "<main><p>一覧</p>" + "".join(f"<button>選択 {n}</button>" for n in range(8)) + "</main>"


def visit(tmp_path, monkeypatch, body, max_steps, *, satisfied=False):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    calls = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>予約</title>" + body).encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "planned-steps-fixture"

        def create(self, *, messages, tools, **_):
            names = {tool["name"] for tool in tools}
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            text = " ".join(row["text"] for row in state["page"]["text_lines"])
            offered = {}
            for message in messages[1:-1]:
                if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row["target"] for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                        .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            asked = "planned_steps_used" in state["prior"]
            if "1月22日" in text:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "results_missing": 0,
                    "observations": [{"label": "予約開始", "value": "1月22日", "quote": "予約開始 1月22日"}]}
            elif offered:
                pressed = sum(name == "browser_control_action" for name, _ in calls)
                target = offered.get("次へ") or offered[f"選択 {pressed}"]
                name, value = "browser_control_action", {"target": target, "method": "click"}
            elif asked and not satisfied:
                name, value = next(name for name in names if name.startswith("continue")), {"missing": "予約開始"}
            else:
                line = next(row["text"] for row in state["page"]["text_lines"] if "一覧" in row["text"])
                name, value = "record_browser_evidence", {"goal_status": "answered" if satisfied else "partial", "next_action": "report",
                    "results_missing": 0, "unknowns": [] if satisfied else ["予約開始"], "observations": [{"label": "表示", "value": line, "quote": line}]}
            calls.append((name, asked))
            return {"content": [{"type": "tool_use", "id": str(len(calls)), "name": name, "input": value}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="予約開始日を調べる", url=f"http://127.0.0.1:{server.server_port}/", max_steps=max_steps),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=60))
        finally:
            server.shutdown()
    return out, calls


def test_a_visit_that_gets_somewhere_goes_on_to_its_answer(tmp_path, monkeypatch):
    out, calls = visit(tmp_path, monkeypatch, CHAIN, 3)
    assert [row["value"] for row in out["observations"]] == ["1月22日"] and out["goal_status"] == "answered", (out, calls)
    assert out["steps"] == 4 and sum(asked for _, asked in calls) == 1, calls


def test_a_visit_that_has_its_answer_ends_where_it_ended_before(tmp_path, monkeypatch):
    out, calls = visit(tmp_path, monkeypatch, CHAIN, 3, satisfied=True)
    assert out["steps"] == 3 and [name for name, _ in calls] == ["browser_control_action"] * 3 + ["record_browser_evidence"], calls


def test_it_goes_on_only_once(tmp_path, monkeypatch):
    out, calls = visit(tmp_path, monkeypatch, CHAIN.replace("n < 4", "n < 40"), 3)
    assert out["steps"] == 6 and out["goal_status"] == "partial" and sum(asked for _, asked in calls) == 1, (out, calls)


def test_steps_without_any_effect_bring_no_more_turns(tmp_path, monkeypatch):
    out, calls = visit(tmp_path, monkeypatch, STUCK, 4)
    assert out["steps"] == 4 and not any(asked for _, asked in calls), (out, calls)
