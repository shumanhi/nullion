"""Planned form steps run on a real page only while that page stays as the model saw it."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


REAL_PAGES = {
    # Typing moves the focus and the text to a second input. Its choices load later, and only a short name has any.
    "moved": """<main><input role="combobox" aria-label="出発地" aria-expanded="false" oninput="move(this)"><p id="out"></p></main><script>
        async function look(field) {
            box.innerHTML = '<button>複数の空港を選択</button>';
            await fetch('/data');
            if (field.value === '大阪')
                box.innerHTML += '<div role="option" onclick="panel.remove();out.textContent=\\'18:40 発\\'">大阪空港</div>';
        }
        function move(from) {
            const text = from.value; from.value = '';
            document.body.insertAdjacentHTML('beforeend', '<div role="dialog" id="panel"><input role="combobox" aria-label="どこから" '
                + 'aria-controls="box" aria-expanded="true" oninput="look(this)"><div id="box" role="listbox"></div></div>');
            const field = panel.querySelector('input'); field.value = text; field.focus(); look(field);
        }</script>""",
    # The open list still answers the text before this one until the site has replied.
    "old_list": """<main><input role="combobox" aria-label="出発地" aria-controls="box" aria-expanded="true" oninput="look(this)">
        <div id="box" role="listbox"><div role="option">東京</div><div role="option">京都</div></div><p id="out"></p></main><script>
        async function look(field) {
            await fetch('/data');
            box.innerHTML = '<div role="option">大阪 (ITM)</div><div role="option" onclick="pick()">関西国際空港 大阪 (KIX)</div>';
        }
        function pick() { document.querySelector('input').value = '大阪 (KIX)'; box.remove(); out.textContent = '18:40 発'; }
        </script>""",
    # The rows asked for start below the first view and go on after a break that a word search skips.
    "long_list": "<main><h1>時刻表</h1>" + "<p>お知らせ</p>" * 600 + "<h2>中央劇場</h2><p>10:05</p><p>10:15</p><p>10:25</p>"
        + "<p>字幕</p>" * 12 + "<p>18:40</p><p>19:10</p><p>21:00</p></main>",
    # The best row stands far below the first view, and some rows after the first choice were in view.
    "best_later": "<main><h1>1月15日</h1><ul>" + "".join(f"<li><h3><span aria-hidden='true'>便 {n}</span><span class='reader' style='position:absolute'>便 {n} の案内</span></h3><p>{n % 24}:05 発</p>" + "<p>機内の説明と手荷物の案内</p>" * 12
        + f"<p>{300 if n == 40 else 900 + n} 円</p><p>{2000 + n} 円</p></li>" for n in range(1, 61)) + "</ul></main>",
    # Two open months offer the same day number.
    "calendar": "<main><p id='out'></p>" + "".join(
        f"<div><h3>{month}月</h3><div role='grid'><div role='gridcell'><button onclick=\"out.textContent='{time}'\">16</button></div>"
        "<div role='gridcell'><button>17</button></div></div></div>" for month, time in ((1, "11:00 発"), (2, "18:40 発"))) + "</main>",
    # A menu takes no text, a number field rejects words, and a date field empties itself for a written date.
    "wrong_control": """<main><div role="combobox" aria-label="座席" tabindex="0">普通席</div><input type="number" aria-label="人数">
        <input type="date" aria-label="日付" oninput="out.textContent='18:40 発'"><p id="out"></p></main>""",
    # The second page of a list replaces the first one.
    "next_page": """<main><h1>時刻表</h1><p>1月15日</p><div id="rows"></div><button onclick="show(12)">次へ</button></main><script>
        const show = from => rows.innerHTML = [0, 1, 2, 3].map(n => `<p>便 ${from + n}</p><p>${from + n}:05 発</p>`).join('');
        show(8);</script>""",
    # The page lists the title. Its times are behind another control.
    "listing": """<main><h2>宇宙の旅</h2><p>2時間31分</p><button onclick="out.textContent='18:40 上映'">上映時間</button>
        <p id="out"></p></main>""",
    # The model says the result is missing while the page is still working.
    "loading": """<main><p id="out">最安値を検索中</p></main><script>
        fetch('/data').then(() => out.textContent = '18:40 上映')</script>""",
}


REAL_PAGES["moved_unclear"] = REAL_PAGES["moved"]


@pytest.mark.parametrize("kind,opened", [("recovers", 2), ("stays_down", 2), ("personal", 1), ("submitted", 1), ("background", 1), ("framed", 1), ("refused", 1), ("in_place", 0),
                                         ("no_decision", 0)])
def test_a_failed_results_page_is_opened_once_more_and_never_after_personal_details(tmp_path, monkeypatch, kind, opened):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from tests.e2e.sent_request_answers import judged

    visits, calls = [], []

    class Source(BaseHTTPRequestHandler):
        def answer(self):
            path = self.path.split("?")[0]
            visits.append((self.command, path))
            body = f"""<main><form action="/results" method="{'post' if kind == 'submitted' else 'get'}">
                <input aria-label="連絡先" name="a" {'type="email"' if kind == 'personal' else ''}><button>検索</button></form></main>"""
            if kind == "in_place":
                # The error shows on the address the task started from. Opening it again would only empty the form.
                body = """<main id="m"><input aria-label="連絡先"><button onclick="m.innerHTML='<p>問題が発生しました</p>'">検索</button></main>"""
            if kind == "background":
                # A booking sent this way looks the same as a search, so what follows is never opened again.
                body = """<main><input aria-label="連絡先"><button onclick="fetch('/book', {method: 'POST'})
                    .then(() => location.href = '/results')">検索</button></main>"""
            if kind == "framed":
                # A booking or payment form often sits in a frame of its own and is sent from there.
                body = """<main><input aria-label="連絡先"><iframe id="f" src="/widget"></iframe><button onclick="
                    f.onload = () => location.href = '/results'; f.contentDocument.querySelector('form').submit()">検索</button></main>"""
                if path in {"/widget", "/book"}:
                    body = '<form method="post" action="/book"><input name="a"></form>'
            if path == "/results":
                good = kind == "recovers" and [row[1] for row in visits].count("/results") > 1
                body = "<main><p>18:40 発</p></main>" if good else "<main><p>問題が発生しました</p><button>再読み込み</button></main>"
            self.send_response(403 if kind == "no_decision" else 200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>便</title>" + body).encode())

        def do_GET(self):
            self.answer()

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.answer()

        def log_message(self, *_):
            pass

    class Provider:
        model = "failed-site-fixture"

        def create(self, *, messages, tools, **_):
            if tools[0]["name"] == "judge_sent_requests":
                return judged(messages, "looks_up")
            if kind == "no_decision":
                return {"content": [{"type": "text", "text": "このサイトは開けません"}]}
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            text = "\n".join(row["text"] for row in state["page"]["text_lines"])
            offered = {}
            for message in messages[1:-1]:
                if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row["target"] for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                        .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            if "18:40" in text:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "時刻", "value": "18:40", "quote": "18:40 発"}]}
            elif "問題" in text:
                name, value = "record_browser_evidence", {
                    "goal_status": "blocked", "next_action": "report", "blocker": "サイトの問題",
                    "source_failed": "access_refused" if kind == "refused" else "site_error",
                    "observations": [{"label": "状態", "value": "問題が発生しました", "quote": "問題が発生しました"}],
                    "pending_controls": [{"source_id": state["page"]["source_id"], "control_index": 0}]}
            else:
                name, value = "browser_control_action", {
                    "target": offered["連絡先"], "method": "fill", "arguments": ["a@example.test"],
                    "then": [{"target": offered["検索"], "method": "click"}]}
            calls.append(name)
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
                BrowserTask(task="便を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=6),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    if kind == "personal":
        # The page holds personal details, so its button is left to the person. Nothing is sent.
        assert not any(row[1].startswith("/results") for row in visits), visits
        assert {row["control"] for row in out["press_left_to_person"]["controls"]} == {"検索"}, out
        return
    assert [row[1] for row in visits].count("/results") == opened, (visits, calls, out)
    if kind == "recovers":
        assert out["report_status"] == "completed" and [row["value"] for row in out["observations"]] == ["18:40"], out
        return
    # The next step names the failed address. It never offers that address or its reload button again.
    handoff = out["continuation"]
    # After personal details or a submitted form, it doesn't offer another site either: something may have gone through.
    maybe_submitted = kind in {"personal", "submitted"}
    assert out["report_status"] == "blocked", out
    assert handoff["reason"] == ("possibly_submitted" if maybe_submitted else "source_failed"), out
    assert (handoff["kind"] == "alternative_source") is not maybe_submitted and out["next_action"] == (
        "report" if maybe_submitted else "alternative_source"), out
    assert kind != "in_place" or [row[1] for row in visits].count("/") == 1, visits
    assert ("/results" in handoff["failed_source_url"]) == (kind not in {"in_place", "no_decision"}) and "source_url" not in handoff and not handoff.get("pending_controls")
