"""Planned form steps run on a real page only while that page stays as the model saw it."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Event, Thread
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


LATE_BUTTONS = """<script>
    function later() {
        setTimeout(async () => {
            await fetch(window.from || '/data');
            box.innerHTML = '<button onclick="out.textContent=\\'18:40 発\\'">大阪駅 日本</button><button>大阪港</button>';
        }, 300);
    }</script>"""
# A narrow layout shows the place or the date in a field that takes no typing and opens what sets it.
READ_ONLY_FIELDS = {
    "panel": """<main><input readonly id="to" aria-label="場所" onclick="openPanel()"><p id="out"></p></main><script>
        function openPanel() {
            document.body.insertAdjacentHTML('beforeend', '<div role="dialog" id="panel"><input role="combobox" aria-label="どこで" '
                + 'aria-controls="box" aria-expanded="true" oninput="look(this)"><div id="box" role="listbox"></div></div>');
            panel.querySelector('input').focus();
        }
        function look(field) {
            box.innerHTML = '<div role="option">大阪港</div>' + (field.value === '大阪駅'
                ? '<div role="option" onclick="to.value=\\'大阪駅\\';panel.remove();out.textContent=\\'18:40 発\\'">大阪駅</div>' : '');
        }</script>""",
    # The panel does not put the cursor into its field.
    "no_focus": """<main><input readonly aria-label="場所" onclick="more.hidden=false"><div id="more" hidden>
        <input aria-label="どこで" oninput="if (this.value === '大阪駅') out.textContent='18:40 発'"></div><p id="out"></p></main>""",
    "own_page": """<main><input readonly aria-label="場所" onclick="location.href='/search'"></main>""",
    # The field itself takes typing a moment later, as on a page whose scripts are still loading.
    "late": """<main><input readonly aria-label="場所" onclick="setTimeout(() => this.readOnly = false, 900)" oninput="if (this.value === '大阪駅') out.textContent='18:40 発'"><p id="out"></p></main>""",
    "calendar": """<main><input readonly aria-label="場所" onclick="days.hidden=false"><div id="days" role="grid" hidden>
        <div role="gridcell"><button onclick="out.textContent='18:40 発'">16</button></div></div><p id="out"></p></main>""",
    # Another field appears first. The cursor shows the right one a moment later.
    "cursor_later": """<main><input readonly aria-label="場所" onclick="setTimeout(() => news.hidden=false, 100);
        setTimeout(() => { more.hidden=false; more.firstElementChild.focus() }, 500)"><input id="news" hidden aria-label="お知らせ">
        <div id="more" hidden><input aria-label="どこで" oninput="if (this.value === '大阪駅') out.textContent='18:40 発'"></div><p id="out"></p></main>""",
    # The opened part has to be confirmed. The search that was planned after the field must not run before that.
    "confirmed": """<main><input readonly id="f" aria-label="場所" onclick="more.hidden=false;more.firstElementChild.focus()">
        <div id="more" hidden><input aria-label="どこで"><button onclick="f.value=more.firstElementChild.value;more.hidden=true">完了</button></div>
        <button onclick="out.textContent = f.value === '大阪駅' ? '18:40 発' : '該当なし'">検索</button><p id="out"></p></main>""",
    # The page puts the cursor into the first field of the panel, which is for another value.
    "other_field": """<main><input readonly aria-label="場所" onclick="more.hidden=false;more.firstElementChild.focus()">
        <div id="more" hidden><input aria-label="出発地"><input aria-label="到着地" oninput="if (this.value === '大阪駅') out.textContent='18:40 発'"></div>
        <p id="out"></p></main>""",
    # The same with a list. The place is picked in the wrong field, so the planned search must not run.
    "other_list": """<main><input readonly id="to" aria-label="場所" onclick="more.hidden=false;more.firstElementChild.focus()">
        <div id="more" hidden><input role="combobox" aria-label="出発地" aria-controls="box" aria-expanded="true" oninput="look(this)">
        <input aria-label="到着地" oninput="to.value=this.value"></div><div id="box" role="listbox"></div>
        <button onclick="out.textContent = to.value === '大阪駅' ? '18:40 発' : '該当なし'">検索</button><p id="out"></p></main><script>
        function look(field) {
            box.innerHTML = '<div role="option">大阪港</div><div role="option">大阪駅</div>';
            box.lastChild.onclick = () => { field.value = '大阪駅'; box.innerHTML = ''; };
        }</script>""",
    # Here the field that was pressed shows the pick, so the planned search runs at once.
    "goes_on": """<main><input readonly id="to" aria-label="場所" onclick="more.hidden=false;more.firstElementChild.focus()">
        <div id="more" hidden><input role="combobox" aria-label="どこで" aria-controls="box" aria-expanded="true" oninput="look()"></div>
        <div id="box" role="listbox"></div>
        <button onclick="out.textContent = to.value === '大阪駅' ? '18:40 発' : '該当なし'">検索</button><p id="out"></p></main><script>
        function look() {
            box.innerHTML = '<div role="option">大阪港</div><div role="option">大阪駅</div>';
            box.lastChild.onclick = () => { to.value = '大阪駅'; box.innerHTML = ''; more.hidden = true; };
        }</script>""",
    # Suggestions are plain buttons that come after a pause and an answer from the site. Until then the old ones stay.
    "buttons": """<main><input readonly aria-label="場所" onclick="more.hidden=false;more.firstElementChild.focus()">
        <div id="more" hidden><input aria-label="どこで" oninput="later()"><p id="box"><button>東京駅</button></p></div><p id="out"></p></main>""" + LATE_BUTTONS,
    "own_buttons": """<main><input aria-label="場所" oninput="later()"><p id="box"><button>東京駅</button></p><p id="out"></p></main>""" + LATE_BUTTONS,
    # The suggestions come from another host, long after a button that appears at once.
    "other_host": """<main><input aria-label="場所" oninput="box.innerHTML='<button>消去</button>';later()"><p id="box"><button>東京駅</button></p>
        <p id="out"></p></main><script>window.from = 'http://localhost:' + location.port + '/slow'</script>""" + LATE_BUTTONS,
    # The search stays off until a place is chosen, and leaving the field closes the suggestions.
    "closes": """<main><input aria-label="場所" oninput="later()" onblur="box.innerHTML=''"><p id="box" onmousedown="event.preventDefault()">
        <button>東京駅</button></p><button disabled>検索</button><p id="out"></p></main>""" + LATE_BUTTONS,
    "nothing": """<main><input readonly aria-label="場所" value="固定"></main>""",
}


@pytest.mark.parametrize("kind", READ_ONLY_FIELDS)
def test_a_read_only_field_is_pressed_and_the_value_goes_into_what_it_opens(tmp_path, monkeypatch, kind):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from tests.e2e.sent_request_answers import judged

    choices = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            body = READ_ONLY_FIELDS[kind]
            if self.path == "/search":
                body = """<main><input autofocus aria-label="どこで" oninput="if (this.value === '大阪駅') out.textContent='18:40 発'">
                    <p id="out"></p></main>"""
            time.sleep({"/data": 0.4, "/slow": 1.2}.get(self.path, 0))
            self.send_response(200)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>便</title>" + body).encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "read-only-field-fixture"

        def create(self, *, messages, tools, **_):
            if tools[0]["name"] == "judge_sent_requests":
                return judged(messages, "looks_up")
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            text = "\n".join(row["text"] for row in state["page"]["text_lines"])
            offered = {}
            for message in messages[1:-1]:
                if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                        .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            if choice := state["prior"].get("choice"):
                choices.append(choice)
            if "18:40" in text:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "時刻", "value": "18:40", "quote": "18:40 発"}]}
            elif not state["prior"].get("method"):
                assert bool(offered["場所"].get("read_only")) == (kind not in {"own_buttons", "other_host", "closes"}), offered
                name, value = "browser_control_action", {"target": offered["場所"]["target"], "method": "fill", "arguments": ["大阪駅"],
                    "then": [{"target": offered["検索"]["target"], "method": "click"}] if "検索" in offered else []}
            elif kind == "confirmed":
                assert "該当なし" not in text, text
                name, value = "browser_control_action", {"target": offered["完了"]["target"], "method": "click",
                    "then": [{"target": offered["検索"]["target"], "method": "click"}]} if "完了" in offered else {
                    "target": offered["検索"]["target"], "method": "click"}
            elif kind in {"buttons", "own_buttons", "other_host", "closes"}:
                assert "東京駅" not in offered, offered
                name, value = "browser_control_action", {"target": offered["大阪駅 日本"]["target"], "method": "click"}
            elif kind == "other_list":
                assert "該当なし" not in text and choice["field"] == "出発地", (text, choice)
                name, value = "browser_control_action", {"target": offered["到着地"]["target"], "method": "fill", "arguments": ["大阪駅"],
                    "then": [{"target": offered["検索"]["target"], "method": "click"}]}
            elif kind == "other_field":
                assert choice["field"] == "出発地" and state["your_steps_so_far"]["steps"][-1]["typed_into"] == "出発地", state
                name, value = "browser_control_action", {"target": offered["到着地"]["target"], "method": "fill", "arguments": ["大阪駅"]}
            elif "16" in offered:
                name, value = "browser_control_action", {"target": offered["16"]["target"], "method": "click"}
            else:
                name, value = "record_browser_evidence", {"goal_status": "blocked", "next_action": "report", "blocker": "変更できません",
                    "observations": [{"label": "場所", "source_id": state["page"]["source_id"], "control_index": 0, "control_property": "value"}]}
            return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": str(time.time_ns()), "name": name, "input": value}]}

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
    if kind == "nothing":
        assert choices[0]["status"] == "nothing_typed" and out["report_status"] == "blocked", (choices, out)
        return
    assert out["report_status"] == "completed" and [row["value"] for row in out["observations"]] == ["18:40"], (choices, out)
    assert [row["status"] for row in choices] == {"panel": ["chosen"], "calendar": ["nothing_typed"], "late": [], "other_list": ["chosen_in_opened_field"], "goes_on": [], "own_buttons": [], "other_host": [], "closes": []}.get(
        kind, ["typed_in_opened_field"]), choices
    assert all(row["field"] == {"other_field": "出発地", "other_list": "出発地"}.get(kind, "どこで") for row in choices if row["status"] != "nothing_typed"), choices


@pytest.mark.parametrize("kind", ["two_parts", "held_part", "always_asks", "stays_open"])
def test_a_list_that_loads_in_parts_is_read_once_it_is_there(tmp_path, monkeypatch, kind):
    """The heading changes with the first answer. The rows need a second request, and the old ones stay until then."""
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from tests.e2e.sent_request_answers import judged

    after = {"always_asks": "setInterval(() => fetch('/poll'), 300);", "stays_open": "fetch('/open');"}.get(kind, "")
    method, body = ("POST", "'q=1'") if kind == "held_part" else ("GET", "undefined")
    page = ("<!doctype html><title>店</title><main><button onclick='show()'>イタリア料理</button><h1 id='head'>すべて</h1>"
            "<p id='rows'>古い店 12:00</p></main><script>async function show() {"
            "await fetch('/head'); head.textContent = 'イタリア料理'; setTimeout(async () => {"
            f"await fetch('/rows', {{method: '{method}', body: {body}}}); rows.textContent = '新しい店 18:40'; {after} }}, 100); }}</script>")
    views, closing = [], Event()

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/open":
                closing.wait(30)
            time.sleep({"/head": 0.2, "/rows": 0.8}.get(self.path, 0))
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(page.encode())

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.do_GET()

        def log_message(self, *_):
            pass

    class Provider:
        model = "list-in-parts-fixture"

        def create(self, *, messages, tools, **_):
            if tools[0]["name"] == "judge_sent_requests":
                time.sleep(1)  # A model takes its time, and the page waits for it.
                return judged(messages, "looks_up")
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            views.append((time.monotonic(), " ".join(row["text"] for row in state["page"]["text_lines"])))
            if len(views) == 1:
                offered = next(message["content"] for message in messages[1:-1] if '"target"' in message["content"])
                rows, _ = json.JSONDecoder().raw_decode(offered[offered.index('[{"target"'):])
                name, value = "browser_control_action", {"target": rows[0]["target"], "method": "click"}
            else:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "時刻", "value": "18:40", "quote": "18:40"}]}
            return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": str(time.time_ns()), "name": name, "input": value}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        server.daemon_threads = True
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="イタリア料理の店を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=4),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            closing.set()
            server.shutdown()
    assert "新しい店 18:40" in views[1][1] and "古い店" not in views[1][1], views
    # From the press to the next look: both answers, the check, and at most the three seconds for more parts.
    assert views[1][0] - views[0][0] < 8, views
    assert out["report_status"] == "completed", out


@pytest.mark.parametrize("kind", ["box", "choice", "link_inside", "role_inside", "focus_inside"])
def test_a_box_without_a_size_is_pressed_on_its_label(kind):
    """The page draws the box itself. The real one has no size, so only its label can be clicked."""
    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.adaptive_browser import _LABEL_THAT_SHOWS_IT, _action
    from nullion.plugins.browser_plugin.browser_observation import CONTROL_DOM
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationStep

    async def run():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            inside = {"link_inside": '<a href="#terms">規約</a>', "role_inside": '<span role="link" onclick="document.title=1">規約</span>',
                      "focus_inside": '<span tabindex="0">規約</span>'}.get(kind, "<span>■</span> イタリア料理")
            await page.set_content(f"""<style>input {{ appearance: none; width: 0; height: 0; margin: 0; border: 0; padding: 0 }}</style>
                <label><input type="{'radio' if kind == 'choice' else 'checkbox'}" name="c" onchange="document.title='changed'">{inside}</label>""")
            target = await page.evaluate("() => {" + CONTROL_DOM + "return markControl(document.querySelector('input')).id}")
            seen = {"target": target, "name": "■ イタリア料理", "checked": "false"}
            label = await page.evaluate(_LABEL_THAT_SHOWS_IT, target)

            async def dispatch(done):
                return await done

            if kind.endswith("_inside"):
                assert label is None
                with pytest.raises(ValueError):
                    await _action(page, NavigationStep(target=target, method="click"), BrowserPolicy(), dispatch, seen)
            else:
                assert label and await _action(page, NavigationStep(target=target, method="click"), BrowserPolicy(), dispatch, seen) == "click"
            now = await page.locator("input").is_checked(), await page.title()
            await browser.close()
            return now

    assert asyncio.run(run()) == ((False, "") if kind.endswith("_inside") else (True, "changed"))


@pytest.mark.parametrize("bottom,free", [("<p>写真</p>", True), ("<label>選択</label>", False), ('<p role="checkbox">選択</p>', False), ('<p tabindex="0">選択</p>', False)])
def test_a_covered_card_is_clicked_where_it_is_free_and_not_on_another_control(bottom, free):
    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.adaptive_browser import _open_spot

    async def run():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            await page.set_content(f"""<style>body {{ margin: 0 }} #card, #picture {{ position: absolute; top: 0; left: 0; width: 200px }}
                #card {{ height: 200px }} #card > * {{ position: absolute; top: 140px; margin: 0; width: 200px; height: 60px; display: block }}
                #picture {{ height: 140px }}</style><a id="card" href="#item">{bottom}</a><div id="picture"></div>""")
            spot = await _open_spot(await page.query_selector("#card"))
            await browser.close()
            return spot

    spot = asyncio.run(run())
    assert (spot is not None and spot["y"] > 140) if free else spot is None, spot
