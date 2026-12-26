"""Planned form steps run on a real page only while that page stays as the model saw it."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

FORM = """<!doctype html><title>検索</title><main><form onsubmit="event.preventDefault();search()">
<input aria-label="出発"><input aria-label="到着" oninput="%s"><input aria-label="日付">
<button>検索</button></form><p id="out"></p></main>
<script>
const field = name => document.querySelector(`[aria-label="${name}"]`);
async function search() {
  await fetch('/search?' + ['出発','到着','日付'].map(name => encodeURIComponent(field(name).value)).join('|'));
  document.querySelector('#out').textContent = '便 218';
}
</script>"""
MIDWAY = {
    "steady": "", "renamed": "field('日付').setAttribute('aria-label','帰りの日付')",
    "popup": "if(!window.l){l=document.createElement('div');l.setAttribute('role','listbox');"
             "l.innerHTML='<div role=option>候補</div>';document.querySelector('main').append(l)}",
    "removed": "field('日付').remove()",
}


@pytest.mark.parametrize("change,reason", [
    ("steady", None), ("renamed", "control_changed"), ("popup", "choices_opened"), ("removed", "control_changed")])
def test_form_steps_share_one_decision_until_the_page_differs(tmp_path, monkeypatch, change, reason):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    visits, contexts, saved = [], [], []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            visits.append(self.path)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write((FORM % MIDWAY[change]).encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "form-fixture"

        def create(self, *, messages, tools, **_):
            context = json.dumps(messages, ensure_ascii=False)
            contexts.append(context)
            if len(contexts) == 1:
                rows = json.loads(messages[1]["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                  .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))
                ids = {row["name"]: row["target"] for row in rows}
                name = "browser_control_action"
                value = {"target": ids["出発"], "method": "fill", "arguments": ["JFK"], "then": [
                    {"target": ids["到着"], "method": "fill", "arguments": ["ORD"]},
                    {"target": ids["日付"], "method": "fill", "arguments": ["2026-12-26"]},
                    {"target": ids["検索"], "method": "click"}]}
            else:
                found = "便 218" in context
                name = "record_browser_evidence"
                value = {"goal_status": "answered" if found else "blocked", "next_action": "report",
                         "observations": [{"label": "便", "value": "218", "quote": "便 218"}] if found else []}
            return {"content": [{"type": "tool_use", "id": name, "name": name, "input": value}]}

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
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40,
                save_findings=saved.append))
        finally:
            server.shutdown()
    searches = [path for path in visits if path.startswith("/search")]
    if reason is None:
        assert out["report_status"] == "completed", out
        assert searches == ["/search?JFK|ORD|2026-12-26"]
        assert out["steps"] == 4 and out["performance"]["model_calls"] == 2
        assert out["performance"]["follow_up_actions"] == 3
        # The same facts were already saved, as an unfinished report, before the task ended.
        assert saved[-1]["report_status"] == "partial" and saved[-1]["blocker"]
        assert [row["value"] for row in saved[-1]["observations"]] == [row["value"] for row in out["observations"]]
        assert saved[-1]["execution_audit"]["read_only_actions_only"] is False
        assert saved[-1]["page_url"] == out["page_url"]
    else:
        # The stale steps never reach the page, and the model learns why.
        assert not searches and out["steps"] == 2
        assert f'\\"stopped_because\\":\\"{reason}\\"' in contexts[1]
        assert '\\"steps_not_run\\":2' in contexts[1]


PICKER = """<!doctype html><title>予約</title><main><p id="out">未選択</p>
<button onclick="pick(this)">二名</button><button onclick="pick(this)">明日</button><button onclick="pick(this)">検索</button></main>
<script>
const chosen = [];
async function pick(button) {
  chosen.push(button.textContent);
  await fetch('/state?' + chosen.length);
  history.replaceState(null, '', '/?s=' + chosen.length);
  document.querySelector('#out').textContent = chosen.length < 3 ? chosen.join('・') : '19:30 空席';
}
</script>"""


def test_form_that_requests_data_on_every_choice_needs_no_separate_review_calls(tmp_path, monkeypatch):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    offered = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(PICKER.encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "picker-fixture"

        def create(self, *, messages, tools, **_):
            offered.append({tool["name"] for tool in tools})
            if "19:30 空席" in json.dumps(messages, ensure_ascii=False):
                name = "record_browser_evidence"
                value = {"goal_status": "answered", "next_action": "report",
                         "observations": [{"label": "空席", "value": "19:30", "quote": "19:30 空席"}]}
            elif "browser_control_action" in offered[-1]:
                rows = json.loads(messages[1]["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                  .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))
                ids = {row["name"]: row["target"] for row in rows}
                done = sum("browser_control_action" in names for names in offered) - 1
                name, value = "browser_control_action", {
                    "target": ids[["二名", "明日", "検索"][min(done, 2)]], "method": "click"}
            else:
                name, value = "continue_browser_interaction", {"missing": "空席"}
            return {"content": [{"type": "tool_use", "id": name, "name": name, "input": value}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="空席を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=8),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    assert out["goal_status"] == "answered" and out["steps"] == 3, out
    assert out["performance"]["model_calls"] == 4
    assert all("browser_control_action" in names for names in offered)


@pytest.mark.parametrize("body,expected,limit", [
    # An icon and one button are ready long before the results are.
    ("""<main><button aria-label="閉じる">\ue5c4</button><p id="out">\ue5c4</p></main><script>
        setTimeout(() => out.textContent = '検索中', 1500); setTimeout(() => out.textContent = 'ソンブーン 18:00 空席', 1800)</script>""",
     "18:00 空席", 5),
    ("<main><button>検索</button><p>空席</p></main>", "空席", 2.5),
    ("<main><button aria-label='閉じる'>\ue5c4</button></main>", "", 7),
])
def test_first_capture_waits_for_words_and_not_for_icons(body, expected, limit):
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _capture_ready_page

    async def exercise():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            try:
                page = await browser.new_page()
                await page.route("**/*", lambda route: route.fulfill(
                    content_type="text/html; charset=utf-8", body="<!doctype html><title>地図</title>" + body))
                await page.goto("http://fixture.test/", wait_until="domcontentloaded")
                started = time.monotonic()
                captured = await _capture_ready_page(page, controls=True)
                assert expected in captured["text"] and time.monotonic() - started < limit
            finally:
                await browser.close()

    asyncio.run(exercise())


@pytest.mark.parametrize("script,early", [
    ("fetch('/d').then(()=>out.textContent='19:30')", True),
    ("fetch('/late').then(()=>out.textContent='19:30')", True),
    ("wait.hidden=false;fetch('/d').then(()=>out.textContent='19:30')", False),
])
def test_wrong_landmark_returns_the_settled_page_without_the_full_wait(script, early):
    from playwright.async_api import TimeoutError as PlaywrightTimeout, async_playwright
    from nullion.plugins.browser_plugin.browser_observation import observe_playwright_network

    async def exercise():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            try:
                page = await browser.new_page()

                async def respond(route):
                    if route.request.url.endswith("/late"):
                        await asyncio.sleep(3.5)
                    await route.fulfill(content_type="text/html", body=f"""<main><button onclick="{script}">空席</button>
                        <p id="out"></p><div id="wait" role="progressbar" hidden>…</div></main>""")

                await page.route("**/*", respond)
                await page.goto("http://fixture.test/")
                observation = observe_playwright_network(page)
                conditions = [{"ready_text": "予約可能"}, {"ready_text": "満席"}]
                await observation.read_baseline(conditions)
                observation.arm()
                await page.click("button")
                started = time.monotonic()
                try:
                    await observation.wait_for_landmark(conditions, 13, allow_preview=True)
                except (PlaywrightTimeout, TimeoutError):
                    pass
                elapsed = time.monotonic() - started
                await observation.close()
                assert await page.text_content("#out") == "19:30"
                assert (elapsed < 11) == early, elapsed
            finally:
                await browser.close()

    asyncio.run(exercise())


def test_repeated_report_keeps_party_size_and_date_with_the_booking(tmp_path, monkeypatch):
    """A report sent back for one bad row can quote the same booking with more lines."""
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.source_observation_contract import observation_relationships
    from nullion.tools import ToolResult

    shown = ["山の店", "2名", "12月26日", "18:00 空席", "連絡先"]
    reports = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>予約</title><main>"
                              + f"<h1>{shown[0]}</h1>" + "".join(f"<p>{line}</p>" for line in shown[1:4])
                              + f"<h2>{shown[4]}</h2></main>").encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "booking-fixture"

        def create(self, *, messages, tools, **_):
            content = next(m["content"] for m in reversed(messages) if '{"page"' in str(m["content"]))
            page = json.JSONDecoder().raw_decode(content[content.index('{"page"'):])[0]["page"]
            at = {line["text"].strip(): line["index"] for line in page["text_lines"]}

            def lines(first, last):
                return {"source_id": page["source_id"], "start_line": at[first], "end_line": at[last]}

            last = shown[4] if reports else shown[3]
            rows = [{"label": "予約", "semantic_role": "entity", "text_selection": lines(shown[0], last)}]
            rows += [{"label": label, "semantic_role": "attribute", "entity_index": 0, "text_selection": lines(line, line)}
                     for label, line in zip(("人数", "日付", "時刻"), shown[1:4])]
            if not reports:
                rows.append({"label": "料金", "semantic_role": "attribute", "entity_index": 0,
                             "source_id": page["source_id"], "value": "¥999", "quote": "¥999"})
            reports.append(rows)
            return {"content": [{"type": "tool_use", "id": f"r{len(reports)}", "name": "record_browser_evidence",
                                 "input": {"goal_status": "answered", "next_action": "report", "observations": rows}}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="空席を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=4),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    assert len(reports) == 2 and out["goal_status"] == "answered", out
    owners, _ = observation_relationships(ToolResult("a", "browser_run_task", "completed", out))
    owned = {row["value"] for index, row in enumerate(out["observations"]) if index in owners}
    assert set(shown[1:4]) <= owned, out["observations"]


@pytest.mark.parametrize("picked", [False, True], ids=["supplied", "picked"])
@pytest.mark.parametrize("program", [False, True])
@pytest.mark.parametrize("mode", ["native_controls", "adaptive_interaction"])
def test_a_chat_request_with_several_form_steps_is_one_worker_call(
        tmp_path, monkeypatch, record_property, mode, program, picked):
    """The planned step count sends the form to the worker, whichever mode the model names.

    The user can give the address, or the model can pick a site itself.
    """
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_use_adapter, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    for key, value in {"NULLION_CODE_MODE": "on" if program else "off", "NULLION_BROWSER_BACKEND": "playwright",
                       "NULLION_BROWSER_HEADLESS": "true", "NULLION_BROWSER_BLOCK_PRIVATE": "false"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: None)
    visits, worker_calls, script_errors = [], [], []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            visits.append(self.path)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write((FORM % "").encode())

        def log_message(self, *_):
            pass

    class Worker:
        model = "form-fixture"

        def create(self, *, messages, **_):
            worker_calls.append(1)
            if len(worker_calls) == 1:
                rows = json.loads(messages[1]["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                  .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))
                ids = {row["name"]: row["target"] for row in rows}
                return call("browser_control_action", {"target": ids["出発"], "method": "fill", "arguments": ["JFK"],
                    "then": [{"target": ids["到着"], "method": "fill", "arguments": ["ORD"]},
                             {"target": ids["日付"], "method": "fill", "arguments": ["2026-12-26"]},
                             {"target": ids["検索"], "method": "click"}]})
            assert "便 218" in json.dumps(messages, ensure_ascii=False)
            return call("record_browser_evidence", {"goal_status": "answered", "next_action": "report",
                "observations": [{"label": "便", "value": "218", "quote": "便 218"}]})

    class Model:
        phase = 0

        def create(self, **kwargs):
            try:
                return self.reply(**kwargs)
            except Exception as error:
                script_errors.append(self.phase)
                print("Scripted model:", repr(error)[:300], [row["content"] for message in kwargs["messages"]
                    if isinstance(message.get("content"), list) for row in message["content"]
                    if row.get("type") == "tool_result"])
                raise

        def reply(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("{}")
            self.phase += 1
            if self.phase == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_run_task"],
                                                   "required_tool_names": ["browser_run_task"]})
            if self.phase == 2:
                step = {"task": "JFK から ORD、2026-12-26 の便", "url": url, "max_steps": 12, "execution_kind": mode,
                        **({"interaction_reason": "日付を設定"} if mode == "adaptive_interaction" else {})}
                return call("code_mode", {"tool_names": ["browser_run_task"],
                    "code": f"call_tool('browser_run_task', {step!r})['output']"}) if program else call("browser_run_task", step)
            assert self.phase == 3 and "218" in json.dumps(kwargs["messages"], ensure_ascii=False)
            return text(f"便 218 です。{url}")

    site = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    Thread(target=site.serve_forever, daemon=True).start()
    # A bare local name is not an address the user can supply. A numeric one is.
    url = f"http://127.0.0.1:{site.server_port}/"
    model, registry = Model(), ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: Worker())
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            started = time.monotonic()
            response = client.post("/api/chat", json={"text": "便を探して" if picked else f"便を探して {url}", "conversation_id": "web:steps"})
            elapsed = time.monotonic() - started
        assert not script_errors, script_errors
        assert response.status_code == 200 and "便 218" in response.json()["text"], response.text
        turn = runtime.store.list_recent_conversation_events("web:steps", event_type="conversation.chat_turn")[-1]
        run, = [row for row in turn["tool_results"] if row["tool_name"] == "browser_run_task"]
        assert run["status"] == "completed" and run["output"]["goal_status"] == "answered", run
        assert [path for path in visits if path.startswith("/search")] == ["/search?JFK|ORD|2026-12-26"]
        # One page read, then the worker's own page and two decisions. No single clicks.
        assert visits.count("/") == 2 and len(worker_calls) == 2 and model.phase == 3
        assert elapsed < 20, elapsed
        record_property("form_request_seconds", elapsed)
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()


LATE_PAGES = {
    # Words and a button are ready at once. The results come from a later request.
    "content": """<main><p>劇場案内</p><button>払い戻し</button><div id="out"></div></main><script>
        fetch('/data').then(() => out.innerHTML = '<p>18:40 上映</p>')</script>""",
    # The popup's own button shows before the choices it is requesting.
    "choices": """<main><input role="combobox" aria-label="目的地" aria-controls="box" aria-expanded="false" oninput="look()">
        <div id="box" role="listbox" hidden></div><p id="out"></p></main><script>
        async function look() {
            document.querySelector('input').setAttribute('aria-expanded', 'true');
            box.hidden = false; box.innerHTML = '<button>複数の空港を選択</button>';
            await fetch('/data');
            box.innerHTML += '<div role="option" onclick="out.textContent=\\'18:40 上映\\'">大阪空港</div>';
        }</script>""",
}


def test_an_unexpected_model_error_keeps_the_facts_and_names_the_cause(tmp_path, monkeypatch, caplog):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask

    calls = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write("<!doctype html><title>席</title><main><p>座席 A1</p><button>時間を見る</button></main>".encode())

        def log_message(self, *_):
            pass

    class ProviderDown(RuntimeError):
        status_code = 503

    class Provider:
        model = "failing-fixture"

        def create(self, **_):
            calls.append(1)
            if len(calls) > 1:
                raise ProviderDown("非公開の詳細")
            return {"content": [{"type": "tool_use", "id": "r", "name": "record_browser_evidence", "input": {
                "goal_status": "partial", "next_action": "report", "unknowns": ["時間"],
                "observations": [{"label": "座席", "value": "A1", "quote": "座席 A1"}],
                "pending_controls": [{"source_id": 0, "control_index": 0}]}}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="座席と時間を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=4),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    assert len(calls) == 2 and out["report_status"] == "partial", out
    assert [row["value"] for row in out["observations"]] == ["A1"]
    assert any("座席 A1" in row["main_document_text"] for row in out["captured_documents"])
    assert out["blocker"].startswith("The model did not answer")
    line, = [row.getMessage() for row in caplog.records if "step interrupted" in row.getMessage()]
    assert "category=ProviderDown status=503 source=model at=adaptive_browser.py:" in line
    assert "非公開" not in caplog.text and "非公開" not in json.dumps(out, ensure_ascii=False, default=str)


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


@pytest.mark.parametrize("kind", REAL_PAGES)
def test_page_shapes_from_real_sites_reach_the_answer(tmp_path, monkeypatch, kind):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    calls, problems = [], []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/data":
                time.sleep(5 if kind == "loading" else 1)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>案内</title>" + REAL_PAGES[kind]).encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "real-shape-fixture"

        def create(self, *, messages, tools, **_):
            try:
                name, value = self.decide(messages, {tool["name"] for tool in tools})
            except Exception as problem:
                problems.append((calls[:], repr(problem)))
                raise
            calls.append(name)
            return {"content": [{"type": "tool_use", "id": f"{name}-{len(calls)}", "name": name, "input": value}]}

        def decide(self, messages, names):
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            if "numbered_lines" in state["page"]:  # The rest of a list comes without the wrapping of each line.
                state["page"]["text_lines"] = [{"index": int(line.partition(" ")[0]), "text": line.partition(" ")[2]}
                                               for line in state["page"]["numbered_lines"].split("\n")]
            text = "\n".join(row["text"] for row in state["page"]["text_lines"])
            offered = {}
            for message in messages[1:-1]:
                if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    rows = json.loads(message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                      .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))
                    offered = {(row.get("under", "") + row["name"]) if kind == "calendar" else row["name"]: row["target"]
                               for row in rows}

            def act(name, method="click", *arguments):
                return "browser_control_action", {"target": offered[name], "method": method, "arguments": list(arguments)}

            if kind == "long_list":
                rows = {row["index"]: row["text"] for row in state["page"]["text_lines"] if ":" in row["text"]}
                if not calls:
                    assert not rows
                    return "inspect_browser_evidence", {"queries": ["10:05"]}
                if len(calls) == 1:
                    assert "18:40" not in rows.values() and state["page"]["largest_line_gaps_not_shown"]
                else:
                    assert "18:40" in rows.values() and "list_continues" in state["prior"], state["prior"]
                return "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "時刻", "value": value, "text_selection": {
                        "source_id": state["page"]["source_id"], "start_line": index, "end_line": index}}
                    for index, value in rows.items()]}
            if kind == "best_later":
                rows, source = state["page"]["text_lines"], state["page"]["source_id"]
                prior, seen = state["prior"], [row for row in rows if row["text"].endswith(" 円")]
                kept = [name for page in state.get("already_reported", {}).get("pages", ()) for name in page["items"]]
                if prior.get("refused_details"):
                    assert prior["refused_details"] == [{"detail": "料金", "item": kept[0]}] and "again" in prior["next"]
                    best = next(row for row in seen if row["index"] > next(r["index"] for r in rows if r["text"] == kept[0]))
                else:
                    best = min(seen, key=lambda row: int(row["text"].split()[0]))
                name = [row for row in rows if row["text"].startswith("便 ") and not row["text"].endswith("案内") and row["index"] < best["index"]][-1]
                price = int(best["text"].split()[0])
                if calls and not prior.get("refused_details"):
                    assert "list_continues" in prior, prior
                    if price > 900:  # Nothing better here.
                        return "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": []}
                return "record_browser_evidence", {"goal_status": "answered", "next_action": "report",
                    "observations": [
                    {"label": "おすすめ", "semantic_role": "entity", "value": name["text"], "text_selection": {
                        "source_id": source, "start_line": name["index"], "end_line": best["index"]}},
                    # The first report words the price in its own way, and it is refused.
                    {"label": "料金", "semantic_role": "attribute", "entity_index": 0, "value": best["text"] if calls else f"約 {price}",
                     "text_selection": {"source_id": source, "start_line": best["index"], "end_line": best["index"]}}]}
            if kind == "next_page":
                if not calls:
                    return act("次へ")
                assert len(calls) == 1 or "earlier page" in state["prior"]["list_continues"]["next"], state["prior"]
                return "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "時刻", "value": row["text"], "text_selection": {
                        "source_id": state["page"]["source_id"], "start_line": row["index"], "end_line": row["index"]}}
                    for row in state["page"]["text_lines"] if row["text"] in {"10:05 発", "11:05 発", "12:05 発"}]}
            if "18:40" in text:
                quote = next(line for line in text.split("\n") if "18:40" in line)
                return "record_browser_evidence", {"goal_status": "answered", "next_action": "report",
                                                   "observations": [{"label": "時刻", "value": "18:40", "quote": quote}]}
            if kind == "loading":
                assert not calls
                return "record_browser_evidence", {"goal_status": "blocked", "next_action": "report", "observations": [],
                                                   "blocker": "結果がありません", "unknowns": ["時刻"]}
            if kind == "listing":
                if not calls:
                    return "inspect_browser_evidence", {"queries": ["宇宙の旅", "18:", "19:", "20:", "21:", "22:", "23:"]}
                assert state["page"]["queries_not_searched"] == ["23:"] and "宇宙の旅" in text
                return act("上映時間")
            if kind == "calendar":
                assert not calls and "1月16" in offered, offered
                return act("2月16")
            if kind == "wrong_control":
                if not calls:
                    return act("座席", "fill", "2027-01-16")
                assert state["prior"]["action"] == "unverified", state["prior"]
                if len(calls) == 1:
                    assert "takes no text" in state["prior"]["error"], state["prior"]
                    return act("人数", "fill", "二人")
                if len(calls) == 2:
                    return act("日付", "fill", "1月16日")
                assert "YYYY-MM-DD" in state["prior"]["error"], state["prior"]
                return act("日付", "fill", "2027-01-16")
            if not calls:
                return act("出発地", "fill", "大阪 (KIX)", *(["大阪"] if kind == "moved" else []))
            # The full text matches no choice, so nothing is picked and the choices come back.
            assert kind == "moved_unclear" and state["prior"]["choice"]["offered"] == ["大阪空港"], state["prior"]
            return act("大阪空港")

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="時刻を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=6),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    assert not problems and out["goal_status"] == "answered" and out["report_status"] == "completed", (problems, calls, out)
    assert len(calls) == {"moved": 2, "old_list": 2, "moved_unclear": 3, "best_later": 3, "listing": 3, "loading": 2, "long_list": 3, "calendar": 2,
                          "wrong_control": 5, "next_page": 3}[kind], calls
    if kind == "next_page":
        assert {row["value"] for row in out["observations"]} == {"10:05 発", "11:05 発", "12:05 発"}
    if kind == "best_later":
        # The refused detail, then one look at everything that was left. Each choice has its own price.
        rows = {row["native_observation_index"]: row for row in out["observations"]}
        assert [(rows[row["native_entity_index"]]["value"], row["value"]) for row in out["observations"]
                if row["semantic_role"] == "attribute"] == [("便 1", "901 円"), ("便 40", "300 円")]
        # Its row shows the name twice and has a second price. The price is still its own.
        assert not any(row.get("not_confirmed_for") for row in out["observations"])
        assert out["listing_coverage"] == {"rows_beside_reported_were_read": True}
    if kind == "long_list":
        assert {row["value"] for row in out["observations"]} == {"10:05", "10:15", "10:25", "18:40", "19:10", "21:00"}
        assert out["listing_coverage"] == {"rows_beside_reported_were_read": True}


@pytest.mark.parametrize("kind,opened", [("recovers", 2), ("stays_down", 2), ("personal", 1), ("submitted", 1), ("background", 1), ("framed", 1), ("refused", 1), ("in_place", 0),
                                         ("no_decision", 0)])
def test_a_failed_results_page_is_opened_once_more_and_never_after_personal_details(tmp_path, monkeypatch, kind, opened):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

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


@pytest.mark.parametrize("kind,delay", [("content", 1.6), ("content", 5), ("choices", 0.9), ("choices", 6)])
def test_data_that_loads_late_is_seen_without_a_wrong_empty_result(tmp_path, monkeypatch, kind, delay):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    calls = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/data":
                time.sleep(delay)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>案内</title>" + LATE_PAGES[kind]).encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "late-fixture"

        def create(self, *, messages, tools, **_):
            context = messages[-1]["content"] if isinstance(messages[-1]["content"], str) else json.dumps(
                messages[-1]["content"], ensure_ascii=False)
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            lines = [row["text"] for row in state["page"]["text_lines"]]
            offered = {}
            for message in messages[1:-1]:
                text = message["content"]
                if isinstance(text, str) and text.startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    rows = json.loads(text.removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                      .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))
                    offered = {row["name"]: row["target"] for row in rows}
            if "18:40 上映" in lines:
                name = "record_browser_evidence"
                value = {"goal_status": "answered", "next_action": "report",
                         "observations": [{"label": "時刻", "value": "18:40", "quote": "18:40 上映"}]}
            elif kind == "content":
                if calls:
                    # A search without matches must still show the page and allow an action.
                    assert "劇場案内" in lines and "search_without_matches" in state["prior"]
                    time.sleep(3)
                name, value = "inspect_browser_evidence", {"source_id": state["page"]["source_id"], "query": f"上映{len(calls)}"}
            elif not calls:
                name, value = "browser_control_action", {"target": offered["目的地"], "method": "fill", "arguments": ["大阪"]}
            elif "大阪空港" in offered:
                name, value = "browser_control_action", {"target": offered["大阪空港"], "method": "click"}
            else:
                # The receipt says the choices are missing, instead of leaving only the popup's button.
                assert delay == 6 and state["prior"]["choice"]["status"] == "no_choices_offered"
                time.sleep(4)
                name, value = "inspect_browser_evidence", {"query": "大阪空港"}
            calls.append(name)
            return {"content": [{"type": "tool_use", "id": f"{name}-{len(calls)}", "name": name, "input": value}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="上映時刻を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=6),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=40))
        finally:
            server.shutdown()
    assert out["report_status"] == "completed" and out["goal_status"] == "answered", (out, calls)
    expected = {("content", 1.6): 1, ("content", 5): 3, ("choices", 0.9): 2, ("choices", 6): 4}[kind, delay]
    assert len(calls) <= expected, calls


@pytest.mark.parametrize("kind", ["new_tab", "late_tab", "tab_and_form_changes", "advertisement", "advertisement_alone", "same_page_goes_on", "closes_itself",
                                  "advertisement_first", "first_page_breaks", "posted_by_script", "not_allowed", "breaks_while_read", "other_tab_is_named"])
def test_a_result_in_a_new_tab_is_read_there(tmp_path, monkeypatch, kind):
    """A script opens the results in a new tab, and the page with the form stays as it was."""
    from nullion.plugins.browser_plugin import adaptive_browser
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    visits, notes, pressed, priors = [], [], [], []
    unread = kind in {"not_allowed", "breaks_while_read"}
    follows = kind in {"new_tab", "late_tab", "tab_and_form_changes", "posted_by_script"}

    class Source(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.do_GET()

        def do_GET(self):
            visits.append(self.path)
            advert = f"http://127.0.0.2:{self.server.server_port}/advert"
            script = {
                "new_tab": "window.open('/results')",
                "late_tab": "fetch('/token').then(() => window.open('/results', '_blank', 'noopener'))",
                "tab_and_form_changes": "out.textContent = '別のタブ'; window.open('/results')",
                "advertisement": f"window.open('{advert}'); out.textContent = '18:40 発'",
                "advertisement_alone": f"window.open('{advert}')",
                "same_page_goes_on": "window.open('/advert'); location.href = '/results'",
                "closes_itself": "window.open('/closes'); out.textContent = '18:40 発'",
                # The first click only opens an advertisement. The second one shows the result.
                "advertisement_first": f"if (window.once) out.textContent = '18:40 発'; else {{ window.once = 1; window.open('{advert}') }}",
                "first_page_breaks": f"window.open('{advert}')",
                "posted_by_script": "const f = document.body.appendChild(document.createElement('form')); f.method = 'post'; "
                                    "f.action = '/results'; f.target = 'pay'; window.open('', 'pay'); f.submit(); f.remove()",
                "not_allowed": f"window.open('http://127.0.0.3:{self.server.server_port}/results')",
                "breaks_while_read": "window.open('/breaks')",
                "other_tab_is_named": f"out.textContent = '18:40 発'; window.open('{advert}')",
            }[kind]
            body = {"/results": "<main><h1>便 218</h1><p>18:40 発</p></main>", "/advert": "<main><p>広告</p></main>",
                    "/breaks": "<main><p>読込中</p></main>", "/closes": "<script>window.close()</script>"}.get(self.path,
                f"""<main><p id="out">未検索</p><button onclick="{script}">検索</button></main>""")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>便</title>" + body).encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "new-tab-fixture"

        def create(self, *, messages, tools, **_):
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            text = "\n".join(row["text"] for row in state["page"]["text_lines"])
            notes.append("opened_in_a_new_tab" in state["prior"])
            priors.append(state["prior"])
            if kind in {"advertisement_first", "first_page_breaks"} and "広告" in text:
                name, value = "record_browser_evidence", {"goal_status": "blocked", "next_action": "report", "blocker": "広告だけです", "observations": []}
            elif unread and "other_tab_opened" in state["prior"]:
                name, value = "record_browser_evidence", {"goal_status": "blocked", "next_action": "alternative_source", "blocker": "別のタブは読めません", "observations": []}
            elif "18:40" in text or "広告" in text:
                found = "18:40 発" if "18:40" in text else "広告"
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "出発", "value": found, "quote": found}]}
            else:
                offered = [json.loads(message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                      .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END)) for message in messages[1:-1]
                           if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)][-1]
                pressed.append(1)
                name, value = "browser_control_action", {"target": next(row["target"] for row in offered if row["name"] == "検索"), "method": "click"}
            return {"content": [{"type": "tool_use", "id": str(len(notes)), "name": name, "input": value}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("0.0.0.0", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            if kind == "not_allowed":
                policy.blocked_domains = {*policy.blocked_domains, "127.0.0.3"}
            if kind in {"breaks_while_read", "first_page_breaks"}:
                read = adaptive_browser._capture_ready_page

                async def breaks(page, **options):
                    if page.url.endswith("/breaks") or kind == "first_page_breaks" and pressed and page.url.endswith("/") and "/advert" in visits and any(notes):
                        await page.close()
                    return await read(page, **options)

                monkeypatch.setattr(adaptive_browser, "_capture_ready_page", breaks)
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="便を探す", url=f"http://127.0.0.1:{server.server_port}/", max_steps=5),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=60))
        finally:
            server.shutdown()
    assert pressed == [1] * (1 + (kind == "advertisement_first")), (pressed, notes, out)
    # A tab that cannot be used leaves the task on the first page, and the model is told.
    assert out["report_status"] == ("blocked" if unread or kind == "first_page_breaks" else "completed") and out.get("failure_reason") != "browser_capture_failed", out
    assert unread or kind == "first_page_breaks" or [row["value"] for row in out["observations"]] == ["広告" if kind == "advertisement_alone" else "18:40 発"], out
    assert any(notes) is (follows or kind in {"advertisement_alone", "advertisement_first", "first_page_breaks"}), notes
    assert out["page_url"].endswith("/results") is (follows or kind == "same_page_goes_on"), out["page_url"]
    # Every tab that the task opened is closed with it, also one that names no opener.
    assert out["browser_tab_cleanup"]["verified"] and not out["browser_tab_cleanup"].get("remaining_target_ids"), out
    # Only a page that was sent, not opened, may hold something that was submitted.
    assert out["execution_audit"]["page_may_be_submitted"] is (kind == "posted_by_script"), out["execution_audit"]
    assert any("back_on_the_first_page" in prior for prior in priors) is (kind == "advertisement_first")
    named = [prior["other_tab_opened"]["sites"] for prior in priors if "other_tab_opened" in prior]
    assert bool(named) is (kind in {"advertisement", "other_tab_is_named", "same_page_goes_on"} or unread), named
    assert kind != "not_allowed" or named == [["127.0.0.3"]]
    assert kind != "other_tab_is_named" or named == [["127.0.0.2"]]
    assert kind != "new_tab" or out["execution_audit"]["opened_tab_sites"] == ["127.0.0.1"]


@pytest.mark.parametrize("method", ["fill", "press"])
@pytest.mark.parametrize("panel", ["takes_the_focus_back", "locks_the_page", "stays_beside", "opened_by_the_field"])
def test_no_text_or_key_lands_in_a_panel_over_the_form(panel, method):
    """What was meant for the form must never reach the open sign-in box."""
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin import adaptive_browser
    from nullion.plugins.browser_plugin.browser_observation import CONTROL_DOM

    refused = panel in {"takes_the_focus_back", "locks_the_page"}
    script = {
        "takes_the_focus_back": "box.show(); document.addEventListener('focusin', e => box.contains(e.target) || member.focus());",
        "locks_the_page": "box.showModal(); go.focus();",
        "stays_beside": "box.show();",
        "opened_by_the_field": "place.addEventListener('focus', () => { box.show(); member.focus(); }, {once: true});",
    }[panel]

    async def run():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            await page.set_content(f"""<input id="place" aria-label="場所"><dialog id="box" aria-label="ログイン">
<input id="member" aria-label="会員番号"><button id="go" onclick="sent.textContent = 'sent'">送信</button></dialog>
<p id="sent"></p><p id="keys"></p>
<script>document.addEventListener('keydown', e => keys.textContent += e.target.id + ' ');{script}</script>""")
            sent = []

            async def dispatch(work):
                sent.append(True)
                return await work

            node = await page.query_selector("#place")
            target = await page.evaluate("() => {" + CONTROL_DOM + " return controlId(place); }")
            control = type("Action", (), {"method": method, "target": target, "arguments": ["京都駅" if method == "fill" else "Enter"]})
            try:
                await adaptive_browser._dispatch_control(page, node, control, None, dispatch)
                error = None
            except ValueError as failure:
                error = str(failure)
            state = await page.evaluate("[member.value, sent.textContent, keys.textContent.trim(), place.value]")
            await browser.close()
            return error, sent, state

    error, sent, (member, submitted, keys, place) = asyncio.run(run())
    assert submitted == "" and (member == "" or panel == "opened_by_the_field")
    if refused:
        assert "ログイン" in error and "covers this control" in error
        assert not sent and not keys and not place
    else:
        assert error is None and sent
        assert panel != "stays_beside" or (place == "京都駅" if method == "fill" else keys == "place")


@pytest.mark.parametrize("kind", ["beside", "covering", "covering_without_words", "locks_the_page"])
def test_a_panel_that_opened_by_itself_does_not_use_up_the_steps(tmp_path, monkeypatch, kind):
    """A sign-in box is open when the page loads. The task is about the form behind it."""
    from nullion.plugins.browser_plugin.browser_use_worker import run_isolated_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.research_budget import current_budget, research_context
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    covers = kind.startswith("covering")
    layer = 'style="position:fixed;inset:0;background:#fff8"' if covers else ""
    words = "ログイン" if kind != "covering_without_words" else ""
    modal = 'aria-modal="true"' if kind == "locks_the_page" else ""
    page = f"""<!doctype html><title>車</title><main><button onclick="panel.remove(); window.layer?.remove()">メニュー</button>
<button onclick="place.textContent = '場所: 京都駅'">京都駅</button><p id="place">場所なし</p>
<button onclick="out.textContent = place.textContent + ' 合計 9800円'">検索</button><p id="out"></p></main>
{f'<div id="layer" {layer}>{words}</div>' if covers else ''}
<div role="dialog" id="panel" {modal} style="position:fixed;bottom:0;right:0;z-index:9"><b>ログイン</b><input aria-label="会員番号">
<button onclick="panel.remove(); window.layer?.remove()">閉じる</button></div>"""
    calls, priors, lists = [], [], []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(page.encode())

        def log_message(self, *_):
            pass

    class Provider:
        model = "panel-fixture"

        def create(self, *, messages, tools, **_):
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            text = "\n".join(row["text"] for row in state["page"]["text_lines"])
            priors.append(state["prior"])
            offered = {}
            for message in messages[1:-1]:
                if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row["target"] for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START).removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            lists.append(list(offered))
            if "合計 9800円" in text:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "合計", "value": "9800円", "quote": "場所: 京都駅 合計 9800円"}]}
            elif "京都駅" not in offered:
                name, value = "inspect_full_browser_page", {}
            else:
                wanted = ("閉じる" if "covers this control" in str(state["prior"].get("error")) else
                          "検索" if "場所: 京都駅" in text else "京都駅")
                name, value = "browser_control_action", {"target": offered[wanted], "method": "click"}
            calls.append(name)
            return {"content": [{"type": "tool_use", "id": str(len(calls)), "name": name, "input": value}],
                    "usage": {"input_tokens": 900, "output_tokens": 100}}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            with research_context():
                # As in an installation, the browser runs in its own process and asks the model through this one.
                out = run_isolated_browser_task(
                    # Exactly the clicks that are needed. The last pass is for the report.
                    BrowserTask(task="合計を調べる", url=f"http://127.0.0.1:{server.server_port}/", max_steps=4 if covers else 2),
                    client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=60)
                request = current_budget()
        finally:
            server.shutdown()
    # The request records the calls of the browser, but its limits leave them out.
    assert request.spent["tokens"] == 0 and request.stage_usage()["browser_model"]["tokens"] == 1000 * len(calls)
    assert request.stage_usage()["browser_model"]["calls"] == len(calls)
    assert out["report_status"] == "completed" and [row["value"] for row in out["observations"]] == ["9800円"], (out, calls)
    # The panel is shown first, once. Afterwards every view starts with the whole page.
    assert calls.count("inspect_full_browser_page") == 1 and "京都駅" not in lists[0], (calls, lists)
    covered = [prior["error"] for prior in priors if "covers this control" in str(prior.get("error"))]
    assert len(covered) == covers and all("ログイン" in error for error in covered), priors
