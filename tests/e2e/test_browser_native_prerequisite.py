"""Verify a real native read, numbered pause, and native results in Web/SQLite."""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


def test_missing_inputs_pause_before_adaptive_worker_and_known_controls_stay_native(tmp_path, monkeypatch, record_property):
    from fastapi.testclient import TestClient

    from nullion import research_budget
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_use_adapter, browser_use_worker, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(research_budget, "_FOCUSED_MODEL_CALLS", 4)
    save_preferences({"outbound_request_mode": "allow_all"})
    for key, value in {"NULLION_BROWSER_BACKEND": "playwright", "NULLION_BROWSER_HEADLESS": "true",
                       "NULLION_BROWSER_BLOCK_PRIVATE": "false", "NULLION_CODE_MODE": "on"}.items():
        monkeypatch.setenv(key, value)
    requests = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            page = '''<main><h1>青い家</h1><p>空き時間を見るには人数を選択してください。</p>
                <label>人数<select name="size"><option value="">選択</option><option value="2">2</option>
                <option value="3">3</option></select></label>
                <p id="results" class="result-row" hidden><span class="slot"></span></p></main>
                <script>document.querySelector('select').addEventListener('change', event => {
                  const size = event.target.value;
                  setTimeout(() => {
                    const result = document.querySelector('#results');
                    result.querySelector('.slot').textContent = size + '名 19:30';
                    result.hidden = false;
                  }, 150);
                });</script>'''
            if self.path == "/transparent":
                page = page.replace("<p>空き時間を見るには人数を選択してください。</p>",
                                    '<div role="status"><span>空き時間を見るには人数を選択してください。</span></div>')
                page = page.replace('<label>人数<select name="size">',
                    '<label>人数<span id="displayed-size">選択</span><select name="size" style="opacity:0">')
                page = page.replace('const size = event.target.value;', """const size = event.target.value;
                    document.querySelector('#displayed-size').textContent = event.target.selectedOptions[0].label;""")
            if self.path == "/stale":
                page = page.replace('hidden><span class="slot"></span>',
                                    '><span class="slot">1名 19:30</span>').split("<script>", 1)[0] + """
                    <script>document.querySelector('select').addEventListener('change',
                        () => history.pushState({}, '', '/changed'));</script>"""
            if self.path == "/mixed":
                page = page.replace("</main>", '<p class="result-row"><span class="slot">1名 21:00</span></p></main>')
            if self.path == "/reorder":
                rows = "".join(f'<p class="result-row"><span class="slot">1名 19:{minute:02d}</span></p>'
                               for minute in range(31))
                page = page.split("<script>", 1)[0].replace("</main>", rows + "</main>") + """
                    <script>document.querySelector('select').addEventListener('change', () => {
                        const rows = Array.from(document.querySelectorAll('.result-row:not([hidden])'));
                        rows[0].before(rows.at(-1));
                    });</script>"""
            self.wfile.write(page.encode())

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://localhost:{server.server_port}/"
    worker_calls = []

    def slow_worker(task, **kwargs):
        worker_calls.append(task.url)
        time.sleep(2)
        pytest.fail("A native prerequisite or known control started the visual worker")

    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: sys.executable)
    monkeypatch.setattr(browser_use_worker, "run_isolated_browser_task", slow_worker)
    preflight_args = {"url": url, "task": "空き状況",
                      "execution_kind": "adaptive_interaction", "interaction_reason": "Inspect the available slots."}
    quote = "空き時間を見るには人数を選択してください。"
    question = "予約は何名ですか？"
    native = ["browser_navigate", "browser_snapshot", "browser_select_combobox", "browser_extract_text"]

    def run_browser(arguments):
        response = call("code_mode", {"tool_names": ["browser_run_task"],
            "code": f"call_tool('browser_run_task', {arguments!r})['output']"})
        response["content"][0]["id"] = "browser-" + arguments["execution_kind"]
        return response

    class Provider:
        trace = []
        phase = 0
        size = None
        stale_control = False
        verify_action = False
        writer_fails = False
        wrong_context = False
        stale_results = False
        mixed_results = False
        reordered_results = False
        transparent_control = False

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            names = {tool["name"] for tool in kwargs.get("tools", [])}
            if not names:
                return text("{}")
            self.phase += 1
            self.trace.append((self.phase, sorted(names)))
            if self.phase == 1:
                return call("request_tool_scope", {"capabilities": ["web"],
                    "research_effort": "focused" if self.stale_control else "standard",
                    "tool_names": ["browser_run_task", *native],
                    "required_tool_names": ["browser_run_task", *(native if self.size is not None else [])]})
            if self.phase == 2:
                return run_browser(preflight_args)
            payload = json.dumps(kwargs["messages"], ensure_ascii=False)
            if self.phase == 3:
                assert quote in payload and "native_read_preflight" in payload, payload[-2000:]
                if self.size is None:
                    return run_browser({"url": url, "task": "空き状況", "execution_kind": "clarify",
                        "user_input": {"reason": "missing_parameter", "evidence_quote": quote,
                                       "question": question, "options": ["2名", "3名", "別の人数"]}})
                refresh = (
                    "stale = call_tool('browser_select_combobox', {'element_id':'n-1','query':'2'}, on_error='return')\n"
                    "assert stale['status'] == 'failed' and stale['output']['executed'] == False\n"
                    "assert stale['output']['recovery']['required_tool_names'] == ['browser_snapshot']\n"
                ) if self.stale_control else ""
                observation = {"ready_selector": "#results .slot", "verify_records": {
                    "selector": "main", "row_selector": ".result-row",
                    "fields": {"title": ".slot"},
                    "context": [{"selector": "select[name=size]", "text": "3" if self.wrong_context else str(self.size)}],
                }}
                suffix = ('stale' if self.stale_results else 'mixed' if self.mixed_results else
                          'transparent' if self.transparent_control else '')
                target = url + suffix
                if self.stale_results:
                    if self.reordered_results:
                        target = url + "reorder"
                    observation.update(ready_selector="select[name=size]", ready_value=str(self.size))
                observe_after = f", 'observe_after':{observation!r}" if self.verify_action else ""
                read = ("pass" if self.verify_action and not self.wrong_context else
                    "results = call_tool('browser_extract_text', {'selector':'#results','ready_selector':'#results'})\n"
                    "assert results['status'] == 'completed'\nresults['output']")
                program = (
                    f"opened = call_tool('browser_navigate', {{'url': {target!r}}})\n"
                    "assert opened['status'] == 'completed'\n"
                    f"{refresh}"
                    "snapshot = call_tool('browser_snapshot', {})\n"
                    f"assert {quote!r} in snapshot['output']['snapshot']['page_text_excerpt']\n"
                    "control = [el for el in snapshot['output']['snapshot']['elements'] if el['tag']=='select' and el['name']=='size'][0]\n"
                    f"selected = call_tool('browser_select_combobox', {{'element_id':control['element_id'], 'query':{str(self.size)!r}{observe_after}}})\n"
                    "assert selected['status'] == 'completed' and selected['output']['result']['verified']\n"
                    f"{read}"
                )
                assert "code_mode" in names, names
                return call("code_mode", {"tool_names": native, "code": program})
            if self.writer_fails and self.phase >= 4:
                raise TimeoutError("Fixture writer unavailable after a verified action")
            assert self.phase == 4 and self.size is not None, (self.phase, names)
            if self.stale_results:
                assert "source_context_or_records_unverified" in payload
                return text("確認できた空席はありません。")
            assert f"{self.size}名 19:30" in payload, payload[-2000:]
            return text(f"{self.size}名 19:30. {url}")

    provider = Provider()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: provider)
    runtime.model_client = provider
    samples = []
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=provider), registry)) as api:
            for index, (size, prompt) in enumerate([
                (None, "空いている時間は？"), (None, "¿Hay disponibilidad?"), (None, "هل توجد أوقات متاحة؟"),
                (2, "2名の空き時間は？"), (3, "¿Qué horarios hay para 3 personas?"), (2, "موعد متاح لشخصين؟"),
                (2, "2名の受付時間は？"),
                (2, "2名で利用できる時間は？"),
                (2, "金曜日に2名で利用できる時間は？"), (2, "¿Qué horarios hay para dos personas?"),
            ]):
                cid = f"web:native-booking:{index}"
                provider.size = size
                provider.stale_control = index == 3
                provider.verify_action = index in {4, 5, 6, 7, 8, 9}
                provider.transparent_control = index == 9
                provider.writer_fails = index == 5
                provider.wrong_context = index == 6
                provider.stale_results = index in {7, 8}
                provider.mixed_results = index == 4
                provider.reordered_results = index == 8
                provider.phase = 0
                provider.trace.clear()
                started = time.monotonic()
                response = api.post("/api/chat", json={"text": prompt + " " + url, "conversation_id": cid})
                samples.append(time.monotonic() - started)
                assert response.status_code == 200, response.text
                reply = response.json()["text"]
                turn = runtime.store.list_recent_conversation_events(cid, event_type="conversation.chat_turn")[-1]
                results = turn["tool_results"]
                browser_results = [item for item in results if item["tool_name"] == "browser_run_task"]
                assert browser_results and browser_results[0]["output"].get("strategy", {}).get("adaptive_browser_started") is False, (reply, results)
                if size is None:
                    assert question in reply and "1. 2名" in reply and "2. 3名" in reply, reply
                    assert turn["numbered_choices"] == ["2名", "3名", "別の人数"]
                    from nullion.turn_dispatch_choices import selected_conversation_option

                    choice = selected_conversation_option(runtime.store, cid, "２")
                    assert choice.dependency_turn_ids == (turn["turn_id"],)
                    assert selected_conversation_option(runtime.store, cid, "4") is None
                    choice = browser_results[1]["output"]
                    assert choice["result_kind"] == "user_choice_required" and choice["source_invocation_id"]
                    assert provider.phase == 3
                else:
                    if provider.stale_results:
                        selected = next(item for item in results if item["tool_name"] == "browser_select_combobox")
                        assert selected["output"]["observation_readiness"]["verified"] is True
                        assert "verified_pages" not in selected["output"]
                        assert not (selected.get("response_requirements") or {}).get("_native_research_observation")
                        assert "19:30" not in reply
                        continue
                    assert f"{size}名 19:30" in reply, json.dumps({
                        "reply": reply, "trace": provider.trace,
                        "tools": [{"name": item["tool_name"], "status": item["status"],
                            **{key: item["output"].get(key) for key in ("reason", "validation_errors", "execution_error")}}
                            for item in results]}, ensure_ascii=False)
                    assert len(browser_results) == 1
                    if provider.stale_control:
                        failed, selected = [item for item in results if item["tool_name"] == "browser_select_combobox"]
                        assert failed["output"]["validation"]["code"] == "combobox_not_found"
                        assert failed["output"]["executed"] is False
                        assert "_unconfirmed_write" not in (failed.get("response_requirements") or {})
                        assert selected["status"] == "completed"
                        assert failed["output"]["selection_id"] != selected["output"]["selection_id"]
                        fresh = next(r for r in results if r["tool_name"] == "browser_snapshot")
                        assert list(failed["recovered_by"]) == [fresh["invocation_id"], selected["invocation_id"]]
                    if provider.verify_action:
                        rendered = next(item["output"] for item in results if item["tool_name"] == "browser_select_combobox")
                        if provider.transparent_control:
                            assert rendered['result']['before_value'] == '選択'
                            assert rendered['result']['after_value'] == str(size)
                        if provider.wrong_context:
                            assert "verified_pages" not in rendered
                            assert rendered["verification_status"] == "source_context_or_records_unverified"
                            assert "snapshot" in rendered
                        else:
                            assert rendered["verified_pages"][0]["records"] == [{"title": f"{size}名 19:30"}]
                            assert "snapshot" not in rendered
                            assert not any(item["tool_name"] == "browser_extract_text" for item in results)
                            assert "not opened" not in reply
                    else:
                        rendered = next(item["output"] for item in results if item["tool_name"] == "browser_extract_text")
                    assert rendered["observation_readiness"]["verified"] is True
                    assert provider.phase >= 4 if provider.writer_fails else provider.phase == 4
                assert not response.json()["artifacts"]
        assert not worker_calls and len(requests) >= 6
        assert sum(samples) / len(samples) < 4 and max(samples) < 7, samples
        record_property("native_booking_mean_seconds", sum(samples) / len(samples))
    finally:
        registry.run_cleanup_hooks()
        server.shutdown()
        server.server_close()
