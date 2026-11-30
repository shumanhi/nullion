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

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_use_adapter, browser_use_worker, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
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
                <p id="results" hidden></p></main>
                <script>document.querySelector('select').addEventListener('change', event => {
                  const size = event.target.value;
                  setTimeout(() => {
                    const result = document.querySelector('#results');
                    result.textContent = size + '名 19:30';
                    result.hidden = false;
                  }, 150);
                });</script>'''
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
                program = (
                    f"opened = call_tool('browser_navigate', {{'url': {url!r}}})\n"
                    "assert opened['status'] == 'completed'\n"
                    "snapshot = call_tool('browser_snapshot', {})\n"
                    f"assert {quote!r} in snapshot['output']['snapshot']['page_text_excerpt']\n"
                    "control = [el for el in snapshot['output']['snapshot']['elements'] if el['tag']=='select' and el['name']=='size'][0]\n"
                    f"selected = call_tool('browser_select_combobox', {{'element_id':control['element_id'], 'query':{str(self.size)!r}}})\n"
                    "assert selected['status'] == 'completed' and selected['output']['result']['verified']\n"
                    "results = call_tool('browser_extract_text', {'selector':'#results','ready_selector':'#results'})\n"
                    "assert results['status'] == 'completed'\nresults['output']"
                )
                assert "code_mode" in names, names
                return call("code_mode", {"tool_names": native, "code": program})
            assert self.phase == 4 and self.size is not None, (self.phase, names)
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
            ]):
                cid = f"web:native-booking:{index}"
                provider.size = size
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
                    choice = browser_results[1]["output"]
                    assert choice["result_kind"] == "user_choice_required" and choice["source_invocation_id"]
                    assert provider.phase == 3
                else:
                    assert f"{size}名 19:30" in reply, json.dumps({
                        "reply": reply, "trace": provider.trace,
                        "tools": [{"name": item["tool_name"], "status": item["status"],
                            **{key: item["output"].get(key) for key in ("reason", "validation_errors", "execution_error")}}
                            for item in results]}, ensure_ascii=False)
                    assert len(browser_results) == 1
                    rendered = next(item["output"] for item in results if item["tool_name"] == "browser_extract_text")
                    assert rendered["observation_readiness"]["verified"] is True
                    assert provider.phase == 4
                assert not response.json()["artifacts"]
        assert not worker_calls and len(requests) >= 6
        assert sum(samples) / len(samples) < 4 and max(samples) < 7, samples
        record_property("native_booking_mean_seconds", sum(samples) / len(samples))
    finally:
        registry.run_cleanup_hooks()
        server.shutdown()
        server.server_close()
