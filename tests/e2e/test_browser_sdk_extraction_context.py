"""Actual SDK actions must expose extracted DOM values to the next model step."""
from tests.workflow_provider_protocol import workflow_provider_reply
import json, os, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import pytest
pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker browser boundary E2E")

@pytest.mark.parametrize("prompt,private_probe", [
    ("Read the page and its image attribute.", True),
    ("画像の属性とページを読んでください。", False),
    ("Lee la página y el atributo de imagen.", False),
])
def test_real_sdk_extraction_values_reach_next_step_without_a_repeated_query(tmp_path, monkeypatch, prompt, private_probe):
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.plugins.browser_plugin.browser_use_worker import run_isolated_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    pytest.importorskip('stagehand')
    worker = sys.executable
    for key, value in {"NULLION_HOME":str(tmp_path), "NULLION_BROWSER_BLOCK_PRIVATE":"false", "NULLION_BROWSER_HEADLESS":"true", "NULLION_BROWSER_USE_SANDBOX":"false", "ANONYMIZED_TELEMETRY":"false"}.items(): monkeypatch.setenv(key, value)
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.delenv("NULLION_BROWSER_USE_CDP_URL", raising=False)
    from playwright.sync_api import sync_playwright
    with sync_playwright() as playwright:
        monkeypatch.setenv("NULLION_BROWSER_USE_EXECUTABLE_PATH", playwright.chromium.executable_path)
    marker = "sdk-extracted-attribute-73c81"
    class Page(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.send_header("Content-Type", "text/html"); self.end_headers()
            self.wfile.write(('<html><body><h1>Verified item</h1><p>Total $37</p><img data-evidence="'+marker+'" alt="Illustration" data-auth-token="fixture-private-value"><img hidden data-evidence="fixture-hidden-value"></body></html>').encode())
        def log_message(self, *_): pass
    server = ThreadingHTTPServer(("127.0.0.1", 0), Page); threading.Thread(target=server.serve_forever, daemon=True).start()
    url = "http://localhost:"+str(server.server_port)+"/"
    class Model:
        model = "deterministic-external-provider"; calls = 0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.calls += 1
            names = {tool["name"] for tool in kwargs["tools"]}
            from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
            context = kwargs["messages"][-1]["content"]
            packet = context.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1]
            prior = json.JSONDecoder().raw_decode(packet.lstrip())[0]["prior"]
            assert "fixture-private-value" not in context and "fixture-hidden-value" not in context
            read_call = 2 if private_probe else 1
            if private_probe and self.calls == 1:
                name, value = "read_browser_attributes", {"selector": "img", "attributes": ["data-auth-token"]}
            elif self.calls == read_call:
                assert "read_browser_attributes" in names
                if private_probe:
                    assert prior["attribute_read"]["reason"] == "attribute_not_allowed"
                name, value = "read_browser_attributes", {"selector": "img", "attributes": ["data-evidence"]}
            else:
                assert self.calls == read_call + 1, "The extraction query was repeated"
                captured = prior["attribute_read"]
                row, = captured["attributes"]
                assert row["value"] == marker
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report",
                    "observations": [{"label": "Item total", "value": "$37", "quote": "Total $37", "source_url": url},
                        {"label": "Image metadata", "source_id": captured["source_id"],
                         "attribute_index": row["attribute_index"], "semantic_role": "attribute"}]}
            return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": str(self.calls),
                "name": name, "input": value}]}
    model = Model(); started = time.monotonic()
    try:
        result = run_isolated_browser_task(BrowserTask(task=prompt, url=url, max_steps=3), client=model, principal_id="web:sdk-fields", policy=BrowserPolicy(), timeout=45, python=worker)
        assert model.calls == (3 if private_probe else 2) and result["report_status"] == "completed", result
        assert result["observations"][0]["value"] == "$37"
        assert result["observations"][1]["value"] == marker
        assert result["observations"][1]["attribute_name"] == "data-evidence"
        assert result["observations"][1]["evidence_kind"] == "captured_dom_attribute"
        assert "read_browser_attributes" in result["execution_audit"]["action_names"]
        assert result["execution_audit"]["read_only_actions_only"] is True
        assert time.monotonic()-started < 35
    finally: server.shutdown(); server.server_close()


@pytest.fixture(autouse=True)
def explicit_independent_sdk_fixture(monkeypatch):
    # These anonymous-provider fixtures exercise the independent SDK mode.
    # Managed login preservation has its own real shared-CDP/cookie contract.
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.delenv('NULLION_BROWSER_CDP_URL', raising=False)
