"""Adaptive navigation through the public browser tool and a shared Chromium profile."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from socket import socket
import sys
from threading import Thread

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


@pytest.mark.parametrize("isolated", [False, True])
def test_crawl4ai_uses_only_its_owned_tab_with_existing_login(tmp_path, monkeypatch, isolated):
    from playwright.sync_api import sync_playwright

    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from nullion.tools import ToolInvocation, ToolRegistry

    requests = []
    authorized = []
    responses = {
        "/": '<main><h1>Bagages</h1><a href="/tarifs">Voir les tarifs</a></main>',
        "/tarifs": '''<main><h1>Tarifs</h1><button role="combobox" aria-label="Choisir une zone"
            aria-expanded="false" onclick="this.setAttribute('aria-expanded','true');
            setTimeout(()=>document.querySelector('[role=listbox]').hidden=false,150)">Zone</button>
            <div role="listbox" hidden><button role="option"
            onclick="document.querySelector('output').textContent='Tarif confirmé 42 €'">Europe</button>
            <button role="option" disabled>Amériques</button></div><output></output></main>''',
    }

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            valid_session = self.headers.get("Cookie") == "session=fixture"
            if valid_session:
                authorized.append(self.path)
            body = responses.get(self.path, "") if valid_session else "<h1>Connexion nécessaire</h1>"
            self.send_response(200 if valid_session else 401)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(("<!doctype html><title>Bagages</title>" + body).encode())

        def log_message(self, *_):
            pass

    captions = []
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server, ExitStack() as resources:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        resources.callback(server.shutdown)
        url = f"http://127.0.0.1:{server.server_port}"

        class Provider:
            model = "crawl4ai-fixture"

            def create(self, *, messages, tools, **_):
                context = json.dumps(messages, ensure_ascii=False)
                if "Tarif confirmé 42 €" in context:
                    name = "record_browser_evidence"
                    value = {
                        "goal_status": "answered", "next_action": "report", "observations": [{
                            "label": "Tarif confirmé", "value": "42 €", "quote": "Tarif confirmé 42 €",
                            "source_url": f"{url}/tarifs", "semantic_role": "attribute",
                        }],
                    }
                elif any(tool["name"] == "continue_browser_interaction" for tool in tools):
                    name = "continue_browser_interaction"
                    value = {"missing": "Le tarif est encore masqué."}
                else:
                    name = "browser_control_action"
                    row = messages[1]["content"]
                    payload = row.removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START).removesuffix(
                        UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END)
                    controls = json.loads(payload)
                    label = ["Voir les tarifs", "Choisir une zone", "Europe"][len(captions)]
                    assert all(control["name"] != "Amériques" for control in controls)
                    control, = [item for item in controls if item["name"] == label]
                    if label == "Europe":
                        assert any(item.get("expanded") == "true" for item in controls)
                    captions.append(label)
                    value = {"target": control["target"], "method": "click", "arguments": []}
                return {"content": [{"type": "tool_use", "id": name, "name": name, "input": value}]}

        with socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        endpoint = f"http://127.0.0.1:{port}"
        playwright = resources.enter_context(sync_playwright())
        browser = playwright.chromium.launch_persistent_context(
            str(tmp_path / "existing-profile"), headless=True, channel="chromium",
            args=[f"--remote-debugging-port={port}"],
        )
        resources.callback(browser.close)
        browser.add_cookies([{"name": "session", "value": "fixture", "url": url}])
        duplicate = browser.pages[0]
        duplicate.goto(url)
        duplicate.evaluate("window.userSentinel = 123")
        for _ in range(20):
            browser.new_page()

        monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
        monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
        monkeypatch.setenv("NULLION_BROWSER_BACKEND", "cdp")
        monkeypatch.setenv("NULLION_BROWSER_CDP_URL", endpoint)
        monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
        if isolated:
            monkeypatch.setenv("NULLION_BROWSER_WORKER_PYTHON", sys.executable)
        else:
            monkeypatch.delenv("NULLION_BROWSER_WORKER_PYTHON", raising=False)

        policy = BrowserPolicy()
        policy.block_private = False
        registry = ToolRegistry()
        register_browser_tools(registry, policy=policy, model_client_getter=Provider)
        invocation = ToolInvocation("tarif", "browser_run_task", "navigation-qa", {
            "url": url, "task": "Quel tarif s’applique aux bagages pour l’Europe ?",
            "execution_kind": "adaptive_interaction",
            "interaction_reason": "Le menu interactif doit être ouvert pour afficher le tarif.", "max_steps": 5,
        })
        first = registry.invoke(invocation)
        assert first.status == "completed" and first.output.get("completed_pages") == 1, first
        before = len(browser.pages)
        result = registry.invoke(invocation)
        assert result.status == "completed", result
        assert result.output["backend"] == "crawl4ai"
        assert result.output["report_status"] == "completed", result
        assert result.output["observations"][0]["value"] == "42 €"
        assert captions == ["Voir les tarifs", "Choisir une zone", "Europe"]
        assert all(path in authorized for path in requests)
        assert result.output["browser_tab_cleanup"]["verified"] is True
        assert len(browser.pages) == before
        assert duplicate.url.rstrip("/") == url and duplicate.evaluate("window.userSentinel") == 123
