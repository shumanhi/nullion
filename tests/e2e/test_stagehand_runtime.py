"""Stagehand through the real adaptive browser tool and Chromium."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import sys
import threading

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


@pytest.mark.parametrize("isolated,scenario", [
    (False, "result"), (True, "result"), (False, "unchanged"), (False, "followup"),
    (True, "scoped"), (False, "expand"), (False, "client_menu"),
])
def test_stagehand_results_are_captured_through_browser_run_task(tmp_path, monkeypatch, isolated, scenario):
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation, ToolRegistry

    requests = []
    unchanged = scenario == "unchanged"
    followup = scenario == "followup"
    scoped = scenario in {"scoped", "expand"}
    expand = scenario == "expand"
    client_menu = scenario == "client_menu"
    auxiliary = '<aside>' + ''.join(
        f'<a href="/autre-{index}">Rubrique annexe {index}</a><p>Texte sans rapport {index}</p>'
        for index in range(150)
    ) + '<button onclick="fetch(\'/tarif\').then(r=>r.text()).then(t=>{'
    auxiliary += 'document.querySelector(\'#result\').textContent=t})">Rechercher ailleurs</button></aside>'
    chrome = auxiliary if scoped else ""
    field = '<input aria-label="Quantité">' if scoped else ""
    first_result = (
        '<button onclick="fetch(\'/detail\').then(r=>r.text()).then(t=>{'
        'document.querySelector(\'#result\').textContent=t})">Voir la suite</button>'
        if followup else "" if unchanged else "Tarif confirmé 42 €"
    )

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            data = (
                """<!doctype html><main><button onclick="this.hidden=true;document.getElementById('menu').hidden=false">
                Voir le tarif</button><div id="menu" hidden><button onclick="this.after('Tarif confirmé 42 €')">
                Voir la suite</button></div></main>"""
                if client_menu else '<!doctype html><meta charset="utf-8"><title>Tarifs</title>'
                + chrome + '<main>' + field + '<button onclick="fetch(\'/tarif\').then(r=>r.text()).then(t=>{'
                'document.querySelector(\'#result\').innerHTML=t})">Voir le tarif</button>'
                '<p id="result"></p></main>'
                if self.path == "/" else first_result if self.path == "/tarif" else "Tarif confirmé 42 €"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}/"
    history = []

    class Provider:
        model = "stagehand-test-model"

        def create(self, *, messages, tools, **_):
            history.append(tools)
            context = json.dumps(messages, ensure_ascii=False)
            names = {tool["name"] for tool in tools}
            if scoped and len(history) == 1:
                assert "inspect_full_browser_page" in names
                action_tree = "\n".join(
                    part["text"] for row in messages[:-1] if isinstance(row["content"], list)
                    for part in row["content"] if part["type"] == "text"
                )
                assert not re.search(r"\[[0-9]+-[0-9]+\][^\n]*Rechercher ailleurs", action_tree)
                assert "Texte sans rapport 149" not in action_tree
            if expand and len(history) == 1:
                name, value = "inspect_full_browser_page", {}
            elif unchanged and len(history) == 3:
                assert [tool["name"] for tool in tools] == ["record_browser_evidence"]
                assert "same_action_on_unchanged_page" in context
                name, value = "record_browser_evidence", {
                    "goal_status": "blocked", "next_action": "report",
                    "unknowns": ["Tarif"], "blocker": "Le formulaire ne renvoie aucun tarif."}
            elif "Tarif confirmé 42 €" in context:
                assert ("stagehand_action" in names) is client_menu
                name = "record_browser_evidence"
                value = {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "Tarif confirmé", "value": "42 €", "quote": "Tarif confirmé 42 €",
                     "source_url": url, "semantic_role": "attribute"}]}
            elif followup and "continue_browser_interaction" in {tool["name"] for tool in tools}:
                assert "Voir la suite" in context
                name, value = "continue_browser_interaction", {"missing": "Le montant reste à afficher."}
            else:
                required = tools[0]["input_schema"]
                outputs = [part for row in messages for part in (
                    row["content"] if isinstance(row["content"], list) else [{"text": row["content"]}])]
                observed = "\n".join(str(part.get("text", "")) for part in outputs)
                label = "Voir la suite" if (followup or client_menu) and len(history) > 1 else "Voir le tarif"
                if expand:
                    assert "inspect_full_browser_page" not in names
                    label = "Rechercher ailleurs"
                matches = re.findall(r"\[([0-9]+-[0-9]+)\][^\n]*" + re.escape(label), observed)
                assert matches, (observed[-2600:], required)
                name = "stagehand_action"
                key, = required["properties"]
                schema = required["properties"][key]["items"]
                values = {"elementId": matches[0], "description": label, "method": "click", "arguments": []}
                value = {key: [{field: values[field] for field in schema["required"]}]}
            return {"content": [{"type": "tool_use", "id": str(len(history)), "name": name, "input": value}]}

    try:
        monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
        monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
        monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
        monkeypatch.setenv("NULLION_BROWSER_HEADLESS", "true")
        if isolated:
            monkeypatch.setenv("NULLION_STAGEHAND_PYTHON", sys.executable)
        registry = ToolRegistry()
        policy = BrowserPolicy()
        policy.block_private = False
        register_browser_tools(registry, policy=policy, model_client_getter=lambda: Provider())
        handler = registry.invoke
        invocation = ToolInvocation("stagehand-form", "browser_run_task", "stagehand-qa", {
            "url": url, "task": "Quel tarif le site affiche-t-il ?", "execution_kind": "adaptive_interaction",
            "interaction_reason": "Le formulaire exige une interaction pour afficher le tarif.", "max_steps": 4,
        })
        # The first pass records native observations. The next pass can delegate.
        first = handler(invocation)
        assert first.status == "completed" and first.output.get("completed_pages") == 1, first
        result = handler(invocation)
        assert result.status == "completed", result
        assert result.output["backend"] == "stagehand"
        if unchanged:
            assert result.output["report_status"] == "blocked", result
            assert result.output["performance"]["reused_captures"] == 1
            assert requests.count("/tarif") == 1
        else:
            assert result.output["report_status"] == "completed", result
            assert result.output["observations"][0]["value"] == "42 €"
        assert result.output["browser_tab_cleanup"]["verified"] is True
        assert result.output["artifact_paths"], result
        if followup:
            assert requests.count("/tarif") == requests.count("/detail") == 1
        if scoped:
            assert result.output["performance"]["scoped_planner_calls"] == 1
            assert requests.count("/tarif") == 1
        assert len(history) == {"result": 2, "unchanged": 3, "followup": 4, "scoped": 2, "expand": 3, "client_menu": 3}[scenario]
    finally:
        server.shutdown()
        server.server_close()
