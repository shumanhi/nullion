"""Compare real local Chromium workers using the same deterministic provider boundary."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from threading import Thread
import time

import pytest

from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START as BOUNDARY

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


@pytest.fixture
def source(tmp_path, monkeypatch):
    requests = []
    pages = {
        "/locations": """
        <article><p>中央</p><button onclick="document.body.innerText='別の店舗'">時間</button></article>
        <article><p>南口</p><button onclick="this.parentElement.hidden=true;
          document.querySelector('#next').hidden=false">時間</button></article>
        <button hidden id="next" onclick="document.body.innerText='南口 15:30'">葵</button>
        """,
        "/picker": """<h1>Horaires</h1><button aria-label="Date" onclick="
            this.hidden=true; document.querySelector('output').innerText='12:30 · 14:00'">Date</button>
            <output></output>""",
        "/form": """<label>Départ<input role="combobox" aria-controls="list" aria-autocomplete="list"
            oninput="setTimeout(()=>document.getElementById('list').hidden=false,130)"></label>
            <div role="listbox" id="list" hidden><button role="option"
            onclick="this.parentElement.hidden=true; document.getElementById('go').hidden=false">Aéroport</button></div>
            <button hidden id="go" onclick="document.body.innerText='Compacte 38 €'">Voir</button>""",
        "/article": """<article><p>Série</p><a href="/detail">Détails</a></article>""",
        "/detail": """<h1>Épisode 3</h1><p>Durée 49 min</p>""",
        "/select": """<select aria-label="人数" onchange="document.querySelector('output').innerText='2名 18:45'">
            <option value="none">—</option><option value="two">2名</option></select><output></output>""",
        "/cancel": """<button>空き</button><select aria-label="人数" onchange="fetch('/changed')">
            <option value="none">—</option><option value="two">2名</option></select>""",
        "/blocked": """<p>Accès indisponible</p><button disabled>Suite</button>""",
    }

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            self.send_response(200 if self.path in pages else 404)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            # A shown, filled password makes a page count as a last step, where the helper presses no plain button.
            # So it is shown only where the case needs no such press. The model must never see its value anywhere.
            shown = "hidden" if self.path in {"/locations", "/picker", "/form"} else ""
            html = f"""<!doctype html><title>共通</title><main>{pages.get(self.path, '')}</main>
                <input type="password" value="private-sentinel" {shown}>
                <iframe hidden srcdoc="<button>frame-sentinel</button>"></iframe>"""
            self.wfile.write(html.encode())

        def log_message(self, *_):
            pass

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
    monkeypatch.delenv("NULLION_BROWSER_USE_CDP_URL", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests
        finally:
            server.shutdown()


def _payload(message):
    return json.JSONDecoder().raw_decode(message["content"].split(BOUNDARY, 1)[1].strip())[0]


class Provider:
    """The fixture sees only model inputs, never a DOM handle, ID map or browser session."""
    model = "offline-browser-fixture"

    def __init__(self, actions, answer, *, blocked=False):
        self.steps = iter(actions)
        self.answer = answer
        self.blocked = blocked
        self.requests = []
        self.choices = []

    def create(self, *, messages, tools, system, **_):
        self.requests.append(json.dumps([messages, tools, system], ensure_ascii=False, separators=(",", ":")))
        state = _payload(messages[-1])["page"]
        names = {tool["name"] for tool in tools}
        if any(self.answer in line["text"] for line in state.get("text_lines", [])):
            name = "record_browser_evidence"
            value = {"goal_status": "blocked" if self.blocked else "answered", "next_action": "report",
                     "observations": [{"label": "Résultat", "value": self.answer, "quote": self.answer,
                         "source_id": state["source_id"], "semantic_role": "attribute"}]}
            if self.blocked:
                value["blocker"] = self.answer
        elif "continue_browser_interaction" in names:
            name, value = "continue_browser_interaction", {"missing": "Résultat du choix"}
        else:
            label, method, argument = next(self.steps)
            if method == "select":
                name = "select_captured_option"
                control, = [c for c in state["controls"] if c.get("label") == label]
                value = {"source_id": state["source_id"], "control_index": control["control_index"],
                         "option_value": argument}
            else:
                name = "browser_control_action"
                controls = _payload(messages[1])
                candidates = [c for c in controls if c["name"] == label]
                if len(candidates) > 1:
                    candidates = [c for c in candidates if c.get("record_text") == argument]
                control, = candidates
                value = {"target": control["target"], "method": method,
                         "arguments": [argument] if method == "fill" else []}
            self.choices.append(value)
        return {"content": [{"type": "tool_use", "id": name, "name": name, "input": value}]}


CASES = [
    ("picker", [("Date", "click", None)], "12:30 · 14:00"),
    ("form", [("Départ", "fill", "Aéro"), ("Aéroport", "click", None), ("Voir", "click", None)], "Compacte 38 €"),
    ("article", [("Détails", "click", None)], "Durée 49 min"),
    ("select", [("人数", "select", "two")], "2名 18:45"),
    ("locations", [("時間", "click", "南口"), ("葵", "click", None)], "南口 15:30"),
    ("blocked", [], "Accès indisponible"),
]


@pytest.mark.parametrize("case,actions,answer", CASES, ids=[x[0] for x in CASES])
@pytest.mark.parametrize("engine", ["playwright", "stagehand"])
def test_worker_result_and_dispatch(source, monkeypatch, record_property, engine, case, actions, answer):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import browser_task_handler
    from nullion.source_observation_contract import compact_source_observations
    from nullion.tools import ToolInvocation

    host, requests = source
    monkeypatch.setenv("NULLION_BROWSER_NAVIGATION_ENGINE", engine)
    policy = BrowserPolicy()
    policy.block_private = False
    provider = Provider(actions, answer, blocked=case == "blocked")
    handle = browser_task_handler(lambda: provider, policy, mode_getter=lambda _: "headless")
    started = time.perf_counter()
    result = handle(ToolInvocation("nav", "browser_run_task", "fixture", {
        "task": "南口の時間または指定した結果を確認", "url": host + "/" + case, "max_steps": 6,
        "execution_kind": "adaptive_interaction", "interaction_reason": "選択後の結果を確認",
    }))
    elapsed = time.perf_counter() - started
    assert result.status == "completed", result
    out = result.output
    assert bool(out.get("performance", {}).get("stagehand_attached")) == (engine == "stagehand"), out
    assert out["browser_tab_cleanup"]["verified"]
    assert out["backend"] == "crawl4ai"
    assert requests.count("/" + case) == 1
    assert requests.count("/detail") == int(case == "article")
    assert all("private-sentinel" not in s and "frame-sentinel" not in s for s in provider.requests)
    assert out["report_status"] == ("blocked" if case == "blocked" else "completed"), out
    assert len(provider.choices) == len(actions), provider.choices
    observations = compact_source_observations(out)["observations"]
    assert [o["value"] for o in observations] == [answer]
    assert (observations[0].get("evidence_kind") == "source_blocker") == (case == "blocked")
    perf = out["performance"]
    assert perf["model_calls"] == len(provider.requests) == len(actions) + 1
    if engine == "stagehand":
        assert perf.get("stagehand_proposals", 0) == sum(a[1] != "select" for a in actions)
    else:
        assert not any(k.startswith("stagehand") for k in perf)
    stats = dict(engine=engine, case=case, result=out["report_status"], answer=answer,
                 elapsed_ms=round(elapsed * 1000), calls=perf["model_calls"],
                 input_chars=sum(map(len, provider.requests)), worker_seconds=out["elapsed_seconds"],
                 attach_ms=perf.get("stagehand_attach_ms", 0), actions=perf.get("stagehand_proposals", 0))
    record_property("navigation", json.dumps(stats, ensure_ascii=False))
    if folder := os.environ.get("NULLION_TEST_NAVIGATION_SAMPLES"):
        sample = Path(folder) / f"{case}-{engine}.json"
        sample.write_text(json.dumps({**stats, "inputs": provider.requests}, ensure_ascii=False))


def test_slotted_child_record_does_not_label_outer_action():
    import asyncio
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _capture_ready_page

    async def check():
        async with async_playwright() as pw:
            browser = await pw.chromium.launch()
            try:
                page = await browser.new_page()
                await page.set_content("""
                <article>外側<button>外</button><custom-row>秘密</custom-row></article>
                <article>独立した店舗<button>次</button></article>
                <script>document.querySelector('custom-row').attachShadow({mode:'open'}).innerHTML =
                    '<li><slot></slot><button>内</button></li>';</script>""")
                state = await _capture_ready_page(page, records=True)
                by_name = {action["name"]: action for action in state["actions"]}
                assert "record" not in by_name["外"]
                assert by_name["次"]["record"][1] == "独立した店舗"
            finally:
                await browser.close()

    asyncio.run(check())


@pytest.mark.parametrize("native", [True, False])
def test_web_chat_preserves_worker_evidence_and_the_visible_reply(source, tmp_path, monkeypatch, native):
    from datetime import UTC, datetime
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import quoted_item, workflow_provider_reply

    host, visits = source
    url = host + "/locations"
    prompt = "南口の葵さんの時間を確認してください"
    monkeypatch.setenv("NULLION_BROWSER_NAVIGATION_ENGINE", "stagehand")
    monkeypatch.setenv("NULLION_BROWSER_HEADLESS", "true")
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("local-qa", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    _, steps, answer = next(c for c in CASES if c[0] == "locations")
    if native:
        url = host + "/detail"
        prompt, answer = "上映時間を1件確認してください", "Durée 49 min"
    worker = Provider(steps, answer)
    turns = []

    class Model:
        def create(self, **options):
            if protocol := workflow_provider_reply(options, completion=True):
                return protocol
            if not options.get("tools"):
                return text("{}")
            turns.append([t["name"] for t in options["tools"]])
            if native:
                if len(turns) == 1:
                    plan = dict(allow_alternative_items=True, requested_count=dict(count=1, quote="1"),
                                fields=[dict(id="t", label="上映時間", kind="fact")])
                    return call("request_tool_scope", dict(capabilities=["web"], evidence_policy="fresh",
                        tool_names=["browser_run_task", "browser_navigate", "browser_snapshot", "browser_click_id"],
                        required_tool_names=["browser_navigate"], required_outcomes=[
                            dict(id="duration", description="上映時間", kind="fact", itemized=plan)]))
                if len(turns) == 2:
                    return call("browser_navigate", {"url": url})
                if len(turns) == 3:
                    return text("未確認")
                return call("present_research_answer", {"items": [quoted_item(options, "duration", "Épisode 3", t=answer)]})
            if len(turns) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_run_task"],
                    "required_tool_names": ["browser_run_task"]})
            if len(turns) == 2:
                return call("browser_run_task", {"task": prompt, "url": url, "execution_kind": "read"})
            if len(turns) == 3:
                result = call("browser_run_task", {"task": prompt, "url": url,
                    "execution_kind": "adaptive_interaction", "interaction_reason": "南口の時間ボタンの先を確認"})
                result["content"][0]["id"] = "open-schedule"
                return result
            packet = json.dumps(options["messages"], ensure_ascii=False)
            return text("葵さんの空き時間は " + answer + " です。" if answer in packet else "未確認")

    model = Model()
    registry = ToolRegistry()
    from nullion.plugins.browser_plugin import browser_policy

    # The fixture host is local. Use the same loopback policy during evidence ingestion.
    policy = BrowserPolicy()
    monkeypatch.setattr(browser_policy, "_default_policy", policy)
    register_browser_tools(registry, policy=policy, model_client_getter=lambda: worker)
    runtime.model_client = model
    cid = "web:local-navigation"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": cid, "text": prompt})
        assert response.status_code == 200
        saved, = runtime.store.list_recent_conversation_events(cid, event_type="conversation.chat_turn")
        steps = [t for t in saved["tool_results"] if t["tool_name"] == "browser_run_task"]
        reply = response.json()["text"]
        assert answer in reply and saved["assistant_reply"] == reply and saved["response_fulfilled"], (
            reply, turns, visits, [(s["status"], s["output"].get("reason"), s.get("error")) for s in steps])
        if native:
            nav, snapshot = [t for t in saved["tool_results"] if t["tool_name"].startswith("browser_")]
            assert [nav["tool_name"], snapshot["tool_name"]] == ["browser_navigate", "browser_snapshot"]
            assert nav["status"] == snapshot["status"] == "completed" and visits.count("/detail") == 1
            assert nav["output"]["session_id"] and nav["output"]["session_id"] == snapshot["output"]["session_id"]
            return
        assert len(steps) == 2 and visits.count("/locations") == 2
        assert steps[0]["output"]["strategy"]["adaptive_browser_started"] is False
        receipt = steps[1]["output"]
        assert receipt["performance"]["stagehand_attached"] == 1
        assert receipt["performance"]["stagehand_proposals"] == 2
        assert [o["value"] for o in receipt["observations"]] == [answer]
        assert "別の店舗" not in reply and "private-sentinel" not in reply


@pytest.mark.parametrize("boundary", ["attach", "selection", "report"])
def test_cooperative_cancel_after_stagehand_work(source, monkeypatch, boundary):
    import asyncio
    from stagehand import Stagehand
    from nullion import tools
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask

    host, visits = source
    method = "create" if boundary == "attach" else "observe"
    original = getattr(Stagehand, method)
    cancelled = False

    async def complete_then_cancel(*args, **kwargs):
        nonlocal cancelled
        response = await original(*args, **kwargs)
        cancelled = True
        return response

    monkeypatch.setattr(Stagehand, method, staticmethod(complete_then_cancel) if boundary == "attach" else complete_then_cancel)
    monkeypatch.setattr(tools, "tool_execution_cancelled", lambda: cancelled)
    monkeypatch.setenv("NULLION_BROWSER_NAVIGATION_ENGINE", "stagehand")
    policy = BrowserPolicy()
    policy.block_private = False
    provider = Provider([("人数", "select", "two")], "空き" if boundary == "report" else "18:45")
    task = BrowserTask(task="人数の確認", url=host + "/cancel", max_steps=2)
    out = asyncio.run(run_adaptive_browser_task(task, client=provider, principal_id="fixture",
        policy=policy, browser_mode="headless", timeout=15))
    assert cancelled and out["performance"]["stagehand_attached"] == 1
    assert out["report_status"] == "blocked" and not out["observations"] and not out["continuation"]
    assert out["execution_audit"]["action_names"] == ([] if boundary == "attach" else ["navigate"])
    assert visits.count("/cancel") == int(boundary != "attach") and "/changed" not in visits
    assert len(provider.requests) == int(boundary != "attach")
    assert len(provider.choices) == int(boundary == "selection")
    assert out["browser_tab_cleanup"]["verified"]


@pytest.mark.parametrize("engine", ["stagehand", "playwright"])
@pytest.mark.parametrize("case,stop", [("picker", False), ("picker", True), ("select", False)])
def test_partial_before_a_live_control_preserves_the_tab(source, monkeypatch, engine, case, stop):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import browser_task_handler
    from nullion.tools import ToolInvocation

    class Partial(Provider):
        attempts = 0

        def create(self, *, messages, **kwargs):
            state = _payload(messages[-1])
            if self.attempts == 0 or stop:
                self.attempts += 1
                if self.attempts > 1:
                    assert state["prior"]["remaining_requirement"] == ["時刻"]
                return {"content": [{"type": "tool_use", "name": "record_browser_evidence", "id": "partial",
                                    "input": {"goal_status": "partial", "next_action": "report",
                                              "unknowns": ["時刻"]}}]}
            return super().create(messages=messages, **kwargs)

    host, requests = source
    monkeypatch.setenv("NULLION_BROWSER_NAVIGATION_ENGINE", engine)
    policy = BrowserPolicy()
    policy.block_private = False
    _, actions, answer = next(row for row in CASES if row[0] == case)
    provider = Partial(actions, answer)
    handle = browser_task_handler(lambda: provider, policy, mode_getter=lambda _: "headless")
    result = handle(ToolInvocation("nav", "browser_run_task", "fixture", {
        "task": "時刻を確認", "url": host + "/" + case, "max_steps": 6,
        "execution_kind": "adaptive_interaction", "interaction_reason": "時刻を表示"}))
    assert result.status == "completed", result
    out = result.output
    assert out["browser_tab_cleanup"]["verified"] and requests.count("/" + case) == 1
    assert out["performance"]["model_calls"] == (2 if stop else 3), out
    if stop:
        assert not provider.choices and out["unknowns"] == ["時刻"]
    else:
        assert len(provider.choices) == 1 and out["observations"][0]["value"] == provider.answer
