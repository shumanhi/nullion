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


@pytest.mark.parametrize("isolated,interrupted", [
    (False, None), (True, None), (False, "attach"), (False, "capture"), (False, "dispatch"),
    (False, "paging"), (False, "stalled"), (False, "alternate"), (False, "playwright"), (False, "option"), (False, "decision"), (False, "decision_stop"),
])
def test_crawl4ai_uses_only_its_owned_tab_with_existing_login(tmp_path, monkeypatch, isolated, interrupted):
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
            <div role="listbox" hidden><region-choice
            onclick="document.querySelector('output').textContent='Tarif confirmé 42 €'">Europe</region-choice>
            <script>document.querySelector('region-choice').attachShadow({mode:'open'}).innerHTML =
                '<button role="option" aria-selected="false"><span><slot></slot></span></button>';</script>
            <button role="option" disabled>Amériques</button>
            <ul><li role="option" value="7">Asie</li></ul></div><output></output></main>''',
    }

    if interrupted in {"stalled", "alternate"}:
        responses["/"] = """<main>Départ<input autofocus aria-label="出発地"
            onclick="document.querySelector('iframe').name='changed';fetch('/observed')"></main>
            <iframe hidden name="initial" src="/frame"></iframe>"""
    if interrupted == "alternate":
        responses["/"] += '<a href="/tarifs">Voir les tarifs</a>'
    if interrupted == "paging":
        responses["/"] = "<main><h1>Tarif confirmé 42 €</h1>" + "<button>次</button>" * 1350 + "</main>"
    if interrupted == "attach":
        from playwright.async_api import BrowserType, TimeoutError as PlaywrightTimeout

        connect = BrowserType.connect_over_cdp
        attempts = []

        async def slow_handshake(self, endpoint, **kwargs):
            attempts.append(endpoint)
            if len(attempts) == 1:
                raise PlaywrightTimeout("Delayed handshake")
            return await connect(self, endpoint, **kwargs)

    if interrupted in {"dispatch", "playwright"}:
        from playwright.async_api import ElementHandle, TimeoutError as PlaywrightTimeout

        original = ElementHandle.click

        async def interrupted_click(self, **kwargs):
            await original(self, **kwargs)
            if kwargs.get("trial"):
                return
            error = PlaywrightTimeout if interrupted == "playwright" else TimeoutError
            raise error("Simulated lost receipt")

        monkeypatch.setattr(ElementHandle, 'click', interrupted_click)
    selections = []
    if interrupted == "option":
        from playwright.async_api import Page, TimeoutError as PlaywrightTimeout

        responses["/"] = ('<main>Tarifs<select aria-label="Choisir une zone">'
                          '<option value="x">---</option><option value="y">東京</option></select></main>')
        evaluate = Page.evaluate

        async def interrupted_selection(self, expression, arg=None):
            value = await evaluate(self, expression, arg)
            if isinstance(value, dict) and "selected_value" in value:
                selections.append(value["selected_value"])
                raise PlaywrightTimeout("Simulated lost selection receipt")
            return value

        monkeypatch.setattr(Page, "evaluate", interrupted_selection)
    if interrupted == "capture":
        responses["/tarifs"] += """<script>
            Object.defineProperty(document.querySelector('button'), 'value', {
                get() { throw new Error("unreadable source control"); }
            });
            </script>"""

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
            bad_index = isolated
            invalid = 0

            def create(self, *, messages, tools, **_):
                context = json.dumps(messages, ensure_ascii=False)
                if interrupted in {"decision", "decision_stop"} and len(captions) == 1:
                    if not self.invalid or interrupted == "decision_stop":
                        self.invalid += 1
                        return {"content": [{"type": "tool_use", "name": "record_browser_evidence",
                                              "input": {"goal_status": "PRIVATE_INVALID_CHOICE"}}]}
                    assert "PRIVATE_INVALID_CHOICE" not in context
                if interrupted == "paging" and any(t["name"] == "inspect_full_browser_page" for t in tools):
                    captions.append("expand")
                    return {"content": [{"type": "tool_use", "name": "inspect_full_browser_page", "input": {}}]}
                if interrupted == "stalled" and "same_action_on_unchanged_page" in context:
                    state = messages[-1]["content"].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)[1].strip()
                    view = json.JSONDecoder().raw_decode(state)[0]
                    name = "record_browser_evidence"
                    value = {"goal_status": "blocked", "next_action": "report", "observations": [{
                        "label": "Départ", "semantic_role": "interface_control", "source_id": view["page"]["source_id"],
                        "control_index": 0, "control_property": "label"}]}
                elif "Tarif confirmé 42 €" in context:
                    name = "record_browser_evidence"
                    value = {
                        "goal_status": "answered", "next_action": "report", "observations": [{
                            "label": "Tarif confirmé", "value": "42 €", "quote": "Tarif confirmé 42 €",
                            "source_url": url + ("/" if interrupted == "paging" else "/tarifs"), "semantic_role": "attribute",
                        }],
                    }
                elif any(tool["name"] == "continue_browser_interaction" for tool in tools):
                    name = "continue_browser_interaction"
                    value = {"missing": "Le tarif est encore masqué."}
                elif interrupted == "option":
                    name = "select_captured_option"
                    value = {"source_id": 0, "control_index": 0, "option_value": "y"}
                else:
                    name = "browser_control_action"
                    row = messages[1]["content"]
                    payload = row.removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START).removesuffix(
                        UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END)
                    controls = json.loads(payload)
                    schema = next(t["input_schema"] for t in tools if t["name"] == name)
                    assert schema["properties"]["target"]["enum"] == [r["target"] for r in controls]
                    if self.bad_index:
                        self.bad_index = False
                        # An evidence index from an older capture isn't an action ID.
                        return {"content": [{"type": "tool_use", "id": name, "name": name, "input": {
                            "target": 15, "method": "click", "arguments": []}}]}
                    if isolated and not captions:
                        assert 'target_unavailable' in context
                    if interrupted == "alternate" and len(captions) < 2:
                        label = "出発地"
                    elif interrupted == "stalled":
                        label = "出発地"
                        field, = controls
                        assert field["empty"] and field["editable"]
                        assert field.get("stalled_methods", []) == (["click"] if captions else [])
                    else:
                        label = ["Voir les tarifs", "Choisir une zone", "Europe"][len(captions) - (2 if interrupted == "alternate" else 0)]
                    assert all(control["name"] != "Amériques" for control in controls)
                    control, = [item for item in controls if item["name"] == label]
                    if label == "Europe":
                        assert control.get("active") == "false"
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
            # Explicit hybrid opt-in must never sideload into a shared profile.
            monkeypatch.setenv("NULLION_BROWSER_NAVIGATION_ENGINE", "stagehand")
            monkeypatch.setenv("NULLION_BROWSER_WORKER_PYTHON", sys.executable)
        else:
            # The default worker is a fresh interpreter even with no override.
            # Exercise the in-process adapter so Playwright faults reach the real action.
            from nullion.plugins.browser_plugin import browser_use_adapter
            monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: None)

        policy = BrowserPolicy()
        policy.block_private = False
        registry = ToolRegistry()
        register_browser_tools(registry, policy=policy, model_client_getter=Provider)
        invocation = ToolInvocation("tarif", "browser_run_task", "navigation-qa", {
            "url": url, "task": "Quel tarif s’applique aux bagages pour l’Europe ?",
            "execution_kind": "adaptive_interaction",
            "interaction_reason": "Le menu interactif doit être ouvert pour afficher le tarif.", "max_steps": 8 if interrupted == "alternate" else 5,
        })
        first = registry.invoke(invocation)
        assert first.status == "completed" and first.output.get("completed_pages") == 1, first
        before = len(browser.pages)
        if interrupted == "attach":
            # The prerequisite page read owns a separate browser connection.
            monkeypatch.setattr(BrowserType, "connect_over_cdp", slow_handshake)
        result = registry.invoke(invocation)
        assert result.status == "completed", result
        assert result.output["backend"] == "crawl4ai"
        if isolated:
            assert result.output["performance"].get("stagehand_shared_browser") == 1
            assert "stagehand_attached" not in result.output["performance"]
        if interrupted == "attach":
            assert attempts == [endpoint, endpoint]
            assert result.output["performance"]["attach_attempts"] == 2
        if interrupted in {"decision", "decision_stop"}:
            assert result.output["performance"]["decision_errors"] == (2 if interrupted == "decision_stop" else 1)
            assert result.output["performance"]["decision_repairs"] == 1
            assert "PRIVATE_INVALID_CHOICE" not in str(result.output)
        if interrupted in {"dispatch", "option", "playwright"}:
            assert result.output["performance"]["unconfirmed_dispatches"] == 1
        if interrupted == "stalled":
            from nullion.research_presentation import research_read_limits
            from nullion.source_observation_contract import compact_source_observations

            assert result.output["report_status"] == "blocked", result
            assert result.output["failure_reason"] == "same_action_on_unchanged_page"
            assert requests.count("/observed") == 1 and captions == ["出発地", "出発地"]
            assert result.output["current_source_id"] == result.output["observations"][0]["source_id"]
            result.output = compact_source_observations(result.output)
            assert "出発地" in research_read_limits(None, [result])
        elif interrupted == "paging":
            assert result.output["report_status"] == "completed", result
            assert result.output["observations"][0]["value"] == "42 €"
            assert result.output["performance"]["model_calls"] == 6
            assert captions == ["expand"] * 5 and "/tarifs" not in requests
        elif interrupted and interrupted not in {"attach", "decision", "alternate"}:
            assert result.output["report_status"] == "blocked"
            reason = "browser_capture_failed" if interrupted == "capture" else "browser_interaction_interrupted"
            assert result.output["failure_reason"] == reason
            assert result.output["next_action"] == "report" and not result.output.get("continuation")
            assert "unreadable source control" not in str(result.output)
            names = ["navigate", "click"] if interrupted in {"capture", "decision_stop"} else ["navigate"]
            assert result.output["execution_audit"]["action_names"] == names
            assert result.output["execution_audit"]["read_only_actions_only"] is False
            assert result.output["captured_documents"][0]["source_id"] == 0
            if interrupted == "option":
                assert selections == ["y"] and not captions
            else:
                assert requests.count("/tarifs") == 1
                assert captions == ["Voir les tarifs"]
        else:
            assert result.output["report_status"] == "completed", result
            assert result.output["observations"][0]["value"] == "42 €"
            if interrupted == "alternate":
                assert requests.count("/observed") == 1
                assert captions[:2] == ["出発地"] * 2
            assert captions[-3:] == ["Voir les tarifs", "Choisir une zone", "Europe"]
            assert requests.count("/tarifs") == 1
        assert all(path in authorized for path in requests)
        assert result.output["browser_tab_cleanup"]["verified"] is True
        assert len(browser.pages) == before
        assert duplicate.url.rstrip("/") == url and duplicate.evaluate("window.userSentinel") == 123


def test_navigation_acts_only_on_the_live_element_that_issued_the_id():
    import asyncio
    from hypothesis import example, given, settings, strategies as st
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _action
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationPlanner, TargetUnavailable
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    with asyncio.Runner() as loop:
        async def launch():
            pw = await async_playwright().start()
            browser = await pw.chromium.launch()
            return pw, browser, await browser.new_page()

        pw, browser, page = loop.run(launch())
        try:
            async def exercise(label, change, reverse):
                await page.set_content('<form><input><input></form><button>×</button>')
                await page.locator('input').evaluate_all(
                    '(els,name) => els.forEach(el => el.setAttribute("aria-label",name))', label)
                planner = NavigationPlanner()

                async def choose():
                    capture = await page.evaluate(_CAPTURE)
                    return await planner.plan(model, label, capture["actions"])
                calls = []

                class Model:
                    action_tool = 'browser_control_action'
                    performance = {}
                    target = None

                    async def choose(self, messages, system, *, actions):
                        raw = messages[1]['content'].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)[1].strip()
                        controls = json.JSONDecoder().raw_decode(raw)[0]
                        ids = [c['target'] for c in controls]
                        assert ids == actions.schema['properties']['target']['enum']
                        assert len(set(ids)) == len(ids)
                        if self.target is None:
                            self.target = ids[int(reverse)]
                        return self.action_tool, actions.resolve(dict(target=self.target, method='fill', arguments=[label]))

                async def dispatch(operation):
                    calls.append(1)
                    return await operation

                model = Model()
                action = await choose()
                control = page.locator('input').nth(int(reverse))
                if change == 'replace':
                    await control.evaluate('el=>el.replaceWith(el.cloneNode())')
                elif change == 'disable':
                    await control.evaluate('el=>el.disabled=true')
                elif change == 'navigate':
                    html = await page.content()
                    await page.goto('data:text/html,<title>×</title>')
                    await page.set_content(html)
                elif change == 'private':
                    await control.evaluate('el=>el.autocomplete="cc-number"')
                else:
                    await page.locator('form').evaluate('el=>el.append(el.firstElementChild)')
                if change != 'reorder':
                    with pytest.raises(ValueError):
                        await _action(page, action, BrowserPolicy(), dispatch)
                    with pytest.raises(TargetUnavailable):
                        await choose()
                    assert calls == []
                    assert await page.locator('input').evaluate_all('els=>els.map(el=>el.value)') == ['', '']
                else:
                    fresh = await choose()
                    assert fresh.target == action.target
                    assert await _action(page, fresh, BrowserPolicy(), dispatch) == 'fill'
                    assert calls == [1]
                    assert await page.locator('input').nth(1 - int(reverse)).input_value() == label
                    assert await control.input_value() == ''

            @settings(deadline=None, max_examples=14)
            @example('Ω', 'replace', True)
            @example('地点', 'navigate', True)
            @example('اتجاه', 'private', False)
            @given(st.sampled_from(['Ωμέγα', '地点', 'اتجاه']),
                   st.sampled_from(['replace', 'reorder', 'disable', 'navigate', 'private']),
                   st.booleans())
            def check(label, change, reverse):
                loop.run(exercise(label, change, reverse))

            check()
        finally:
            loop.run(browser.close())
            loop.run(pw.stop())


def test_active_form_and_external_options_use_the_same_controls_as_the_evidence():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE
    from nullion.plugins.browser_plugin.crawl4ai_navigation import navigation_windows
    from nullion.plugins.browser_plugin.browser_tools import _browser_snapshot_script

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page(viewport={"width": 800, "height": 450})

            @settings(deadline=None, max_examples=10)
            @given(st.sampled_from(["dialog", "alertdialog"]), st.sampled_from(["続く", "Choisir", "下一步"]),
                   st.booleans(), st.integers(min_value=0, max_value=6))
            @example("dialog", "続く", True, 270)
            def exercise(role, label, expanded, count):
                page.set_content(f"""
                    <main><form><button>{label}</button></form></main>
                    <div role="{role}" style="position:fixed;inset:0">
                      <input aria-controls="choices" role="combobox" aria-expanded="{str(expanded).lower()}"
                             aria-label="街" value="ø">
                      <div style="height:80px;overflow:auto">
                        {'<button role="gridcell">1</button>'*count}
                      </div>
                      <button aria-labelledby="caption"></button><span id="caption">{label}</span>
                    </div>
                    <div role="listbox" id="choices"><div role="option">Β</div></div>""")
                page.locator("input").focus()
                captured = page.evaluate(_CAPTURE)
                first, *later = navigation_windows(captured)
                assert any(x["name"] == label for x in first)
                field, = (x for x in first if x.get("focused") and x["name"] == "街")
                assert field["editable"] and field["empty"] is False and "value" not in field
                assert any(x["name"] == "Β" for x in first) is expanded
                dialog, = [x for x in first if x["name"] == label]
                other, = [x for group in later for x in group if x["name"] == label]
                assert dialog["target"] != other["target"]
                assert captured["controls"][dialog["control_index"]]["label"] == label
                assert len(first) + sum(map(len, later)) == count + 4
                # The native view must retain an externally linked popup
                # even when the dialog belongs to a wrapping combobox.
                page.set_content(f"""
                    <main>{"<button>次</button>"*15}</main>
                    <div role="combobox" aria-label="街" aria-controls="q" aria-expanded="{str(expanded).lower()}">
                      <input>
                    </div><ul id="q" role="listbox"><li role="option">Β</li></ul>""")
                page.locator("input").focus()
                field, = (x for x in page.evaluate(_CAPTURE)["actions"] if x.get("focused"))
                assert field["name"] == "街" and field["editable"] and field["empty"] and "value" not in field
                native = page.evaluate(_browser_snapshot_script(max_elements=5, prefer_content_controls=True))
                assert any(x["role"] == "option" for x in native["elements"]) is expanded

            exercise()
        finally:
            browser.close()


def test_obscured_target_never_starts_dispatch_before_the_overlay_is_gone():
    import asyncio
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE, _action
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationAction

    async def run():
        async with async_playwright() as pw:
            browser = await pw.chromium.launch()
            try:
                page = await browser.new_page()
                await page.set_content(
                    '<button onclick="this.textContent=42">選択</button><div style="position:fixed;inset:0"></div>')
                dispatched = []

                async def dispatch(op):
                    dispatched.append(True)
                    return await op

                captured = await page.evaluate(_CAPTURE)
                target = captured["actions"][0]["target"]
                action = NavigationAction(target=target, method="click")
                with pytest.raises(ValueError, match="another layer covers this control"):
                    await _action(page, action, BrowserPolicy(), dispatch)
                assert not dispatched
                await page.locator("div").evaluate("el=>el.remove()")
                await _action(page, action, BrowserPolicy(), dispatch)
                assert dispatched == [True]
                assert await page.locator("button").text_content() == "42"
            finally:
                await browser.close()

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["button", "link"])
def test_cancel_during_trial_cannot_dispatch_or_open_a_tab(monkeypatch, kind):
    import asyncio
    from playwright.async_api import async_playwright, ElementHandle
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE, _action
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationAction
    from nullion.tools import tool_execution_cancellation_scope

    async def run():
        calls = []
        original = ElementHandle.click

        async def click(element, **kwargs):
            assert kwargs.get("trial")
            await original(element, **kwargs)
            calls.append("cancel")

        async def dispatch(op):
            calls.append("dispatch")
            return await op

        monkeypatch.setattr(ElementHandle, "click", click)
        async with async_playwright() as pw:
            browser = await pw.chromium.launch()
            try:
                page = await browser.new_page()
                await page.set_content('<a target="_blank" href="https://example.org/">Abrir</a>'
                                       if kind == "link" else "<button>Abrir</button>")
                target = (await page.evaluate(_CAPTURE))["actions"][0]["target"]
                with tool_execution_cancellation_scope(lambda: bool(calls)), pytest.raises(InterruptedError):
                    await _action(page, NavigationAction(target=target, method="click"), BrowserPolicy(), dispatch)
                assert calls == ["cancel"] and page.url == "about:blank" and len(page.context.pages) == 1
            finally:
                await browser.close()
    asyncio.run(run())


def test_delayed_popup_reaches_next_browser_capture_without_repeating_input():
    import asyncio
    import time
    from hypothesis import example, given, settings, strategies as st
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _action, _CAPTURE, _wait_for_combobox
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationAction
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    with asyncio.Runner() as loop:
        async def launch():
            pw = await async_playwright().start()
            browser = await pw.chromium.launch()
            return pw, browser, await browser.new_page()
        pw, browser, page = loop.run(launch())
        try:
            async def run(kind, label, delay):
                attrs = {"controls": 'role="combobox" aria-controls="q"',
                         "owns": 'aria-autocomplete="list" aria-owns="q"', "unlinked": 'role="combobox"',
                         "plain": '', "wrapper": '', "empty": 'role="combobox" aria-controls="missing"'}[kind]
                host = 'role="combobox" aria-controls="q"' if kind == "wrapper" else ""
                hidden = "hidden" if kind == "unlinked" else ""
                await page.goto("about:blank")
                await page.set_content(f"""
                    <div role="dialog"><div {host}><input {attrs} aria-label="Ziel"
                      oninput="window.n++;this.parentElement.setAttribute('aria-expanded','true');
                      setTimeout(()=>window.reveal(),{delay})"></div></div>
                    <div role="listbox"><button role="option">別</button></div>
                    <ul role="listbox" id="q" {hidden}><li>…</li></ul>
                    <script>window.reveal=()=>{{
                        const menu=document.getElementById('q');
                        menu.hidden=false;menu.innerHTML='<li role="option">{label}</li>';
                    }}</script>
                    <script>window.n=0</script>""")
                before = await page.evaluate(_CAPTURE)
                target = next(row["target"] for row in before["actions"] if row["name"] == "Ziel")
                action = NavigationAction(target=target, method="fill", arguments=[label])

                async def dispatch(op):
                    return await op

                await _action(page, action, BrowserPolicy(), dispatch)
                start = time.monotonic()
                await _wait_for_combobox(page, target, label, before["popupIds"])
                elapsed = time.monotonic() - start
                if kind == "plain":
                    assert elapsed < 0.7
                elif kind == "empty":
                    assert elapsed < 3
                else:
                    capture = await page.evaluate(_CAPTURE)
                    row, = [row for row in capture["actions"] if row["name"] == label and row["kind"] == "option"]
                    if kind != "unlinked":
                        assert row["local"]
                assert await page.evaluate("window.n") == 1

            @settings(deadline=None, max_examples=9)
            @example("controls", "Αθήνα", 180)
            @example("owns", "東京", 80)
            @example("empty", "東京", 30)
            @example("wrapper", "東京", 180)
            @example("unlinked", "東京", 180)
            @example("plain", "თბილისი", 1100)
            @given(st.sampled_from(["controls", "owns", "unlinked", "plain"]),
                   st.sampled_from(["مدينة", "東京", "Ciudad"]), st.integers(20, 95))
            def exercise(kind, label, delay):
                loop.run(run(kind, label, delay))

            exercise()
        finally:
            loop.run(browser.close())
            loop.run(pw.stop())


def test_navigation_tracks_the_record_when_controls_are_reused():
    import asyncio
    from hypothesis import example, given, settings, strategies as st
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE, _action, _capture_ready_page
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationAction

    async def exercise(page, tag, change):
        await page.set_content(f"""
            <{tag} id="a">北<span><button onclick="document.title=this.closest('[id]').id">同</button>
                <select><option>一</option><option>二</option></select></span></{tag}>
            <{tag} id="b">南<button>同</button></{tag}>""")
        before = await _capture_ready_page(page, records=True)
        choice, = [row for row in before["actions"] if row["record"][1] == "北"]
        dropdown, = [entry for entry in before["controls"] if entry["tag"] == "SELECT"]
        await page.evaluate("""change => {
            const first = document.getElementById('a'), fields = first.querySelector('span');
            if (change === 'reorder') document.body.append(first);
            if (change === 'move') document.getElementById('b').append(fields);
            if (change === 'ungroup') document.body.append(fields);
        }""", change)
        selection = await page.evaluate(_CAPTURE, {"url": before["url"], "control": dropdown, "value": "二"})
        action = NavigationAction(target=choice["target"], method="click")

        async def dispatch(op):
            return await op

        if change == "reorder":
            assert selection == {"selected_value": "二"}
            await _action(page, action, BrowserPolicy(), dispatch)
            assert await page.title() == "a"
        else:
            assert selection == {"reason": "capture_changed"}
            assert await page.locator("select").input_value() == "一"
            with pytest.raises(ValueError):
                await _action(page, action, BrowserPolicy(), dispatch)
            assert await page.title() == ""
        after = await _capture_ready_page(page, records=True)
        targets = {row["target"] for row in after["actions"]}
        assert (choice["target"] in targets) == (change == "reorder")
        assert before["actions"][1]["target"] in targets

    with asyncio.Runner() as loop:
        pw = loop.run(async_playwright().start())
        browser = loop.run(pw.chromium.launch())
        try:
            page = loop.run(browser.new_page())

            @settings(deadline=None)
            @example("article", "move")
            @given(st.sampled_from(["article", "li", "fieldset"]), st.sampled_from(["move", "ungroup", "reorder"]))
            def check(tag, change):
                loop.run(exercise(page, tag, change))

            check()
        finally:
            loop.run(browser.close())
            loop.run(pw.stop())
