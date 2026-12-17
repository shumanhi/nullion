"""Exercise discovery, native actions, and resulting page state through chat."""

import json
import os
import sys
import threading
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


def test_browser_native_steps_keep_source_and_result_in_the_action_session(tmp_path, monkeypatch, record_property):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.agent_turn.context import _compact_tool_output_for_repair
    from nullion.plugins.browser_plugin import browser_use_adapter, browser_use_worker, register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry, register_search_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    for key, value in {"NULLION_BROWSER_BACKEND": "playwright", "NULLION_BROWSER_HEADLESS": "true",
                       "NULLION_BROWSER_BLOCK_PRIVATE": "false", "NULLION_CODE_MODE": "on"}.items():
        monkeypatch.setenv(key, value)
    save_preferences({"outbound_request_mode": "allow_all"})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "public-read", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: sys.executable)
    worker_calls = []

    def slow_worker(*args, **kwargs):
        worker_calls.append(True)
        time.sleep(2)
        pytest.fail("An observed native control needs no visual worker")

    monkeypatch.setattr(browser_use_worker, "run_isolated_browser_task", slow_worker)
    visits = []
    table_fact = "Tarifa de recogida 4,25 €"
    pickup_control = "Ver existencias"
    current_control = "Consultar existencias de Central"
    result_title = "Recogida Central"
    cases = [
        ("クリック", "店舗での受け取り在庫を調べて", "Recogida", "button", "Central", "Disponibilidad actual", "6 unidades disponibles"),
        ("選択", "窓口の予約可能時間を調べて", "窓口", "combobox", "東口", "受付時間", "14:20 空きあり"),
    ]
    redirected_path = "/r/957/live?date=2&section=3"
    redirected_location = redirected_path + "#options"

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            visits.append(self.path)
            if self.path in {"/result/fast", "/result/slow"}:
                if self.path.endswith("/slow"):
                    time.sleep(0.45)
                self.send_response(204)
                self.end_headers()
                return
            if self.path == "/directorio":
                body = ('<main><a href="/r/841">Recogida</a><h2><a href="/r/957">窓口</a></h2>'
                        '<p>Información general</p></main>')
            elif self.path == "/r/957":
                self.send_response(302)
                self.send_header("Location", redirected_location)
                self.end_headers()
                return
            elif self.path in {"/r/841", redirected_path}:
                pickup = self.path == "/r/841"
                unrelated_controls = "".join(
                    f"<button>{'周辺施設の紹介 ' * 9}{index}</button>" for index in range(105)
                )
                entry = ('<button>Central</button>' if pickup else unrelated_controls +
                         '<button aria-haspopup="dialog">日付を設定</button>'
                         '<input id="desk" aria-label="受付窓口" role="combobox" aria-controls="desk">'
                         '<div><select aria-label="人数" style="opacity:0;position:absolute;width:4em">'
                         '<option>一名</option><option value="opaque-2" selected>二名</option><option>三名</option>'
                         '</select><span>二名</span></div>'
                         '<div><select aria-label="未表示" style="opacity:0;position:absolute;width:4em">'
                         '<option>別の設定</option><option selected>表示されない設定</option></select>'
                         '<span><span style="opacity:0">表示されない設定</span></span></div>'
                         '<select aria-label="全体の表示が長い項目"><option>' + '長' * 161 + '</option></select>'
                         '<p>受付窓口</p><div id="locations" role="listbox"></div>')
                case = cases[0 if pickup else 1]
                outcome = f"<h2>{case[5]}</h2><p>{case[6]}</p>"
                if pickup:
                    result = (f'<table><tr><td>{table_fact}</td></tr></table>'
                              f'<button>{pickup_control}</button>')
                    activate = f"""main.querySelector('button').addEventListener('click', async () => {{
                        await fetch('/result/fast');
                        main.innerHTML = {json.dumps(result)};
                        main.querySelector('button').addEventListener('click', () => location.assign('/s/303'));
                    }});"""
                else:
                    activate = f"""const input = main.querySelector('input');
                        const locations = main.querySelector('#locations');
                        let activations = 0;
                        input.addEventListener('input', () => {{
                            locations.innerHTML = '<button role="option">西口</button><button role="option">東口</button>';
                            for (const option of locations.children) option.addEventListener('click', async () => {{
                                activations++;
                                input.value = '';
                                locations.replaceChildren();
                                await fetch('/result/slow');
                                setTimeout(() => main.innerHTML =
                                    activations === 1 && option.textContent === '東口'
                                    ? {json.dumps(outcome)} : '<p>異なる選択</p>', 240);
                            }});
                        }});"""
                navigation = '<nav>' + ''.join(f'<a href="/menu/{index}">Nav {index}</a>' for index in range(130)) + '</nav>'
                body = navigation + f"""<main>読み込み中</main><script>
                    const main = document.querySelector('main');
                    setTimeout(() => {{
                        main.innerHTML = {json.dumps(entry)};
                        {activate}
                    }}, 250);
                    </script>"""
            elif self.path == "/r/987":
                body = '<main><label>連絡先<input></label><p>別の情報源</p></main>'
            elif self.path == "/r/982":
                links = ''.join(f'<a href="/category/{index}">{"Menú " * 28} {index}</a>' for index in range(120))
                body = f"<nav>{links}</nav><main><button>Sucursal Norte</button></main>"
            elif self.path == "/s/204":
                body = f"<main><button onclick=\"location.assign('/s/303')\">{current_control}</button></main>"
            elif self.path == "/s/303":
                body = f"<title>{result_title}</title><main><h2>{cases[0][5]}</h2><p>{cases[0][6]}</p></main>"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(body.encode())

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    directory = f"http://localhost:{server.server_port}/directorio"
    current_url = f"http://localhost:{server.server_port}/s/204"

    def model_program(names, program, phase):
        response = call("code_mode", {"tool_names": names, "code": program})
        response["content"][0]["id"] = f"step-{phase}"
        return response

    class Provider:
        phase = 0
        case = None
        error = None

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("{}")
            try:
                return self.turn(**kwargs)
            except Exception as error:
                if self.error is None:
                    self.error = error
                raise

        def turn(self, **kwargs):
            self.phase += 1
            implicit = self.case and self.case[3] == "button"
            action = "browser_click_id" if not self.case or implicit else "browser_select_combobox"
            discovery = "web_search" if implicit else "browser_read_pages"
            tools = [discovery, "browser_run_task"] if self.case else ["browser_read_pages"]
            if self.case and not implicit:
                tools.append("browser_snapshot")
            if self.phase == 1:
                arguments = {"capabilities": ["web"], "tool_names": tools, "required_tool_names": tools}
                if implicit:
                    arguments["required_outcomes"] = [
                        {"id": "quantity", "description": "店舗の在庫"},
                        {"id": "listing", "description": "店舗の名前"},
                    ]
                return call("request_tool_scope", arguments)
            if self.phase == 2:
                if implicit:
                    return model_program(["web_search"], "catalog = call_tool('web_search', {'query':'Recogida'})\n"
                                         "catalog['output']['results']", self.phase)
                if self.case:
                    program = (
                        f"directory = call_tool('browser_snapshot', {{'url':{directory!r}, 'max_elements':1}})\n"
                        "snapshot = directory['output']['snapshot']\n"
                        "entry = [row['url'] for row in snapshot['heading_links'] if row['title']=='窓口'][0]\n"
                        "assert all(row.get('href') != entry for row in snapshot['elements'])\n"
                        "catalog = call_tool('browser_read_pages', {'pages':[{'url':entry,'read_kind':'text',"
                        "'ready_text':'受付窓口'}]})\n"
                        "catalog['output']['pages'][0]"
                    )
                    return model_program(["browser_snapshot", "browser_read_pages"], program, self.phase)
                program = f"catalog = call_tool('browser_read_pages', {{'pages':[{{'url':{directory!r},'read_kind':'text'}}]}})\n"
                return model_program(["browser_read_pages"], program + "catalog['output']['documents'][0]", self.phase)
            input_packet = json.dumps(kwargs["messages"], ensure_ascii=False)
            if self.case is None:
                assert self.phase == 3 and "Información general" in input_packet
                return text("Información general")
            _, _, _, role, control, heading, outcome = self.case
            if self.phase == 3:
                if implicit:
                    program = (
                        "url = catalog['output']['results'][0]['url']\n"
                        "guessed = url + '-guess'\n"
                        "denied = call_tool('browser_run_task', {'task':'Recogida','url':guessed}, on_error='return')\n"
                        "assert denied['output']['reason'] == 'browser_interaction_source_not_observed'\n"
                        "alternate = url.rsplit('/', 1)[0] + '/987'\n"
                        "candidate = call_tool('browser_run_task', {'task':'別の情報源','url':alternate,"
                        "'execution_kind':'read'})\n"
                        "assert candidate['output']['pages'][0]['page_url'] == alternate\n"
                        "controls = call_tool('browser_run_task', {'task':'連絡先','url':alternate,"
                        "'execution_kind':'native_controls'})\n"
                        "assert controls['output']['native_interaction']['action_tools']['type'] == 'browser_type_id'\n"
                    )
                else:
                    program = (
                        "read = catalog['output']['pages'][0]\n"
                        "assert read['requested_url'] == entry\n"
                        "url = read['page_url']\n"
                        f"assert url.endswith({redirected_location!r})\n"
                    )
                mode = ("'execution_kind':'adaptive_interaction'," if implicit
                        else "'execution_kind':'native_controls',")
                program += (
                    f"opened = call_tool('browser_run_task', {{'task':{heading!r}, 'url':url, "
                    f"{mode}'ready_text':{control if implicit else '受付窓口'!r}}})\n"
                )
                if implicit:
                    program += (
                        "other_url = catalog['output']['results'][1]['url']\n"
                        "other = call_tool('browser_run_task', {'task':'Recogida','url':other_url,"
                        "'ready_text':'Sucursal Norte'})\n"
                        "{'preflight_id':denied['invocation_id'],"
                        "'sources':[{'label':'Central','receipt':opened},{'label':'Norte','receipt':other}]}"
                    )
                else:
                    program += "opened['output']"
                return model_program(["browser_run_task"], program, self.phase)
            if self.phase == 4:
                capture = next(row for message in reversed(kwargs["messages"])
                    if isinstance(message.get("content"), list)
                    for row in message["content"] if row.get("type") == "tool_result"
                    and row.get("tool_use_id") == "step-3")
                receipt, _ = json.JSONDecoder().raw_decode(capture["content"][0]["text"])
                compact = receipt["output"]
                observations = [row["output"] for row in compact.get("native_observations", ())
                                if row.get("tool_name") == "browser_run_task" and row.get("status") == "completed"]
                if implicit:
                    sources = compact["value"]["sources"]
                    self.preflight_id = compact["value"]["preflight_id"]
                    result_view, second_view = [row["receipt"]["output"] for row in sources]
                    assert compact["value_limit"]["projected"] and not compact["value_limit"]["omitted"]
                    assert second_view["snapshot"]["elements"][0]["text"] == "Sucursal Norte"
                    assert second_view["page_url"] == second_source_url
                    assert second_view["session_id"] != result_view["session_id"]
                    assert all(row["receipt"]["invocation_id"] for row in sources)
                else:
                    result_view = observations[-1] if observations else compact["value"]
                    assert result_view["page_url"].endswith(redirected_location)
                    view = result_view["snapshot"]
                    assert view["actionable_element_count"] > view["shown_element_count"]
                    assert view["elements"][0]["label"] == "受付窓口"
                    assert view["elements"][0]["source_pointer"] == "/snapshot/elements/106"
                    controls = {row.get("label"): row for row in view["elements"]}
                    party = controls["人数"]
                    assert party["selected_option_text"] == "二名" and "value" not in party
                    assert party["source_pointer"] == "/snapshot/elements/107"
                    assert "selected_option_text" not in controls["全体の表示が長い項目"]
                    assert "表示されない設定" not in json.dumps(view, ensure_ascii=False)
                    assert "selected_option_text" not in controls.get("未表示", {})
                    assert any(row.get("text") == "日付を設定" for row in view["elements"])
                    assert view["control_selections"] == [{
                        "element_id": party["element_id"], "label": "人数",
                        "selected_option_text": "二名",
                    }]
                element = result_view["snapshot"]["elements"][0]
                assert element["role"] == role
                action_kind = "click" if implicit else "select"
                handoff = result_view["native_interaction"]
                assert handoff["action_tools"][action_kind] == action
                assert handoff["session_id"] == result_view["session_id"]
                plan = {"observe_after": {"ready_any": [
                    {"ready_selector": "[data-request-error]"},
                    {"ready_text": pickup_control if implicit else heading},
                ], "max_elements": 8}}
                if role == "combobox":
                    plan["query"] = control
                program = (
                    "assert opened['status'] == 'completed' and opened['output']['observation_readiness']['verified']\n"
                    f"element = [row for row in opened['output']['snapshot']['elements'] "
                    f"if row['element_id'] == {element['element_id']!r}][0]\n"
                    f"assert element['role'] == {role!r}\n"
                    f"args = {plan!r}\n"
                    "args['element_id'] = element['element_id']\n"
                    "args['session_id'] = opened['output']['session_id']\n"
                    f"action = opened['output']['native_interaction']['action_tools'][{action_kind!r}]\n"
                )
                if implicit:
                    program += (
                        "stale = call_tool(action, {'session_id':args['session_id'],'element_id':'stale-id'}, on_error='return')\n"
                        "assert stale['output']['reason'] == 'element_not_found' and stale['output']['executed'] is False\n"
                        "refreshed = call_tool('browser_snapshot', {'session_id':args['session_id'],'max_elements':250})\n"
                        "assert refreshed['output']['session_id'] == args['session_id']\n"
                        f"args['element_id'] = [row['element_id'] for row in refreshed['output']['snapshot']['elements'] "
                        f"if row['text']=={control!r} and row['role']=='button'][0]\n"
                    )
                if not implicit:
                    alternate_url = f"http://localhost:{server.server_port}/r/987"
                    program += (
                        f"alternate = call_tool('browser_snapshot', {{'session_id':'another-tab','url':{alternate_url!r}}})\n"
                        "assert alternate['output']['session_id'] != args['session_id']\n"
                        "ambiguous_args = dict(args)\n"
                        f"ambiguous_args['session_id'] = {compact['session_id']!r}\n"
                        "rejected = call_tool(action, ambiguous_args, on_error='return')\n"
                        "assert rejected['output']['validation']['code'] == 'browser_session_selection_required'\n"
                        "assert rejected['output']['executed'] is False\n"
                        "refreshed = call_tool('browser_snapshot', {'session_id':args['session_id'],'max_elements':250})\n"
                        "assert refreshed['output']['session_id'] == args['session_id']\n"
                        f"args['element_id'] = [row['element_id'] for row in refreshed['output']['snapshot']['elements'] "
                        f"if row['label']=={element['label']!r} and row['role']=='combobox'][0]\n"
                    )
                program += (
                    "acted = call_tool(action, args)\n"
                    "assert acted['output']['session_id'] == opened['output']['session_id']\n"
                    "assert acted['output']['network_observation'] == "
                    "{'status':'response_completed','http_status':204,'request_count':1}\n"
                    f"assert acted['output']['observation_readiness']['matched_condition'] == "
                    f"{{'ready_text': {pickup_control if implicit else heading!r}}}\n"
                )
                if implicit:
                    program += (
                        f"assert {table_fact!r} in acted['output']['text']\n"
                        "current = call_tool('browser_snapshot', "
                        f"{{'session_id':args['session_id'],'url':{current_url!r},'max_elements':8}})\n"
                        "assert current['output']['session_id'] == args['session_id']\n"
                        "assert 'native_interaction' not in current['output']\n"
                    )
                return model_program([action, "browser_snapshot"], program + "acted['output']", self.phase)
            if implicit and self.phase == 5:
                reply = call("request_tool_scope", {"capabilities": [], "outcome_updates": [
                    {"id": "quantity", "status": "blocked", "evidence": [{"invocation_id": self.preflight_id,
                        "json_pointer": "/executed", "value": False}]}]})
                reply["content"][0]["id"] = "invalid-terminal-blocker"
                return reply
            if implicit and self.phase == 6:
                assert pickup_control in input_packet
                return text("料金は見つかりました。店舗の在庫は未確認です。")
            if implicit and self.phase == 7:
                prefix = "Request completion state: "
                completion = next(block["text"] for message in reversed(kwargs["messages"])
                    for block in message["content"] if block.get("type") == "text"
                    and block["text"].startswith(prefix))
                context = json.JSONDecoder().raw_decode(completion.removeprefix(prefix))[0]
                assert all(row["page_url"] != discovered_url for row in context["live_browser_continuations"])
                live = next(row for row in context["live_browser_continuations"] if row["page_url"] == current_url)
                control = next(control for control in live["controls"] if control["label"] == current_control)
                name = live["action_tools"]["click"]
                args = {"session_id": live["session_id"], "element_id": control["element_id"],
                        "observe_after": {"ready_text": heading, "max_elements": 8}}
                program = (
                    f"final = call_tool({name!r}, {args!r})\n"
                    "{'native': final['invocation_id'], 'fact': final['output']['snapshot']['page_text_excerpt']}"
                )
                return model_program([name], program, self.phase)
            if implicit and self.phase == 8:
                results = [json.JSONDecoder().raw_decode(value["text"])[0] for message in kwargs["messages"]
                    for row in message["content"] if row.get("type") == "tool_result"
                    for value in row.get("content", ()) if value.get("type") == "text"]
                observed = next(row["output"] for row in results if "native" in row.get("output", {}).get("value", {}))
                fact = observed["value"]
                title_ref, = [ref for ref in observed["native_evidence_refs"] if ref.get("page_title") == result_title]
                assert title_ref["invocation_id"] == fact["native"] and title_ref["source_url"].endswith("/s/303")
                assert outcome in fact["fact"]
                reply = call("request_tool_scope", {"capabilities": [], "outcome_updates": [
                    {"id": "quantity", "status": "verified", "evidence": [{"invocation_id": fact["native"],
                        "json_pointer": "/snapshot/page_text_excerpt", "value": outcome,
                        "text_match": "unique_substring"}]},
                    {"id": "listing", "status": "verified", "evidence": [{"evidence_ref": title_ref["evidence_ref"]}]},
                ]})
                reply["content"][0]["id"] = "verified-quantity"
                return reply
            if implicit and self.phase == 9:
                return text(outcome)
            receipts = [value["text"] for message in kwargs["messages"]
                if isinstance(message.get("content"), list)
                for row in message["content"] if row.get("type") == "tool_result"
                for value in row.get("content", ()) if value.get("type") == "text"]
            last = json.JSONDecoder().raw_decode(receipts[-1])[0]["output"]
            assert self.phase == 5 and outcome in input_packet, json.dumps(
                {key: last.get(key) for key in ("reason", "execution_error", "operations", "failures")},
                ensure_ascii=False)
            return text(outcome)

    provider = Provider()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: provider)
    discovered_url = f"http://localhost:{server.server_port}/r/841"
    second_source_url = f"http://localhost:{server.server_port}/r/982"

    def search(query, limit):
        return [
            {"title": "Recogida", "url": discovered_url, "snippet": "Recogida en tiendas."},
            {"title": "Sucursal Norte", "url": second_source_url, "snippet": "Horarios de recogida."},
        ]
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv("NULLION_PROVIDER_BINDINGS", "search_plugin=brave_search_provider")
    monkeypatch.setenv("NULLION_BRAVE_SEARCH_API_KEY", "fixture-search-key")
    monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **kwargs: {"web_searcher": search})
    register_search_plugin(registry, web_searcher=search)
    runtime.model_client = provider
    read_seconds = []
    interaction_seconds = []
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=provider), registry)) as client:
            for index, case in enumerate((None, None, None, *cases)):
                provider.case = case
                provider.phase = 0
                cid = f"web:generic-browser-step-{index}"
                before = len(visits)
                started = time.monotonic()
                response = client.post("/api/chat", json={"conversation_id": cid, "text": case[1] if case else "情報を読む"})
                elapsed = time.monotonic() - started
                if provider.error is not None:
                    raise provider.error
                outcome = case[6] if case else "Información general"
                turns = runtime.store.list_recent_conversation_events(cid, event_type="conversation.chat_turn")
                budgets = runtime.store.list_recent_conversation_events(cid, event_type="conversation.research_budget")
                assert response.status_code == 200 and outcome in response.json()["text"], {
                    "reply": response.text, "phase": provider.phase, "visits": visits[before:], "budgets": budgets,
                    "tools": [(row["tool_name"], row["status"], {key: row["output"][key] for key in
                        ("reason", "request_outcomes", "outcome_validation_errors") if key in row["output"]})
                        for row in turns[-1]["tool_results"]] if turns else [],
                }
                browser_steps = [row for row in turns[-1]["tool_results"] if row["tool_name"].startswith("browser_")]
                failures = [row for row in browser_steps if row["status"] == "failed"]
                if case and case[3] == "button":
                    assert [row["output"]["reason"] for row in failures] == [
                        "browser_interaction_source_not_observed", "element_not_found"]
                    assert all(row["output"]["executed"] is False for row in failures)
                elif case:
                    assert [row["output"]["validation"]["code"] for row in failures] == [
                        "browser_session_selection_required"]
                    assert failures[0]["output"]["executed"] is False
                else:
                    assert not failures
                actions = [row for row in browser_steps if row["status"] == "completed"]
                if case is None:
                    read_seconds.append(elapsed)
                    assert [row["tool_name"] for row in actions] == ["browser_read_pages"]
                    page_read = actions[0]["output"]
                    document, = page_read["documents"]
                    assert document["atomic_text_capture"] is True
                    assert document["url"] == page_read["pages"][0]["page_url"] == directory
                    assert document["captured_at"] == page_read["pages"][0]["captured_at"]
                    assert visits[before:] == ["/directorio"]
                    continue
                interaction_seconds.append(elapsed)
                names = [] if case[3] == "button" else ["browser_snapshot", "browser_read_pages"]
                continuation = (["browser_snapshot", "browser_click_id", "browser_snapshot", "browser_click_id"]
                                if case[3] == "button" else ["browser_snapshot", "browser_snapshot", "browser_select_combobox"])
                captures = ["browser_run_task"] * (4 if case[3] == "button" else 1)
                assert [row["tool_name"] for row in actions] == [*names, *captures, *continuation]
                if case[3] == "button":
                    assert provider.phase == 9 and turns[-1]["response_fulfilled"] is True
                    invalid_updates = [row["output"]["outcome_validation_errors"] for row in turns[-1]["tool_results"]
                        if row["tool_name"] == "request_tool_scope" and row["output"].get("outcome_validation_errors")]
                    assert invalid_updates[0][0]["id"] == "quantity"
                    captured = actions[-3]["output"]
                    assert captured["network_observation"]["http_status"] == 204
                    retained = _compact_tool_output_for_repair("browser_click_id", captured)
                    assert retained["text"] == table_fact
                    assert retained["url"] == discovered_url
                acted = actions[-1]["output"]
                if case[3] == "combobox":
                    read = actions[1]["output"]["pages"][0]
                    assert read["requested_url"].endswith("/r/957")
                    assert read["page_url"].endswith(redirected_location)
                    assert acted["selection_status"] == "option_activated"
                    assert acted["result"]["selected_text"] == "東口"
                    assert acted["result"]["after_value"] == "" and acted["result"]["verified"] is False
                    assert [step for step in actions if step["tool_name"] == "browser_select_combobox"] == [actions[-1]]
                    assert any(row["usage"]["research_native_calls"] >= len(actions) for row in budgets), budgets
                assert acted["observation_readiness"]["verified"] is True
                assert outcome in acted["snapshot"]["page_text_excerpt"]
                assert visits[before:] == (["/r/987", "/r/987", "/r/841", "/r/982", "/result/fast", "/s/204", "/s/303"]
                    if case[3] == "button" else ["/directorio", "/r/957", redirected_path, redirected_path, "/r/987", "/result/slow"])
        assert not worker_calls
        assert sum(read_seconds) / len(read_seconds) < 4 and max(interaction_seconds) < 8
        record_property("plain_read_mean_seconds", sum(read_seconds) / len(read_seconds))
        record_property("native_interaction_mean_seconds", sum(interaction_seconds) / len(interaction_seconds))
    finally:
        registry.run_cleanup_hooks()
        server.shutdown()


def test_observed_actions_distinguish_empty_failed_and_pending_results(tmp_path, monkeypatch, record_property):
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation, ToolRegistry

    isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
    monkeypatch.setenv("NULLION_BROWSER_HEADLESS", "true")
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    requests = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.startswith("/query/"):
                requests.append(self.path)
                if self.path.endswith("pending"):
                    time.sleep(1.5)
                if self.path.endswith("stale"):
                    time.sleep(0.25)
                errored = self.path.endswith("error")
                body = b"temporarily unavailable" if errored else b""
                self.send_response(503 if errored else 204)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)
                return
            if self.path == "/results":
                requests.append(self.path)
                time.sleep(0.2)
                body = b'<main><p class="result">10:45 disponible</p></main>'
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            case = self.path.rsplit("/", 1)[-1]
            prior = '<p class="result">Resultado anterior</p>' if case == "stale" else ""
            html = f"""<main>
              <button>Consultar</button><output aria-live="polite">{prior}</output>
              <input id="arrival" value="2026-12-01" aria-label="Fecha">
              <span hidden id="hidden">Respuesta anterior</span>
              <script>
              document.querySelector('button').onclick = async () => {{
                const scenario = {json.dumps(case)};
                if (scenario === 'navigate') {{
                  location.assign('/results');
                  return;
                }}
                if (scenario === 'stale') history.pushState(null, '', '?refresh=1');
                const response = await fetch('/query/' + {json.dumps(case)});
                await response.text();
                const output = document.querySelector('output');
                if (!response.ok) output.innerHTML = '<p class="error">Error de servicio</p>';
                if (scenario === 'empty') {{
                  setTimeout(() => output.innerHTML = '<p class="empty">Sin horarios disponibles</p>', 150);
                }}
                if (scenario === 'stale') output.innerHTML = '<p class="result">Resultado actualizado</p>';
                if (scenario === 'field') document.querySelector('#arrival').value = '2026-12-05';
              }};
              </script></main>"""
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(html.encode())

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy())
    landmarks = {"ready_any": [{"ready_selector": "#hidden"}, {"ready_selector": ".empty"},
                              {"ready_selector": ".error"}], "timeout_seconds": 0.8}
    result_landmark = {"ready_selector": ".result", "timeout_seconds": 1}
    scoped_result = {**result_landmark, "ready_contains": "Resultado actualizado"}
    cases = [
        ("empty", "browser_click_id", landmarks, ".empty", "Sin horarios disponibles", "response_completed", 204),
        ("error", "browser_click_element", landmarks, ".error", "Error de servicio", "response_completed", 503),
        ("bare", "browser_click", {}, None, None, "response_completed", 204),
        ("pending", "browser_click_id", landmarks, None, None, "request_pending", None),
        ("stale", "browser_click_id", scoped_result, ".result", "Resultado actualizado", "response_completed", 204),
        ("field", "browser_click_element", {"ready_selector": "#arrival", "ready_value": "2026-12-05"},
         "#arrival", None, "response_completed", 204),
        ("navigate", "browser_click_element", result_landmark, ".result", "10:45 disponible", "response_completed", 200),
    ]
    observations = []

    def invoke(tool, session_id, **arguments):
        result = registry.invoke(ToolInvocation(
            invocation_id=f"{session_id}-{tool}", tool_name=tool, principal_id="action-observation",
            arguments={"session_id": session_id, **arguments},
        ))
        assert result.status == "completed", result
        return result.output

    try:
        for case, tool, plan, selector, fact, network_status, status_code in cases:
            url = f"http://localhost:{server.server_port}/form/{case}"
            initial = invoke("browser_snapshot", case, url=url)
            element = next(item for item in initial["snapshot"]["elements"] if item["text"] == "Consultar")
            target = ({"element_id": element["element_id"]} if tool == "browser_click_id"
                      else {"role": "button", "name": "Consultar"} if tool == "browser_click_element"
                      else {"selector": "button"})
            started = time.monotonic()
            result = invoke(tool, case, observe_after=plan, **target)
            elapsed = time.monotonic() - started
            observations.append(elapsed)
            assert result["session_id"] == initial["session_id"]
            expected_url = {
                "stale": url + "?refresh=1",
                "navigate": f"http://localhost:{server.server_port}/results",
            }.get(case, url)
            assert result["page_url"] == expected_url
            assert result["observation_status"] == "completed" and result["completion_scope"] == "tool_step"
            network = result["network_observation"]
            assert network["request_count"] == 1 and network.get("http_status") == status_code, (case, network)
            allowed_states = {network_status}
            if selector and network_status == "response_completed":
                allowed_states.add("response_received")
            assert network["status"] in allowed_states, (case, network)
            readiness = result["observation_readiness"]
            assert readiness["verified"] is bool(selector), (case, readiness, result["snapshot"])
            if selector:
                expected_condition = {"ready_selector": selector}
                if case == "stale":
                    expected_condition["ready_contains"] = "Resultado actualizado"
                if case == "field":
                    expected_condition["ready_value"] = "2026-12-05"
                assert readiness["matched_condition"] == expected_condition
                if fact is not None:
                    assert fact in result["snapshot"]["page_text_excerpt"]
            if case == "pending":
                assert readiness["reason"] == "source_not_ready"
                assert any(item["text"] == "Consultar" for item in result["snapshot"]["elements"])
                assert elapsed >= 0.5
        assert requests == ["/query/empty", "/query/error", "/query/bare", "/query/pending", "/query/stale",
                            "/query/field", "/results"]
        assert max(observations) < 2 and sum(observations) / len(observations) < 0.8
        record_property("observed_action_max_seconds", max(observations))
        record_property("observed_action_mean_seconds", sum(observations) / len(observations))
    finally:
        registry.run_cleanup_hooks()
        server.shutdown()
        server.server_close()
        server.server_close()


def test_open_date_grid_survives_bounded_browser_handoff(monkeypatch):
    from nullion.code_mode import _project_browser_snapshot
    from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools, _run
    from nullion.tools import ToolInvocation

    class Picker(BaseHTTPRequestHandler):
        def do_GET(self):
            content = """<button aria-controls="picker" onclick="picker.showModal()">日付を選ぶ</button>
              <div role="grid" aria-label="既存の結果">""" + "<button role='gridcell'>既存</button>" * 140 + """</div>
              <dialog id="picker"><div role="group" id="month" aria-label="11月">
                <button onclick="next()">次へ</button><div role="grid" id="days"></div>
              </div></dialog><output id="chosen"></output>
              <label id="time" hidden>来店時刻<select id="slot"><option>09:00</option><option>11:30</option>
                <option disabled>12:30 受付終了</option></select></label>
              <script>
                function next() {
                  month.setAttribute('aria-label', '12月');
                  days.innerHTML = '<button role="gridcell" onclick="selectDay()">12月5日</button>';
                }
                function selectDay() {
                  chosen.textContent = '予約日 12月5日';
                  picker.close();
                  document.getElementById('time').hidden = false;
                }
              </script>"""
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(content.encode())

    server = ThreadingHTTPServer(("127.0.0.1", 0), Picker)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    backend = PlaywrightBackend(headless=True)
    browser = BrowserTools(backend, BrowserSessionPool(), BrowserPolicy())

    def invoke(tool_name, action, **arguments):
        result = action(ToolInvocation(tool_name, tool_name, "web:grid-fixture", {"session_id": "grid", **arguments}))
        assert result.status == "completed", (result.error, result.output)
        return result.output

    def control(output, name):
        view = _project_browser_snapshot(output, budget=1500)
        return next(item for item in view["snapshot"]["elements"]
                    if item.get("role") in {"button", "gridcell"}
                    and name in (item.get("text"), item.get("label")))

    try:
        first = invoke("browser_snapshot", browser.browser_snapshot, url=f"http://127.0.0.1:{server.server_port}")
        opened = invoke("browser_click_id", browser.browser_click_id,
            element_id=control(first, "日付を選ぶ")["element_id"], observe_after={"ready_text": "次へ"})
        next_month = control(opened, "次へ")
        assert next_month.get("interaction_group") == "11月", (next_month, opened["snapshot"]["elements"][:5])
        updated = invoke("browser_click_id", browser.browser_click_id,
            element_id=next_month["element_id"], observe_after={"ready_text": "12月5日"})
        date = control(updated, "12月5日")
        assert date["role"] == "gridcell" and date["interaction_group"] == "12月"
        invoke("browser_click_id", browser.browser_click_id,
            element_id=date["element_id"], observe_after={"ready_text": "予約日 12月5日"})
        observation = invoke("browser_extract_text", browser.browser_extract_text, selector="#chosen")
        assert observation["text"].strip() == "予約日 12月5日"
        scoped = invoke("browser_snapshot", browser.browser_snapshot, selector="#slot")
        view = _project_browser_snapshot(scoped, budget=1500)
        slot, = view["snapshot"]["elements"]
        assert view["snapshot"]["scope_selector"] == "#slot"
        assert slot["native_options"] == [
            {"label": "09:00"}, {"label": "11:30"}, {"label": "12:30 受付終了", "disabled": True}]
        chosen = invoke("browser_select_combobox", browser.browser_select_combobox,
                        element_id=slot["element_id"], query="11:30")
        assert chosen["selected"] == "11:30"
    finally:
        _run(backend.shutdown())
        server.shutdown()
        server.server_close()


@pytest.mark.asyncio
async def test_playwright_select_uses_the_open_page_and_verifies_selection():
    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        try:
            page = await browser.new_page()
            await page.set_content("""
                <select data-nullion-eid="n-1">
                    <option value="1">一名</option>
                    <option value="2">二名</option>
                    <option value="3" disabled>三名</option>
                </select>
                <output></output>
                <script>
                  document.querySelector("select").addEventListener("change", event => {
                    const output = document.querySelector("output");
                    output.textContent += event.target.value;
                  });
                </script>
            """)
            backend = PlaywrightBackend()
            assert await backend.select_native_option("missing-tab", "n-1", "二名") is None
            result = await backend.select_native_option("open-tab", "n-1", "二名", page=page)
            assert result["selection_driver"] == "playwright"
            assert result["verified"]
            assert result["selected_text"] == "二名"
            assert await page.locator("output").inner_text() == "2"
            result = await backend.select_native_option("open-tab", "n-1", "三名", page=page)
            assert result["reason"] == "option_disabled"
            assert await page.locator("output").inner_text() == "2"
        finally:
            await browser.close()
