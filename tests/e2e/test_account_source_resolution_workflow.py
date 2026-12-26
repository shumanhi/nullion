"""Metadata discovery -> selected read -> answer at the real chat boundary."""
from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")


@pytest.mark.parametrize("prompt", ["Check my calendar", "Revisa mi calendario", "私の予定表を確認してください"])
@pytest.mark.parametrize("omit_required", [False, True])
@pytest.mark.parametrize("premature_resolution", [False, True, "stuck"])
def test_named_source_resolution_continues_without_unrelated_account_choice(tmp_path, monkeypatch, prompt, omit_required, premature_resolution):
    from datetime import UTC, datetime
    from fastapi.testclient import TestClient
    from nullion import web_app, turn_context_policy, chat_store
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.approvals import create_permission_grant
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL, BoundaryPolicyRule, BoundaryKind, PolicyMode
    from nullion.tools import ToolResult
    from tests.test_account_source_resolution import registry
    monkeypatch.setenv("HOME", str(tmp_path));monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    monkeypatch.setenv("NULLION_MODEL_TOOL_RESULT_MAX_CHARS", "12000")
    chat_store._store = None
    adapter_ids=["google-mail","google-calendar","outlook",*[
        f"catalogue-adapter-{index}-"+"x"*50 for index in range(100)]]
    monkeypatch.setattr(turn_context_policy, "_active_connector_provider_context", lambda: [{
        "provider_id":"example", "display_name":"Example gateway",
        "active_app_ids":adapter_ids,
        "app_inventory_kind":"supported_catalogue",
        "structured_tools":["email_search","calendar_list"]}])
    tools = registry(); reads = []; scopes = []
    # Fake only the external account adapter; routing and persistence stay real.
    def account(inv):
        reads.append(inv.tool_name)
        return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
            "events":[{"id":"event-1","summary":"Project meeting","start":"2026-10-24T14:00:00Z"}]})
    # Registration replaces the external adapter while retaining its metadata.
    spec = tools.get_spec("calendar_list")
    tools.unregister("calendar_list")
    tools.register(spec, account)
    class Provider:
        prematurely_finished = False
        resolution_finished = False
        main_calls = 0
        def create(self, **kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            names = {item["name"] for item in kw.get("tools", [])}
            system = str(kw.get("system") or "")
            if names:
                self.main_calls += 1
            if system.startswith("You are a material-requirements planner"):
                value = {"all_material_requirements_enumerated":True, "material_requirements":[]}
            elif system.startswith("You are a semantic completion reviewer"):
                value = {"disposition":"complete", "all_material_requirements_enumerated":True,
                         "material_requirements":[],"unresolved_requirements":[],"reason":"Source read completed"}
            elif not names:
                value = {"skill_pack_action":"none","confidence":1}
            elif not scopes:
                scopes.append("discovery")
                return {"stop_reason":"tool_use", "content":[{"type":"tool_use","id":"discover",
                    "name":"request_tool_scope","input":{"capabilities":["connector"],
                    "source_user_requested":True,"source_evidence":prompt}}]}
            elif "calendar_list" not in names:
                if not getattr(self,'metadata_route_checked',False):
                    evidence=[block.get('content') for message in kw['messages']
                        for block in (message.get('content') if isinstance(message.get('content'),list) else [])
                        if isinstance(block,dict) and block.get('type')=='tool_result']
                    texts=[text for value in evidence for text in (
                        [value] if isinstance(value,str) else [block.get('text','')
                            for block in value if isinstance(block,dict)])]
                    self.scope_evidence=texts
                    packets=[json.loads(value) for value in texts if value.startswith('{')]
                    compact=[packet.get('output',packet) for packet in packets]
                    assert compact and compact[-1]['result_kind']=='tool_scope_evidence',texts
                    assert compact[-1]['available_sources'][0]['active_app_ids']==adapter_ids,texts
                    assert compact[-1]['source_resolution_required'] and not compact[-1]['source_selection_required']
                    assert 'resolve its exact read tool' in compact[-1]['message'],compact
                    self.metadata_route_checked=True
                if premature_resolution and (premature_resolution == "stuck" or not self.resolution_finished):
                    self.resolution_finished = True
                    return {"stop_reason":"end_turn", "content":[{"type":"text","text":"1. Entry A\n2. Entry B"}]}
                scopes.append("selected")
                arguments = {"capabilities":["connector"],
                    "source_user_requested":True,"source_evidence":prompt,"tool_names":["calendar_list"]}
                if not omit_required: arguments["required_tool_names"] = ["calendar_list"]
                return {"stop_reason":"tool_use", "content":[{"type":"tool_use","id":"select",
                    "name":"request_tool_scope","input":arguments}]}
            elif omit_required and not self.prematurely_finished:
                self.prematurely_finished = True
                return {"stop_reason":"end_turn","content":[{"type":"text","text":"The source is ready."}]}
            elif not reads:
                return {"stop_reason":"tool_use", "content":[{"type":"tool_use","id":"read",
                    "name":"calendar_list","input":{"start":"2026-10-24T00:00:00Z", "end":"2026-10-25T00:00:00Z"}}]}
            else:
                return {"stop_reason":"end_turn","content":[{"type":"text","text":"Project meeting — 14:00 UTC."}]}
            return {"stop_reason":"end_turn","content":[{"type":"text","text":json.dumps(value)}]}
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.store.add_permission_grant(create_permission_grant(approval_id="fixture",
        principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission="tool:calendar_list",
        granted_by="fixture", granted_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("fixture", OPERATOR_PERMISSION_PRINCIPAL,
        BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    runtime.checkpoint()
    model = Provider();runtime.model_client = model
    with TestClient(web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=tools)) as client:
        response = client.post("/api/chat", json={"text":prompt,"conversation_id":"web:resolve"})
        assert response.status_code == 200, response.text
        if premature_resolution == "stuck":
            assert response.json()["text"] == "Source selection did not finish, so I couldn't start that account lookup.", response.json()
            assert not reads and model.main_calls == 4
        else:
            assert "Project meeting" in response.json()["text"], (response.json(),getattr(model,'scope_evidence',[]))
    turns = [row for row in runtime.store.list_conversation_events("web:resolve")
             if row.get("event_type") == "conversation.chat_turn"]
    result = turns[-1]["tool_results"]
    discovery = next(row["output"] for row in result if row["tool_name"] == "request_tool_scope")
    assert discovery["source_resolution_required"] and not discovery["source_selection_required"]
    assert discovery["available_tools"] == []
    if premature_resolution == "stuck":
        assert not reads and scopes == ["discovery"] and model.main_calls == 4
    else:
        assert reads == ["calendar_list"] and scopes == ["discovery", "selected"]


@pytest.mark.parametrize("prompt,quoted_choice,expected_routes,check_unavailable", [
    ("Wgsts latest in my email today", True, ("email_search",), False),
    ("Whst latest in my emails", True, ("email_search",), False),
    ("Whst latest in my emails", True, ("email_search",), "stalled"),
    *[(prompt, quoted, ("email_search",), False)
      for prompt in ("Check my emails", "Revisa mis correos", "私のメールを確認してください")
      for quoted in (False, True)],
    ("Compara mi correo con mi calendario.", True, ("email_search", "calendar_list"), False),
    ("予定表と最近のメールを照合してください。", True, ("email_search", "calendar_list"), "recover"),
    ("Compara el correo reciente con mi calendario.", True, ("email_search", "calendar_list"), "repeat"),
])
def test_context_discovery_turn_keeps_source_routes_without_extra_classifier(
    tmp_path, monkeypatch, prompt, record_property, quoted_choice, expected_routes, check_unavailable,
):
    from datetime import UTC,datetime
    from fastapi.testclient import TestClient
    from nullion import web_app,chat_store,chat_operator
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.approvals import create_permission_grant
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL,BoundaryPolicyRule,BoundaryKind,PolicyMode
    from nullion.tools import ToolResult, register_email_plugin
    from tests.test_account_source_resolution import registry
    import time
    monkeypatch.setenv("HOME",str(tmp_path));monkeypatch.setenv("NULLION_HOME",str(tmp_path/"home"))
    monkeypatch.setenv("NULLION_ENV_FILE",str(tmp_path/"absent.env"))
    monkeypatch.setenv("NULLION_MEMORY_ENABLED","0");monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE","off")
    chat_store._store=None
    reads=[];tools=registry()
    misquoted = prompt == "Whst latest in my emails"
    mistyped_provider = prompt == "Revisa mis correos" and quoted_choice
    if mistyped_provider:
        from types import SimpleNamespace
        from nullion import connections

        active = SimpleNamespace(active=True)
        monkeypatch.setattr(connections, "connection_for_principal",
                            lambda principal, provider: active if provider == "configured-account" else None)
        monkeypatch.setattr(connections, "default_email_connector_provider_id", lambda principal: "configured-account")
        monkeypatch.setattr(connections, "infer_email_plugin_provider", lambda *, principal_id: None)

    def account(query,limit):
        reads.append((query,limit))
        return [{"id":"fixture-1","subject":"Project update","from":"team@example.com","snippet":"No action required"}]
    register_email_plugin(tools,email_searcher=account)
    calendar_reads = []
    def calendar(invocation):
        calendar_reads.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"events": []})
    calendar_spec = tools.get_spec("calendar_list")
    tools.unregister("calendar_list")
    tools.register(calendar_spec, calendar)
    from nullion import turn_context_policy
    monkeypatch.setattr(turn_context_policy,"_active_connector_provider_context",lambda:[{
        "provider_id":"fixture","display_name":"Fixture account gateway",
        "active_app_ids":["google-mail", "google-calendar"],"structured_tools":["email_search", "calendar_list"]}])
    class Provider:
        reasoning_effort = "medium"
        phase="setup"
        ordinary_calls=0
        source_checks=0
        attempted_source_choice=False
        attempted_unavailable_provider=False
        choice_prompt="先に情報源を選びます。"
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            names={x["name"] for x in kw.get("tools",[])}
            system=str(kw.get("system") or "")
            if names == {"resolve_account_source_choice"}:
                assert quoted_choice
                assert kw["max_tokens"] == 3072
                self.source_checks += 1
                if check_unavailable and self.phase != "choice":
                    return {"stop_reason":"max_tokens","content":[],
                            "completion":{"status":"incomplete","reason":"max_output_tokens"}}
                return {"stop_reason":"tool_use","content":[{"type":"tool_use","id":"verify-source",
                    "name":"resolve_account_source_choice","input":{"selected_read_tools":[] if self.phase == "choice" else list(expected_routes)}}]}
            if system.startswith("You are a material-requirements planner"):
                value={"all_material_requirements_enumerated":True,"material_requirements":[]}
            elif system.startswith("You are a semantic completion reviewer"):
                value={"disposition":"complete","all_material_requirements_enumerated":True,
                    "material_requirements":[],"unresolved_requirements":[],"reason":"Source read completed"}
            elif self.phase=="plain":
                self.ordinary_calls+=1
                if self.ordinary_calls>1:
                    time.sleep(3);raise AssertionError("Extra classifier entered plain chat")
                return {"stop_reason":"end_turn","content":[{"type":"text","text":"56"}]}
            elif not names:
                value={"skill_pack_action":"none","confidence":1,"disposition":"independent"}
            elif self.phase=="setup":
                return {"stop_reason":"end_turn","content":[{"type":"text","text":"Understood."}]}
            elif self.phase=="choice":
                return {"stop_reason":"tool_use","content":[
                    {"type":"tool_use","id":"unexpected-read","name":"email_search","input":{"query":"","limit":1}},
                    {"type":"tool_use","id":"ask-first","name":"request_tool_scope","input":{"capabilities":["connector"],
                        "source_choice_requested":True,"source_choice_evidence":self.choice_prompt}}]}
            elif not set(expected_routes).issubset(names):
                context=json.dumps(kw.get("messages",[]),ensure_ascii=False)
                if "Compact registered capability index" not in context:
                    return {"stop_reason":"end_turn","content":[{"type":"text","text":"1. Configured mailbox\n2. Another mailbox"}]}
                assert 'account_read_routes' in context and "email_search" in context
                if not self.attempted_source_choice or check_unavailable == "repeat":
                    self.attempted_source_choice=True
                    if prompt == "Wgsts latest in my email today":
                        return {"stop_reason":"tool_use","content":[{"type":"tool_use","id":"missing",
                            "name":"request_tool_scope","input":{"capabilities":["connector"],
                                "tool_names":["email_search"],"source_user_requested":True,
                                "excluded_artifact_extensions":[".pdf", ".csv"],"source_evidence":""}}]}
                    if misquoted:
                        return {"stop_reason":"tool_use","content":[{"type":"tool_use","id":"typo",
                            "name":"request_tool_scope","input":{"capabilities":["connector"],
                                "tool_names":["email_search"],"source_user_requested":True,
                                "source_evidence":"What's latest in my emails"}}]}
                    return {"stop_reason":"tool_use","content":[{"type":"tool_use","id":"bad-choice",
                        "name":"request_tool_scope","input":{"capabilities":["connector"],
                            "source_user_requested":False,"source_choice_requested":True,
                            "required_outcomes":[{"id":"unaccepted_choice","kind":"fact","description":"Unaccepted source proposal","required":True}],
                            **({"source_choice_evidence":prompt} if quoted_choice else {})}}]}
                if check_unavailable == "stalled":
                    return {"stop_reason":"end_turn","content":[{"type":"text","text":"I am checking your emails now."}]}
                assert not quoted_choice or check_unavailable, "Verified source scope required an extra model round"
                expected_recovery = ("source_choice_check_unavailable" if check_unavailable
                                     else "source_choice_evidence_required")
                assert expected_recovery in context
                return {"stop_reason":"tool_use","content":[{"type":"tool_use","id":"scope",
                    "name":"request_tool_scope","input":{"capabilities":["connector"],
                        "tool_names":list(expected_routes),"required_tool_names":list(expected_routes),
                        "source_user_requested":True,"source_evidence":prompt}}]}
            elif not reads:
                arguments = {"query": "newer_than:7d", "limit": 5}
                if mistyped_provider:
                    if self.attempted_unavailable_provider:
                        assert "The selected email provider is unavailable" in json.dumps(kw["messages"])
                        arguments["provider_id"] = "configured-account"
                    else:
                        self.attempted_unavailable_provider = True
                        arguments["provider_id"] = "nonexistent-source"
                return {"stop_reason":"tool_use","content":[{"type":"tool_use","id":"read",
                    "name":"email_search","input":arguments}]}
            elif "calendar_list" in expected_routes and not calendar_reads:
                return {"stop_reason":"tool_use","content":[{"type":"tool_use","id":"calendar-read",
                    "name":"calendar_list","input":{
                        "start":"2026-10-24T00:00:00Z","end":"2026-10-25T00:00:00Z"}}]}
            else:
                return {"stop_reason":"end_turn","content":[{"type":"text","text":"Project update: no action required."}]}
            return {"stop_reason":"end_turn","content":[{"type":"text","text":json.dumps(value)}]}
    runtime=bootstrap_persistent_runtime(tmp_path/"runtime.db");model=Provider();runtime.model_client=model
    for name in expected_routes:
        runtime.store.add_permission_grant(create_permission_grant(approval_id=f"fixture-{name}",
            principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission=f"tool:{name}",
            granted_by="fixture", granted_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("fixture",OPERATOR_PERMISSION_PRINCIPAL,
        BoundaryKind.ACCOUNT_ACCESS,PolicyMode.ALLOW,"*","fixture",datetime.now(UTC)))
    runtime.checkpoint()
    with TestClient(web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=model),registry=tools)) as client:
        setup=client.post("/api/chat",json={"text":"Remember that we discussed account security; no account lookup now.","conversation_id":"web:source-context"})
        assert setup.status_code==200
        model.phase="account"
        response=client.post("/api/chat",json={"text":prompt,"conversation_id":"web:source-context"})
        events=[e for e in runtime.store.list_conversation_events("web:source-context") if e.get("event_type")=="conversation.chat_turn"]
        results=events[-1]["tool_results"]
        if check_unavailable == "stalled":
            assert "This lookup didn’t run" in response.json()["text"]
            assert events[-1]["response_fulfilled"] is False
            assert model.source_checks == 1 and not reads and not calendar_reads
            return
        if check_unavailable == "repeat":
            assert response.status_code == 200 and "source check couldn't complete" in response.json()["text"]
            assert events[-1]["response_fulfilled"] is False and "1." not in response.json()["text"]
            assert model.source_checks == 1 and not reads and not calendar_reads
            assert [r["output"]["reason"] for r in results if r["tool_name"] == "request_tool_scope"] == [
                "source_choice_check_unavailable", "source_choice_check_unavailable"]
            return
        assert response.status_code==200 and "Project update" in response.json()["text"], (
            response.text, [(r["tool_name"], r["status"], r.get("error")) for r in results])
        scoped_results = [r for r in results if r["tool_name"] == "request_tool_scope"]
        if quoted_choice and not check_unavailable:
            assert len(scoped_results) == 1
            recovered_scope = scoped_results[0]
            assert recovered_scope["status"] == "completed"
            assert recovered_scope["output"]["recovered_source_choice"] is True
            assert set(recovered_scope["output"]["selected_tool_names"]) == set(expected_routes)
            assert set(recovered_scope["output"]["required_tool_names"]) == set(expected_routes)
        else:
            expected_recovery = ("source_choice_check_unavailable" if check_unavailable
                                 else "source_choice_evidence_required")
            assert any(r["status"] == "failed" and r["output"]["reason"] == expected_recovery
                       for r in scoped_results)
        assert not any("unaccepted_choice" in json.dumps(r.get("output", {}).get("request_outcomes", {}))
                       for r in results)
        assert len(reads)==1 and any(r["tool_name"]=="email_search" and r["status"]=="completed" for r in results)
        assert {r["tool_name"] for r in results if r["tool_name"] != "request_tool_scope"
                and r["status"] == "completed"} == set(expected_routes)
        assert len(calendar_reads) == int("calendar_list" in expected_routes)
        if mistyped_provider:
            rejected = [row for row in results if row["tool_name"] == "email_search" and row["status"] == "failed"]
            assert len(rejected) == 1 and rejected[0]["output"]["executed"] is False
            assert rejected[0]["output"]["recovery"]["argument_constraints"] == {
                "provider_id": {"const": "configured-account"},
            }
            assert not response.json().get("approval_id")
        # Simulate the previously expensive full inventory. Ordinary requests
        # must retain metadata awareness while never invoking this dependency.
        full_calls=[]
        def slow_full(*args,**kwargs):
            full_calls.append(True);time.sleep(3);return "unnecessary full inventory"
        monkeypatch.setattr(chat_operator,"_chat_capability_inventory_prompt",slow_full)
        elapsed=[];model.phase="plain"
        for index,text in enumerate(["7 × 8 の答えだけ。","Solo 7 × 8.","Calcule 7 × 8."]):
            model.ordinary_calls=0;started=time.monotonic()
            r=client.post("/api/chat",json={"text":text,"conversation_id":"web:compact-plain-"+str(index)})
            elapsed.append(time.monotonic()-started)
            assert r.status_code==200 and r.json()["text"]=="56" and model.ordinary_calls==1,r.text
        record_property("plain_elapsed_seconds",json.dumps(elapsed))
        record_property("plain_average_seconds",sum(elapsed)/len(elapsed))
        record_property("plain_p95_upper_bound_seconds",max(elapsed))
        assert not full_calls and sum(elapsed)/len(elapsed)<1.5 and max(elapsed)<2.5,elapsed
        assert len(reads)==1

        if quoted_choice:
            model.phase="choice"
            choice=client.post("/api/chat",json={"text":model.choice_prompt,"conversation_id":"web:ask-first"})
            assert choice.status_code==200
            assert "1." in choice.json()["text"] and "2." in choice.json()["text"],choice.text
            turns=[e for e in runtime.store.list_conversation_events("web:ask-first") if e.get("event_type")=="conversation.chat_turn"]
            assert [(r["tool_name"], r["status"]) for r in turns[-1]["tool_results"]]==[("request_tool_scope","completed")]
            assert len(reads)==1
