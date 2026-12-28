from copy import deepcopy

import pytest
from hypothesis import given, strategies as st

from nullion import turn_context_policy as policy
from nullion.chat_operator import _preserve_progress_in_scope_clarification


@given(names=st.sets(st.sampled_from(["calendar_list", "email_search", "pdf_create",
       "terminal_exec", "file_search", "file_write", "weather_forecast"])), extra=st.booleans())
def test_compact_selection_preserves_registered_names_and_required_fields(names, extra):
    schema = deepcopy(policy._SCOPE_REQUEST_TOOL_SPEC.input_schema)
    schema["properties"]["tool_names"]["items"] = {"enum": sorted(names)}
    if extra:
        schema["required"] = ["capabilities", "unknown"]
    tool = {"input_schema": schema, "name": "request_tool_scope"}
    before = deepcopy(tool)
    result = policy.compact_initial_scope(tool)
    assert tool == before
    if not names or extra:
        assert result is None
        return
    projected = result["input_schema"]
    assert set(projected["required"]) <= projected["properties"].keys()
    assert set(projected["properties"]["tool_names"]["items"]["enum"]) == names
    assert {"tool_names", "artifact_extensions"} <= set(projected["required"])
    assert all(schema["properties"][k] == v for k, v in projected["properties"].items()
               if k not in {"artifact_extensions", "source_user_requested", "source_evidence", "direct_read_complete_request"})
    assert "direct_read_complete_request" in projected["properties"]
    assert ({"source_evidence", "source_user_requested", "direct_read_complete_request"} <= set(projected["required"])) == bool(
        names & {"email_search", "calendar_list"})
    from nullion.agent_turn.prepare import _inbox_scope_guidance
    assert bool(_inbox_scope_guidance(result)) == ("email_search" in names)
    assert bool(_inbox_scope_guidance(tool)) == ("email_search" in names)
    assert "required_outcomes" in projected["properties"]
    assert ("inline_source_table" in projected["properties"]) == ("calendar_list" in names)


@given(families=st.sets(st.sampled_from(["local_files", "web", "local_shell", "conversation_history"])),
       selected=st.sets(st.sampled_from(["memory_search", "chat_history_search"])), expand=st.booleans())
def test_history_is_available_by_selection_and_without_expansion(families, selected, expand):
    from nullion.agent_turn.prepare import _focused_local_tools

    history = {"memory_search", "chat_history_search"}
    names = history | {"file_search"} | ({"request_tool_scope"} if expand else set())
    tools = [{"name": name} for name in names]
    result = _focused_local_tools(tools, {"capabilities": list(families), "selected_tool_names": list(selected)})
    expected = set(names)
    if expand and families & {"local_files", "local_shell"} and "conversation_history" not in families:
        expected -= history - selected
    assert {t["name"] for t in result} == expected


@given(verified=st.sampled_from([True, False, None]), requested=st.booleans(),
       choice=st.sampled_from([True, False, None]), selected=st.booleans(), available=st.booleans())
def test_inbox_advice_needs_selected_verified_available_search(verified, requested, choice, selected, available):
    from nullion.agent_turn.prepare import _account_read_ready

    scope = {"source_evidence_verified": verified, "connector_source_user_requested": requested,
             "source_selection_required": choice, "selected_tool_names": ["email_search", "email_read"] if selected else None}
    tools = [{"name": "email_search"}] if available else []
    assert _account_read_ready(scope, tools) == bool(verified and requested and choice is False and selected and available)


@given(description=st.text(max_size=60), field=st.sampled_from(["string","number",None]))
def test_scoped_query_hint_preserves_registered_schema(description, field):
    from nullion.agent_turn.prepare import _mail_query_definition
    tool = {"input_schema":{"properties":{"query":{"type":field, "description":description}},
                            "required":["query"]}}
    before = deepcopy(tool)
    result = _mail_query_definition(tool, None)
    assert before == tool
    if field == "string":
        assert result["input_schema"]["properties"]["query"]["description"].startswith(description.strip())
        result["input_schema"]["properties"]["query"]["description"] = description
    assert result == before


@given(day=st.dates(), zone=st.sampled_from(["UTC", "America/New_York", "Asia/Tokyo", "Invalid/Zone"]))
def test_mail_clock_uses_local_day_boundary_or_omits_hint(day, zone):
    from datetime import datetime, timedelta, date
    from zoneinfo import ZoneInfo
    from nullion.agent_turn.prepare import _mail_day_context
    assert _mail_day_context({}) == _mail_day_context(None) == ""
    result = _mail_day_context({"accepted_local_date":day.isoformat(), "timezone":zone})
    if zone == "Invalid/Zone" or day == date.max:
        assert not result
        return
    for d in (day, day + timedelta(days=1)):
        instant = datetime(d.year, d.month, d.day, tzinfo=ZoneInfo(zone))
        assert str(int(instant.timestamp())) in result


@given(route=st.sampled_from(["email_search", "calendar_list", "email_read", "email_attachment_read"]), extra=st.sampled_from([None, "chat_history_search", "file_write"]),
       expansion=st.booleans(), artifact=st.booleans())
def test_first_account_projection_keeps_expansion_and_mixed_requests(route, extra, expansion, artifact):
    from nullion.agent_turn.prepare import _focus_initial_account_read
    schema = deepcopy(policy._SCOPE_REQUEST_TOOL_SPEC.input_schema)
    schema["properties"]["tool_names"]["items"] = {"enum": ["email_search", "calendar_list"]}
    tools = [{"name": n} for n in ("email_search", "PresentUserChoices", "chat_history_search", "calendar_list", "email_read", "email_attachment_read")]
    if expansion:
        tools.append({"name":"request_tool_scope","input_schema":schema})
    scope = {"capabilities":["connector"],"selected_tool_names":[route],
             "required_tool_names":[route],"explicit_tool_names":[extra] if extra else [],
             "artifact_extensions":[".pdf"] if artifact else []}
    before = deepcopy(tools)
    assert _focus_initial_account_read({**scope, "source_resolution_required":True}, tools) == tools
    result = _focus_initial_account_read(scope, tools)
    assert tools == before
    if extra or not expansion or artifact or route in {"email_read","email_attachment_read"}:
        assert result == tools
    else:
        assert {t["name"] for t in result} == {route, "PresentUserChoices", "request_tool_scope"}


@given(link=st.sampled_from(["scope", "other", None]), failed=st.booleans(), extra=st.booleans())
def test_mail_scope_projection_only_matches_current_tool_pair(link, failed, extra):
    from nullion.agent_turn.prepare import _account_scope_receipt
    messages = [{"role":"assistant","content":[{"type":"tool_use","name":"request_tool_scope","id":"scope"}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":link,"is_error":failed,
                                             "content":"original"}] + [{}] * extra}]
    before = deepcopy(messages)
    scope = {"available_sources":[{"provider_id":"mail", "active_app_ids":["catalogue"]}],
             "connector_source_evidence":"メールを確認して"}
    projected = _account_scope_receipt(messages, scope)
    assert messages == before
    if link == "scope" and not failed and not extra:
        assert "メールを確認して" in str(projected) and "catalogue" not in str(projected)
        assert "No account read ran" in str(projected)
    else:
        assert projected == messages


@given(route=st.sampled_from(["calendar_list","email_search","email_send"]), verified=st.booleans(),
       message=st.sampled_from(["予定を確認して", "¿Qué llegó hoy?", "My inbox"]))
def test_duplicated_capability_requires_a_verified_read(route, verified, message):
    from pytest import MonkeyPatch
    from dataclasses import replace
    from tests.test_account_source_resolution import registry
    from nullion.tools import ToolInvocation
    with MonkeyPatch.context() as mp:
        mp.setattr(policy,"_active_connector_provider_context",lambda:[{
            "provider_id":"fixture","active_app_ids":["google-mail","google-calendar"],
            "structured_tools":["calendar_list","email_search","email_send"]}])
        evidence = replace(policy.build_turn_tool_evidence(user_message=message, conversation_result=None),
                           submitted_user_message=message)
        scoped = policy.ScopedTurnToolRegistry(registry(), evidence=evidence)
        args = {"capabilities":[route],"tool_names":[route],"source_user_requested":True,
                "source_evidence":message if verified else "absent"}
        r,_ = scoped.apply_scope_request(ToolInvocation("s","request_tool_scope","web:1",args))
        assert args["capabilities"] == [route]
        assert ("connector" in r.output.get("capabilities",[])) == (verified and route != "email_send")


@given(zone=st.sampled_from(["America/New_York", "Europe/Berlin", "UTC","bad/zone"]),
       other=st.sampled_from([None, "invalid", "2026-12-19T21:00:00", "2026-12-19T22:00:00+00:00"]))
def test_mail_preview_dates_preserve_headers_and_separate_undated_rows(zone, other):
    from nullion.agent_turn.context import _local_mail_preview_dates
    source = {"results":[{"date":"Sun, 20 Dec 2026 04:06:36 +0000"}, {"date":other}, {"id":"third"}]}
    before = deepcopy(source)
    result = _local_mail_preview_dates(source, {"timezone":zone})
    assert source == before
    if zone == "bad/zone":
        assert result is source
        return
    day = "2026-12-19" if zone == "America/New_York" else "2026-12-20"
    assert result["results"][0]["sent_at_local"].startswith(day)
    assert result["dated_previews"]["rows_without_known_date"] == (1 if other and "+" in other else 2)


@given(tool=st.sampled_from(["calendar_list","email_search","file_read","web_search","browser_read_pages",
                            "request_tool_scope","chat_history_search","code_mode","unknown_extension"]),
       done=st.booleans(), artifact=st.booleans(), approval=st.booleans())
def test_scope_clarification_cannot_erase_completed_work(tool, done, artifact, approval):
    from types import SimpleNamespace
    failed = {"tool_name":tool,"status":"failed"}
    result = SimpleNamespace(tool_results=[failed, {"tool_name":tool,"status":"completed" if done else "failed"}],
                             artifacts=["a"] if artifact else [], suspended_for_approval=approval)
    expected = done and tool not in {"request_tool_scope","chat_history_search","code_mode"}
    assert _preserve_progress_in_scope_clarification(result) == (expected or artifact or approval)
    if tool == "code_mode" and done:
        result.tool_results[-1].update(invocation_id="outer", response_requirements={
            "_native_completed_reads":{"version":1,"invocation_id":"outer","parent_tool":"code_mode",
                                      "tool_names":["calendar_list"]}})
        assert _preserve_progress_in_scope_clarification(result)


@given(names=st.lists(st.sampled_from(["file_read","web_search","calendar_list","email_search"]), min_size=1,max_size=6))
def test_direct_recovery_keeps_receipts_and_latest_answer(names):
    from types import SimpleNamespace
    from nullion.chat_operator import _merge_initial_context_preserving_retry_text
    from nullion.tools import ToolResult
    rows = [ToolResult(str(n), name, "completed", {}) for n,name in enumerate(names)]
    first = SimpleNamespace(tool_results=rows, artifacts=["report.pdf"], final_text="前")
    retry = SimpleNamespace(tool_results=[rows[-1],ToolResult("last","web_search","completed",{})],
                            artifacts=[],final_text="後")
    merged = _merge_initial_context_preserving_retry_text(initial_result=first,retry_result=retry)
    assert merged.final_text == "後" and merged.artifacts == ["report.pdf"]
    assert merged.tool_results == rows + [retry.tool_results[-1]]


@given(st.sets(st.sampled_from(["calendar_create", "email_send", "calendar_list", "file_read"])),
       st.sampled_from([".pdf", ".csv", ".png"]), st.booleans(), st.booleans())
def test_action_guidance_tracks_permissions_and_available_formats(names, extension, readonly, visible):
    from types import SimpleNamespace
    from nullion.agent_turn.prepare import _artifact_execution_guidance, _write_scope_guidance

    tool = {"input_schema": {"properties": {"tool_names": {"items": {"enum": sorted(names)}}}}}
    guidance = _write_scope_guidance(tool)
    assert bool(guidance) == bool(names & {"calendar_create", "email_send"})
    for name in ("calendar_create", "email_send"):
        assert (name in guidance) == (name in names)
    assert not _write_scope_guidance({})
    registry = SimpleNamespace(artifact_production_tools=lambda extensions: ["creator"] if extension in extensions else [])
    scope = {"capabilities": ["local_files"], "artifact_extensions": [extension], "read_only_source_delivery": readonly}
    tools = [{"name": "creator"}] if visible else []
    assert bool(_artifact_execution_guidance(registry, scope, tools)) == (visible and not readonly)
    assert not _artifact_execution_guidance(registry, {**scope, "source_artifact_delivery_requested": True}, tools)
    assert not _artifact_execution_guidance(registry, {}, tools)
    mixed = {**scope, "capabilities": ["local_files", "web"]}
    assert bool(_artifact_execution_guidance(registry, mixed, tools)) == (visible and not readonly)
    program = {"name": "code_mode", "input_schema": {"properties": {
        "tool_names": {"items": {"enum": ["creator"] if visible else []}}}}}
    assert bool(_artifact_execution_guidance(registry, scope, [program])) == (visible and not readonly)


@given(st.sampled_from(["calendar_create", "calendar_update", "email_send", "calendar_list"]),
       st.booleans(), st.booleans(), st.booleans())
def test_action_guidance_needs_visible_required_write(name, visible, verified, unresolved):
    from nullion.agent_turn.prepare import _account_action_guidance

    scope = {"required_tool_names": [name], "source_evidence_verified": verified,
             "source_selection_required": unresolved}
    tools = [{"name": name}] if visible else []
    assert bool(_account_action_guidance(scope, tools)) == (
        name != "calendar_list" and verified and visible and not unresolved)
    assert not _account_action_guidance({**scope, "required_tool_names": []}, tools)


@given(st.sampled_from(["calendar_create", "search_xyz", "local_record", "browser_read_pages"]),
       st.sampled_from(["failed", "completed", "approval_required", None]),
       st.booleans(), st.booleans())
def test_delivery_retry_offer_is_temporary_and_keeps_dependencies(name, status, producer, expand):
    from types import SimpleNamespace
    from nullion.agent_turn.recovery import _delivery_retry_offer
    from nullion.tools import ToolResult

    required = "attachment:.abc" if producer else "tool:" + name
    spec = SimpleNamespace(name=name, side_effect_class="write", produced_artifact_extensions=(".abc",),
                           observation_setup_tools=("setup",), continuation_tools=("next",))
    registry = SimpleNamespace(get_spec=lambda key: spec, list_specs=lambda: [spec])
    results = [ToolResult("1", name, status, {})] if status else []
    focus = {"iterations": 2, "delivery_retry_focus": (2, (required,))}
    tools = [{"name": key} for key in ["other", "next", "setup", name, "PresentUserChoices"]]
    if expand:
        tools.append({"name": "request_tool_scope"})
    original = deepcopy(tools)
    view = _delivery_retry_offer(focus, results, registry, tools)
    if status:
        assert view == original
    else:
        assert view[0]["name"] == name
        assert {t["name"] for t in view} == {t["name"] for t in original}
        assert "Pending execution" in view[0]["description"]
    assert tools == original
    assert _delivery_retry_offer({}, results, registry, tools) is tools
    assert _delivery_retry_offer({**focus, "iterations": 3}, results, registry, tools) is tools


@given(ext=st.sampled_from([".xlsx", ".docx", ".abc"]), failed_path=st.booleans(),
       mode=st.sampled_from(["new", "inline", "empty", "unknown", "timeout", "named", "other",
                            "scheduled", "existing", "no_page", "retry", "media", "incomplete", "absent"]))
def test_local_scope_after_browser_respects_existing_decisions(ext, failed_path, mode):
    from types import SimpleNamespace
    from nullion.agent_turn.execution import _recover_local_output_scope
    from nullion.tools import ToolResult

    calls = []
    def create(**options):
        calls.append(options)
        if mode == "timeout":
            raise TimeoutError()
        return {"completion": {"status": "incomplete" if mode == "incomplete" else "completed"},
                "content": [{"type": "tool_use", "name": "select_attachment_format", "input": {
            **({} if mode == "absent" else {"output_kind": "inline" if mode == "inline" else "attachment"}),
            "extension": None if mode == "empty" else ext[1:].upper()}}]}

    page = ToolResult("source", "browser_read_pages", "completed", {"documents": [{"text": "PRIVATE_BODY"}]})
    results = [] if mode == "no_page" else [page]
    if failed_path:
        results.append(ToolResult("lookup", "file_read", "failed", {}))
    registry = SimpleNamespace(artifact_production_tools=lambda exts: () if mode == "unknown" else ("creator",))
    batch = SimpleNamespace(registry=registry, results=results, state={
        "user_message": "資料", "orchestrator": SimpleNamespace(model_client=SimpleNamespace(create=create)),
        "is_request_recovery": mode == "retry"})
    args = {"capabilities": ["web" if mode == "other" else "local_files"], "artifact_extensions": []}
    if mode == "named":
        args["tool_names"] = ["file_read"]
    if mode == "media":
        args["required_embedded_media_extensions"] = [ext]
    before = deepcopy(args)
    actual = _recover_local_output_scope(batch, {"scheduled_task_run": mode == "scheduled",
        "requested_artifact_extensions": [ext] if mode == "existing" else []}, args)
    assert len(calls) == int(mode in {"new", "inline", "empty", "unknown", "timeout", "absent", "incomplete"})
    assert "PRIVATE_BODY" not in str(calls)
    assert args == before
    assert actual == ({**before, "artifact_extensions": [ext]} if mode == "new" else before)


@given(mode=st.sampled_from(["ready", "inline", "explicit", "other", "multi", "failed",
                            "no_text", "no_documents", "timeout", "scope_failure", "scope_error", "planned"]))
def test_direct_page_output_preserves_context_and_only_adds_confirmed_scope(mode):
    from types import SimpleNamespace
    from nullion.agent_turn.execution import _plan_supplied_page_output
    from nullion.tools import ToolInvocation, ToolResult

    plans, scopes, paired = [], [], []
    def create(**options):
        plans.append(options)
        if mode == "timeout":
            raise TimeoutError()
        return {"content": [{"type": "tool_use", "name": "select_attachment_format", "input": {
            "output_kind": "inline" if mode == "inline" else "attachment", "extension": ".abc"}}]}

    def apply(scope):
        scopes.append(scope)
        if mode == "scope_error":
            raise TimeoutError()
        return SimpleNamespace(invocation_id=scope.invocation_id, status="failed" if mode == "scope_failure" else "completed"), registry

    context = {"conversation_id": "c", "requested_artifact_extensions": [".xyz"] if mode == "planned" else []}
    page = ToolInvocation("read", "browser_read_pages", "user", {}, capsule_id="cap",
                          flow_context={**context, "_supplied_page_content": mode != "explicit"})
    result = ToolResult("read", page.tool_name, "failed" if mode == "failed" else "completed", {
        "documents": [] if mode == "no_documents" else [
            {"text": "" if mode == "no_text" else "公開", "atomic_text_capture": True}]})
    call = SimpleNamespace(name="other" if mode == "other" else page.tool_name, result=result,
                           invocation=page, source_note=None, preparation_receipt=None)
    registry = SimpleNamespace(artifact_production_tools=lambda exts: ("writer",), apply_scope_request=apply)
    batch = SimpleNamespace(calls=[call] * (2 if mode == "multi" else 1), results=[result],
        state={"user_message": "資料", "orchestrator": SimpleNamespace(model_client=SimpleNamespace(create=create))},
        principal_id="user", registry=registry, artifacts=[], recovery_scopes=[],
        recovered_scope=lambda c, pair: paired.append((c, pair)))
    assert _plan_supplied_page_output(batch, call) == (mode == "ready")
    assert bool(paired) == (mode == "ready")
    assert not batch.recovery_scopes
    if paired:
        assert paired[0][1][2] == "page-output-plan:" + scopes[0].invocation_id
    assert len(plans) == int(mode in {"ready", "timeout", "inline", "scope_failure", "scope_error"})
    assert len(scopes) == int(mode in {"ready", "scope_failure", "scope_error"})
    if scopes:
        assert scopes[0].flow_context == context
        assert scopes[0].capsule_id == "cap"
        assert scopes[0].arguments["artifact_extensions"] == [".abc"]


@given(mode=st.sampled_from(["matched", "stale", "failed", "session", "unavailable", "missing", "scheduled", "edit_only"]),
       ext=st.sampled_from([".abc", ".docx", ".xlsx"]))
def test_page_writer_offer_is_bound_to_scope_invocation(mode, ext):
    import pytest
    from nullion.code_mode import offer_code_mode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    for name in ("writer", "other"):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
            produced_artifact_extensions=(ext if name == "writer" else ".xyz",),
            code_mode_allowed=True), lambda i: None)
    registry.artifact_production_tools = lambda extensions: ("writer",) if ext in extensions else ()
    result = ToolResult("id", "request_tool_scope", "failed" if mode == "failed" else "completed",
                        {"selected_tool_names": [], "artifact_extensions": [] if mode == "missing" else [ext]})
    state = {"tool_recovery_scopes_attempted": ["page-output-plan:" + ("old" if mode == "stale" else "id")],
             "tool_results": [result], "code_mode_session_id": "s" if mode == "session" else None,
             "tool_flow_context": {"scheduled_task_run": mode == "scheduled"},
             "code_mode_unavailable_tools": ["writer"] if mode == "unavailable" else []}
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("NULLION_CODE_MODE", "on")
        writer = {"name": "writer", "input_schema": {"required": ["input_path"] if mode == "edit_only" else []}}
        offered = offer_code_mode([{"name": "other"}, writer], registry, state=state)
    assert ("inside the file content" in offered[0]["description"]) == (mode == "matched")
    assert [d["name"] for d in offered] == (["writer", "code_mode"] if mode == "matched" else ["code_mode"])


@given(mode=st.sampled_from(["new", "original", "capture", "existing", "history", "unknown", "incomplete",
                            "timeout", "no_url", "embedded", "scheduled", "failed", "declared", "mixed", "editor", "named"]),
       ext=st.sampled_from([".xlsx", ".pdf", ".abc"]))
def test_conflicting_page_plan_uses_only_confirmed_registered_writer(mode, ext):
    from types import SimpleNamespace
    import pytest
    from nullion.turn_context_policy import TurnToolScopeDecision, TurnToolEvidence, _resolve_required_source_delivery
    from nullion.tools import ToolRegistry, ToolSpec, ToolSideEffectClass, ToolRiskLevel, ToolResult
    from nullion.code_mode import offer_code_mode

    reg = ToolRegistry()
    for name, extensions in [("writer", (ext,)), ("visual", (".png",)), ("browser_read_pages", ())]:
        reg.register(ToolSpec(name, name, ToolRiskLevel.LOW,
            ToolSideEffectClass.WRITE if extensions else ToolSideEffectClass.READ, False, 5,
            code_mode_allowed=True, produced_artifact_extensions=extensions,
            source_artifact_only=name == "visual" and mode == "capture"), lambda i: None)
    reg.register(ToolSpec("editor", "editor", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        produced_artifact_extensions=(ext,), input_schema={"required": ["input_path"]}), lambda i: None)
    names = ("browser_read_pages", "writer" if mode == "existing" else "visual")
    if mode == "mixed":
        names += ("editor",)
    decision = TurnToolScopeDecision(valid=True, requested_outcome="generated_media", requested_tool_names=names, required_tool_names=names,
        requested_artifact_extensions=(ext,), source_artifact_delivery_requested=mode != "declared",
        required_embedded_media_extensions=(".png",) if mode == "embedded" else (),
        scheduler_action="run" if mode == "scheduled" else "none", source_artifact_request_evidence="資料")
    evidence = TurnToolEvidence(submitted_user_message="資料", current_user_message="資料",
        existing_named_artifact_paths=("existing",) if mode == "named" else (),
        context_linked=mode == "history", has_url_target=mode != "no_url")
    calls = []
    def create(**kwargs):
        calls.append(kwargs)
        if mode == "timeout":
            raise TimeoutError()
        return {"completion": {"status": "incomplete" if mode == "incomplete" else "completed"},
                "content": [{"type": "tool_use", "name": "select_output_writer", "input": {
                    "writer": {"original": None, "unknown": "other", "editor": "editor"}.get(mode, "writer")}}]}

    fixed = _resolve_required_source_delivery(decision, evidence=evidence, registry=reg,
                                               model_client=SimpleNamespace(create=create))
    assert len(calls) == int(mode in {"new", "original", "unknown", "timeout", "incomplete", "failed", "editor"})
    if mode not in {"new", "failed"}:
        assert fixed == decision
        return
    assert fixed.required_tool_names == ("browser_read_pages", "writer")
    assert not fixed.source_artifact_delivery_requested
    reg.turn_tool_scope_decision = fixed
    result = ToolResult("page-id", "browser_read_pages", "failed" if mode == "failed" else "completed", {})
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("NULLION_CODE_MODE", "on")
        offered = offer_code_mode([{"name": "visual"}, {"name": "writer"}], reg, state={"tool_results": [result]})
    assert ("inside the file content" in offered[0]["description"]) == (mode == "new")
    assert [d["name"] for d in offered] == (["writer", "code_mode"] if mode == "new" else ["code_mode"])


def test_first_menu_keeps_learned_browser_skills():
    from nullion import turn_context_policy as policy

    skill = {"type": "string", "enum": ["skill-1"], "description": "Learned skills"}
    schema = {"properties": {
        "capabilities": {"type": "array"}, "artifact_extensions": {"type": "array"},
        "tool_names": {"type": "array", "items": {"enum": ["browser_click_element"]}},
        "learned_skill_id": skill,
    }}
    offered = policy.compact_initial_scope({"name": "request_tool_scope", "input_schema": schema})
    assert offered["input_schema"]["properties"]["learned_skill_id"] == skill


@pytest.mark.parametrize("worker", [False, True])
def test_the_first_plan_can_choose_to_operate_a_site_only_when_that_is_possible(worker):
    names = ["browser_read_pages", *(["browser_run_task"] if worker else [])]
    values = {"type": "array", "items": {"type": "string", "enum": names}}
    offered = policy.compact_initial_scope({"name": "request_tool_scope", "input_schema": {"type": "object", "properties": {
        "capabilities": {"type": "array"}, "tool_names": values, "required_tool_names": values,
        "artifact_extensions": {"type": "array"}, "initial_public_search": {"type": "array"},
        "initial_public_pages": {"type": "array"}, "required_outcomes": {"type": "array"}}}})
    assert ("browser_run_task" in offered["description"]) is worker


@pytest.mark.parametrize("kinds", [["fact"], ["fact", "fact"], ["fact", "source_link"]])
@pytest.mark.parametrize("worker", [False, True])
def test_a_plain_question_keeps_its_planned_search_beside_every_reader(kinds, worker):
    from nullion.tools import ToolInvocation
    from tests.test_turn_context_policy_tool_scope import _registry, _spec

    registry = _registry()
    for name in ("browser_read_pages", "browser_run_task"):
        registry.register(_spec(name, ("web",)), lambda _: None)
    scoped = policy.ScopedTurnToolRegistry(
        registry, evidence=policy.build_turn_tool_evidence(user_message="何が決まりましたか", conversation_result=None),
        tool_scope_decision=policy.TurnToolScopeDecision(valid=True))
    tools = ["browser_read_pages", *(["browser_run_task"] if worker else [])]
    result, _ = scoped.apply_scope_request(ToolInvocation("s", "request_tool_scope", "u", {
        "capabilities": ["web"], "tool_names": tools, "required_tool_names": tools, "initial_public_search": ["決定"],
        "required_outcomes": [{"id": f"o{n}", "kind": kind, "description": "決定"} for n, kind in enumerate(kinds)]}))
    assert result.status == "completed", result
    assert result.output["initial_public_search"] == ["決定"]
    # Choosing to operate the site is never traded for a reader.
    assert ("browser_run_task" in result.output["required_tool_names"]) is worker


@pytest.mark.parametrize("worker", [False, True])
@pytest.mark.parametrize("values", [None, [], [" "], ["8. bis 10. Januar", "2 personas"]])
def test_values_that_a_site_needs_first_take_the_browser_worker(values, worker):
    """A plan that names such values but only a page reader would report a site's general details as the answer."""
    from nullion.tools import ToolInvocation
    from tests.test_turn_context_policy_tool_scope import _registry, _spec

    registry = _registry()
    for name in ("browser_read_pages", *(["browser_run_task"] if worker else [])):
        registry.register(_spec(name, ("web",)), lambda _: None)
    scoped = policy.ScopedTurnToolRegistry(
        registry, evidence=policy.build_turn_tool_evidence(user_message="部屋はありますか", conversation_result=None),
        tool_scope_decision=policy.TurnToolScopeDecision(valid=True))
    result, _ = scoped.apply_scope_request(ToolInvocation("s", "request_tool_scope", "u", {
        "capabilities": ["browser"], "tool_names": ["browser_read_pages", "browser_type_field"],
        "required_tool_names": ["browser_read_pages"], "initial_public_search": ["部屋"],
        **({} if values is None else {"site_values": values}),
        "required_outcomes": [{"id": "rooms", "kind": "fact", "description": "部屋"}]}))
    assert result.status == "completed", result
    operated = worker and bool(values and values[0].strip())
    assert ("browser_run_task" in result.output["required_tool_names"]) is operated
    assert bool(result.output.get("initial_public_search")) is not operated


@pytest.mark.parametrize("effort, items, kept", [
    ("focused", False, True), ("standard", False, True), ("extended", False, False), ("exhaustive", False, False),
    ("extended", True, True)])
def test_longer_research_without_a_list_keeps_its_own_rounds(effort, items, kept):
    from nullion.tools import ToolInvocation
    from tests.test_turn_context_policy_tool_scope import _registry, _spec

    registry = _registry()
    registry.register(_spec("browser_read_pages", ("web",)), lambda _: None)
    scoped = policy.ScopedTurnToolRegistry(
        registry, evidence=policy.build_turn_tool_evidence(user_message="何が決まりましたか", conversation_result=None),
        tool_scope_decision=policy.TurnToolScopeDecision(valid=True))
    plan = {"itemized": {"minimum": 2, "fields": [{"id": "v", "label": "決定"}]}} if items else {}
    result, _ = scoped.apply_scope_request(ToolInvocation("s", "request_tool_scope", "u", {
        "capabilities": ["web"], "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
        "research_effort": effort, "initial_public_search": ["決定"],
        "required_outcomes": [{"id": "o", "kind": "fact", "description": "決定", **plan}]}))
    assert result.status == "completed", result
    assert ("initial_public_search" in result.output) is kept


@pytest.mark.parametrize("planned", [False, True])
@pytest.mark.parametrize("plan", [{}, {"allow_alternative_items": True}])
def test_a_list_keeps_its_planned_search_beside_a_search_api(plan, planned):
    from nullion.tools import ToolInvocation
    from tests.test_turn_context_policy_tool_scope import _registry, _spec

    registry = _registry()
    for name in ("browser_read_pages", "web_search"):
        if name not in {spec.name for spec in registry.list_specs()}:
            registry.register(_spec(name, ("web",)), lambda _: None)
    scoped = policy.ScopedTurnToolRegistry(
        registry, evidence=policy.build_turn_tool_evidence(user_message="どこへ行けますか", conversation_result=None),
        tool_scope_decision=policy.TurnToolScopeDecision(valid=True))
    result, _ = scoped.apply_scope_request(ToolInvocation("s", "request_tool_scope", "u", {
        "capabilities": ["web"], "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
        **({"initial_public_search": ["催し", "展示"]} if planned else {}),
        "required_outcomes": [{"id": "o", "kind": "fact", "description": "催し",
                               "itemized": {"fields": [{"id": "v", "label": "場所"}], **plan}}]}))
    assert result.status == "completed", result
    assert result.output.get("initial_public_search") == (["催し", "展示"] if planned else None)
    # Without a planned search, a list that is not open still gets no search tool of its own.
    assert ("web_search" in result.output["selected_tool_names"]) is bool(planned or plan)


@pytest.mark.parametrize("action", [
    {"required_outcomes": [{"id": "b", "kind": "action", "description": "Reservar"}]},
    {"browser_action_confirmation": {"question": "Formulario listo.", "continue_label": "Reservar"}}])
def test_an_action_on_a_site_keeps_the_native_browser_tools(action):
    native = ["browser_snapshot", "browser_click_element", "browser_type_field"]
    plan = {"tool_names": native, "required_tool_names": native, "site_values": ["13:00", "2 personas"], **action}
    assert policy._with_site_worker(plan, ["browser_run_task", "browser_read_pages", *native]) == plan


@pytest.mark.parametrize("message, page", [
    ("Auf example.com, was kostet das?", False), ("example.com/", False), ("Node.js 24?", False),
    ("https://example.com", True), ("(example.com/seite)", True), ("example.com?q=a", True), ("example.com:8443", True),
    ("example.com:what does it cost?", False), ("example.com:価格は", False), ("app.log:70000", False)])
def test_a_site_name_alone_needs_no_scope_decision_before_the_main_model(message, page):
    from nullion.chat_operator import _messaging_turn_skip_tool_scope_decision
    from nullion.turn_context_policy import build_turn_tool_evidence

    evidence = build_turn_tool_evidence(user_message=message, conversation_result=None)
    assert evidence.has_url_target is page
    assert _messaging_turn_skip_tool_scope_decision(
        evidence=evidence, user_message=message, config_action=None, allow_mini_agents=False,
        force_mini_agent_dispatch=False, turn_dispatch_decision=None) is not page
