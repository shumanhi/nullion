"""Research handoff, limitation rendering and retained evidence contracts."""
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st

from nullion.agent_turn.destinations import _control_handoff
from nullion.research_presentation import research_read_limits
from nullion.tools import ToolResult


@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['browser_snapshot', 'other', None]), st.booleans())
def test_preflight_retains_only_current_control_step(required, wrapped, later, step, retained):
    scope = {'available_tools': ['browser_snapshot'], 'required_tool_names': ['browser_run_task'] if required else []}
    output = {'completion_scope': 'tool_step', 'strategy': {'kind': 'native_read_preflight',
        'continuation': {'native_step': {'tool_name': step, 'arguments': {'url': 'https://example.test/β'}}}}}
    rows = [ToolResult('a', 'browser_run_task', 'completed', output, response_requirements={'_retained_observation': retained})]
    if wrapped:
        rows.append(ToolResult('b', 'code_mode', 'completed', {'operations': [{'invocation_id':'a'}]}))
    if later:
        rows.append(ToolResult('c', 'browser_snapshot', 'completed', {}))
    assert bool(_control_handoff(rows, scope)) == (required and not retained and step == 'browser_snapshot' and not later)


@given(st.sampled_from([404, 503, None, 499]), st.booleans(), st.booleans(), st.booleans())
def test_public_failure_note_uses_only_native_current_issue(code, open_issue, current, failed):
    page = {'status': 'failed' if failed else 'completed', 'status_code': code,
            'failure_reason': 'source_timeout', 'error': 'private internal payload'}
    row = ToolResult('r', 'browser_run_task', 'failed', {'pages': [page, page]},
                     response_requirements={'_retained_observation': not current})
    checkpoint = SimpleNamespace(open_issues={'r' if open_issue else 'other': {'state': 'open'}})
    text = research_read_limits(checkpoint, [row])
    assert 'private' not in text
    assert text.count('page timeout' if code is None else f'HTTP {code}') == int(open_issue and current and failed)


@given(st.booleans(), st.booleans(), st.sampled_from(['予告', 'Avance', 'مقطع']))
@settings(deadline=None)
def test_missing_optional_destinations_are_reported_only_when_requested(required, preferred, name):
    from nullion.research_item_review import reviewed_gaps, _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    plan = {'allow_alternative_items': True, 'fields': [dict(id='fact', kind='fact', label='理由', required=True), dict(id='link', kind='source_link', label=name, required=required,
                            link_authority='publisher', lookup_preference=preferred)]}
    fields = (ResearchItemField('理由', 'fact', '説明'), ResearchItemField(name, 'source_link', None),)
    url = 'https://example.test/1'
    row = _VerifiedResearchItem(ResearchItem('例', url, fields, ''), 'x', {},
        _FieldReview.assess(plan, fields, '例'), ('x', url, ()), requested_subject='例')
    links, _, _ = reviewed_gaps([row])
    assert (name in links) == (required or preferred)


@given(st.lists(st.booleans(), min_size=1, max_size=8), st.booleans(), st.booleans())
def test_lookup_keeps_only_current_planner_requirements(flags, required, unrelated):
    from nullion.agent_turn.writer import _lookup_requirements
    fields = [{'id': str(i), 'required': required, 'qualifies_item': flag,
               'label': '公開日', 'date_window': {'start': '2026-12-20'}} for i, flag in enumerate(flags)]
    outcomes = {'a': {'itemized': {'fields': fields}}, 'b': {'itemized': {'fields': [{'qualifies_item': True}]}}}
    gaps = [{'outcome': 'a'}, {'outcome': 'a'}] if not unrelated else [{'outcome': 'missing'}]
    expected = [field for field in fields if field['qualifies_item'] and required]
    assert _lookup_requirements(outcomes, gaps) == ({'a': expected} if expected and not unrelated else {})


@given(st.booleans(), st.booleans())
def test_control_step_requires_available_tool_and_matching_operation(available, matched):
    scope = {'required_tool_names': ['browser_run_task'], 'available_tools': ['browser_snapshot'] if available else []}
    output = {'completion_scope': 'tool_step', 'strategy': {'kind': 'native_read_preflight',
        'continuation': {'native_step': {'tool_name': 'browser_snapshot', 'arguments': {'url': 'https://example.test'}}}}}
    rows = [ToolResult('a', 'browser_run_task', 'completed', output),
            ToolResult('b', 'code_mode', 'completed', {'operations': [{'invocation_id': 'a' if matched else 'c'}]})]
    assert bool(_control_handoff(rows, scope)) == (available and matched)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_discovery_before_interaction(required, fresh, wrapped, later):
    scope = {'required_tool_names': ['browser_run_task'] if required else [], 'available_tools': ['browser_snapshot']}
    task = ToolResult('a', 'browser_run_task', 'failed', {'reason': 'browser_interaction_source_not_observed'})
    page = {'pages': [{'page_url': 'https://example.test/', 'status': 'completed'}]}
    rows = [task, ToolResult('r', 'browser_read_pages', 'completed', page,
                            response_requirements={'_retained_observation': not fresh})]
    if wrapped:
        rows.append(ToolResult('c', 'code_mode', 'completed', {'operations': [{'invocation_id': 'r'}]}))
    if later:
        rows.append(ToolResult('s', 'browser_snapshot', 'completed', {}))
    assert bool(_control_handoff(rows, scope)) == (required and fresh and not later)
    checkpoint = SimpleNamespace(open_issues={'a': {}} if required else {})
    assert bool(research_read_limits(checkpoint, rows)) == required
    assert not _control_handoff([task, ToolResult('e', 'web_search', 'completed', {})], scope)
    search = ToolResult('q', 'web_search', 'completed', {'result_kind': 'public_search_results',
                                                         'results': [{'url': 'https://example.test/'}]})
    assert bool(_control_handoff([task, search], scope)) == required
    for name in ('request_tool_scope', 'browser_click_id', 'browser_snapshot'):
        trail = [task, search, ToolResult('s', name, 'completed', {}), rows[1]]
        assert not _control_handoff(trail, scope)
        if name != 'browser_snapshot':
            assert not research_read_limits(checkpoint, trail)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_captured_browser_failure_is_a_limit_only(captured, retained, user_action, executed):
    output = {'result_kind': 'source_observations', 'report_status': 'blocked', 'blocker': 'PRIVATE',
              'terminal_user_action_required': user_action, 'executed': executed,
              'observations': [{'evidence_kind': 'source_blocker', 'quote': 'PRIVATE', 'value': 'PRIVATE',
                                'source_url': 'https://example.test/', 'captured_at': 1 if captured else None}]}
    row = ToolResult('r', 'browser_run_task', 'completed', output,
                     response_requirements={'_retained_observation': retained})
    note = research_read_limits(SimpleNamespace(open_issues={}), [row])
    assert 'PRIVATE' not in note
    assert bool(note) == (captured and not retained and not user_action and executed)


@given(st.text(min_size=1, max_size=20), st.booleans())
@settings(deadline=None, max_examples=20)
def test_discovery_does_not_supply_or_displace_document_evidence(title, first):
    from nullion.retained_work_context import research_document_context
    from nullion.research_evidence_nodes import PublicationEvidence

    url = 'https://example.test/guide'
    lead = ToolResult('a', 'browser_discover_urls', 'completed', {
        'result_kind': 'sitemap_candidates', 'candidates': [{'url': 'https://unread.test/', 'title': title}]})
    doc = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'requested_url': url, 'read_kind': 'text', 'status': 'completed'}],
        'documents': [{'url': url, 'text': '展示室は二階です。', 'document_title': '展示'}]})
    packet = research_document_context([lead, doc] if first else [doc, lead], lambda row: True,
                                       publication=PublicationEvidence(), include_inspected_text=True)
    assert packet and url in str(packet) and 'unread.test' not in str(packet)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_preflight_repair_keeps_only_unexecuted_current_interaction(executed, read_only, fresh, matched, supplied):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot"],
             "public_source_scope": "supplied_only" if supplied else None}
    failure = ToolResult("p", "browser_run_task", "failed", {
        "completion_scope": "tool_step", "execution_scope": "delegated_interaction", "executed": executed,
        "strategy": {"kind": "native_read_preflight", "continuation": {
            "execution_kind": "read" if read_only else "adaptive_interaction"}}})
    page = ToolResult("n", "browser_read_pages", "completed", {
        "pages": [{"status": "completed", "page_url": "https://example.test/行"}]},
        response_requirements={"_retained_observation": not fresh})
    wrapper = ToolResult("c", "code_mode", "completed", {
        "operations": [{"invocation_id": "n" if matched else "unused"}]})
    assert bool(_control_handoff([failure, page, wrapper], scope)) == (
        not executed and not read_only and matched and fresh and not supplied)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_scope_refresh_keeps_only_adjacent_active_browser_controls(available, selected, current, complete, controls):
    selected_tool = "browser_extract_text" if selected else "file_read"
    scope = {"selected_tool_names": [selected_tool], "required_tool_names": ["browser_run_task"],
             "available_tools": ["file_read", "browser_snapshot"] + (["browser_extract_text"] if available else [])}
    specs = {name: SimpleNamespace(name=name, code_mode_ui_interaction=True)
             for name in ("browser_select_combobox", "browser_click_id")}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    page = ToolResult("a", "browser_select_combobox", "completed", {
        "session_id": "1", "snapshot": {"elements": [
            {"element_id": "n1", "role": "button", "text": "続行", "visible": True}]},
        "native_interaction": {"session_id": "1", "action_tools": {"click": "browser_click_id"} if controls else {}}})
    change = ToolResult("s", "request_tool_scope", "completed" if complete else "failed", scope)
    rows = [page, change] if current else [page, ToolResult("b", "browser_find", "completed", {}), change]
    assert bool(_control_handoff(rows, scope, registry)) == (available and selected and current and complete and controls)
    assert not _control_handoff([*rows, change], scope, registry)
    assert not _control_handoff([*rows, ToolResult("other", "request_tool_scope", "completed", scope)], scope, registry)
    for field in ({"terminal_user_action_required": True}, {"session_id": "2"}, {"snapshot": None}):
        page.output = {**page.output, **field}
        assert not _control_handoff(rows, scope, registry)
        page.output = {**page.output, "terminal_user_action_required": False, "session_id": "1"}


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_cache_only_preserves_original_control_step_once(owned, same, fresh, native):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot"]}
    output = {"completion_scope": "tool_step", "strategy": {"kind": "native_read_preflight",
        "continuation": {"native_step": {"tool_name": "browser_snapshot", "arguments": {"url": "https://example.test/"}}}}}
    source = ToolResult("a", "browser_run_task", "completed", output,
                        response_requirements={"_retained_observation": not fresh})
    reused = ToolResult("b", "browser_run_task", "completed", output, response_requirements={
        "_native_reused_observation": {"source_invocation_id": "a" if owned else "c",
            "same_request": same, "external_read_executed": not native}})
    assert bool(_control_handoff([source, reused], scope)) == (owned and same and fresh and native)
    wrapper = ToolResult("w", "code_mode", "completed", {"operations": [{"invocation_id": "b", "reused": True}]})
    assert bool(_control_handoff([source, reused, wrapper], scope)) == (owned and same and fresh and native)
    assert not _control_handoff([source, reused, reused], scope)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_only_latest_handled_operation_and_fresh_page_allow_repair(stopped, matched, later, failed, fresh):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot"]}
    task = ToolResult("a", "browser_run_task", "failed", {"reason": "browser_interaction_source_not_observed"})
    stopped_wrapper = ToolResult("b", "code_mode", "failed", {
        "reason": "code_mode_operation_stopped" if stopped else "code_mode_python_error",
        "stopped_native_operation_id": "a" if matched else "d",
        "operations": [{"invocation_id": "a", "status": "failed", "tool_name": task.tool_name, "reused": False}]})
    read = ToolResult("r", "browser_read_pages", "completed", {
        "pages": [{"status": "completed", "reused_from": "prior", "page_url": "https://example.test/1"},
                  {"status": "completed" if fresh else "failed", "page_url": "https://example.test/2"}]})
    wrapper = ToolResult("c", "code_mode", "failed" if failed else "completed", {
        "operations": [{"invocation_id": "r"}] + ([{"invocation_id": "later"}] if later else [])})
    assert bool(_control_handoff([task, stopped_wrapper, read, wrapper], scope)) == (
        stopped and matched and not later and not failed and fresh)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["textbox", "searchbox", "combobox", ""]))
def test_type_only_snapshot_keeps_permitted_control(allowed, editable, visible, disabled, role):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot"]}
    if allowed:
        scope["available_tools"].append("browser_type_id")
    specs = {name: SimpleNamespace(name=name) for name in scope["available_tools"]}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    page = ToolResult("r", "browser_snapshot", "completed", {
        "session_id": "d", "snapshot": {"elements": [{"role": role, "label": "場所", "element_id": "a",
            "visible": visible, "editable": editable, "disabled": disabled}]}})
    assert bool(_control_handoff([page], scope, registry)) == (allowed and visible and editable and not disabled)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.integers(400, 599))
def test_failed_source_read_does_not_retire_an_unstarted_controller(native, delegated, authorized, cached, code):
    from nullion.agent_turn.policy import _tool_source_failure_urls
    from nullion.agent_turn.recovery import _should_block_failed_tool_during_recovery

    url = "https://example.test/試験"
    row = ToolResult("a", "browser_run_task", "failed" if authorized else "denied", {
        "result_kind": "browser_page_collection", "executed": False,
        "execution_scope": "delegated_interaction" if delegated else "other", "completion_scope": "tool_step",
        "strategy": {"kind": "native_read_preflight" if native else "other",
                     "continuation": {"execution_kind": "adaptive_interaction"}},
        "pages": [{"requested_url": url, "status": "failed", "status_code": code, "failure_scope": "source",
                   "reused_from": "b" if cached else None}]})
    recover = native and delegated and authorized and not cached
    assert _tool_source_failure_urls(row) == ((url,) if recover else ())
    assert _should_block_failed_tool_during_recovery(row) != recover


@given(st.booleans(), st.sampled_from([{"requires_user_choice": True}, {"failure_reason": "request_cancelled"}]))
def test_interrupted_preflight_never_reopens_from_later_discovery(page_only, interruption):
    from nullion.source_observation_contract import failed_browser_preflight

    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot"]}
    failed = ToolResult("x", "browser_run_task", "failed", {
        "execution_scope": "delegated_interaction", "executed": False, "completion_scope": "tool_step",
        "strategy": {"kind": "native_read_preflight", "continuation": {"execution_kind": "adaptive_interaction"}},
        **({"pages": [interruption]} if page_only else interruption)})
    read = ToolResult("r", "web_search", "completed", {
        "result_kind": "public_search_results", "results": [{"url": "https://example.test/"}]})
    assert not failed_browser_preflight(failed)
    assert not _control_handoff([failed, read], scope)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["s", "a", "foreign", "retained"]), st.booleans())
def test_inspection_preserves_only_current_controls(fresh, same_session, wrapped, repeated, target, pending):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot", "browser_click_id"]}
    specs = {name: SimpleNamespace(name=name) for name in scope["available_tools"]}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    snapshot = ToolResult("s", "browser_snapshot", "completed", {
        "session_id": "1", "snapshot": {"elements": [
            {"element_id": "n1", "role": "button", "text": "続行", "visible": True}]},
        "observation_readiness": {"reason": "source_not_ready"} if pending else {"verified": False}})
    task = ToolResult("a", "browser_run_task", "completed", {"session_id": "1" if same_session else "2"})
    retained = ToolResult("retained", "browser_run_task", "completed", {"session_id": "1"},
                          response_requirements={"_retained_observation": True})
    read = ToolResult("i", "inspect_retained_evidence", "completed", {
        "windows": [{"invocation_id": target, "content": "確認"}], "new_window_chars": 2 if fresh else 0})
    rows = [retained, task, snapshot, read]
    if repeated:
        rows.append(read)
    if wrapped:
        rows.append(ToolResult("w", "code_mode", "completed", {"operations": [{"invocation_id": "i"}]}))
    expected = fresh and not repeated and (target == "s" or target == "a" and same_session)
    mode = "pending_controls" if pending else "controls"
    handoff = _control_handoff(rows, scope, registry)
    assert (handoff.kind if handoff else None) == (mode if expected else None)
    if handoff and not pending:
        assert handoff.continuation["invocation_id"] == snapshot.invocation_id
        assert handoff.continuation["controls"][0]["element_id"] == "n1"
        assert handoff.continuation["session_id"] == "1"
    close = ToolResult("ended", "browser_close", "completed", {"closed": "1", "scope": "session", "closed_count": 1})
    assert bool(_control_handoff([task, close, snapshot, read], scope, registry)) == (fresh and target == "s")
    assert not _control_handoff([snapshot, close, read], scope, registry)


@given(st.sampled_from(["before", "after", "between"]), st.booleans(), st.booleans(),
       st.sampled_from(["current", "closed", "foreign", "replaced", "unavailable", "failed", "malformed"]))
def test_controls_survive_authorized_local_view_changes(order, wrapped, fresh, state):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot", "browser_click_id"],
             "selected_tool_names": [] if state == "unavailable" else ["browser_click_id"]}
    specs = {name: SimpleNamespace(name=name) for name in scope["available_tools"]}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    capture = ToolResult("s", "browser_snapshot", "completed", {"session_id": "a", "snapshot": {
        "elements": [{"element_id": "n1", "role": "button", "text": "受付", "visible": True}]}})
    permission = ToolResult("x", "request_tool_scope", "failed" if state == "failed" else "completed",
                            dict(scope) if state == "replaced" else scope)
    def inspect(uid):
        receipt = ToolResult(uid, "inspect_retained_evidence", "completed", {
            "windows": [{"invocation_id": "f" if state == "foreign" else "s", "content": "新規"}],
            "new_window_chars": 2 if fresh else 0})
        batch = ToolResult("w" + uid, "code_mode", "completed",
            {"operations": [{"invocation_id": "r" if state == "malformed" else uid}]})
        return [receipt, batch] if wrapped or state == "malformed" else [receipt]

    rows = [capture]
    if state == "closed":
        rows.append(ToolResult("c", "browser_close", "completed", {"closed": "a", "scope": "session", "closed_count": 1}))
    if order != "before":
        rows.extend(inspect("i1"))
    rows.append(permission)
    if order != "after":
        rows.extend(inspect("i2"))
    handoff = _control_handoff(rows, scope, registry)
    assert (handoff.kind if handoff else None) == ("controls" if fresh and state == "current" else None)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["scope", "preflight", "completed", "foreign", "stale"]), st.booleans())
def test_planned_discovery_preserves_only_current_authorized_interaction(required, fresh, cancelled,
                                                                        paired, path, search):
    name = "web_search" if search else "browser_read_pages"
    scope = {"required_tool_names": ["browser_run_task"] if required else [], "available_tools": ["browser_snapshot", name],
             "selected_tool_names": [name] if path != "stale" else []}
    owner = ToolResult("x", "request_tool_scope", "completed", dict(scope) if path == "foreign" else scope)
    if path in {"preflight", "completed"}:
        owner = ToolResult("x", "browser_run_task", "completed", {} if path == "completed" else {
            "completion_scope": "tool_step", "strategy": {"kind": "native_read_preflight",
                "continuation": {"native_step": {"tool_name": "browser_snapshot",
                                                   "arguments": {"url": "https://example.test/前"}}}}})
    target = "https://example.test/後"
    read = ToolResult("r", name, "completed", {
        "requires_user_choice": cancelled, **({"result_kind": "public_search_results", "results": [{"url": target}]}
            if search else {"pages": [{"page_url": target, "status": "completed"}]})},
        response_requirements={"_retained_observation": not fresh})
    wrapper = ToolResult("c", "code_mode", "completed", {"operations": [{"invocation_id": "r" if paired else "x"}]})
    rows = [owner, read, wrapper]
    assert bool(_control_handoff(rows, scope)) == (
        required and fresh and not cancelled and paired and path in {"scope", "preflight"})
    assert not _control_handoff(rows + [ToolResult("t", name, "completed", read.output)], scope)
    assert not _control_handoff(rows, {**scope, "public_source_scope": "supplied_only"})


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_control_discovery_binds_exact_program(batch, matched, blocked, canonical, revoked):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot"],
             "selected_tool_names": ["web_search", "browser_read_pages"]}
    url = "https://example.test/語"
    start = ToolResult("x", "request_tool_scope", "completed", scope)
    search = ToolResult("s", "web_search", "completed", {"result_kind": "public_search_results",
        "results": [{"canonical_url" if canonical else "url": url}], "goal_status": "blocked" if blocked else "answered"})
    page = ToolResult("r", "browser_read_pages", "completed", {"pages": [
        {"page_url": url, "status": "completed", "requires_user_choice": revoked}]})
    from nullion.plugins.browser_plugin.browser_reads import observed_interaction_url

    assert bool(_control_handoff([start, search], scope)) != blocked
    assert observed_interaction_url(url, request="", results=[search]) != blocked
    assert not observed_interaction_url(url + "2", request="", results=[search])
    reused = ToolResult("prior", "code_mode", "completed", {"operations": [{"invocation_id": "s", "reused": True}]})
    assert not _control_handoff([start, search, reused], scope)
    first = {"invocation_id": "s" if matched else "q"}
    ops = [first] if batch else []
    tail = [] if batch else [ToolResult("w", "code_mode", "completed", {"operations": [first]})]
    wrapper = ToolResult("p", "code_mode", "completed", {"operations": [*ops, {"invocation_id": "r"}]})
    assert bool(_control_handoff([start, search, *tail, page, wrapper], scope)) == (
        matched and batch and not blocked and not revoked)


@given(st.sampled_from(["browser_extract_text", "browser_extract_items"]), st.booleans(),
       st.sampled_from(["same", "changed", "foreign", "retained", "interrupted", "repeated", "closed", "missing"]),
       st.booleans())
def test_control_read_only_keeps_the_live_capture(tool, wrapped, state, pending):
    url = "https://example.test/窓口"
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot", "browser_click_id", tool]}
    specs = {name: SimpleNamespace(name=name, code_mode_ui_interaction=name == "browser_click_id")
             for name in scope["available_tools"]}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    page = ToolResult("e", "browser_click_id", "completed", {
        "session_id": "s", "page_url": url, "requires_user_choice": state == "interrupted",
        "snapshot": {"elements": [{"element_id": "o", "role": "option", "text": "確認", "visible": True}]},
        "native_interaction": {"session_id": "s", "action_tools": {"click": "browser_click_id"}},
        "observation_readiness": {"reason": "source_not_ready"} if pending else {}},
        response_requirements={"_retained_observation": state == "retained"})
    target = url + ("?b" if state == "changed" else "")
    data = ({"result_kind": "browser_rendered_text", "rendered_text_verified": True, "page_url": target, "text": "確認"}
            if tool == "browser_extract_text" else
            {"result_kind": "browser_item_collection", "coverage": {"scope_found": True}, "page": {"url": target},
             "items": [{"id": "one"}], "observation_readiness": {"verified": True}})
    read = ToolResult("r", tool, "completed", {**data, "session_id": "t" if state == "foreign" else "s"})
    rows = [page]
    if state == "closed":
        rows.append(ToolResult("c", "browser_close", "completed", {"closed": "s", "scope": "session", "closed_count": 1}))
    if state == "repeated":
        rows.append(read)
    rows.append(read)
    if wrapped or state == "missing":
        rows.append(ToolResult("p", "code_mode", "completed",
            {"operations": [{"invocation_id": "x" if state == "missing" else "r"}]}))
    mode = "pending_controls" if pending else "controls"
    handoff = _control_handoff(rows, scope, registry)
    native = {**scope, "required_tool_names": [], "selected_tool_names": scope["available_tools"]}
    assert _control_handoff(rows, native, registry) == handoff
    assert (handoff.kind if handoff else None) == (mode if state == "same" else None)
    assert not _control_handoff(rows, {**scope, "public_source_scope": "supplied_only"}, registry)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.sampled_from([{}, {"executed": False},
       {"failure_reason": "request_cancelled"}, {"observation_status": "cancelled"},
       {"terminal_user_action_required": True}, {"observation_status": "completed"}]))
def test_receipt_without_observation_offers_a_fresh_read(active, allowed, wrapped, read, extra):
    name = "browser_type_id"
    from nullion.tools import ToolSideEffectClass

    specs = {n: SimpleNamespace(name=n, code_mode_ui_interaction=n == name, requires_approval=False,
                                side_effect_class=ToolSideEffectClass.READ)
             for n in ["browser_snapshot", "browser_extract_text", name]}
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": list(specs) if allowed else [name]}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    row = ToolResult("a", name, "completed", {"session_id": "s" if active else None, "typed": 4, **extra})
    rows = [row]
    if read:
        rows.append(ToolResult("r", "browser_extract_text", "completed", {"session_id": "s",
            "page_url": "https://example.test/a", "result_kind": "browser_rendered_text",
            "rendered_text_verified": True, "text": "場所"}))
    if wrapped:
        rows.append(ToolResult("p", "code_mode", "completed", {
            "operations": [{"invocation_id": item.invocation_id} for item in rows]}))
    handoff = _control_handoff(rows, scope, registry)
    native = {**scope, "required_tool_names": [], "selected_tool_names": scope["available_tools"]}
    assert _control_handoff(rows, native, registry) == handoff
    assert (handoff.kind if handoff else None) == ("pending_controls" if active and allowed and not extra else None)
    if handoff:
        assert handoff.invocation_id == row.invocation_id and handoff.refresh_session == "s"


@given(st.sampled_from(["閲覧", "réserver", "إطلاع"]), st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["retained", "mixed", "fresh"]))
def test_control_refresh_belongs_to_the_live_read_only_session(session, present, allowed, read_only, approval, policy):
    from nullion.tools import ToolSideEffectClass

    snap = SimpleNamespace(name="browser_snapshot", requires_approval=approval,
                           side_effect_class=ToolSideEffectClass.READ if read_only else ToolSideEffectClass.WRITE)
    action = SimpleNamespace(name="browser_click_id", code_mode_ui_interaction=True)
    specs = {spec.name: spec for spec in (snap, action)}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values,
                               can_invoke_tool=lambda name: allowed or name == action.name)
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": list(specs), "evidence_policy": policy}
    record = ToolResult("first", action.name, "completed", {"session_id": session if present else None})
    handoff = _control_handoff([record], scope, registry)
    assert bool(handoff) == present
    if handoff:
        assert handoff.invocation_id == "first"
        assert handoff.refresh_session == (session if read_only and allowed and not approval and policy != "retained" else None)
    assert not _control_handoff([record], {**scope, "public_source_scope": "supplied_only"}, registry)


@given(st.sampled_from(["起点", "acción", "نقطة"]), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_control_refresh_explains_only_current_unconfirmed_read(key, same, linked, ready, reused):
    action = ToolResult(key, "browser_click_id", "completed", {
        "page_url": "https://example.org/a", "session_id": "s",
        "observation_readiness": {"reason": None if ready else "source_not_ready"}})
    snapshot = ToolResult("last", "browser_snapshot", "completed", {
        "page_url": "https://example.org/b", "session_id": "s" if same else "other", "snapshot": {}},
        response_requirements={"_retained_observation": reused})
    review = {"invocation_id": key if linked else "other", "refresh_call_id": "refresh"}
    reply = research_read_limits(SimpleNamespace(), [action, snapshot], control_review=review)
    assert ("expected page update" in reply) == (linked and same and not ready and not reused)


@given(st.sampled_from(["فيلم", "映画", "película"]), st.booleans(), st.booleans())
def test_active_gap_preserves_only_its_planner_field(label, reverse, other):
    from nullion.agent_turn.writer import _lookup_requirements
    field = {"id": "f", "label": label, "kind": "source_link", "link_authority": "publisher"}
    rows = [field, {"id": "g", "kind": "fact", "event": "catalog_addition"}]
    plan = {"a": {"itemized": {"fields": rows[::-1] if reverse else rows}}}
    gaps = [{"outcome": "b" if other else "a", "field": "f"}]
    assert _lookup_requirements(plan, gaps) == ({} if other else {"a": [field]})


@settings(deadline=None, max_examples=15)
@given(st.booleans(), st.booleans(), st.sampled_from([0, 1, 2]), st.sampled_from(['.db', '.json']))
def test_approval_checkpoint_preserves_the_exact_pair(reverse, suspended, selected, suffix):
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from nullion.approvals import create_approval_request
    from nullion.runtime_persistence import save_runtime_store, read_approval_checkpoint
    from nullion.runtime_store import RuntimeStore, SuspendedTurn

    store = RuntimeStore()
    rows = [create_approval_request('telegram:1', 'use_tool', '資料') for _ in range(3)]
    for i in ([1, 0] if reverse else [0, 1]):
        row = rows[i]
        store.add_approval_request(row)
        if suspended or i == 1:
            store.add_suspended_turn(SuspendedTurn(row.approval_id, 'telegram:1', '1', f'資料{i}',
                                                  None, None, row.created_at))
    key = rows[selected].approval_id
    with TemporaryDirectory() as directory:
        path = save_runtime_store(store, Path(directory) / ('runtime' + suffix))
        saved = read_approval_checkpoint(path, key)
        assert saved.get_approval_request(key) == store.get_approval_request(key)
        assert saved.get_suspended_turn(key) == store.get_suspended_turn(key)
        live = RuntimeStore()
        if reverse and selected < 2:
            from dataclasses import replace
            from nullion.approvals import ApprovalStatus
            decided = replace(rows[selected], status=ApprovalStatus.DENIED)
            live.add_approval_request(decided)
            assert live.restore_missing_approval(key, saved) == decided
            assert live.get_suspended_turn(key) is None
        else:
            assert live.restore_missing_approval(key, saved) == store.get_approval_request(key)
            assert live.get_suspended_turn(key) == store.get_suspended_turn(key)
        if suffix == '.db':
            assert set(saved.approval_requests) <= {key} and set(saved.suspended_turns) <= {key}


@settings(deadline=None, max_examples=32)
@given(st.sampled_from(['ok', 'failed', 'changed', 'wrong-id', 'wrong-field', 'missing', 'retained',
                        'blocked', 'other-page', 'other-tool']), st.booleans(), st.booleans())
def test_reviewed_observation_remains_bound_to_its_capture(mode, reverse, moved):
    from nullion.request_outcomes import _receipt, research_findings, research_outcomes_supported
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.tools import ToolRegistry

    registry = ToolRegistry()
    register_browser_tools(registry)
    url = 'https://example.org/' + ('b' if moved else 'a')
    value = '空き時間\n14時20分'
    row = ToolResult('one', 'browser_click_id', 'completed', {
        'page_url': url, 'session_id': 'A', 'snapshot': {'url': url, 'page_text_excerpt': value},
        'observation_readiness': {'verified': False, 'reason': 'source_not_ready'},
        'observation_status': 'completed'})
    other = ToolResult('two', 'browser_click_id', 'completed', {**row.output, 'session_id': 'B'})
    if mode == 'failed':
        row.status = 'failed'
    elif mode == 'other-tool':
        row.tool_name = 'unknown'
    elif mode == 'missing':
        del row.output['snapshot']['page_text_excerpt']
    elif mode == 'blocked':
        row.output['executed'] = False
    elif mode == 'other-page':
        row.output['page_url'] += '/other'
    elif mode == 'retained':
        row.response_requirements = {'_retained_observation': True}
    ref = dict(invocation_id='two' if mode == 'wrong-id' else 'one', value=value, receipt=_receipt(row),
               json_pointer='/session_id' if mode == 'wrong-field' else '/snapshot/page_text_excerpt')
    if mode == 'changed':
        row.output['session_id'] = 'C'
    state = SimpleNamespace(outcomes={'time': dict(id='time', description='時間', kind='fact', status='verified',
                                                   required=True, evidence=[ref])})
    args = (state, [other, row] if reverse else [row, other], lambda _: False)
    assert research_outcomes_supported(*args, registry=registry) == (mode == 'ok')
    assert bool(research_findings(*args, registry=registry)) == (mode == 'ok')
    assert bool(research_findings(*args, registry=registry, preserve_scoped_context=True)) == (mode == 'ok')
    if mode == 'ok':
        state.outcomes['other'] = dict(state.outcomes['time'], id='other',
            evidence=[dict(ref, json_pointer='/session_id', value='A')])
        assert not research_outcomes_supported(*args, registry=registry)
        finding, = research_findings(*args, registry=registry)
        assert '14時20分' in finding


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_browser_preflight_keeps_only_owned_inspections(same_session, closed, stale, fresh):
    scope = {'required_tool_names': ['browser_run_task'], 'available_tools': ['browser_snapshot']}
    snapshot = ToolResult('s', 'browser_snapshot', 'completed', {'session_id': 'a', 'snapshot': {'url': 'https://x.test'}})
    row = ToolResult('r', 'browser_run_task', 'completed', {
        'session_id': 'a' if same_session else 'b', 'completion_scope': 'tool_step',
        'result_kind': 'browser_page_collection', 'strategy': {'kind': 'native_read_preflight',
        'continuation': {'execution_kind': 'adaptive_interaction', 'native_step': {
            'tool_name': 'browser_snapshot', 'arguments': {'url': 'https://x.test/elsewhere'}}}}})
    if stale:
        row.response_requirements = {'_retained_observation': True}
    end = ToolResult('end', 'browser_close', 'completed', {'closed': 'a', 'scope': 'session', 'closed_count': 1})
    inspect = ToolResult('i', 'inspect_retained_evidence', 'completed', {
        'windows': [{'invocation_id': 's'}], 'new_window_chars': int(fresh)})
    handoff = _control_handoff([snapshot, *([end] if closed else []), row, inspect], scope)
    assert bool(handoff) == (same_session and not closed and not stale and fresh)
    if handoff:
        assert handoff.kind == 'preflight' and handoff.invocation_id == 'r'


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_browser_plan_can_address_new_sibling_gap(new, repeated, capacity, reverse, unread):
    from nullion.agent_turn.discovery import (_publication_route, _ItemizedContinuation,
        _prepare_itemized_publication, _research_transition, _missing_itemized_search_plan)
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem

    fields = [dict(id=key, label=key, kind='fact', required=True) for key in ('a', 'b', 'c')]
    if reverse:
        fields.reverse()
    plan = dict(fields=fields, allow_alternative_items=True, minimum=1)
    outcomes = {'x': dict(required=True, status='pending', itemized=plan)}
    facts = tuple(ResearchItemField(f['id'], 'fact', '資料' if f['id'] == 'a' else None) for f in fields)
    item = _VerifiedResearchItem(ResearchItem('相同', 'https://example.org', facts, ''), 'x', {},
                                 _FieldReview.assess(plan, facts, None), ('x', 'native', ()))
    gaps = _missing_itemized_search_plan([item], outcomes)
    assert len(gaps) == 2
    turn = dict(retained_itemized_results=(item,), itemized_search_plan=gaps[:1] if new else gaps,
                itemized_stalled_gaps=tuple(g['gap_id'] for g in gaps) if repeated else ())
    turn.update(_research_transition(turn, browser_calls=[dict(type='tool_use', name='browser_read_pages',
                id='read', input={'pages': [{'url': 'https://example.org'}]})]))
    budget = SimpleNamespace(second_round_step=0, limits=lambda: {'native_calls': int(capacity)}, required_sources=set(),
                             attempted_sources=set(), native_calls=0)
    state = dict(continuation=_ItemizedContinuation(turn, False, 'browser', True), verified_items=(item,),
                 results=[], outcomes=outcomes, scope={}, submission={}, search_options={}, selected=None, budget=budget)
    state.update(_prepare_itemized_publication(state))
    state["unopened_links"] = {"https://example.org/next"} if unread else set()
    # A prior read with no new requirement or destination offers no further work.
    assert (_publication_route(state) == 'replan') == (not repeated and capacity and new)
    turn.update(itemized_dispatched_gaps=gaps)
    state.update(_prepare_itemized_publication(state))
    assert _publication_route(state) == 'stop'


@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(["browser_snapshot", "browser_run_task"]))
def test_current_controls_outlast_prior_page_error(capture_matches, latest, completed, reader):
    failed = ToolResult("old", "browser_run_task", "failed", {
        "pages": [{"status": "failed", "status_code": 404}]})
    snap = ToolResult("a", reader, "completed" if completed else "failed", {
        "page_url": "https://example.test/", "snapshot": {"elements": [{"element_id": "β"}]}})
    inspect = ToolResult("b", "inspect_retained_evidence", "completed", {})
    review = {"invocation_id": "b" if latest else "a", "control_capture_id": "a" if capture_matches else "z"}
    text = research_read_limits(SimpleNamespace(open_issues={"old": True}), [failed, snap, inspect],
                                control_review=review)
    assert ("example.test" in text) == (capture_matches and latest and completed)
    assert ("404" in text) != (capture_matches and latest and completed)


@given(st.sampled_from(["mail", "file", "browser_snapshot"]), st.integers(0, 4), st.booleans(), st.booleans())
def test_inspection_progress_keeps_pending_ids_and_permissions(tool, count, complete, interrupted):
    from nullion.agent_turn.prepare import _limit_unproductive_inspections
    from nullion.agent_turn.request import _SourceContext

    outcomes = {"山": {"required": True, "status": "verified" if complete else "pending"},
                "other": {"required": False, "status": "pending"}}
    rows = [ToolResult("origin", tool, "completed", {})]
    for index in range(count):
        rows.append(ToolResult(str(index), "inspect_retained_evidence", "completed", {
            "windows": [{"invocation_id": "origin", "offset": index}], "new_window_chars": 1}))
    if interrupted:
        rows.append(ToolResult("new", tool, "failed", {}))
    source = _SourceContext(inspection_available=True)
    _limit_unproductive_inspections(SimpleNamespace(results=rows, checkpoint=SimpleNamespace(outcomes=outcomes)), source)
    assert source.inspection_available
    assert bool(source.messages) == (count >= 2 and not complete and not interrupted)
    if source.messages:
        assert "山" in str(source.messages) and "other" not in str(source.messages)


@given(st.sets(st.sampled_from(["α", "browser_click_id", "render"])), st.booleans(), st.booleans())
def test_offered_operations_do_not_expand_scope(names, code, direct):
    from nullion.agent_turn.context import _offered_tool_names

    tools = [{"name": "code_mode" if code else "request_tool_scope",
              "input_schema": {"properties": {"tool_names": {"items": {"enum": sorted(names)}}}}}]
    if direct:
        tools.append({"name": "α"})
    assert _offered_tool_names(tools) == {t["name"] for t in tools} | (names if code else set())


@given(st.integers(1, 14), st.booleans(), st.booleans(), st.booleans())
def test_alternatives_share_window_by_capture_reference(count, reverse, shared, reserved):
    from nullion.agent_turn.discovery import _alternative_destinations
    from nullion.research_evidence_nodes import CapturedDestination

    urls = [f"https://example.test/{i}" for i in range(count)]
    first = [CapturedDestination(url, "雨", str(i)) for i, url in enumerate(urls)]
    other = CapturedDestination(urls[-1] if shared else "https://other.test/", "雨", "別")
    groups = [("origin", first), ("second", [other]), ("retained", [other._replace(evidence_ref="skip")])]
    if reverse:
        groups.reverse()
    output = _alternative_destinations(dict(groups), {"retained"}, {*urls, other.url},
                                       {other.url} if reserved else set(), "資料")
    assert len(output) <= 4
    assert ("別" in {row["evidence_ref"] for row in output}) == (not reserved)
    assert all(row["evidence_ref"] != "skip" and row["outcome"] == "資料" for row in output)
    if not reserved:
        assert "0" in {row["evidence_ref"] for row in output}


@given(st.integers(4, 12))
def test_alternatives_do_not_spend_all_navigation_slots_on_one_destination(count):
    from nullion.agent_turn.discovery import _alternative_destinations
    from nullion.research_evidence_nodes import CapturedDestination

    shared, new = "https://one.test/", "https://two.test/"
    origins = {str(i): [CapturedDestination(shared, "a", str(i))] for i in range(count)}
    origins["other"] = [CapturedDestination(new, "b", "new")]
    links = _alternative_destinations(origins, set(), {shared, new}, {}, "x")
    assert [link["evidence_ref"] for link in links] == ["0", "new", "1", "2"]


@given(st.sampled_from(["browser", "search"]), st.booleans(), st.lists(st.uuids(), max_size=4))
def test_replanning_consumes_dispatch_once_and_keeps_all_receipts(route, advanced, ids):
    from nullion.agent_turn.discovery import _research_transition

    gaps = ({"gap_id": "残り", "outcome": "資料", "subject": None},)
    receipts = [ToolResult(str(i), "browser_read_pages", "completed", {}) for i in ids]
    turn = dict(tool_results=receipts, itemized_review_after_read=True,
                itemized_fact_read_ids=tuple(str(i) for i in ids), itemized_stalled_gaps=("先",))
    review = SimpleNamespace(progressed=advanced, gaps=gaps, lookup_route=route)
    update = _research_transition(turn, decision=dict(publication=review, outcomes={}, replan=True))
    after = {**turn, **update}
    assert not after["itemized_fact_read_ids"] and not after["itemized_review_after_read"]
    assert after["tool_results"] is receipts and after["itemized_search_plan"] == gaps
    assert after["itemized_stalled_gaps"] == (() if advanced else ("先",))


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["fresh", "retained", "mixed"]), st.text(min_size=1, max_size=8))
def test_live_capture_does_not_require_worker(selected, available, supplied, matched, wrapped, policy, label):
    scope = {"selected_tool_names": ["browser_click_id"] if selected else ["browser_snapshot"],
             "available_tools": ["browser_snapshot"] + (["browser_click_id"] if available else []),
             "public_source_scope": "supplied_only" if supplied else None, "evidence_policy": policy}
    specs = {name: SimpleNamespace(name=name, code_mode_ui_interaction=name == "browser_click_id")
             for name in ("browser_snapshot", "browser_click_id")}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    for tool in specs:
        page = ToolResult("a", tool, "completed", {
            "session_id": "1", "snapshot": {"session_id": "1" if matched else "2", "elements": [
                {"element_id": "n1", "role": "button", "text": "続" + label, "visible": True}]}})
        if tool == "browser_click_id":
            page.output["native_interaction"] = {"session_id": "1", "action_tools": {"click": tool}}
        rows = [page]
        if wrapped:
            rows.append(ToolResult("p", "code_mode", "completed", {"operations": [
                {"invocation_id": "a", "tool_name": tool, "status": "completed"}]}))
        handoff = _control_handoff(rows, scope, registry)
        assert bool(handoff) == (available and selected and not supplied and matched and policy != "retained")
        if handoff:
            assert handoff.continuation["controls"][0]["element_id"] == "n1"
        assert not _control_handoff([*rows, ToolResult("b", tool, "failed", {})], scope, registry)


@given(st.integers(1, 6), st.sampled_from(["ok", "failed", "other", "missing", "navigation"]), st.booleans())
def test_preview_trail_keeps_only_current_tab(n, state, wrapped):
    specs = {name: SimpleNamespace(name=name, code_mode_ui_interaction=False)
             for name in ("browser_snapshot", "browser_click_id", "browser_find")}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    scope = {"selected_tool_names": list(specs), "available_tools": list(specs)}
    rows = [ToolResult("s", "browser_snapshot", "completed", {"session_id": "a", "snapshot": {
        "elements": [{"role": "button", "element_id": "c", "visible": True, "text": "探す"}]}})]
    for i in range(n):
        mode = state if i == n // 2 else "ok"
        rows.append(ToolResult(str(i), "browser_navigate" if mode == "navigation" else "browser_find",
            "failed" if mode == "failed" else "completed", {"session_id": "b" if mode == "other" else "a",
            "observation_coverage": {} if mode == "missing" else {"kind": "element_label_preview"}}))
    if wrapped:
        rows.append(ToolResult("p", "code_mode", "completed", {"operations": [
            {"invocation_id": row.invocation_id, "tool_name": row.tool_name} for row in rows[1:]]}))
    handoff = _control_handoff(rows, scope, registry)
    assert (handoff.invocation_id if handoff else None) == ("s" if state == "ok" else None)


@settings(deadline=None)
@given(st.integers(2, 8), st.booleans(), st.booleans())
def test_eligibility_before_secondary_fields_across_records(count, reverse, alternatives):
    from nullion.agent_turn.discovery import _missing_itemized_search_plan
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem

    fields = [dict(id=k, label=k, kind="fact", required=True, qualifies_item=k == "必須") for k in ("追加", "必須", "資料")]
    plan = dict(fields=fields, allow_alternative_items=alternatives, minimum=count)
    outcomes = {"x": dict(required=True, status="pending", itemized=plan)}
    facts = tuple(ResearchItemField(f["id"], "fact", "有" if f["id"] == "資料" else None) for f in fields)
    items = [_VerifiedResearchItem(ResearchItem("同名", "https://example.org", facts, ""), "x", {},
              _FieldReview.assess(plan, facts, None), ("x", str(i), ())) for i in range(count)]
    gaps = _missing_itemized_search_plan(items[::-1] if reverse else items, outcomes)
    named = [g for g in gaps if g["subject"]]
    assert [g["field"] for g in named] == ["必須"] * count + ["追加"] * count
    assert len({g["gap_id"] for g in named}) == len(named)


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_preflight_inspection_never_transfers_controls(active, issued, interrupted, adjacent):
    scope = {"required_tool_names": ["browser_run_task"], "available_tools": ["browser_snapshot", "browser_click_id"]}
    specs = {n: SimpleNamespace(name=n) for n in scope["available_tools"]}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    step = {"tool_name": "browser_snapshot", "arguments": {"url": "https://example.test/"}}
    read = ToolResult("source", "browser_run_task", "completed", {
        "result_kind": "browser_page_collection", "completion_scope": "tool_step", "session_id": "old",
        "requires_user_choice": interrupted, "strategy": {"kind": "native_read_preflight",
        "continuation": {"execution_kind": "adaptive_interaction", "native_step": step if issued else None}}},
        response_requirements={"_retained_observation": not active})
    snapshot = ToolResult("capture", "browser_snapshot", "completed", {"session_id": "new", "snapshot": {
        "elements": [{"element_id": "new-id", "text": "探す", "role": "button", "visible": True}]}})
    inspection = ToolResult("i", "inspect_retained_evidence", "completed",
        {"windows": [{"invocation_id": "source"}], "new_window_chars": 10})
    rows = [read] if adjacent else [read, ToolResult("nav", "browser_navigate", "completed", {})]
    handoff = _control_handoff([*rows, snapshot, inspection], scope, registry)
    assert bool(handoff) == (active and issued and not interrupted and adjacent)
    if handoff:
        assert handoff.invocation_id == "capture" and handoff.continuation["session_id"] == "new"


@given(st.booleans(), st.booleans(), st.sampled_from(["追加日", "Événement", "موعد"]))
def test_pending_field_queries_preserve_sibling_gap_ids(reverse, attempted, label):
    from nullion.agent_turn.discovery import _pending_field_queries

    gaps = [dict(gap_id=k, subject="資料", kind="fact", evidence_needed=label) for k in ["a", "b"]]
    gaps[1]["kind"] = "source_link"
    gaps.extend([dict(gap_id="c", subject=None, kind="fact"), dict(gap_id="d", subject="資料", kind="source_link")])
    query = f'"資料" {label}'
    result = _pending_field_queries(gaps[::-1] if reverse else gaps, [query] if attempted else [])
    assert result == ({} if attempted else {"a": query, "b": query})


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_fixed_read_preserves_gaps_without_broadening_scope(fixed, listed, interactive, wrapped):
    from nullion.agent_turn.discovery import _prepare_itemized_publication, _ItemizedContinuation
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem

    plan = dict(fields=[dict(id="f", kind="fact", label="詳細", required=True)],
                allow_alternative_items=not fixed, minimum=1)
    outcomes = dict(x=dict(required=True, status="pending", itemized=plan))
    facts = (ResearchItemField("f", "fact", None),)
    item = _VerifiedResearchItem(ResearchItem("項目", "https://example.org", facts, ""), "x", {},
                                 _FieldReview.assess(plan, facts, None), ("x", "r", ()))
    last = ToolResult("r", "browser_snapshot" if interactive else "browser_read_pages", "completed",
                      {} if interactive else dict(result_kind="browser_page_collection", pages=[dict(status="completed")]))
    receipts = [last]
    if wrapped:
        receipts.append(ToolResult("p", "code_mode", "completed", {"operations": [{"invocation_id": "r"}]}))
    state = dict(continuation=_ItemizedContinuation({}, False, "browser", True), verified_items=(item,),
                 results=receipts, outcomes=outcomes, scope={"public_source_scope": "listed_items"} if listed else {},
                 submission={}, search_options={})
    review = _prepare_itemized_publication(state)["publication"]
    assert item.search_gap_id("f") in {gap["gap_id"] for gap in review.gaps}
    assert review.can_replan == (not fixed or listed or interactive)


@given(st.booleans(), st.booleans(), st.sampled_from(["映像", "فيديو", "Avance"]))
def test_link_preference_travels_with_active_lookup_without_becoming_required(enabled, related, label):
    from nullion.agent_turn.writer import _lookup_requirements
    fact = dict(id="fact", kind="fact", required=True)
    link = dict(id="media", kind="source_link", label=label, required=False,
                link_authority="publisher", lookup_preference=enabled)
    outcomes = {"a": {"itemized": {"fields": [fact, link]}}, "b": {"itemized": {"fields": [fact]}}}
    key = "a" if related else "b"
    criteria = _lookup_requirements(outcomes, [{"outcome": key, "field": "fact"}])
    assert criteria == {key: [fact, link] if related and enabled else [fact]}
    assert not link["required"]
    assert not _lookup_requirements(outcomes, [])


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_verified_form_progress_after_read_error(same, verified, wrapped, inspected, failed):
    rows = [ToolResult("a", "browser_run_task", "failed", {"session_id": "場",
        "pages": [{"status": "failed", "status_code": 404}]}),
        ToolResult("b", "browser_type_id", "failed" if failed else "completed", {
            "session_id": "場" if same else "他", "result": {
                "after_value": "京都", "ok": True, "verified": verified}})]
    if wrapped:
        rows.append(ToolResult("c", "code_mode", "completed", {"operations": [{"invocation_id": "b"}]}))
    if inspected:
        rows.append(ToolResult("d", "inspect_retained_evidence", "completed", {}))
    text = research_read_limits(SimpleNamespace(open_issues={"a": True}), rows)
    assert "404" in text and "京都" not in text
    assert ("verified the field" in text) == (same and verified and not failed)


@given(st.booleans(), st.booleans(), st.booleans(), st.integers(0, 15))
def test_writer_control_projection_keeps_receipts_and_states(writer, duplicate, disabled, count):
    from nullion.source_observation_contract import compact_source_observations

    control = {"tag": "BUTTON", "text": "五月" if duplicate else "六月", "selected": False,
               "disabled": disabled, "index": 0, "role": None, "value": ""}
    rows = [{"control_state": control, "quote": "五月", "value": "五月", "evidence_ref": f"E{i}"}
            for i in range(count)]
    packet = compact_source_observations({"result_kind": "source_observations", "observations": rows},
                                         reference_sources=writer)
    assert [row["evidence_ref"] for row in packet["observations"]] == [r["evidence_ref"] for r in rows]
    for row in packet["observations"]:
        expected = dict(control)
        if writer:
            expected.pop("role")
            if duplicate:
                expected.pop("text")
        assert row["control_state"] == expected and row["quote"] == "五月"
    assert control["text"] and "role" in control


@given(st.booleans(), st.sampled_from(["価格", "費用", "α"]))
def test_partial_page_context_keeps_uncertainty_once(context, label):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    field = ResearchItemField(label, "fact", None, statement="本日休業", page_context=context)
    other = ResearchItemField("別", "fact", None, statement="本日休業", page_context=context)
    item = ResearchItem("店", "https://example.test", (field, other), "", unconfirmed_eligibility=(label, "別"))
    text = render_research_items((item,))
    assert text.count(label) == text.count("別") == text.count("本日休業") == text.count("Not confirmed") == 1
    assert (label in text.split("本日休業")[0]) == context


@given(st.sampled_from(["browser_run_js", "browser_type_id", "browser_select_combobox"]), st.booleans())
def test_form_progress_requires_native_and_continuous_session(tool, closed):
    rows = [ToolResult("a", "browser_run_task", "failed", {"session_id": "場",
        "pages": [{"status": "failed", "status_code": 404}]}),
        ToolResult("b", "browser_close" if closed else "browser_snapshot", "completed",
                   {"scope": "session", "closed": "場", "closed_count": 1} if closed else {"session_id": "場"}),
        ToolResult("c", tool, "completed", {"session_id": "場", "result": {
            "after_value": "京都", "ok": True, "verified": True}})]
    text = research_read_limits(SimpleNamespace(open_issues={"a": True}), rows)
    assert ("verified the field" in text) == (not closed and tool != "browser_run_js")
