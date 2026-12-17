"""Read permissions and evidence must survive scope amendments and failed providers."""
from ipaddress import ip_address
from unittest.mock import patch
from urllib.error import HTTPError
from uuid import uuid4

from hypothesis import example, given, settings, strategies as st

from nullion.tools import ToolInvocation, ToolResult


@settings(deadline=None, max_examples=15)
@given(st.sampled_from(['地図', 'Biblioteca', 'مدينة']), st.lists(st.booleans(), max_size=4))
def test_browser_only_survives_amendments_without_hiding_the_native_reader(text, choices):
    from nullion.turn_context_policy import (ScopedTurnToolRegistry, TurnToolScopeDecision, build_turn_tool_evidence,
                                             _tool_scope_decision_from_payload, _tool_scope_decision_to_payload)
    from tests.test_turn_context_policy_tool_scope import _registry, _spec

    registry = _registry()
    for name in ('web_search', 'browser_read_pages', 'browser_run_task'):
        registry.register(_spec(name, ('web',)), lambda _: None)
    scoped = ScopedTurnToolRegistry(registry,
        evidence=build_turn_tool_evidence(user_message=text + ' https://museum.test/list', conversation_result=None),
        tool_scope_decision=TurnToolScopeDecision(valid=True, web_action='live_research',
            requested_tool_names=('web_search',), required_tool_names=('web_search',)))
    for idx, flag in enumerate([True, *choices]):
        args = {'capabilities': ['web'], 'browser_only': flag, 'public_source_scope': 'listed_items',
                'tool_names': ['web_search', 'browser_run_task'], 'required_tool_names': ['browser_run_task'],
                'evidence_policy': 'fresh', 'initial_public_search': [text],
                'required_outcomes': [{'id': 'x', 'description': text,
                                       'itemized': {'minimum': 2, 'fields': [{'id': 'v', 'label': text}]}}]}
        result, scoped = scoped.apply_scope_request(ToolInvocation(str(idx), 'request_tool_scope', 'u', args))
        assert result.status == 'completed', result
        assert result.output['browser_only'] and result.output['public_source_scope'] == 'listed_items'
        assert 'initial_public_search' not in result.output
        assert 'web_search' not in result.output['selected_tool_names'] and not scoped.can_invoke_tool('web_search')
        assert scoped.can_invoke_tool('browser_read_pages')
        saved = _tool_scope_decision_to_payload(scoped.turn_tool_scope_decision)
        restored = _tool_scope_decision_from_payload(saved)
        assert restored.browser_only and restored.public_source_scope == 'listed_items'
        from nullion.turn_context_policy import _validated_turn_tool_scope_decision
        validated = _validated_turn_tool_scope_decision(restored, evidence=scoped._evidence,
            registry=registry, active_connector_providers=())
        assert validated.browser_only and validated.public_source_scope == "listed_items"
        assert "web_search" not in validated.required_tool_names


@settings(deadline=None)
@given(st.sampled_from(['browser_run_task', 'browser_read_pages']),
       st.sampled_from(['before', 'actual', 'failed', 'other', 'stale', 'blocked', 'redirect', 'reused']))
def test_skill_usage_is_observed_after_selection_only(tool, mode):
    from nullion.skill_usage import BrowserSkillUsage

    start = 'https://artist.test/schedule'
    url = start + '/other' if mode in {'other', 'redirect'} else start
    skill = {'skill_id': 's', 'title': '予約', 'start_url': start}
    selection = ToolResult('s', 'request_tool_scope', 'completed', {'learned_browser_skill': skill})
    read = ToolResult('page', tool, 'failed' if mode == 'failed' else 'completed', {
        'result_kind': 'browser_page_collection', 'terminal_user_action_required': mode == 'blocked',
        'pages': [{'status': 'completed', 'page_url': url, 'requested_url': url if mode == 'other' else start,
                   'read_kind': 'text', 'reused_from': 'old' if mode == 'reused' else None}],
        'documents': [{'url': url, 'text': '展示'}]},
        response_requirements={'_retained_observation': True} if mode == 'stale' else None)
    observed = BrowserSkillUsage([read, selection] if mode == 'before' else [selection, read])
    assert observed.used == ({'s': '予約'} if mode in {'actual', 'redirect'} else {})
    if observed.used:
        assert not observed.observe(read)


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(['دليل', '資料', 'Événements']), st.booleans(), st.booleans())
def test_billing_failure_is_request_local_and_builtin_queries_report_provenance(text, alternate_owner, cancelled):
    from nullion import providers
    from nullion.tools import _build_web_search_handler, tool_execution_cancellation_scope

    request = str(uuid4())
    def invocation(i, owner='a', turn=request):
        return ToolInvocation(str(i), 'web_search', owner, {'query': text + str(i)}, capsule_id=str(uuid4()),
                              flow_context={'turn_id': turn})

    def denial(*_):
        raise HTTPError('https://search.test', 402, 'Payment required', {}, None)

    with (patch.object(providers, '_brave_web_search', side_effect=denial) as primary,
          patch('nullion.chat_backend._ddg_html_search', return_value=[]) as ddg,
          patch('nullion.chat_backend._bing_feed_search', return_value=[
              {'url': 'https://artist.test/detail', 'title': text, 'snippet': text}]) as secondary,
          patch('nullion.chat_backend._validate_fetch_url', return_value=None)):
        handler = _build_web_search_handler(providers.resolve_plugin_provider_kwargs(
            plugin_name='search_plugin', provider_name='brave_search_provider')['web_searcher'])
        first = handler(invocation(1))
        assert first.status == 'completed' and first.output['provider_status'] == 402
        assert first.output['search_engine'] == 'bing' and not first.output['provider_skipped']
        with tool_execution_cancellation_scope(lambda: cancelled):
            second = handler(invocation(2))
        assert (second.status == 'completed') != cancelled
        assert primary.call_count == 1 and ddg.call_count == secondary.call_count == 2 - int(cancelled)
        assert second.output['provider_skipped']
        third = handler(invocation(3, 'b') if alternate_owner else invocation(3, turn=str(uuid4())))
        assert third.status == 'completed' and primary.call_count == 2


@settings(deadline=None)
@example(order=["success", "denied"], status=401, recovered=False)
@given(st.permutations(['success', 'denied']), st.sampled_from([401, 402, 403]), st.booleans())
def test_one_success_cannot_mask_a_blocked_provider(order, status, recovered):
    from nullion.public_search_batch import search_provider_requires_action

    rows = {'success': {'status': 'completed'}, 'denied': {
        'status': 'failed', 'failure_scope': 'tool', 'status_code': status}}
    if recovered:
        rows['success']['search_engine'] = 'bing'
    record = ToolResult('a', 'web_search', 'completed', {'query_outcomes': [rows[k] for k in order]})
    assert search_provider_requires_action([record]) is not recovered
    from nullion.agent_turn.discovery import _itemized_lookup_route

    options = dict(explicit_targets=(), browser_available=True, stalled=False, results=[record])
    scope = {"selected_tool_names": ["browser_read_pages", "web_search"]}
    assert _itemized_lookup_route(scope, **options) == ("search" if recovered else "browser")
    assert _itemized_lookup_route({**scope, "public_source_scope": "supplied_only"}, **options) is None
    assert _itemized_lookup_route({**scope, "browser_only": True}, **options) == "browser"


@settings(deadline=None, max_examples=12)
@given(st.booleans(), st.booleans(), st.sampled_from([0, .5, 1.5]), st.booleans())
def test_document_readiness_obeys_original_budget(pdf, busy, budget, navigation_late):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from playwright.async_api import TimeoutError as PlaywrightTimeout
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend

    clock = [0.0]

    async def load(*_, **kwargs):
        clock[0] = budget + .1 if navigation_late else budget / 2

    hidden = AsyncMock(side_effect=PlaywrightTimeout("busy") if busy else None)
    page = SimpleNamespace(url="https://場所.example", wait_for_load_state=load, wait_for_function=hidden)
    tab = SimpleNamespace(page=page, pdf=pdf, document=page, pending_data={}, select_section=AsyncMock(), section=None)
    backend = SimpleNamespace(tabs={"s": tab})
    with patch("nullion.plugins.browser_plugin.public_page_reads.time", SimpleNamespace(monotonic=lambda: clock[0])):
        asyncio.run(PublicReadBackend.wait_for_document_load(backend, "s", budget))
    if budget and not pdf and not navigation_late:
        hidden.assert_awaited_once()
        assert hidden.await_args.kwargs['timeout'] == budget * 500
        assert 'aria-busy="true"' in hidden.await_args.args[0]
    else:
        hidden.assert_not_awaited()


@settings(deadline=None, max_examples=18)
@given(st.lists(st.integers(1, 5), min_size=1, max_size=16), st.integers(0, 16))
def test_review_only_reopens_when_new_evidence_was_displayed(source_ids, reviewed):
    from nullion.research_evidence_nodes import EvidenceReference, PublicationEvidence

    ledger = PublicationEvidence()
    refs = [EvidenceReference(str(index)) for index in range(len(source_ids))]
    ledger._source_by_id.update(zip(refs, source_ids))
    ledger.admit({"rows": refs[:reviewed]})
    seen = set(ledger.displayed_ids)
    assert ledger.new_sources(seen) == set()
    ledger.admit({"rows": refs[reviewed:]}, extend=True)
    assert ledger.new_sources(seen) == set(source_ids[reviewed:])
    assert not ledger.new_sources(ledger.displayed_ids)



@given(st.booleans(), st.booleans(), st.sampled_from(["same", "changed", "missing", "stale"]))
def test_search_resume_reuses_only_owned_provider_denials(batch, denied, mode):
    from nullion.public_search_batch import restore_provider_status, search_query_context, payment_required

    request = str(uuid4())
    owner = "web:資料"
    outcome = {"provider_status": 402 if denied else 503, "provider": "fixture"}
    receipt = ToolResult("q", "web_search", "failed", {"query_outcomes": [outcome]} if batch else outcome,
                         response_requirements={"_retained_observation": mode == "stale"})
    restore_provider_status(owner, {}, request, [] if mode == "missing" else [receipt])
    invocation = ToolInvocation("r", "web_search", owner if mode != "changed" else "web:other",
                                {"query": "天気"}, capsule_id=request)
    with search_query_context(invocation):
        assert payment_required("fixture") is (denied and mode == "same")
        assert not payment_required("another")


@settings(deadline=None)
@given(st.sampled_from(["browser_read_pages", "browser_run_task", "web_fetch", "browser_navigate"]),
       st.sampled_from(["https://museum.test/one?a=1", "https://museum.test/one?a=2", "https://museum.test/two"]),
       st.booleans())
def test_supplied_source_boundaries_are_enforced_before_dispatch(tool, extra, following):
    from nullion.turn_context_policy import TurnToolEvidence, _within_supplied_sources

    url = "https://museum.test/one?a=1"
    evidence = TurnToolEvidence(has_url_target=True, current_user_message="資料 " + url)
    args = {"url": extra}
    if tool == "browser_read_pages":
        args = {"pages": [{"url": url, "read_kind": "text"}, {"url": extra, "read_kind": "text",
                           **({"follow_link_text": "作品"} if following else {})}], "independent_pages": True}
    elif tool == "browser_run_task":
        args = {"url": url, "task": "資料を確認", "read_urls": [extra],
                "execution_kind": "adaptive_interaction" if following else "read"}
    permitted = extra == url and not (following and tool in {"browser_run_task", "browser_read_pages"})
    assert _within_supplied_sources(ToolInvocation("i", tool, "u", args), evidence) is permitted


@settings(deadline=None)
@given(st.sampled_from(["live", "blocked", "_retained_observation", "_native_reused_observation"]),
       st.booleans())
def test_skill_learning_and_live_status_use_the_same_delegated_receipt(mode, document):
    from nullion.skill_usage import BrowserSkillUsage
    from nullion.builder_reflector import browser_skill_evidence

    source = "https://booking.example.test/service/42"
    selected = ToolResult("s", "request_tool_scope", "completed", {"learned_browser_skill": {
        "skill_id": "slot", "title": "予約", "start_url": source}})
    payload = {"result_kind": "source_observations", "goal_status": "blocked" if mode == "blocked" else "done"}
    if document:
        payload["captured_documents"] = [{"record_kind": "captured_page_document", "source_url": source,
                                         "main_document_text": "確認済みの記録", "visible_text_verified": True}]
    else:
        payload["observations"] = [{"source_url": source, "value": "予約"}]
    row = ToolResult("r", "browser_run_task", "completed", payload, response_requirements={mode: True})
    observed = BrowserSkillUsage([selected, row])
    assert bool(observed.used) == (mode == "live")
    assert browser_skill_evidence([row]).reusable == bool(observed.used)


@settings(deadline=None, max_examples=8)
@given(st.sampled_from(["old", "current", "removed", "reassigned"]), st.booleans())
def test_skill_scope_rebinds_to_live_records_after_json_resume(mode, enabled):
    import json
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, TurnToolEvidence
    from nullion.skills import SkillRecord, BrowserSkillSource
    from nullion.memory import memory_owner_for_workspace
    from nullion.research_budget import capture_research_scope, restore_research_scope
    from tests.test_turn_context_policy_tool_scope import _registry, _spec

    registry = _registry()
    registry.register(_spec("browser_read_pages", ("web",)), lambda _: None)
    skill = SkillRecord("learnt", "予約", "確認", "検索", ["never copy saved instructions"],
        created_at=datetime.now(UTC), browser_source=BrowserSkillSource(memory_owner_for_workspace("a"),
                                                                       "https://example.test/one"))
    scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(browser_skills=(skill,)),
        tool_scope_decision=TurnToolScopeDecision())
    saved = json.loads(json.dumps(capture_research_scope(scoped)))
    assert saved["scope_evidence"]["browser_skills"] == ["learnt"]
    if mode == "old":
        saved["scope_evidence"]["browser_skills"] = [{"skill_id": "learnt", "title": "stale"}]
    skill.title = "現在"
    store = SimpleNamespace(skills={"learnt": skill} if mode != "removed" else {})
    with patch("nullion.connections.workspace_id_for_principal", return_value="b" if mode == "reassigned" else "a"), \
            patch.dict("os.environ", {"NULLION_SKILL_LEARNING_ENABLED": "1" if enabled else "0"}):
        restored = restore_research_scope(registry, saved, store=store, principal_id="web:owner")
        restored.list_tool_definitions()
    underlying = restored._delegate
    while not isinstance(underlying, ScopedTurnToolRegistry):
        underlying = underlying._delegate
    assert underlying._evidence.browser_skills == ((skill,) if mode in {"old", "current"} and enabled else ())



@given(st.sampled_from(["https://a.test/items", "https://d.test/x"]), st.booleans(), st.booleans())
def test_explicit_media_must_belong_to_supplied_or_captured_urls(page, captured, provide_html):
    from nullion.turn_context_policy import TurnToolEvidence, _within_supplied_sources
    from nullion.search_coverage import public_source_url

    url = "https://media.test/画像.png"
    args = {"page_url": page, "image_urls": [url]}
    if provide_html:
        args["html"] = "<img src='https://other.test/injected'>"
    invocation = ToolInvocation("i", "browser_image_collect", "u", args)
    evidence = TurnToolEvidence(has_url_target=True, current_user_message="資料 https://a.test/items")
    assert _within_supplied_sources(invocation, evidence,
        captured_media={public_source_url(url)} if captured else set()) == (
            captured and not provide_html and page == "https://a.test/items")


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["completed", "failed", "blocked_page", "mismatch"]),
       st.sampled_from(["京都", "القاهرة"]), st.integers(1, 3))
def test_media_authority_is_preserved_only_within_successful_same_turn_reads(status, label, amendments):
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, build_turn_tool_evidence
    from tests.test_turn_context_policy_tool_scope import _spec
    from nullion.tools import ToolRegistry

    source, image = "https://expo.test/1", "https://cdn.test/item.jpg"
    registry = ToolRegistry()
    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name,
            "failed" if status == "failed" else "completed", {
                "result_kind": "browser_page_collection",
                "pages": [{"page_url": source, "status": "denied" if status == "blocked_page" else "completed"}],
                "items": [{"title": label, "image_url": image,
                           "source_page_url": source if status != "mismatch" else source + "0"}]})
    registry.register(_spec("browser_read_pages", ("web",)), read)
    evidence = build_turn_tool_evidence(user_message=label + " " + source, conversation_result=None)
    decision = TurnToolScopeDecision(valid=True, web_action="live_research",
        public_source_scope="supplied_only", requested_tool_names=("browser_read_pages",))
    scoped = ScopedTurnToolRegistry(registry, evidence=evidence, tool_scope_decision=decision)
    result = scoped.invoke(ToolInvocation("read", "browser_read_pages", "u", {
        "pages": [{"url": source, "read_kind": "items"}], "independent_pages": True}))
    assert result.status == ("failed" if status == "failed" else "completed"), result
    assert bool(scoped._captured_media) == (status == "completed")
    for idx in range(amendments):
        result, scoped = scoped.apply_scope_request(ToolInvocation(f"add-{idx}", "request_tool_scope", "u", {
            "capabilities": ["web"], "tool_names": ["browser_read_pages"], "public_source_scope": "supplied_only",
            "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh"}))
        assert result.status == "completed", result
        assert bool(scoped._captured_media) == (status == "completed")
    assert not ScopedTurnToolRegistry(registry, evidence=evidence, tool_scope_decision=decision)._captured_media


@settings(deadline=None)
@given(st.sampled_from(["الطقس", "天気", "København"]), st.sets(st.sampled_from(
        ["market_quote", "memory_search", "chat_history_search", "web_search"])))
def test_available_read_tools_are_not_requested_work(label, installed):
    from nullion.turn_context_policy import build_turn_tool_evidence, turn_tool_registry_for_evidence
    from tests.test_turn_context_policy_tool_scope import _spec
    from nullion.tools import ToolRegistry

    registry = ToolRegistry()
    for name in installed | {"weather_forecast"}:
        registry.register(_spec(name), lambda _: None)
    scoped = turn_tool_registry_for_evidence(registry,
        evidence=build_turn_tool_evidence(user_message=label, conversation_result=None),
        model_client=None, user_message=label, skip_tool_scope_decision=True)
    assert scoped.can_invoke_tool("weather_forecast")
    assert not scoped.turn_tool_scope_decision.requested_tool_names
    assert not scoped.turn_tool_scope_decision.required_tool_names


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(["資料", "شاشة"]), st.sampled_from(["completed", "failed", "missing", "outside"]),
       st.booleans())
def test_supplied_only_visual_read_never_delegates(label, state, image):
    from functools import partial
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin import browser_use_worker as worker
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import BrowserReadFirstPolicy, browser_task_read_preflight
    from nullion.plugins.browser_plugin.browser_use_adapter import browser_task_handler
    from nullion.tools import ToolRegistry
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, build_turn_tool_evidence
    from tests.test_turn_context_policy_tool_scope import _spec

    source = "https://source.test/"
    reads = []

    def read(invocation):
        reads.append(invocation)
        return ToolResult(invocation.invocation_id, invocation.tool_name, state,
                          {"pages": [{"page_url": source, "status": state}]})

    owner = SimpleNamespace(_read_first_policy=BrowserReadFirstPolicy(), browser_read_pages=read)
    registry = ToolRegistry()
    registry.register(_spec("browser_run_task", ("web",)), browser_task_handler(lambda: object(),
        BrowserPolicy(), read_preflight=None if state == "missing" else partial(browser_task_read_preflight, owner)))
    evidence = build_turn_tool_evidence(user_message=label + " " + source, conversation_result=None)
    decision = TurnToolScopeDecision(valid=True, web_action="live_research",
        public_source_scope="supplied_only", requested_tool_names=("browser_run_task",))
    scoped = ScopedTurnToolRegistry(registry, evidence=evidence, tool_scope_decision=decision)
    with patch.object(worker, "run_isolated_browser_task", side_effect=AssertionError("unrestricted worker")) as agent:
        result = scoped.invoke(ToolInvocation("preflight", "browser_run_task", "operator", {
            "task": label, "url": source if state != "outside" else source + "other", "execution_kind": "read"},
            flow_context={"requested_artifact_extensions": [".png"] if image else [],
                          "source_artifact_delivery_requested": image}))
        agent.assert_not_called()
    denied = state in ("missing", "outside")
    assert len(reads) == int(not denied), result
    assert result.status == ("denied" if denied else state), result
    if not denied:
        strategy = result.output["strategy"]
        assert strategy["adaptive_browser_started"] is False
        step = strategy["continuation"].get("native_step")
        assert step == ({"tool_name": "browser_navigate", "arguments": {"url": source}} if image else None)


@settings(deadline=None, max_examples=32)
@example(address=ip_address("::"), suffix="", label="資料")
@given(st.ip_addresses(), st.sampled_from(["", ":8153/", ":8543/画像"]), st.sampled_from(["資料", "بيانات"]))
def test_explicit_address_stays_in_scope_without_granting_local_access(address, suffix, label):
    import pytest
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, BrowserPolicyViolation
    from nullion.task_frames import extract_url_target
    from nullion.turn_context_policy import _within_supplied_sources, build_turn_tool_evidence

    host = str(address) if address.version == 4 else f"[{address}]"
    url = f"https://{host}{suffix}"
    evidence = build_turn_tool_evidence(user_message=f"{label} {url}", conversation_result=None)
    assert evidence.has_url_target and extract_url_target(url).value == url
    assert not extract_url_target(host)
    assert _within_supplied_sources(ToolInvocation("read", "browser_navigate", "u", {"url": url}), evidence)
    policy = BrowserPolicy()
    policy.block_private = True
    if address.is_loopback or address.is_private:
        with pytest.raises(BrowserPolicyViolation):
            policy.check_url(url)


@settings(deadline=None, max_examples=10)
@given(st.lists(st.sampled_from(["old", "別", "previous"]), unique=True), st.sampled_from(["tab", "أخرى"]))
def test_supplied_capture_never_uses_a_tab_from_another_request(sessions, target):
    from unittest.mock import AsyncMock
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools

    backend = SimpleNamespace(screenshot=AsyncMock())
    browser = BrowserTools(backend, BrowserSessionPool(), BrowserPolicy())
    result = browser.browser_screenshot(ToolInvocation("shot", "browser_screenshot", "operator",
        {"session_id": target}, flow_context={"_runtime_supplied_sessions": tuple(sessions)}))
    assert result.status == "failed" and result.output["reason"] == "outside_supplied_sources"
    backend.screenshot.assert_not_awaited()



@settings(deadline=None, max_examples=18)
@given(st.booleans(), st.booleans(), st.integers(0, 3), st.sampled_from(["途中", "توقف"]))
def test_read_interruption_keeps_the_current_login_without_retrying_an_action(shared, loaded, steps, label):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence

    state = PageEvidence("test", BrowserPolicy())
    if loaded:
        state.pages.append({"url": "https://site.test/", "path": None, "text": label, "captured_at": 1})
    result = state.result(error=label, elapsed=1, steps=steps, done=False, shared_read=shared)
    continuation = result["continuation"]
    assert bool(continuation.get("preserve_session")) == (shared and loaded and not steps)
    if continuation.get("preserve_session"):
        assert "browser_run_task" not in continuation["tool_names"]
        assert continuation["source_url"] == state.pages[-1]["url"]
        assert "browser_read_pages" in continuation["tool_names"]
        assert result["captured_documents"][0]["main_document_text"] == label


@settings(deadline=None, max_examples=45)
@given(st.sampled_from(["別の便 37 円", "Viagem 42", "الوصول ١٢"]),
       st.sampled_from(["completed", "failed", "denied"]), st.booleans(), st.booleans(), st.booleans())
@example("別の便 37 円", "completed", False, True, True)
def test_only_current_complete_alternate_text_survives_an_interrupted_read(text, status, truncated, linked, current):
    from nullion.browser_verified_records import captured_browser_reply

    url = "https://alternative.example/price"
    source = "https://origin.example/options"
    handoff = ToolResult("primary", "browser_run_task", "completed", {
        "result_kind": "source_observations",
        "continuation": {"kind": "alternative_source", "source_url": source,
            "source_readiness_required": True, "tool_names": ["browser_read_pages"]}})
    capture = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": status, "page_url": url}, {"status": "completed", "page_url": source}],
        "documents": [{"url": url if linked else url + "2", "text": text, "truncated": truncated},
            {"url": source, "text": "不完全 999"}, {"url": url, "text": "x" * 181},
            {"url": url, "text": "a\nb"}]})
    reply = captured_browser_reply([handoff, capture],
        request_invocation_ids={"primary", "read"} if current else {"primary"})
    if current and linked and not truncated and status == "completed":
        body, count = reply
        assert not count and "origin.example" in body and url in body and body.count(text) == 1
        assert "不完全" not in body and "x" * 181 not in body
    else:
        assert reply is None


@settings(deadline=None, max_examples=15)
@given(st.integers(1, 30), st.integers(1, 6))
@example(5, 5)
def test_live_browser_results_preserve_the_captured_scope_across_checkpoint_boundaries(rows, pages):
    from nullion.browser_verified_records import (
        MAX_VERIFIED_PAGES, captured_browser_reply, verified_browser_pages, verified_page_capture)

    captures = []
    for index in range(pages):
        capture = verified_page_capture(page_url=f"https://shop{index}.test/offers", capture_time=index + 1,
            context=["木曜日"], fields=("title", "price_text"),
            rows=[{"title": f"行{index}番{n}号", "price_text": f"€{n}"} for n in range(rows)])
        captures.append(capture)
    result = ToolResult("read", "browser_read_pages", "completed", {"verified_pages": captures})
    saved = verified_browser_pages([result])
    assert len(saved) == min(MAX_VERIFIED_PAGES, pages)
    message, count = captured_browser_reply([result], previous=saved)
    assert count == pages
    for page in range(pages):
        for row in range(rows):
            assert message.count(f"行{page}番{row}号") == 1


@settings(deadline=None, max_examples=50)
@given(st.sets(st.sampled_from(("browser_read_pages", "browser_navigate", "browser_extract_text",
                               "browser_screenshot", "web_fetch", "web_search"))), st.booleans(), st.booleans())
@example({"browser_navigate", "browser_read_pages"}, True, False)
def test_discovery_instructions_never_grant_tools_from_saved_keys(names, has_key, enabled):
    from types import SimpleNamespace
    from nullion.web_research_policy import format_web_research_guidance

    registry = SimpleNamespace(list_specs=lambda: [SimpleNamespace(name=name) for name in names])
    settings_ = SimpleNamespace(enabled_plugins=("search_plugin",) if enabled else (),
        provider_bindings=[SimpleNamespace(capability="search_plugin", provider="brave_search_provider")])
    with patch.dict("os.environ", {"BRAVE_SEARCH_API_KEY": "test" if has_key else "",
                                   "NULLION_BRAVE_SEARCH_API_KEY": ""}):
        guidance = format_web_research_guidance(tool_registry=registry, settings=settings_) or ""
    assert ("Use web_search" in guidance) == ("web_search" in names)
    if has_key or not enabled:
        assert "without usable API credentials" not in guidance
    for reader in ("browser_navigate", "browser_read_pages", "browser_screenshot", "browser_extract_text", "web_fetch"):
        if reader not in names:
            assert reader not in guidance



@settings(deadline=None, max_examples=20)
@given(st.sampled_from([None, "https://other.test", "https://one.test/r?a=1#two",
                        "https://one.test/r?a=3#one", "https://one.test/r?a=1",
                        "https://one.test/r?a=1#one", "https://one.test/r%2F?a=1#one"]),
       st.sampled_from(["browser_click", "browser_type", "browser_run_js"]))
def test_supplied_tab_binds_the_observed_address_not_just_the_session(observed, tool):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from nullion.browser_capture_contract import captured_supplied_page
    from nullion.plugins.browser_plugin.browser_session import BrowserScreenshotResult, BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.turn_context_policy import TurnToolEvidence, _within_supplied_sources

    expected = "https://one.test/r?a=1#one"
    evidence = TurnToolEvidence(has_url_target=True, current_user_message="確認 " + expected)
    assert not _within_supplied_sources(ToolInvocation("i", tool, "u", {"session_id": "tab"}), evidence)
    shot = BrowserScreenshotResult(b"image", "viewport", "viewport", page_url=observed)
    assert captured_supplied_page(expected, shot) == (expected == observed)
    assert captured_supplied_page("https://one.test", BrowserScreenshotResult(
        b"image", "viewport", "viewport", page_url="https://one.test/"))
    assert not captured_supplied_page("https://one.test/a%2Fb", BrowserScreenshotResult(
        b"image", "viewport", "viewport", page_url="https://one.test/a/b"))
    if observed != expected:
        backend = SimpleNamespace(screenshot=AsyncMock(return_value=shot if observed else b"image"))
        browser = BrowserTools(backend, BrowserSessionPool(), BrowserPolicy())
        result = browser.browser_screenshot(ToolInvocation("shot", "browser_screenshot", "operator",
            {"session_id": "tab"}, flow_context={"browser_session_id": "tab",
                                                "_runtime_supplied_sessions": {"tab": expected}}))
        backend.screenshot.assert_awaited_once()
        assert result.status == "failed" and result.output.get("reason") == "outside_supplied_sources"
        assert not result.output.get("artifact_path")


@given(st.sampled_from(["X-Amz-Signature", "access_token", "token"]))
def test_signed_capture_keeps_the_record_but_never_the_secret(parameter):
    from nullion.browser_verified_records import captured_browser_reply, verified_page_capture

    capture = verified_page_capture(page_url=f"https://shop.test/offers?{parameter}=SENTINEL",
        capture_time=1, context=["金曜日"], fields=("title", "price_text"),
        rows=[{"title": "会員特典", "price_text": "€12"}])
    result = ToolResult("read", "browser_read_pages", "completed", {"verified_pages": [capture]})
    message, count = captured_browser_reply([result])
    assert count == 1 and "会員特典" in message and "€12" in message
    assert "SENTINEL" not in message


@settings(deadline=None, max_examples=18)
@given(st.sampled_from(["التفاصيل", "日程", "Orari"]),
       st.sampled_from(["browser_extract_text", "browser_navigate", "browser_open"]), st.booleans())
def test_explicit_reader_amendment_does_not_reselect_the_failed_batch(label, reader, required):
    from nullion.turn_context_policy import ScopedTurnToolRegistry, build_turn_tool_evidence
    from tests.test_turn_context_policy_tool_scope import _spec
    from nullion.tools import ToolRegistry

    registry = ToolRegistry()
    for name in ('browser_read_pages', reader, 'web_search'):
        registry.register(_spec(name, ('web',)), lambda _: None)
    scoped = ScopedTurnToolRegistry(registry,
        evidence=build_turn_tool_evidence(user_message=label, conversation_result=None))
    args = {'capabilities': ['web'], 'browser_only': True, 'evidence_policy': 'fresh',
            'tool_names': ['web_search', reader], 'required_tool_names': [reader] if required else [],
            'required_outcomes': [{'id': 'x', 'description': label,
                                   'itemized': {'minimum': 2, 'fields': [{'id': 'v', 'label': label}]}}]}
    first, scoped = scoped.apply_scope_request(ToolInvocation('1', 'request_tool_scope', 'u', args))
    assert first.status == 'completed' and first.output['selected_tool_names'] == ['browser_read_pages'], first
    second, scoped = scoped.apply_scope_request(ToolInvocation('2', 'request_tool_scope', 'u',
                                                               {**args, 'browser_only': False}))
    assert second.status == 'completed' and reader in second.output['selected_tool_names'], second
    assert scoped.can_invoke_tool(reader) and not scoped.can_invoke_tool('web_search')


@settings(deadline=None, max_examples=42)
@given(st.sampled_from(["", "supplied_only", "listed_items"]), st.booleans(),
       st.sampled_from(["partial", "failed", "denied", "approval_required", "blocked", "success", "invalid_tool_arguments", "unexecuted"]), st.booleans())
@example("", False, "invalid_tool_arguments", False)
@example("", False, "unexecuted", False)
@example("", False, "partial", False)
@example("listed_items", False, "partial", False)
@example("", False, "partial", True)
def test_scope_correction_tracks_current_public_reader_only(source, retained, outcome, recovered):
    from nullion.agent_turn.destinations import _reader_needs_scope_correction

    scope = {"public_source_scope": source, "evidence_policy": "retained" if retained else "fresh"}
    successful = {"status": "completed", "page_url": "https://example.org/資料"}
    page = {"status": "failed", "failure_reason": "source_timeout"}
    status = "completed" if outcome in {"partial", "blocked", "success"} else outcome
    results = [ToolResult("r", "browser_read_pages", status, {
        "result_kind": "browser_page_collection", "terminal_user_action_required": outcome == "blocked",
        "pages": [successful, page] if outcome != "success" else [successful]})]
    if outcome in ("invalid_tool_arguments", "unexecuted"):
        results = [ToolResult("r", "browser_read_pages", "failed",
            {"reason": outcome} if outcome == "invalid_tool_arguments" else {"executed": False})]
    if recovered:
        results.append(ToolResult("next", "browser_read_pages", "completed", {"pages": [successful]}))
    results.extend([ToolResult("cached", "browser_read_pages", "completed", {"pages": [page]},
                               response_requirements={"_native_reused_observation": True}),
                    ToolResult("batch", "code_mode", "completed", {})])
    expected = not retained and not recovered and source != "supplied_only" and outcome in {"partial", "failed"}
    assert _reader_needs_scope_correction(scope, results) == expected
    for status in ('failed', 'completed'):
        amended = [*results, ToolResult('selection', 'request_tool_scope', status, {})]
        assert not _reader_needs_scope_correction(scope, amended)


@given(st.sets(st.sampled_from(['browser_open', 'browser_read_pages', 'browser_find', 'browser_navigate',
                               'browser_extract_text', 'web_search', 'browser_click_id', 'list_crons'])))
def test_reader_correction_requires_an_alternative_and_does_not_replace_the_plan(available):
    from nullion.turn_context_policy import reader_amendment
    tool = {'input_schema': {'properties': {'tool_names': {'items': {'enum': sorted(available)}}}}}
    amendment = reader_amendment(tool)
    readers = available & {'browser_find', 'browser_navigate', 'browser_extract_text'}
    assert bool(amendment) == bool(readers)
    if amendment:
        schema = amendment['input_schema']
        assert set(schema['properties']) == {'capabilities', 'tool_names'}
        assert schema['additionalProperties'] is False
        assert schema['properties']['tool_names']['items']['enum'] == sorted(readers)
        assert tool['input_schema']['properties']['tool_names']['items']['enum'] == sorted(available)


@settings(deadline=None)
@given(st.sampled_from(['日付', 'موعد', 'Fecha']), st.booleans(), st.booleans())
def test_unchanged_shortlist_review_consumes_only_one_lookup_plan(label, improved, fresh):
    from nullion.agent_turn import discovery
    from nullion.research_budget import research_context
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    plan = dict(minimum=4, allow_alternative_items=True, fields=[
        dict(id='v', kind='fact', label=label, required=True, qualifies_item=True)])
    outcomes = {'x': dict(itemized=plan, description=label, status='pending', required=True)}

    def row(value):
        fields = (ResearchItemField(label, 'fact', value),)
        item = ResearchItem('甲', 'https://a.test/a', fields, '')
        return _VerifiedResearchItem(item, 'x', {}, _FieldReview.assess(plan, fields, None),
                                     ('x', item.source_url, ()))

    original = (row(None),)
    gaps = discovery._missing_itemized_search_plan(original, outcomes)
    turn = dict(retained_itemized_results=original, itemized_follow_up_started=True, itemized_search_plan=gaps)
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', label, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                            5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    url = 'https://a.test/new'
    with research_context() as budget:
        def review(items, submit):
            return discovery._decide_itemized_follow_up(
                {'destination_checks': [{'outcome': 'x', 'url': url}]} if submit else {},
                {url} if submit else set(), outcomes, tools, budget, [], {}, verified_items=items,
                request=label, continuation=discovery._ItemizedContinuation(turn, True, 'search', True))

        first = review(original, False)
        assert first['replan'] and first['search_only'] and not first['selected']
        turn.update(discovery._itemized_lookup_transition(turn, decision=first))
        assert not turn['itemized_dispatched_gaps']
        final = review((row('2026-12-17'),) if improved else original, fresh)
        assert final['publication'].progressed is improved
        assert final['exhausted'] is not improved
        assert bool(final['selected']) == fresh
        if fresh:
            assert [p['url'] for p in final['selected'][0]['input']['pages']] == [url]
        elif not improved:
            assert not final.get('replan') and final['verified_items'] == original


@given(st.sampled_from(['followed', 'direct', 'source_empty', 'source_error', 'source_timeout',
                        'ambiguous_detail_scope', 'expected_detail_heading_missing', 'reused']), st.booleans())
def test_discovery_skips_only_attempted_targets_after_receipt_restore(mode, reverse):
    from nullion.agent_turn.destinations import _current_read_targets, _unattempted_public_listing_links

    origin = 'https://arts.test/'
    alias, landed = origin + 'a#d=12', origin + 'a?d=12'
    other = origin + 'b#d=12'
    search = ToolResult('s', 'web_search', 'completed', {
        'result_kind': 'public_search_results', 'query': '舞台',
        'results': [{'title': '舞台', 'url': url} for url in (alias, other)]})
    page = dict(requested_url=alias, page_url=landed, status='completed', read_kind='text')
    if mode in {'followed', 'reused'}:
        page.update(requested_url=landed, followed_link={'source_url': origin, 'destination_url': alias})
        if mode == 'reused':
            page['reused_from'] = 'prior'
    elif mode in {'ambiguous_detail_scope', 'expected_detail_heading_missing'}:
        page.update(status='failed', failure_reason=mode, page_url=alias, read_kind='detail')
    elif mode != 'direct':
        page.update(status='failed', failure_reason=mode, page_url=None)
    browser = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [page],
        'documents': [{'url': landed, 'text': '図録', 'atomic_text_capture': True}]})
    results = [browser, search] if reverse else [search, browser]
    attempted = mode in {'followed', 'direct', 'source_empty', 'source_error', 'source_timeout'}
    assert (alias in _current_read_targets(results)) == attempted
    restored = _unattempted_public_listing_links(results, {})
    assert restored == ({other} if attempted else {alias, other})
    metadata = {'r': {'arguments': {'pages': [{'url': page['requested_url'], 'read_kind': page['read_kind']}]}}}
    assert _unattempted_public_listing_links(results, metadata) == restored


@given(st.booleans(), st.integers(min_value=0, max_value=3))
def test_invalid_page_arguments_repair_the_invocation_before_navigation(flag, index):
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.browser_reads import read_pages
    from nullion.tool_repair_contract import tool_repair_kind
    from nullion.agent_turn.recovery import _should_block_failed_tool_during_recovery

    pages = [{'url': f'https://example.org/{n}', 'read_kind': 'text'} for n in range(4)]
    pages[index]['retain_link_source'] = flag
    call = SimpleNamespace(invocation_id='a', tool_name='browser_read_pages',
                           arguments={'pages': pages, 'independent_pages': True})
    receipt = read_pages(None, call)
    assert tool_repair_kind(receipt) == 'correct_arguments'
    assert receipt.output['executed'] is False
    assert not _should_block_failed_tool_during_recovery(receipt)
    assert receipt.output['validation'][0]['loc'] == ('pages', index, 'retain_link_source')
    assert 'input' not in receipt.output['validation'][0]

    from nullion.agent_turn.destinations import _unattempted_public_listing_links
    search = ToolResult('s', 'web_search', 'completed', {
        'result_kind': 'public_search_results', 'results': [{'url': p['url']} for p in pages]})
    metadata = {'a': {'arguments': call.arguments}}
    assert _unattempted_public_listing_links([search, receipt], metadata) == {p['url'] for p in pages}
    denied = ToolResult('a', call.tool_name, 'denied', {'executed': False})
    assert not _unattempted_public_listing_links([search, denied], metadata)


@given(st.sampled_from(['same', 'previous', 'mixed', 'visited']), st.booleans(), st.sampled_from(['図録', 'کتاب', 'catálogo']), st.booleans())
@settings(deadline=None)
def test_same_shortfall_uses_unread_hits_before_another_query(mode, has_hits, label, exhausted):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _select_itemized_action
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    for name, batch in [('browser_read_pages', ('pages', 'independent_pages')), ('web_search', None)]:
        tools.register(ToolSpec(name, label, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                                independent_batch=batch), lambda _: None)
    url = 'https://arts.test/catalogue'
    same_gap = mode == 'same'
    hits = [{'url': url, 'title': label}] if has_hits else []
    results = [ToolResult('s', 'web_search', 'completed', {
        'result_kind': 'public_search_results', 'query': label, 'results': hits})]
    outcomes = {'x': {'required': True, 'status': 'pending',
        'itemized': {'minimum': 4, 'fields': [], 'allow_alternative_items': True}}}
    gap = {'outcome': 'x', 'gap_id': 'count', 'subject': None, 'remaining_items': 4}
    turn = dict(tool_registry=tools, tool_results=results, workflow_checkpoint=SimpleNamespace(outcomes=outcomes),
                itemized_dispatched_gaps=(dict(gap, gap_id='previous' if mode == 'previous' else 'count'),),
                itemized_fact_search_targets={label: None}, itemized_fact_search_id='first',
                invocation_metadata={'s': {'tool_use_id': 'first'}})
    if mode == 'mixed':
        turn['itemized_dispatched_gaps'] += (dict(gap, gap_id='second', outcome='y'),)
        turn['itemized_fact_search_targets'][label + ' III'] = None
    if mode == 'visited':
        results.append(ToolResult('r', 'browser_read_pages', 'completed', {'pages': [
            {'requested_url': url, 'page_url': url, 'status': 'completed', 'read_kind': 'text'}]}))
        turn['invocation_metadata']['r'] = {'arguments': {'pages': [{'url': url}]}}
        turn['itemized_fact_read_id'] = 'r'
    with research_context() as budget:
        state = dict(exhausted=exhausted, verified_items=(), unopened_links=set(), registry=tools,
            results=results, outcomes=outcomes, budget=budget, publication=SimpleNamespace(turn=turn),
            scope={'selected_tool_names': ['web_search', 'browser_read_pages']},
            search_options=dict(allow_search=True, gaps=(gap,), presented_gaps=(gap,)),
            submission={'search_queries': [{'query': label + ' II', 'gap_id': 'count'}]})
        result = _select_itemized_action(state)
        if exhausted and same_gap and has_hits:
            assert result['selected']
    if exhausted and mode == 'visited':
        assert not result.get('selected')
        return
    action = result['selected'][0]
    assert action['name'] == ('browser_read_pages' if same_gap and has_hits else 'web_search')
    if same_gap and has_hits:
        assert [page['url'] for page in action['input']['pages']] == [url]


@settings(deadline=None)
@given(st.sampled_from(['日付', 'موعد', 'Fecha']), st.integers(min_value=1, max_value=8), st.booleans())
def test_destination_read_allows_one_browser_shortfall_lookup(label, count, available):
    from nullion.agent_turn import discovery
    from nullion.research_budget import research_context
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    plan = dict(minimum=count, allow_alternative_items=True, fields=[
        dict(id='v', kind='fact', label=label, required=True, qualifies_item=True)])
    outcomes = {'x': dict(itemized=plan, description=label, status='pending', required=True)}

    def row(value):
        fields = (ResearchItemField(label, 'fact', value),)
        item = ResearchItem('甲', 'https://a.test/a', fields, '')
        return _VerifiedResearchItem(item, 'x', {}, _FieldReview.assess(plan, fields, None),
                                     ('x', item.source_url, ()))

    original = (row(None),)
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', label, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                            5, independent_batch=('pages', 'independent_pages')), lambda _: None)

    turn = dict(retained_itemized_results=original, itemized_follow_up_started=True, itemized_fact_read_id='read')
    with research_context() as budget:
        def review():
            return discovery._decide_itemized_follow_up(
                {}, set(), outcomes, tools, budget, [], {}, verified_items=original, request=label,
                continuation=discovery._ItemizedContinuation(turn, False, 'browser', available))

        first = review()
        assert bool(first.get('replan')) is available
        if available:
            assert first['search_only'] and not first['selected']
            turn.update(discovery._itemized_lookup_transition(turn, decision=first))
            assert any(g.get('remaining_items') == count for g in turn['itemized_search_plan'])
            assert not review().get('replan')


@settings(deadline=None)
@given(st.sampled_from(['日付', 'موعد', 'Fecha']), st.integers(min_value=2, max_value=8), st.booleans())
def test_partial_findings_keep_shared_citations_and_omit_planner_copy(label, count, shared):
    from nullion.request_outcomes import incomplete_research_reply
    from nullion.workflow_recovery import WorkflowCheckpoint

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal', outcomes={
        'x': dict(description='internal description', required=True, status='pending', kind='fact')})
    urls = [f'https://example.org/{0 if shared else i}' for i in range(count)]
    rows = [f'{label} {i} — {url}' for i, url in enumerate(urls)]
    text = incomplete_research_reply(checkpoint, rows)
    assert all(f'{label} {i}' in text for i in range(count))
    assert all(text.count(url) == 1 for url in urls)
    assert 'internal description' not in text and 'What I verified' not in text and ' —\n' not in text
    assert 'part of your request' in text


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['価格', 'Prix', 'الموقع']))
def test_blocked_page_can_only_supply_independently_captured_fields(executed, visible, action, label):
    from nullion.request_outcomes import apply_scope, research_outcomes_supported
    from nullion.workflow_recovery import WorkflowCheckpoint

    receipt = ToolResult('r', 'browser_read_pages', 'completed', {
        'goal_status': 'blocked', 'executed': executed, 'terminal_user_action_required': action,
        'result_kind': 'source_observations', 'observations': [], 'captured_documents': [
            {'record_kind': 'captured_page_document', 'main_document_text': label, 'visible_text_verified': visible}]})
    declaration = {'required_outcomes': [{'id': 'x', 'description': label}]}
    for pointer, value in [('/captured_documents/0/main_document_text', label), ('/goal_status', 'blocked')]:
        args = dict(declaration, outcome_updates=[dict(id='x', status='verified', evidence=[
            dict(invocation_id='r', json_pointer=pointer, value=value)])])
        try:
            outcomes = apply_scope({}, args, [receipt])
        except ValueError:
            supported = False
        else:
            supported = research_outcomes_supported(WorkflowCheckpoint('w','c','g', outcomes=outcomes),
                                                    [receipt], lambda _: False)
        assert supported == (executed and visible and not action and value == label)


@given(st.booleans(), st.booleans(), st.sampled_from(['Dec 18', '18 décembre', '2026-12-18']))
@settings(deadline=None)
def test_only_current_listing_day_leads_implicit_reads(opened, same_page, label):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _calendar_destinations

    base = 'https://arts.test/calendar'
    selected = base + '?d=2026-12-18'
    links = [dict(text=label, url=selected), dict(text=label, url=base + '?d=2026-12-19'),
             dict(text=label, url=base + '/other?d=2026-12-18')]
    results = [ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection',
        documents=[dict(url=base, links=links)], pages=[dict(page_url=base, status='completed', read_kind='text')]))]
    field = dict(date_window=dict(match='schedule', start='2026-12-18', end='2026-12-18'))
    outcomes = {'x': dict(status='pending', required=True, itemized=dict(fields=[field]))}
    item = SimpleNamespace(outcome_id='x', presentation=SimpleNamespace(source_url=base if same_page else base + '/b'),
                           field_status=lambda _: SimpleNamespace(unanswered_fields=[field]))
    unopened = {link['url'] for link in links} - ({selected} if opened else set())
    assert list(_calendar_destinations([item], outcomes, unopened, results)) == (
        [selected] if same_page and not opened else [])


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['18 décembre', 'Dec 18']))
def test_calendar_from_companion_capture_keeps_explicit_reads(shared, multiple, reverse, label):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _select_itemized_action
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    base, companion, explicit = 'https://museum.org/list', 'https://arts.org/list', 'https://museum.org/event'
    day = companion + '?d=2026-12-18'
    wrong = companion + '?d=2026-12-19'
    docs = [dict(url=base), dict(url=companion, links=[dict(url=day, text=label), dict(url=wrong, text='Dec 19')])]
    if reverse:
        docs.reverse()
    results = [ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection',
        documents=docs, pages=[dict(page_url=d['url'], status='completed', read_kind='text') for d in docs]))]
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', label, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                            independent_batch=('pages', 'independent_pages')), lambda _: None)
    field = dict(date_window=dict(match='schedule', start='2026-12-18', end='2026-12-18'))
    outcomes = {'x': dict(status='pending', required=True, itemized=dict(fields=[field], allow_alternative_items=shared))}
    if multiple:
        outcomes['y'] = dict(outcomes['x'])
    item = SimpleNamespace(outcome_id='x', presentation=SimpleNamespace(source_url=base),
                           field_status=lambda _: SimpleNamespace(unanswered_fields=[field]))
    with research_context() as budget:
        result = _select_itemized_action(dict(verified_items=(item,), results=results, outcomes=outcomes,
            unopened_links={explicit, day, wrong}, registry=tools, budget=budget,
            submission={'destination_checks': [{'url': explicit, 'outcome': 'x'}]}))
    assert [page['url'] for page in result['selected'][0]['input']['pages']] == (
        [explicit, day] if shared and not multiple else [explicit])


@settings(deadline=None)
@given(st.sampled_from(['document_create', 'file_write']), st.booleans(), st.sampled_from(['BBB', '東京', 'βήτα']))
def test_rejected_content_never_marks_an_uncertain_write(tool, existing, missing):
    from tempfile import TemporaryDirectory
    from pathlib import Path
    from types import SimpleNamespace
    from nullion.tools import _build_document_create_handler, _build_file_write_handler, ToolSideEffectClass
    from nullion.code_mode import remember_unconfirmed_write

    with TemporaryDirectory() as root:
        path = Path(root) / 'report.html'
        if existing:
            path.write_text('previous')
        if tool == 'document_create':
            handler = _build_document_create_handler(workspace_root=Path(root))
            args = dict(output_path=str(path), title='資料', sections=[dict(heading='AAA', body='47')])
        else:
            handler = _build_file_write_handler(allowed_roots=(Path(root),))
            args = dict(path=str(path), content='<html><body>AAA</body></html>')
        result = handler(ToolInvocation('r', tool, 'web:operator', args, flow_context={
            'required_artifact_extensions': ['.html'], 'required_artifact_content_tokens': ['AAA', missing]}))
        assert result.output['missing_required_content_tokens'] == [missing]
        spec = SimpleNamespace(side_effect_class=ToolSideEffectClass.WRITE)
        assert not remember_unconfirmed_write(result, spec, args)
        assert (path.read_text() if path.exists() else None) == ('previous' if existing else None)
        assert remember_unconfirmed_write(ToolResult('s', tool, 'failed', {}), spec, args)


@given(st.booleans(), st.sampled_from(['東京', 'ΔΕ', 'ABC']), st.booleans())
def test_report_body_preview_and_required_keys_agree(explicit, symbol, truncated):
    from tempfile import TemporaryDirectory
    from pathlib import Path
    from nullion.artifact_validation import missing_required_artifact_content_tokens
    from nullion.agent_turn.reports import _completion_review_artifact_text
    from nullion.tools import _build_file_write_handler

    body = '<html><title>XYZ</title><style>XYZ</style>' + ('<body>' if explicit else '')
    body += f'<main><b>{symbol}</b><script>XYZ</script><svg><style>XYZ</style><script>XYZ</script><text>DEF</text></svg></main>'
    if not truncated:
        body += ('</body>' if explicit else '') + '</html>'
    with TemporaryDirectory() as root:
        path = Path(root) / 'report.html'
        path.write_text(body)
        text, _ = _completion_review_artifact_text(path, limit=200)
        assert symbol in text and 'DEF' in text and 'XYZ' not in text
        assert missing_required_artifact_content_tokens(body, suffix='.html', required_tokens=[symbol, 'XYZ']) == ('XYZ',)
        if truncated:
            result = _build_file_write_handler(allowed_roots=(Path(root),))(
                ToolInvocation('r', 'file_write', 'web:operator', dict(path=str(path), content=body)))
            assert result.output['reason'] == 'incomplete_html_document' and result.output['executed'] is False
