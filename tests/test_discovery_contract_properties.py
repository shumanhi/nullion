"""Read permissions and evidence must survive scope amendments and failed providers."""
from collections import Counter
from ipaddress import ip_address
import pytest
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


@settings(deadline=None, max_examples=40)
@given(st.booleans(), st.booleans(), st.sampled_from([0, .5, 1.5]), st.booleans(), st.booleans())
def test_document_readiness_obeys_original_budget(pdf, busy, budget, navigation_late, forwarded):
    """Only a page that forwarded without showing content adds one wait, of half the budget."""
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from playwright.async_api import TimeoutError as PlaywrightTimeout
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend

    clock = [0.0]

    async def load(*_, **kwargs):
        clock[0] = budget + .1 if navigation_late else budget / 2
        tab.documents += forwarded

    hidden = AsyncMock(side_effect=PlaywrightTimeout("busy") if busy else None)
    page = SimpleNamespace(url="https://場所.example", wait_for_load_state=load, wait_for_function=hidden)
    tab = SimpleNamespace(page=page, pdf=pdf, document=page, pending_data={}, select_section=AsyncMock(), section=None,
                          documents=0, navigating=None)
    backend = SimpleNamespace(tabs={"s": tab})
    with patch("nullion.plugins.browser_plugin.public_page_reads.time", SimpleNamespace(monotonic=lambda: clock[0])):
        asyncio.run(PublicReadBackend.wait_for_document_load(backend, "s", budget))
    waits = 0 if not budget or pdf else int(not navigation_late) + int(forwarded and (busy or navigation_late))
    assert hidden.await_count == waits
    for call in hidden.await_args_list:
        assert call.kwargs['timeout'] == budget * 500
        assert 'aria-busy="true"' in call.args[0]


@given(st.booleans(), st.booleans(), st.sampled_from(["same", "changed", "missing", "stale"]))
def test_search_resume_reuses_only_owned_provider_denials(batch, denied, mode):
    from nullion.public_search_batch import provider_unavailable, restore_provider_status, search_query_context

    request = str(uuid4())
    owner = "web:資料"
    outcome = {"provider_status": "timeout" if denied else None, "provider": "fixture"}
    receipt = ToolResult("q", "web_search", "failed", {"query_outcomes": [outcome]} if batch else outcome,
                         response_requirements={"_retained_observation": mode == "stale"})
    restore_provider_status(owner, {}, request, [] if mode == "missing" else [receipt])
    invocation = ToolInvocation("r", "web_search", owner if mode != "changed" else "web:other",
                                {"query": "天気"}, capsule_id=request)
    with search_query_context(invocation):
        assert provider_unavailable("fixture") is (denied and mode == "same")
        assert not provider_unavailable("another")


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
    from nullion.skills import SiteStep

    skill = SkillRecord("learnt", "予約", "確認", "検索", ["never copy saved instructions"],
        created_at=datetime.now(UTC), browser_source=BrowserSkillSource(memory_owner_for_workspace("a"),
                                                                       "https://example.test/one",
                                                                       steps=(SiteStep("button", "日付", "click"),)))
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
        turn.update(discovery._research_transition(turn, decision=first))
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
    pages[index]['retain_link_source'] = [flag]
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
        turn['itemized_fact_read_ids'] = ('r',)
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

    turn = dict(retained_itemized_results=original, itemized_follow_up_started=True, itemized_fact_read_ids=('read',))
    with research_context() as budget:
        def review():
            return discovery._decide_itemized_follow_up(
                {}, set(), outcomes, tools, budget, [], {}, verified_items=original, request=label,
                continuation=discovery._ItemizedContinuation(turn, False, 'browser', available))

        first = review()
        assert bool(first.get('replan')) is available
        if available:
            assert first['search_only'] and not first['selected']
            turn.update(discovery._research_transition(turn, decision=first))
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


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(["資料", "Horaires", "مواعيد"]), st.booleans(), st.booleans(),
       st.permutations(["browser_navigate", "browser_snapshot", "browser_extract_text"]))
def test_read_selection_keeps_only_active_requirements_on_extension(label, supplied, browser_only, extra):
    from nullion.agent_turn.discovery import _itemized_lookup_route
    from nullion.tools import ToolRegistry, ToolSideEffectClass
    from nullion.turn_context_policy import ScopedTurnToolRegistry, build_turn_tool_evidence
    from tests.test_turn_context_policy_tool_scope import _spec

    registry = ToolRegistry()
    for name in ["browser_open", "browser_read_pages", "browser_extract_items", "web_search", *extra]:
        spec = _spec(name, ("web",))
        if name == "browser_open":
            spec.side_effect_class = ToolSideEffectClass.WRITE
        registry.register(spec, lambda _: None)
    evidence = build_turn_tool_evidence(user_message=label, conversation_result=None)
    scoped = ScopedTurnToolRegistry(registry, evidence=evidence)
    original = {"capabilities": ["web"], "evidence_policy": "fresh", "browser_only": browser_only,
                "tool_names": ["browser_open", "browser_read_pages", "browser_extract_items"],
                "required_tool_names": ["browser_open", "browser_read_pages"]}
    first, scoped = scoped.apply_scope_request(ToolInvocation("1", "request_tool_scope", "u", original))
    assert first.status == "completed"
    assert "browser_open" in first.output["selected_tool_names"]
    for index in (2, 3):
        amendment = {"capabilities": ["web"], "tool_names": list(extra)}
        updated, scoped = scoped.apply_scope_request(ToolInvocation(str(index), "request_tool_scope", "u", amendment))
        assert updated.status == "completed"
        active = updated.output
        required = {"browser_read_pages", "browser_open"}
        assert required <= set(active["available_tools"]) and required <= set(active["required_tool_names"])
        assert "browser_read_pages" in active["selected_tool_names"]
        assert not {"browser_open", "browser_extract_items", "web_search"}.intersection(active["selected_tool_names"])
        assert set(active["selected_tool_names"]) <= set(active["available_tools"])
        lookup = _itemized_lookup_route(active, explicit_targets=["https://example.test"] if supplied else (),
                                        browser_available=True, stalled=False)
        assert lookup == (None if supplied else "browser")
        assert _itemized_lookup_route(active, explicit_targets=(), browser_available=False, stalled=False) is None


@settings(deadline=None)
@given(st.sampled_from(["札幌", "موقع", "Öffnungszeiten"]), st.booleans(), st.booleans())
def test_discovery_from_interactive_scope(text, direct, browser_only):
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, build_turn_tool_evidence
    from tests.test_turn_context_policy_tool_scope import _registry, _spec
    registry = _registry()
    for name in ("web_search", "browser_read_pages", "browser_run_task"):
        registry.register(_spec(name, ("web",)), lambda _: None)
    scoped = ScopedTurnToolRegistry(registry,
        evidence=build_turn_tool_evidence(user_message=text + (" https://example.org" if direct else ""),
                                         conversation_result=None),
        tool_scope_decision=TurnToolScopeDecision(valid=True, web_action="live_research"))
    args = dict(capabilities=["web"], tool_names=["browser_run_task"], required_tool_names=["browser_run_task"],
                evidence_policy="fresh", browser_only=browser_only, required_outcomes=[
                    dict(id="x", description=text, kind="fact", itemized=dict(minimum=2, allow_alternative_items=True,
                         fields=[dict(id="y", label=text)]))])
    result, _ = scoped.apply_scope_request(ToolInvocation("id", "request_tool_scope", "u", args))
    assert result.status == "completed", result
    assert ("web_search" in result.output["selected_tool_names"]) == (not direct and not browser_only)


@settings(deadline=None)
@given(st.sampled_from([("brave_search_provider", "api.search.brave.com"),
                        ("google_search_provider", "www.googleapis.com"),
                        ("perplexity_search_provider", "api.perplexity.ai"),
                        ("duckduckgo_search_provider", "api.duckduckgo.com"),
                        ("builtin_search_provider", "html.duckduckgo.com")]), st.booleans())
def test_search_boundary_follows_adapter(binding, batch):
    from nullion.providers import resolve_plugin_provider_kwargs
    from nullion.tools import ToolRegistry, register_search_plugin, ToolExecutor
    from unittest.mock import Mock
    registry = register_search_plugin(ToolRegistry(), **resolve_plugin_provider_kwargs(
        plugin_name="search_plugin", provider_name=binding[0]))
    executor = ToolExecutor(store=Mock(), registry=registry)
    inv = ToolInvocation("i", "web_search", "u",
        {"queries": ["例", "δοκιμή"], "independent_queries": True} if batch else {"query": "例"},
        flow_context={"search_endpoint": "https://fake.test/"})
    from nullion.tool_boundaries import extract_boundary_facts
    bound = executor._bind_search_provider(inv, registry.get_spec("web_search"))
    assert extract_boundary_facts(bound)[0].target == f"https://{binding[1]}/*"


@settings(deadline=None)
@given(st.sampled_from(["ask", "grant", "deny"]), st.booleans())
def test_search_failover_obeys_destination_permits(mode, batch):
    from datetime import UTC, datetime
    from nullion import providers
    from nullion.approvals import BoundaryPermit
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode, GLOBAL_PERMISSION_PRINCIPAL
    from nullion.runtime_store import RuntimeStore
    from nullion.tools import ToolExecutor, ToolRegistry, register_search_plugin

    store = RuntimeStore()
    now = datetime.now(UTC)
    network = BoundaryKind.OUTBOUND_NETWORK
    def rule(host, action):
        store.add_boundary_policy_rule(BoundaryPolicyRule(host, GLOBAL_PERMISSION_PRINCIPAL, network, action, host, "u", now))
    store.add_boundary_permit(BoundaryPermit("primary", "p", "u", network, "brave.com", "u", now))
    rule("bing.com", PolicyMode.DENY)
    if mode == "grant":
        store.add_boundary_permit(BoundaryPermit("one", "a", "u", network, "duckduckgo.com", "u", now))
    if mode == "deny":
        rule("duckduckgo.com", PolicyMode.DENY)
    args = {"queries": ["資料", "مدينة"], "independent_queries": True} if batch else {"query": "資料"}
    with (patch.object(providers, "_brave_web_search", side_effect=HTTPError("https://search.test", 402, "", {}, None)) as primary,
          patch("nullion.chat_backend._ddg_html_search", return_value=[
              {"url": "https://artist.test/", "title": "資料", "snippet": "詳細"}]) as ddg,
          patch("nullion.chat_backend._bing_feed_search") as bing,
          patch("nullion.chat_backend._validate_fetch_url", return_value=None)):
        registry = register_search_plugin(ToolRegistry(), **providers.resolve_plugin_provider_kwargs(
            plugin_name="search_plugin", provider_name="brave_search_provider"))
        executor = ToolExecutor(store=store, registry=registry)
        result = executor.invoke(ToolInvocation("id", "web_search", "u", args))
        assert not bing.called and ddg.called == (mode == "grant"), result
        assert all(p.uses_remaining == 0 for p in store.list_boundary_permits())
        if mode == "grant":
            assert result.status == "completed"
        elif mode == "ask":
            assert result.output.get("requires_approval") and "duckduckgo.com" in result.output["target"], result
            from nullion.public_search_batch import restore_provider_status
            before = primary.call_count
            resumed = str(uuid4())
            restore_provider_status("u", {}, resumed, [result])
            store.add_boundary_permit(BoundaryPermit("resume", "b", "u", network, "duckduckgo.com", "u", now))
            reply = executor.invoke(ToolInvocation("retry", "web_search", "u", args, capsule_id=resumed))
            assert reply.status == "completed" and primary.call_count == before and ddg.called, reply
            assert all(p.uses_remaining == 0 for p in store.list_boundary_permits())
        else:
            assert result.status == "denied" and not result.output.get("requires_approval")


@given(st.sampled_from(["資料", "نتائج", "Αρχείο"]), st.booleans(),
       st.sampled_from(["completed", "failed", "denied"]), st.booleans(), st.booleans(), st.booleans())
def test_planned_read_stops_gathering_on_owned_terminal_receipts(label, matched, status, captured, denied, partial):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context

    url = "https://example.test/item"
    receipt = ToolResult("receipt", "browser_read_pages", status, {
        "result_kind": "browser_page_collection",
        "pages": [{"page_url": url, "status": status}] + ([{"status": "failed"}] if partial else []),
        "documents": [{"url": url, "text": label}] if captured else [],
    })
    turn = {"public_read_batch": ("details", ("read",)),
            "invocation_metadata": {"receipt": {"tool_use_id": "read" if matched else "other"}}}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, [receipt], None, {}, denied)
        assert budget.writing() == matched
        assert receipt.status == status  # Publication does not promote failures to evidence.


@given(st.lists(st.tuples(st.integers(0, 12), st.booleans(), st.booleans()), max_size=30))
def test_directory_selection_orders_captured_headings_without_duplicate_reads(entries):
    from nullion.agent_turn.discovery import _listing_destinations

    rows = [{"url": f"https://example.test/{i}", "content_link": content, "heading": heading}
            for i, content, heading in entries]
    chosen = list(_listing_destinations(rows))
    heads = {row["url"] for row in rows if row["content_link"] and row["heading"]}
    assert set(chosen) == {row["url"] for row in rows if row["content_link"]}
    assert len(chosen) == len(set(chosen))
    assert set(chosen[:len(heads)]) == heads


@settings(deadline=None)
@given(st.sampled_from(["営業時間", "ساعات العمل", "Öffnungszeiten"]), st.integers(0, 4), st.randoms())
def test_a_lists_other_views_never_take_the_place_of_its_items(label, items, order):
    from nullion.agent_turn.discovery import _listing_destinations

    origin = "https://example.test/search?q=1"
    heads = [{"url": f"https://example.test/place/{i}?s=1", "title": f"名 {i}", "heading": True} for i in range(items)]
    views = [{"url": f"https://example.test/search?q={label}{i}", "title": f"{label} {i}"} for i in range(4)]
    other = [{"url": "https://example.test/visit", "title": label},
             {"url": "https://example.test/search?q=ref", "title": label, "record_ref": "r"}]
    rows = [{**row, "content_link": True, "source_page_url": origin} for row in (*heads, *views, *other)]
    order.shuffle(rows)
    plan = {"id": "a", "description": label, "itemized": {"fields": [{"id": "f", "kind": "fact", "label": label}]}}
    slots = Counter(a=3)
    chosen = list(_listing_destinations(rows, [plan], assignments={}, slots=slots, leads={}))
    assert sorted(chosen) == sorted({row["url"] for row in rows})
    if items > 1:
        # A page without a list, and a link that belongs to a record, keep their places.
        assert set(chosen[-len(views):]) == {row["url"] for row in views}


@pytest.mark.parametrize(("match", "query", "kept"), [
    ("schedule", "date=2026-12-27", True), (None, "tag=morgen", True), ("opening_hours", "date=2026-12-27", True),
    ("opening_hours", "d=20261227", True), ("opening_hours", "when=2026%2F12%2F27", True),
    ("opening_hours", "date=2026-12-28", False), ("opening_hours", "tag=morgen", False), ("none", "date=2026-12-27", False)])
def test_a_view_of_the_asked_day_keeps_its_place(match, query, kept):
    from nullion.agent_turn.discovery import _listing_destinations, _views_beside_items

    origin = "https://example.test/list"
    view = {"url": f"{origin}?{query}", "title": "Übersicht"}
    rows = [{**row, "content_link": True, "source_page_url": origin} for row in (
        *({"url": f"https://example.test/place/{i}", "title": f"名 {i}", "heading": True} for i in range(3)), view)]
    window = {"start": "2026-12-27", "end": "2026-12-27", **({"match": match} if match else {})}
    windows = [] if match == "none" else [window]
    assert bool(_views_beside_items(rows, windows)) is not kept
    field = {"id": "f", "kind": "fact", "label": "Tag", **({"date_window": window} if windows else {})}
    chosen = list(_listing_destinations(rows, [{"id": "a", "description": "Liste", "itemized": {"fields": [field]}}]))
    assert len(chosen) == 4 and (kept or chosen[-1] == view["url"])


@pytest.mark.parametrize(("match", "first"), [("opening_hours", "place"), ("schedule", "writer"), (None, "writer")])
def test_names_of_other_sites_go_first_only_without_an_event_window(match, first):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _planned_details
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Seiten", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    origin, other = "https://guide.test/liste", "https://places.test/liste"
    links = [{"text": name, "url": f"https://guide.test/{kind}", "listing_heading_link": True, "listing_content_link": True}
             for name, kind in (("Tag Kim", "writer"), ("名の店", "place"))]
    receipt = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "pages": [{"requested_url": url, "page_url": url, "read_kind": "text", "status": "completed"} for url in (origin, other)],
        "documents": [{"url": origin, "text": "Tag Kim\n名の店", "publisher_collection": True, "links": links},
                      {"url": other, "text": "名の店", "publisher_collection": True, "links": []}]})
    window = {"start": "2026-12-27", "end": "2026-12-27", **({"match": match} if match else {})}
    plan = {"required": True, "status": "pending", "description": "Liste", "itemized": {"minimum": 1,
        "allow_alternative_items": True, "fields": [{"id": "f", "kind": "fact", "label": "Tag", "date_window": window}]}}
    turn = {"tool_registry": tools, "tool_results": [receipt], "user_message": "Liste"}
    with research_context() as budget:
        budget.activate()
        action, = _planned_details(turn, [receipt], SimpleNamespace(outcomes={"a": plan}),
                                   {"selected_tool_names": ["browser_read_pages"]}, listing_only=True)
    assert action["input"]["pages"][0]["url"] == f"https://guide.test/{first}"


@pytest.mark.parametrize("listed", [True, False, "engine"])
def test_an_item_page_is_followed_to_a_ticket_shop_but_not_through_its_own_menu(monkeypatch, listed):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _planned_details
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Seiten", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)

    def read(name, url, *links):
        return ToolResult(name, "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
            "pages": [{"requested_url": url, "page_url": url, "read_kind": "text", "status": "completed"}],
            "documents": [{"url": url, "text": "夜の部", "publisher_collection": True, "links": [
                {"text": text, "url": target, "listing_content_link": True, "listing_heading_link": heading}
                for text, target, heading in links]}]})

    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.test/search?q={searchTerms}")
    start, target = (("https://engine.test/search?q=x", "https://engine.test/go?u=1") if listed == "engine"
                     else ("https://guide.test/liste", "https://guide.test/abend"))
    first = read("list", start, ("夜の部", target, bool(listed)))
    item = read("item", "https://guide.test/abend", ("Anmelden", "https://guide.test/konto", False),
                ("Preise", "https://guide.test/abend/karten", False),
                ("Karten", "https://shop.test/abend", False), ("別の夜", "https://guide.test/andere", True))
    plan = {"required": True, "status": "pending", "description": "Liste", "itemized": {"minimum": 3,
        "allow_alternative_items": True, "fields": [{"id": "f", "kind": "source_link", "label": "Preis"}]}}
    item.output["pages"][0]["requested_url"] = target
    with research_context() as budget:
        budget.activate()
        action, = _planned_details({"tool_registry": tools, "tool_results": [first, item], "user_message": "Liste"}, [item],
                                   SimpleNamespace(outcomes={"a": plan}), {"selected_tool_names": ["browser_read_pages"]},
                                   listing_only=True)
    opened = {page["url"] for page in action["input"]["pages"]}
    # Three pages fit. Elsewhere the page is a list of its own, so its plain links are its items.
    assert ("https://guide.test/konto" in opened) is (listed is not True)
    assert listed is not True or opened == {
        "https://shop.test/abend", "https://guide.test/andere", "https://guide.test/abend/karten"}


@given(st.sampled_from(["資料", "مسرح", "Teatro"]), st.booleans(), st.booleans(), st.sampled_from(["fresh", "mixed", "retained"]))
def test_field_assignments_never_switch_public_read_ownership(subject, complete, interactive, policy):
    from nullion.agent_turn.discovery import _bind_planned_reads

    scope = ToolResult("scope", "request_tool_scope", "completed", {
        "capabilities": ["web"], "evidence_policy": policy,
        "selected_tool_names": ["web_search", "browser_read_pages"] + (["browser_run_task"] if interactive else []),
        "initial_public_search": [{"query": subject, "outcome": subject, "fields": ["a", "b"] if complete else ["a"]}],
    })
    batch = [{"id": "call", "name": "web_search"}]
    step = _bind_planned_reads({"itemized_fact_search_id": "call"}, [scope], batch)
    assert step["pending_tool_batch"] == batch
    assert step.get("public_read_batch") == (
        ("sources", ("call",)) if policy != "retained" and not interactive else None)


@given(st.integers(1, 5), st.booleans())
@example(2, True)
def test_partial_query_keeps_planned_ownership_of_usable_reads(count, partial):
    from nullion.agent_turn.discovery import _settle_planned_reads

    row = ToolResult("search", "web_search", "completed", {
        "result_kind": "public_search_results", "requested_queries": count,
        "completed_queries": count - int(partial),
    })
    turn = {"public_read_batch": ("sources", ("batch",)),
            "invocation_metadata": {"search": {"tool_use_id": "batch"}}}
    reads = [{"id": "detail", "name": "browser_read_pages"}]
    updates = {"pending_tool_batch": reads}
    _settle_planned_reads(turn, [row], None, updates, False)
    assert updates["pending_tool_batch"] == reads
    assert updates.get("public_read_batch") == ("details", ("detail",))


@given(st.lists(st.sampled_from(["request_tool_scope", "web_search", "browser_read_pages",
                                 "inspect_retained_evidence"]), max_size=10),
       st.sampled_from(["browser_run_task", "browser_click_id", "calendar_list", "file_read"]))
def test_builder_distinguishes_lookup_from_learnable_workflow(names, other):
    from nullion.builder_reflector import public_lookup_only

    assert public_lookup_only(names) == ("web_search" in names or "browser_read_pages" in names)
    assert not public_lookup_only([*names, other])


@settings(deadline=None, max_examples=6)
@given(st.integers(1, 6), st.sampled_from(["web_search", "browser_read_pages"]))
def test_public_lookups_do_not_trigger_learning_on_an_unrelated_turn(repetitions, reader):
    from types import SimpleNamespace
    from nullion import chat_operator as op

    # Each turn has a way through a website that could be learned, so only the kind of turn decides.
    with (patch.object(op, "browser_skill_evidence", return_value=SimpleNamespace(reusable=True)),
          patch.object(op, "_feature_enabled", return_value=True),
          patch("nullion.builder_memory.manage_turn_memory") as memory,
          patch("nullion.builder_capabilities.propose_missing_dependencies_from_tool_results"),
          patch.object(op, "reflect_on_turn") as reflect):
        reflect.return_value.should_propose = False
        for names in [["request_tool_scope", reader]] * repetitions + [["browser_run_task"]]:
            op._try_builder_reflection(None, SimpleNamespace(model_client=object()), user_message="資料",
                assistant_reply="結果", tool_names=names, tool_error_count=0, outcome=op.TurnOutcome.SUCCESS,
                conversation_id="web:test", memory_owner="owner", tool_results=[])
        assert memory.call_count == repetitions + 1
        reflect.assert_called_once()
        assert list(reflect.call_args.kwargs["turn_signal"].tool_names) == ["browser_run_task"]


@settings(deadline=None, max_examples=45)
@given(st.sampled_from(["Café", "海辺", "معرض", "Dokumentarfilm"]), st.sampled_from(["q", "search", "t"]),
       st.sampled_from(["fresh", "mixed", "retained"]), st.sampled_from(["supplied_only", None]),
       st.sampled_from(["initial_public_pages", "initial_public_search", None]))
@example("海辺", "q", "fresh", None, None)
def test_missing_start_uses_managed_engine_only_for_authorized_web_terms(subject, key, policy, restriction, explicit):
    import json
    import os
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from urllib.parse import parse_qs, urlsplit
    from nullion.agent_turn.destinations import _public_plan_pages
    from nullion.search_coverage import search_page_query

    scope = {"selected_tool_names": ["browser_read_pages"], "capabilities": ["web"],
             "evidence_policy": policy, "public_source_scope": restriction}
    if explicit:
        scope[explicit] = ["https://original.test/"]
    outcomes = {"a": {"required": True, "kind": "fact", "status": "pending",
                      "itemized": {"allow_alternative_items": True, "fields": []},
                      "description": f"{subject} modelonly"}}
    with TemporaryDirectory() as home, patch.dict(os.environ, NULLION_BROWSER_USER_DATA_DIR=home,
                                                  NULLION_BROWSER_PREFERRED="chrome"):
        prefs = Path(home) / "Default" / "Preferences"
        prefs.parent.mkdir()
        prefs.write_text(json.dumps({"default_search_provider_data": {"mirrored_template_url_data": {
            "url": f"https://engine.test/custom?mode=web&{key}={{searchTerms}}"}}}))
        pages = _public_plan_pages(scope, outcomes, subject + " requestonly")
        assert bool(pages) == (policy == "fresh" and not restriction and not explicit)
        for page in pages:
            assert parse_qs(urlsplit(page).query) == {"mode": ["web"], key: [subject.lower()]}
            assert search_page_query(page, subject) == subject.lower()
            assert not search_page_query(page.replace("engine.test", "other.test"), subject)
        assert not _public_plan_pages(scope, outcomes, subject + " https://direct.test/")
        # A site's address without a page is only its name.
        assert _public_plan_pages(scope, outcomes, subject + " requestonly direct.test") == pages
        assert not _public_plan_pages(scope, outcomes, subject + "@private.test")
        assert not _public_plan_pages(scope, outcomes, subject + "7931")
        assert not _public_plan_pages(scope, {"a": {**outcomes["a"], "itemized": {}}}, subject)
        assert not _public_plan_pages(scope, outcomes, subject + " sk-" + "A" * 40)
        assert not _public_plan_pages({**scope, "capabilities": ["web", "connector"]}, outcomes, subject)


@given(st.sampled_from(["", "http://engine.test/?q={searchTerms}", "https://{searchTerms}.test/",
                        "https://engine.test/?q={searchTerms}&t={secret}", "https://user:pass@engine.test/?q={searchTerms}"]))
def test_unusable_browser_engine_does_not_switch_to_a_different_provider(template):
    import json
    import os
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from nullion.plugins.browser_plugin.browser_config import browser_search_page

    with TemporaryDirectory() as home, patch.dict(os.environ, NULLION_BROWSER_USER_DATA_DIR=home,
                                                  NULLION_BROWSER_PREFERRED="chrome", NULLION_BROWSER_SEARCH_ENGINES="default"):
        prefs = Path(home) / "Default" / "Preferences"
        prefs.parent.mkdir()
        for content in ["{", json.dumps({"default_search_provider_data": {
                "mirrored_template_url_data": {"url": template}}})]:
            prefs.write_text(content)
            assert browser_search_page("資料") is None


@settings(deadline=None)
@given(st.sampled_from(["公開", "منتج", "museu"]), st.booleans(), st.booleans())
def test_synthesized_reads_never_borrow_parent_or_finalize_mixed_work(subject, linked, mixed):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _planned_explicit_read_batches
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda inv: None)
    scope = ToolResult("scope", "request_tool_scope", "completed", {"capabilities": ["web"],
        "selected_tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
        "evidence_policy": "fresh"})
    state = {"user_message": subject, "tool_results": [scope], "tool_registry": registry,
             "tool_flow_context": {"selected_request_context": {"parent_turn_id": "prior" if linked else None}}}
    fact = {"required": True, "status": "pending", "description": subject, "kind": "fact"}
    cp = SimpleNamespace(outcomes={"a": {**fact, "itemized": {"allow_alternative_items": True, "fields": [
        {"kind": "fact", "label": subject, "order_by_date": "newest_first"}]}}})
    if mixed:
        cp.outcomes["b"] = fact
    with research_context() as budget, patch("nullion.plugins.browser_plugin.browser_config.configured_search_template",
                                  return_value=("https://engine.test/?topic={searchTerms}", "topic")):
        budget.native_calls = budget.limits()["native_calls"] - 1
        batches = _planned_explicit_read_batches(state, [scope], cp)
        assert bool(batches) == (not mixed)
        if batches:
            assert len(batches[0]["input"]["pages"]) == 1
            from urllib.parse import unquote_plus
            assert unquote_plus(batches[0]["input"]["pages"][0]["url"]) == "https://engine.test/?topic=" + subject


@given(st.sampled_from(["مسرح", "劇場", "teatro"]), st.booleans(), st.booleans())
def test_linked_subject_only_keeps_public_terms_from_the_same_request(subject, completed, private):
    from urllib.parse import quote_plus
    from nullion.request_lineage import _public_search_subject

    url = "https://engine.test/search?q=" + quote_plus(subject + " extra")
    event = {"user_message": f"{subject}? other extra@private.test",
             "tool_results": [
                 {"tool_name": "request_tool_scope", "status": "completed", "output": {
                     "selected_tool_names": ["browser_read_pages"], "evidence_policy": "fresh",
                     "capabilities": ["web", "mail"] if private else ["web"]}},
                 {"tool_name": "browser_read_pages", "status": "completed" if completed else "failed",
                  "output": {"result_kind": "browser_page_collection", "pages": [
                      {"page_url": url, "requested_url": url, "status": "completed", "read_kind": "text"}], "documents": [{"url": url, "text": subject}]}}]}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"):
        assert _public_search_subject(event) == ((subject,) if completed and not private else ())
        grant, receipt = event["tool_results"]
        grant["status"] = "failed"
        assert not _public_search_subject(event)
        grant["status"] = "completed"
        receipt["response_requirements"] = {"_native_reused_observation": True}
        assert not _public_search_subject(event)
        receipt["response_requirements"] = {}
        receipt["output"]["pages"][0]["requested_url"] = "https://other.test/"
        assert not _public_search_subject(event)


@given(st.sampled_from(["مسرح", "劇場", "teatro"]), st.integers(1, 6))
def test_public_result_pages_advance_once_without_repeating_a_provider(subject, count):
    from nullion.plugins.browser_plugin.browser_config import browser_search_page, configured_search_term

    engines = [f"https://e{i}.test/explore?q={{searchTerms}}" for i in range(count)]
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES=" ".join(engines * 2)):
        url = None
        for i in range(count):
            url = browser_search_page(subject, after=url)
            assert url.startswith(f"https://e{i}.test/")
            assert configured_search_term(url) == subject
        assert browser_search_page(subject, after=url) is None
        assert browser_search_page(subject, after="https://other.test/") is None


@given(st.sampled_from(["مسرح", "劇場", "teatro"]), st.sampled_from([1, 2, 6, 11]))
def test_result_redirects_retain_each_destination_and_skip_engine_controls(subject, count):
    from urllib.parse import quote_plus
    from nullion.search_coverage import browser_search_hits

    url = "https://engine.test/search?q=" + quote_plus(subject)
    targets = [f"https://engine.test/go#{i}" for i in range(count)]
    links = [{"text": subject, "url": "https://engine.test/help", "listing_content_link": True}]
    links.extend({"text": f"{subject}\nhttps://site{i}.test", "url": target, "listing_content_link": True}
                 for i, target in enumerate(targets))
    output = {"result_kind": "browser_page_collection", "pages": [{"page_url": url, "requested_url": url, "status": "completed", "read_kind": "text"}],
              "documents": [{"url": url, "publisher_collection": True, "document_title": subject, "links": links}]}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"):
        from nullion.agent_turn.destinations import _unique_destinations, _new_gap_destinations

        redirects = {row["url"] for row in browser_search_hits(output) if row.get("search_redirect")}
        assert redirects == set(targets)
        anchors = ["https://publisher.test/news#first", "https://publisher.test/news#second"]
        assert _unique_destinations([*targets, *anchors], redirects=redirects) == (*targets, anchors[0])
        results = [ToolResult("read", "browser_read_pages", "completed", output)]
        assert _new_gap_destinations([*targets, *anchors], [targets[0], anchors[0]], results=results) == set(targets[1:])
        if count > 1:
            from nullion.agent_turn.discovery import _select_itemized_action
            from nullion.research_budget import research_context
            from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

            tools = ToolRegistry()
            tools.register(ToolSpec("browser_read_pages", subject, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
            results.append(ToolResult("open", "browser_read_pages", "completed", {
                "result_kind": "browser_page_collection", "pages": [{"status": "completed", "read_kind": "text",
                    "requested_url": targets[0], "page_url": "https://site0.test/"}]}))
            with research_context() as budget:
                budget.activate()
                step = _select_itemized_action(dict(verified_items=(), results=results, registry=tools, budget=budget,
                    outcomes={"a": {"required": True, "status": "pending", "kind": "source_link"}},
                    unopened_links=set(targets), submission={"destination_checks": [
                        {"url": target, "outcome": "a"} for target in targets]}))
                assert [p["url"] for p in step["selected"][0]["input"]["pages"]] == targets[1:]
                from nullion.agent_turn.destinations import _split_known_read_batch
                from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

                from types import SimpleNamespace
                from nullion.agent_turn.destinations import _public_destination_candidates

                source = SimpleNamespace(unopened_links=set(targets), ledger=None, listing_candidates=[
                    {"url": u, "title": subject, "invocation_id": "read", "json_pointer": f"/documents/0/links/{i}"}
                    for i, u in enumerate(targets, 1)])
                menu = _public_destination_candidates(results[:1], source)
                assert list(menu) == targets[:MAX_PAGE_READ_BATCH]
                call = {"id": "first", "name": "browser_read_pages", "type": "tool_use",
                        "input": {"independent_pages": True, "pages": [
                            {"url": target, "read_kind": "text"} for target in targets]}}
                # Never accept an undisplayed sibling just because it has the same base URL.
                assert _split_known_read_batch({"content": [call]}, "", menu, tools, budget, results=results) is None
                if count > MAX_PAGE_READ_BATCH:
                    extra = "https://explicit.test/start"
                    call["input"]["pages"][-1]["url"] = extra
                    split = _split_known_read_batch({"content": [call]}, extra, menu, tools, budget, results=results)
                    assert split[1]["planned"] == len(targets)
                    assert [page["url"] for block in split[0]["content"] for page in block["input"]["pages"]] == [*menu, extra]


@settings(deadline=None)
@given(st.sampled_from(["明日", "غدا", "mañana"]), st.sampled_from(["failed", "completed", "denied"]),
       st.booleans(), st.booleans())
def test_discovery_recovers_without_extra_model_rounds(subject, status, partial, denied):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.plugins.browser_plugin.browser_config import browser_search_page
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", subject, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://one.test/?q={searchTerms} https://two.test/?q={searchTerms}"), research_context() as budget:
        budget.activate()
        first = browser_search_page(subject)
        second = browser_search_page(subject, after=first)
        url = "https://site.test/article"
        output = {"result_kind": "browser_page_collection", "pages": [{"status": "failed", "requested_url": first}]}
        if partial:
            output["pages"].append({"page_url": url, "requested_url": url, "read_kind": "text", "status": "completed"})
            output["documents"] = [{"url": url, "text": subject, "atomic_text_capture": True}]
        receipt = ToolResult("r", "browser_read_pages", status, output)
        turn = dict(tool_registry=tools, public_search_pages=(first,), public_read_batch=("details", ("a",)),
                    invocation_metadata={"r": {"tool_use_id": "a"}})
        updates = {}
        _settle_planned_reads(turn, [receipt], None, updates, denied)
        if not denied and status != "denied" and not (partial and status == "completed"):
            assert not budget.writing()
            assert updates["pending_tool_batch"][0]["input"]["pages"][0]["url"] == second
            turn.update(updates, tool_results=[receipt])
            # Both engines were asked now. The question goes to none of them a third time.
            again = ToolResult("r2", "browser_read_pages", status, {**output, "pages": [
                {"status": "failed", "requested_url": second}, *output["pages"][1:]]})
            turn["invocation_metadata"]["r2"] = {"tool_use_id": updates["pending_tool_batch"][0]["id"]}
            updates = {}
            _settle_planned_reads(turn, [again], None, updates, False)
        assert not updates.get("pending_tool_batch")
        assert budget.writing() and not budget.reached_call_limit


@settings(deadline=None)
@given(st.sampled_from(["東京", "الرياض", "Lisboa"]), st.booleans(), st.booleans(), st.booleans(),
       st.sampled_from(["fresh", "mixed", "retained"]), st.booleans())
@example("東京", False, True, False, "mixed", False)
@example("東京", False, True, False, "mixed", True)
def test_followup_with_public_plan_never_needs_another_planning_round(
        city, previous_query, current_query, supplied, policy, prepend):
    from types import SimpleNamespace
    from urllib.parse import quote_plus, unquote_plus
    from nullion.agent_turn.discovery import _research_transition
    from nullion.request_lineage import _public_search_subject
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", city, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    goal = {"kind": "fact", "required": True, "status": "pending", "description": city + " undisclosed",
            "itemized": {"allow_alternative_items": True, "fields": []}}
    scope = {"capabilities": ["web"], "selected_tool_names": ["browser_read_pages"],
             "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh",
             "request_outcomes": {"outcomes": [goal]}}
    url = "https://engine.test/?q=" + quote_plus(city)
    event = {"user_message": "?", "tool_results": [
        {"tool_name": "request_tool_scope", "status": "completed", "output": scope},
        {"tool_name": "browser_read_pages", "status": "completed", "output": {
            "result_kind": "browser_page_collection", "pages": [{"page_url": url, "requested_url": url,
            "read_kind": "text", "status": "completed"}]}}]}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/?q={searchTerms}"), research_context() as budget:
        budget.activate()
        parent = {"parent_turn_id": "prior", "original_request": "?", "turns": [
            {"user": "?", "assistant": "→ https://reference.test/old"}],
            "reply_references": ["https://reference.test/quoted"]}
        if previous_query:
            parent["public_search_subject"] = _public_search_subject(event)
        if current_query:
            scope = {**scope, "initial_public_search": [city]}
        scope = {**scope, "evidence_policy": policy}
        history = []
        if policy != "fresh":
            scope["selected_retained_receipt_ids"] = ["prior"]
            history.append(ToolResult("prior", "browser_read_pages", "completed", {},
                response_requirements={"_retained_observation": {"parent_turn_id": "prior"}}))
        result = ToolResult("s", "request_tool_scope", "completed", scope)
        state = {"tool_registry": tools, "user_message": city if supplied else "?", "tool_results": [*history, result],
                 "tool_flow_context": {"selected_request_context": parent}}
        step = _research_transition(state, SimpleNamespace(outcomes={"a": goal}),
                                    state["tool_results"] if prepend else [result])
        assert state["tool_results"] == [*history, result]
        if policy == "retained" or policy == "mixed" and not current_query:
            assert not step.get("pending_tool_batch")
        elif previous_query or current_query or supplied:
            assert step["public_read_batch"][0] == "sources"
            page = step["pending_tool_batch"][0]["input"]["pages"][0]["url"]
            assert unquote_plus(page).lower() == unquote_plus(url).lower()
        else:
            assert budget.writing() and budget.reason == "public_query_missing"
            assert not step.get("pending_tool_batch")


@settings(deadline=None)
@given(st.sampled_from(["evento", "museo", "film", "jorge"]), st.booleans(), st.booleans(),
       st.sampled_from(["publisher", "item_page", None]))
def test_publisher_ranking_preserves_independent_sources(domain, required, mentioned, authority):
    from nullion.research_ranking import requested_publisher_leads

    links = ["https://other.org/a", f"https://{domain}.other.org/b", f"https://www.{domain}.org/c",
             "https://source.net/d"]
    plan = {"fields": [{"kind": "source_link", "required": required, "label": f"公式 {domain}",
                       "link_authority": authority}]}
    ordered = list(requested_publisher_leads(links, [plan], domain if mentioned else "مسرح"))
    if mentioned and required and authority == "publisher":
        assert ordered == [links[2]]
    else:
        assert ordered == []


@settings(deadline=None)
@given(st.sampled_from(["展示", "احتفال", "peças"]), st.booleans())
def test_planned_details_cover_distinct_requested_publishers(topic, multiple):
    from types import SimpleNamespace
    from urllib.parse import quote_plus
    from nullion.agent_turn.discovery import _planned_details
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    names = ["museo", "evento"] if multiple else ["museo"]
    query = " ".join([topic, *names])
    url = "https://engine.test/search?q=" + quote_plus(query)
    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    fields = [{"kind": "source_link", "label": name, "link_authority": "publisher",
               "required": True, "id": name} for name in names]
    workflow = SimpleNamespace(outcomes={"a": {"required": True, "status": "pending", "itemized": {
        "minimum": 1, "allow_alternative_items": True, "fields": fields}}})
    links = [{"text": query, "url": f"https://{host}.org/detail", "listing_content_link": True}
             for host in ["other", "press", "museo", "press.museo", "evento"]]
    receipt = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [{"requested_url": url, "page_url": url,
        "read_kind": "text", "status": "completed"}], "documents": [{"url": url,
        "publisher_collection": True, "document_title": query, "links": links}]})
    turn = {"tool_registry": tools, "tool_results": [receipt], "user_message": query}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"), research_context() as budget:
        budget.activate()
        action, = _planned_details(turn, [receipt], workflow, {"selected_tool_names": ["browser_read_pages"]})
        pages = [page["url"] for page in action["input"]["pages"]]
        assert pages == [link["url"] for link in links[:len(pages)]]
        assert all(f"https://{name}.org/detail" in pages for name in names)


@settings(deadline=None)
@example("東京", "明日", "展示")
@given(st.sampled_from(["東京", "عمان", "Lisboa"]), st.sampled_from(["明日", "غدا", "amanhã"]),
       st.sampled_from(["展示", "فنون", "música"]))
def test_public_plan_date_only_followup_retains_subject(city, when, topic):
    from types import SimpleNamespace
    from urllib.parse import parse_qs, quote_plus, urlsplit
    from nullion.agent_turn.destinations import _public_plan_pages

    scope = {"selected_tool_names": ["browser_read_pages"], "capabilities": ["web"], "evidence_policy": "fresh"}
    day = "2027-01-08"
    field = {"kind": "fact", "label": "日付", "date_window": {"start": day, "end": day}}
    row = {"required": True, "kind": "fact", "status": "pending",
           "description": f"{city} {topic} {when} {day} undisclosed",
           "itemized": {"allow_alternative_items": True, "fields": [field]}}
    url = "https://engine.test/search?q=" + quote_plus(f"{topic} {city} unrelated")
    event = {"conversation_id": "a", "workspace_id": "b", "user_message": f"{topic} {city} unrelated",
             "tool_results": [
                 {"tool_name": "request_tool_scope", "status": "completed", "output": scope},
                 {"tool_name": "browser_read_pages", "status": "completed", "output": {
                     "result_kind": "browser_page_collection", "pages": [{"page_url": url, "requested_url": url,
                     "read_kind": "text", "status": "completed"}]}}]}
    events = [event]
    store = SimpleNamespace(list_recent_conversation_events_after_reset=lambda *a, **kw: events)
    turn = {"runtime_store": store, "workspace_id": "b", "conversation_id": "a"}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"):
        def query(state):
            pages = _public_plan_pages(scope, {"a": row}, when + " ?", unlinked_turn=state)
            return parse_qs(urlsplit(pages[0]).query)["q"]

        assert query(turn) == [f"{city.lower()} {topic} {when} {day}"]
        pages = event["tool_results"][-1]["output"]["pages"]
        first = "https://engine.test/search?q=unrelated"
        pages.insert(0, dict(pages[0], page_url=first, requested_url=first))
        assert query(turn) == [f"{city.lower()} {topic} {when} {day}"]
        assert query(dict(turn, workspace_id="c")) == [f"{when} {day}"]
        assert query(dict(turn, conversation_id="x")) == [f"{when} {day}"]
        assert not _public_plan_pages(dict(scope, capabilities=["web", "connector"]), {"a": row}, when,
                                      unlinked_turn=turn)
        failed_url = "https://engine.test/search?q=" + quote_plus(when)
        failed = dict(event, user_message=when, response_fulfilled=False, tool_results=[
            event["tool_results"][0], {}])
        failed["tool_results"][1] = {"tool_name": "browser_read_pages", "status": "completed", "output": {
            "result_kind": "browser_page_collection",
            "pages": [dict(pages[0], page_url=failed_url, requested_url=failed_url)]}}
        events.append(failed)
        assert query(turn) == [f"{city.lower()} {topic} {when} {day}"]
        failed["response_fulfilled"] = True
        assert query(turn) == [f"{when} {day}"]
        failed.update(response_fulfilled=False, tool_results=[])
        assert query(turn) == [f"{when} {day}"]
        events.clear()
        assert query(turn) == [f"{when} {day}"]

@settings(deadline=None, max_examples=36)
@given(st.sampled_from(["museo", "عمان", "音楽"]), st.booleans(), st.booleans(), st.sampled_from([None, "completed", "failed"]))
def test_partial_redirect_recovery_is_bound_to_observed_search(topic, captured, denied, linked):
    from urllib.parse import quote_plus
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    start = "https://one.test/?q=" + quote_plus(topic)
    link = "https://one.test/go#opaque"
    other = "https://publisher.org/detail"
    search = ToolResult("s", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"page_url": start, "requested_url": start, "read_kind": "text", "status": "completed"}],
        "documents": [{"url": start, "document_title": topic, "publisher_collection": True, "links": [
            {"text": topic + " https://example.org", "listing_content_link": True, "url": link}]}]})
    detail = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [
            {"page_url": other, "requested_url": other, "read_kind": "text", "status": "completed"},
            {"requested_url": link if captured else link + "2", "status": "failed",
             "failure_reason": "source_scope_missing"}],
        "documents": [{"url": other, "text": topic, "atomic_text_capture": True}]})
    turn = dict(tool_registry=tools, tool_results=[search, detail], public_search_pages=(start, start + "2"),
                public_read_batch=("details", ("a",)), invocation_metadata={"r": {"tool_use_id": "a"}})
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://one.test/?q={searchTerms} https://two.test/?q={searchTerms}"), research_context() as budget:
        budget.activate()
        updates = {}
        fresh, again = other + "/record", start.replace("one.", "two.")
        found = [{"id": "b", "name": "browser_read_pages", "input": {"pages": [{"url": fresh, "read_kind": "text"}]}}]
        with patch("nullion.agent_turn.discovery._planned_details", return_value=found if linked else None):
            _settle_planned_reads(turn, [detail], None, updates, denied)
        if linked and not denied:
            batch = updates.pop("pending_tool_batch")
            # The repeated search does not wait for the links that the readable page gave.
            asked = [page["url"] for call in batch for page in call["input"]["pages"]]
            assert asked == ([again, fresh] if captured else [fresh])
            turn.update(updates)
            turn["invocation_metadata"]["b"] = {"tool_use_id": batch[0]["id"]}
            follow = ToolResult("b", "browser_read_pages", linked, {
                "result_kind": "browser_page_collection",
                "pages": [{"page_url": url, "requested_url": url, "read_kind": "text", "status": linked} for url in asked],
                "documents": [{"url": fresh, "text": topic, "atomic_text_capture": True}] if linked == "completed" else [],
            })
            updates = {}
            _settle_planned_reads({**turn, "tool_results": [search, detail, follow]}, [follow], None, updates, denied)
            assert budget.writing() and not updates.get("pending_tool_batch")
        elif captured and not denied:
            assert [p["url"] for p in updates["pending_tool_batch"][0]["input"]["pages"]] == [again]
        else:
            assert budget.writing() and not updates.get("pending_tool_batch")


@pytest.mark.parametrize("left, joined", [(1, False), (2, False), (4, False), (5, True)])
def test_a_repeated_search_never_takes_the_place_of_a_found_link(left, joined):
    """Three found links and one repeated search, near the read limit."""
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "音楽", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    start, link, other = "https://one.test/?q=a", "https://one.test/go#opaque", "https://publisher.org/detail"
    page = {"read_kind": "text", "status": "completed"}
    search = ToolResult("s", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "pages": [{**page, "page_url": start, "requested_url": start}],
        "documents": [{"url": start, "document_title": "a", "publisher_collection": True, "links": [
            {"text": "a https://example.org", "listing_content_link": True, "url": link}]}]})
    detail = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "pages": [
        {**page, "page_url": other, "requested_url": other},
        {"requested_url": link, "status": "failed", "failure_reason": "source_scope_missing"}],
        "documents": [{"url": other, "text": "音楽", "atomic_text_capture": True}]})
    links = [f"{other}/{n}" for n in range(3)]
    found = [{"id": "b", "name": "browser_read_pages", "input": {"pages": [{"url": url, "read_kind": "text"} for url in links]}}]
    turn = dict(tool_registry=tools, tool_results=[search, detail], public_search_pages=(start,),
                public_read_batch=("details", ("a",)), invocation_metadata={"r": {"tool_use_id": "a"}})
    engines = "https://one.test/?q={searchTerms} https://two.test/?q={searchTerms}"
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES=engines), research_context() as budget:
        budget.activate()
        budget.native_calls = budget.limits()["native_calls"] - left
        updates = {}
        with patch("nullion.agent_turn.discovery._planned_details", return_value=found):
            _settle_planned_reads(turn, [detail], None, updates, False)
    opened = [page["url"] for call in updates["pending_tool_batch"] for page in call["input"]["pages"]]
    assert set(links) <= set(opened)
    assert ("https://two.test/?q=a" in opened) is joined
    # The repeated search still follows when it had to wait.
    assert updates["public_read_batch"][0] == ("sources" if joined else "linked")
    assert joined or updates["public_search_pages"] == (start,)


@settings(deadline=None)
@given(st.sampled_from(["明日", "غدا", "mañana"]), st.booleans())
def test_supplied_parent_search_url_never_changes_engine(topic, amended):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _research_transition
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    url = "https://engine.test/search?q=abc"
    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    original = topic if amended else url
    selected = {"parent_turn_id": "prior", "original_request": original,
                "turns": [{"user": url, "assistant": "https://reference.test/other"}]}
    plan = {"minimum": 1, "one_item_per_explicit_url": True, "fields": []}
    outcome = {"required": True, "kind": "fact", "status": "pending", "itemized": plan}
    scope = ToolResult("scope", "request_tool_scope", "completed", {"capabilities": ["web"],
        "selected_tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
        "evidence_policy": "fresh"})
    state = {"user_message": topic, "tool_results": [scope], "tool_registry": tools,
             "tool_flow_context": {"selected_request_context": selected}}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"), research_context() as budget:
        budget.activate()
        step = _research_transition(state, SimpleNamespace(outcomes={"a": outcome}), [scope])
        assert step["pending_tool_batch"][0]["input"]["pages"][0]["url"] == url
        assert not step.get("public_search_pages")


@settings(deadline=None)
@given(st.sampled_from(["معرض", "音楽", "teatro"]), st.booleans(), st.booleans(), st.booleans())
def test_public_companion_does_not_hide_granted_reads(topic, mixed, linked, blocked):
    from nullion.agent_turn.destinations import _public_source_scope_ready, _browser_discovery_plan
    from nullion.request_lineage import _linked_public_terms, _public_search_subject

    goal = {"id": "a", "required": True, "kind": "fact", "description": topic,
            "itemized": {"allow_alternative_items": True, "fields": []}}
    scope = {"capabilities": ["web", "account"] if mixed else ["web"], "evidence_policy": "fresh",
             "selected_tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
             "unavailable_required_tool_names": ["companion"],
             "requested_required_tool_names": ["companion", "browser_read_pages"],
             "source_selection_required": blocked, "request_outcomes": {"outcomes": [goal]}}
    assert _browser_discovery_plan(scope, {"a": goal}) == (not mixed and not blocked)
    assert not _public_source_scope_ready(scope, captured_only=True)
    assert not _public_source_scope_ready(dict(scope, unavailable_required_tool_names=["browser_read_pages"]))
    assert not _public_source_scope_ready(dict(scope, required_tool_names=[]))
    assert scope["unavailable_required_tool_names"] == ["companion"]
    previous = dict(scope, initial_public_search=[{"query": topic + " unrelated"}])
    event = {"tool_results": [{"tool_name": "request_tool_scope", "status": "completed", "output": previous}]}
    terms = _linked_public_terms([event]) if linked else _public_search_subject(event)
    assert terms == ((topic,) if linked and not mixed and not blocked else ())


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans())
def test_public_navigation_retries_only_a_changed_permitted_document(moved, closed, denied):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from playwright.async_api import Error
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    old, new = "https://example.org/start#x", "https://example.org/landing"
    frame = SimpleNamespace(parent_frame=None)

    async def evaluate(_expression):
        if page.evaluate.await_count > 1:
            return "observed"
        if moved:
            page.url = new
            tab.navigation_started(SimpleNamespace(is_navigation_request=lambda: True, frame=frame))
        else:
            page.url = old + "y"
        tab.navigation_committed(frame)
        raise Error("navigation")

    page = SimpleNamespace(url=old, is_closed=lambda: closed, evaluate=AsyncMock(side_effect=evaluate),
                           wait_for_load_state=AsyncMock())
    backend = PublicReadBackend(None, BrowserPolicy(), False, None)
    tab = backend.tabs["s"] = ReadTab(page, denied_navigation=denied)
    with patch("nullion.plugins.browser_plugin.browser_observation.DOCUMENT_READY_SECONDS", .05):
        if moved and not closed and not denied:
            assert asyncio.run(backend.run_js("s", "() => location.href")) == "observed"
            assert page.evaluate.await_count == 2
        else:
            import pytest
            with pytest.raises(Error, match="navigation"):
                asyncio.run(backend.run_js("s", "() => location.href"))
            assert page.evaluate.await_count == 1


@settings(deadline=None)
@given(st.sampled_from(["映像", "وثائق", "café"]), st.booleans(), st.booleans(), st.booleans(), st.booleans())
@example("映像", False, False, False, True)
@example("映像", False, False, False, False)
def test_browser_plan_preserves_required_supporting_queries_and_partial_assignments(
        label, mixed, second_outcome, include_second, supporting):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _research_transition
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", label, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    goal = {"kind": "fact", "status": "pending", "required": True, "description": label,
            "itemized": {"allow_alternative_items": True, "fields": [
                {"id": "a", "required": True, "qualifies_item": True},
                {"id": "b", "kind": "source_link", "required": True},
                {"id": "c", "presentation": "synthesis", "required": True}]}}
    outcomes = {"first": goal}
    queries = [{"outcome": "first", "query": label + " α", "fields": ["a"]},
               {"outcome": "first", "query": label + " β", "fields": ["b"]}]
    if not supporting:
        queries.pop()
    if second_outcome:
        outcomes["other"] = goal
        if include_second:
            queries.append({"outcome": "other", "query": label + " γ", "fields": ["a", "b"]})
    scope = {"capabilities": ["web"], "selected_tool_names": ["browser_read_pages"],
             "required_tool_names": ["browser_read_pages"], "evidence_policy": "mixed" if mixed else "fresh",
             "initial_public_search": queries, "selected_retained_receipt_ids": ["old"] if mixed else []}
    receipt = ToolResult("s", "request_tool_scope", "completed", scope)
    state = {"tool_registry": tools, "user_message": label, "tool_results": [receipt]}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/?q={searchTerms}"), research_context() as budget:
        budget.activate()
        step = _research_transition(state, SimpleNamespace(outcomes=outcomes), [receipt])
        assert sum(len(call["input"]["pages"]) for call in step["pending_tool_batch"]) == len(queries)
        assert step["public_read_batch"][0] == "sources"
        assert all(row["status"] == "pending" for row in outcomes.values())


@given(st.sampled_from(["映像", "معرض", "teatro"]), st.booleans())
@example("映像", False)
def test_short_comparison_does_not_replace_another_outcomes_search(subject, reverse):
    from nullion.agent_turn.destinations import _initial_public_discovery_queries

    names = [subject + char for char in "αβγ"]
    row = {"required": True, "status": "pending"}
    fields = [{"id": "x", "required": True, "qualifies_item": True}]
    outcomes = {
        "compare": {**row, "itemized": {"minimum": 3, "fields": fields,
                    "requested_subjects": [{"name": name} for name in names]}},
        "other": {**row, "itemized": {"allow_alternative_items": True, "fields": fields}}}
    entries = [{"query": subject + " δ", "outcome": "compare", "fields": ["x"]},
               {"query": subject + " ε", "outcome": "other", "fields": ["x"]}]
    if reverse:
        entries.reverse()
    assert subject + " ε" in _initial_public_discovery_queries(entries, outcomes)


@settings(deadline=None)
@given(st.sampled_from(["資料", "مسرح", "Teatro"]), st.booleans(), st.booleans(),
       st.sampled_from(["shortlist", "multiple", "named"]))
@example("資料", False, False, "shortlist")
@example("資料", False, False, "multiple")
def test_search_api_keeps_partial_queries_under_native_control(subject, full, denied, mode):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _research_transition
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    register_search_plugin(registry, web_searcher=lambda *_: [])
    goal = {"kind": "fact", "required": True, "status": "pending", "itemized": {
        "allow_alternative_items": True, "fields": [{"id": "x", "qualifies_item": True}, {"id": "y"}]}}
    scope = ToolResult("s", "request_tool_scope", "completed", {
        "capabilities": ["web"], "evidence_policy": "fresh",
        "selected_tool_names": ["web_search", "browser_read_pages"],
        "initial_public_search": [{"query": subject, "outcome": "o", "fields": ["x", "y"] if full else ["x"]}]})
    state = {"user_message": subject, "tool_registry": registry, "tool_results": [scope]}
    workflow = SimpleNamespace(outcomes={"o": goal})
    if mode == "multiple":
        workflow.outcomes["p"] = {**goal, "description": subject + " δ"}
        scope.output["initial_public_search"] = [subject, subject + " δ"]
    if mode == "named":
        goal["itemized"].update(allow_alternative_items=False, requested_subjects=[{"name": subject}])
    with research_context() as budget:
        budget.activate()
        state.update(_research_transition(state, workflow, [scope]))
        action, = state["pending_tool_batch"]
        assert state["public_read_batch"] == ("sources", (action["id"],))
        row = ToolResult("r", "web_search", "denied" if denied else "failed", {}, error="×")
        state["invocation_metadata"] = {"r": {"tool_use_id": action["id"]}}
        state["tool_results"].append(row)
        step = _research_transition(state, workflow, [row])
        assert not step.get("pending_tool_batch") and budget.writing()
        assert goal["status"] == "pending"


@settings(deadline=None)
@given(st.sampled_from(["資料", "مسرح", "Teatro"]), st.booleans())
def test_linked_partial_completion_stays_bound_to_exact_request(subject, change):
    from types import SimpleNamespace
    from nullion.chat_operator import _run_chat_turn_common_retries
    from nullion.completion_pipeline import publish_completion, recovery_closed
    from nullion.request_lineage import execution_request
    from nullion.tools import ToolRegistry
    from nullion.turn_context_policy import TurnToolEvidence

    context = {"selected_request_context": {"parent_turn_id": "p", "original_request": subject,
               "turns": [{"user": subject, "assistant": "https://source.test"}]}}
    result = SimpleNamespace(final_text="◯", tool_results=[ToolResult("a", "browser_read_pages", "completed", {})],
                             artifacts=[], response_fulfilled=False, suspended_for_approval=False)
    publish_completion(result, execution_request(context, "?"), reason="producer_finalized")
    if change:
        assert not recovery_closed(result, execution_request(context, "??"))
    with patch("nullion.chat_operator._plain_no_tool_common_retries_may_bypass", side_effect=AssertionError):
        retry = _run_chat_turn_common_retries(initial_result=result, base_history=[], active_tool_registry=ToolRegistry(),
            model_client=object(), user_message="?", evidence=TurnToolEvidence(), run_turn=None,
            request_context=context)
        assert retry.result is result


@given(st.sampled_from(["資料", "مسرح", "Teatro"]), st.booleans(), st.booleans())
@example("資料", False, True)
def test_browser_and_api_discovery_respect_independent_source_work(subject, fixed, audit):
    from nullion.agent_turn.destinations import _browser_discovery_plan, _public_discovery_outcomes

    scope = {"capabilities": ["web"], "evidence_policy": "fresh", "initial_public_search": [subject],
             "selected_tool_names": ["browser_read_pages"]}
    goal = {"kind": "fact", "required": True, "status": "pending",
            "itemized": {"minimum": 2, "fields": [], **({"one_item_per_explicit_url": True} if fixed else {})}}
    outcomes = {"o": goal}
    if audit:
        outcomes["audit"] = {"kind": "read_coverage", "required": True, "status": "pending"}
    assert _browser_discovery_plan(scope, outcomes) == _public_discovery_outcomes(scope, outcomes)
    assert _browser_discovery_plan(scope, outcomes) == (not fixed and not audit)


@settings(deadline=None, max_examples=36)
@given(st.sampled_from(["芸術", "الفن", "música"]), st.integers(2, 13), st.booleans(), st.booleans(), st.booleans())
@example("芸術", 4, True, False, False)
@example("芸術", 6, False, False, True)
@example("芸術", 2, False, False, True)
def test_independent_sources_share_one_capture_batch(topic, count, browser, constrained, mixed):
    from types import SimpleNamespace
    from urllib.parse import quote_plus
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    query = ("site:source.org " if constrained else "") + topic
    urls = ["https://www.source.org/1", "https://m.source.org/2"] + [
        f"https://venue{i}.net/a" for i in range(count - 1)]
    engine = "https://engine.test/search?q=" + quote_plus(query)
    if browser:
        receipt = ToolResult("s", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection", "pages": [{"requested_url": engine, "page_url": engine,
            "read_kind": "text", "status": "completed"}], "documents": [{"url": engine,
            "publisher_collection": True, "document_title": query, "links": [
                {"text": topic, "url": u, "listing_content_link": True} for u in urls]}]})
    else:
        receipt = ToolResult("s", "web_search", "completed", {"result_kind": "public_search_results",
            "query": query, "results": [{"url": u, "title": topic, "snippet": topic} for u in urls]})
    targets = None if browser else {query: None}
    mixed = mixed and not browser and not constrained
    if mixed:
        scoped = "site:source.org " + topic
        targets = {scoped: None, query: None}
        receipt.output["queries"] = list(targets)
        for row in receipt.output["results"]:
            row["query_index"] = 1
        receipt.output["results"][:0] = [{**row, "query_index": 0} for row in receipt.output["results"][:2]]
    workflow = SimpleNamespace(outcomes={"a": {"required": True, "status": "pending", "itemized": {
        "minimum": 2, "allow_alternative_items": True, "fields": []}}})
    turn = {"tool_registry": tools, "tool_results": [receipt], "user_message": query}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"), research_context() as budget:
        budget.activate()
        action = _itemized_search_result_read(turn, receipt, targets, workflow,
                                             page_goal=2 if browser else None)
        pages = [page["url"] for page in action["input"]["pages"]]
        if mixed:
            assert len(pages) == min(MAX_PAGE_READ_BATCH, len(urls))
            assert set(urls[:2]) <= set(pages)
            assert set(pages) == set(urls[:MAX_PAGE_READ_BATCH])
            return
        assert len(pages) == (2 if constrained else min(MAX_PAGE_READ_BATCH, count))
        if not constrained:
            assert pages == urls[:min(count, MAX_PAGE_READ_BATCH)]


@settings(deadline=None)
@given(st.sampled_from(["芸術", "المتاحف", "música"]), st.booleans(), st.booleans(), st.booleans())
def test_search_failure_survives_only_until_the_same_query_has_results(subject, same, usable, later):
    from types import SimpleNamespace
    from urllib.parse import quote_plus
    from nullion.research_presentation import research_read_limits

    engines = "https://one.test/?q={searchTerms} https://two.test/?q={searchTerms}"
    query = subject if same else subject + ' 2'
    a, b = ('https://one.test/?q=' + quote_plus(subject), 'https://two.test/?q=' + quote_plus(query))
    failure = ToolResult('first', 'browser_read_pages', 'failed', {'result_kind': 'browser_page_collection',
        'pages': [{'requested_url': a, 'status': 'failed', 'status_code': 429}]})
    success = ToolResult('other', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'pages': [{'requested_url': b, 'page_url': b, 'read_kind': 'text', 'status': 'completed'}],
        'documents': [{'url': b, 'document_title': query, 'publisher_collection': True, 'links':
            [{'listing_content_link': True, 'text': subject, 'url': 'https://source.org/page'}] if usable else []}]})
    checkpoint = SimpleNamespace(issues={}, open_issues={'first': {}})
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES=engines):
        notice = research_read_limits(checkpoint, [failure, success] if later else [success, failure])
    assert ('429' in notice) == (not (same and usable and later))


@settings(deadline=None)
@given(st.booleans(), st.booleans())
def test_browser_only_planner_can_see_discovery_without_api(api, permitted):
    from nullion.turn_context_policy import compact_initial_scope
    names = ['browser_read_pages'] + (['web_search'] if api else [])
    props = {'tool_names': {'items': {'enum': names}}, 'artifact_extensions': {},
             'required_outcomes': {}, 'capabilities': {}}
    if permitted:
        props['initial_public_search'] = {}
    tool = compact_initial_scope({'input_schema': {'properties': props}})
    assert ('initial_public_search' in tool['description']) == permitted
    assert ('web_search' in tool['description']) == (api and permitted)


@settings(deadline=None)
@given(st.sampled_from(['現代芸術', 'cinéma', 'الأفلام']), st.booleans())
def test_dated_public_plan_keeps_original_query_and_adds_a_discovery_hint(topic, newest):
    from datetime import date
    from nullion.agent_turn.destinations import _public_plan_pages
    from nullion.plugins.browser_plugin.browser_config import configured_search_term

    scope = {'capabilities': ['web'], 'selected_tool_names': ['browser_read_pages'], 'evidence_policy': 'fresh'}
    outcomes = {'a': {'required': True, 'status': 'pending', 'kind': 'fact', 'description': topic,
        'itemized': {'minimum': 3, 'allow_alternative_items': True, 'fields': [
            {'kind': 'fact', 'label': topic, 'order_by_date': 'newest_first' if newest else 'oldest_first'}]}}}
    with patch.dict('os.environ', NULLION_BROWSER_SEARCH_ENGINES='https://query.test/search?q={searchTerms}'):
        pages = _public_plan_pages(scope, outcomes, topic)
        queries = [configured_search_term(url) for url in pages]
        assert topic in queries
        assert len(queries) == 1 + int(newest)
        if newest:
            assert topic + ' ' + date.today().strftime('%Y-%m') in queries
        assert not _public_plan_pages(dict(scope, public_source_scope='supplied_only'), outcomes, topic)


@settings(deadline=None)
@given(st.sampled_from(["展覧会", "أفلام", "série"]), st.booleans(), st.booleans())
def test_follow_listing_once_only_for_new_record_links(topic, restricted, visited):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages')), lambda _: None)
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {
        'capabilities': ['web'], 'selected_tool_names': ['browser_read_pages'], 'evidence_policy': 'fresh',
        **({'public_source_scope': 'supplied_only'} if restricted else {})})
    url, target = 'https://example.org/list', 'https://example.org/detail'
    listing = ToolResult('listing', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [{'requested_url': url, 'page_url': url,
        'status': 'completed', 'read_kind': 'text'}], 'documents': [{'url': url, 'text': topic,
        'links': [{'url': url if visited else target, 'text': topic, 'listing_heading_link': True,
                   'listing_content_link': True}, {'url': url + '/navigation', 'text': topic}]}]})
    workflow = SimpleNamespace(outcomes={'q': {'kind': 'fact', 'required': True, 'status': 'pending',
        'itemized': {'allow_alternative_items': True, 'minimum': 2, 'fields': [
            {'kind': 'source_link', 'required': True, 'link_authority': 'publisher', 'label': topic}]}}})
    turn = {'tool_registry': registry, 'tool_results': [scope, listing], 'public_read_batch': ('details', ('id',)),
            'invocation_metadata': {'listing': {'tool_use_id': 'id'}}}
    with research_context() as budget:
        budget.activate()
        updates = {}
        _settle_planned_reads(turn, [listing], workflow, updates, ())
        if restricted or visited:
            assert budget.writing() and not updates.get('pending_tool_batch')
        else:
            read, = updates['pending_tool_batch']
            assert [p['url'] for p in read['input']['pages']] == [target]
            turn['public_read_batch'] = (updates['public_read_batch'][0], ('id',))
            _settle_planned_reads(turn, [listing], workflow, {}, ())
            assert budget.writing()


@settings(deadline=None)
@given(st.sampled_from(["舞台", "قصص", "música"]), st.booleans())
def test_current_search_hint_narrows_only_allowed_terms(topic, fallback):
    from nullion.research_ranking import public_subject
    from unittest.mock import patch
    from contextlib import nullcontext

    query = f'{topic} nuevo formato'
    request = f'{topic} nuevo privado. Formato.'
    with (patch('nullion.research_ranking.PassageIndex', side_effect=RuntimeError) if fallback else nullcontext()):
        hint = public_subject(query, request, [{'label': 'nuevo', 'qualifies_item': True}])
    assert hint == (query if fallback else f'{topic} nuevo')
    assert 'privado' not in hint


@settings(deadline=None)
@given(st.sampled_from(["入場無料です。", "الدخول مجاني.", "Billet gratuit."]), st.booleans(), st.booleans(), st.booleans())
def test_reviewed_passage_survives_once_alongside_unanswered_outcome(quote, reviewed, grouped, whole):
    from nullion.request_outcomes import apply_research_answer, apply_scope, partial_research_findings
    from nullion.workflow_recovery import WorkflowCheckpoint
    from tests.test_request_outcomes import captured, passage, update

    browser = ToolResult("page", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "documents": [{"url": "https://site.test/info", "text": quote if whole else "Programa\n" + quote + "\nMenú"},
                      {"url": "https://site.test/menu", "text": "Navegación"}]})
    ticket = passage(browser, "/documents/0/text", quote)
    menu = captured(browser, "/documents/1/text", "Navegación")
    checkpoint = WorkflowCheckpoint("run", "chat", "goal")
    checkpoint.outcomes = apply_scope({}, {"required_outcomes": [
        {"id": key, "description": key} for key in ("billet", "hora", "otros")]}, [])
    groups = []
    apply_research_answer({"answer": quote, "findings": [{"text": quote, "evidence": [ticket]}],
        "outcome_updates": [*update("billet", refs=[ticket])["outcome_updates"],
                            *update("hora", refs=[menu])["outcome_updates"]]},
        checkpoint, [browser], None, lambda _: True, fallback_finding_groups=groups)
    _, findings = partial_research_findings(checkpoint, [browser], lambda _: True,
        finding_groups=groups if grouped else (), reviewed_outcomes=reviewed)
    assert " ".join(findings).count(quote) == int(reviewed or (grouped and not whole))
    assert "Navegación" not in " ".join(findings)


@settings(deadline=None, max_examples=32)
@given(st.sampled_from(["موسيقى", "上映", "música"]), st.booleans(), st.booleans(), st.integers(1, 4))
@example("上映", True, True, 2)
@example("موسيقى", False, False, 2)
def test_provider_order_survives_date_and_text_scores(topic, browser, dated, limit):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    urls = [f"https://source.org/{i}" for i in range(4)]
    titles = ["α", "β", topic + " 2026-12-22", topic]
    queries = [topic, topic + " b"]
    groups = [[0, 1, 2], [3, 0]]
    if browser:
        from urllib.parse import quote_plus
        engines = ["https://engine.test/search?q=" + quote_plus(q) for q in queries]
        row = ToolResult("s", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"page_url": u, "requested_url": u, "status": "completed", "read_kind": "text"} for u in engines],
            "documents": [{"url": u, "publisher_collection": True, "document_title": q, "links": [
                {"text": titles[i], "url": urls[i], "listing_content_link": True} for i in group]}
                for u, q, group in zip(engines, queries, groups, strict=True)]})
    else:
        row = ToolResult("s", "web_search", "completed", {"result_kind": "public_search_results",
            "queries": queries, "results": [{"url": urls[i], "title": titles[i], "query_index": j}
            for j, group in enumerate(groups) for i in group]})
    field = {"kind": "fact", "label": topic, "required": True}
    if dated:
        field["date_window"] = {"start": "2026-12-22", "end": "2026-12-22"}
    workflow = SimpleNamespace(outcomes={"x": {"required": True, "status": "pending", "itemized": {
        "minimum": 2, "allow_alternative_items": True, "fields": [field]}}})
    state = {"tool_registry": tools, "tool_results": [row], "user_message": topic}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"), research_context() as budget:
        budget.activate()
        read = _itemized_search_result_read(state, row, None, workflow, page_limit=limit)
        assert [p["url"] for p in read["input"]["pages"]] == [urls[i] for i in [0, 3, 1, 2][:limit]]


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["帽子", "sombrero", "قبعة"]), st.booleans(), st.integers(1, 5))
def test_links_below_a_result_wait_for_every_other_result(topic, addressed, limit):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    page = "https://engine.test/search?q=x"
    first, second = "https://engine.test/go#1", "https://engine.test/go#2"
    sale, about, other = "https://shop.org/sale", "https://shop.org/about", "https://maker.net/item"
    # Only the engine's results show their address. When nothing does, the engine's order is all there is.
    label = (lambda address: f"{topic}\nhttps://{address} › p\n{topic}") if addressed else (lambda address: topic)
    links = [(first, label("shop.org")), (sale, "α"), (about, "β"), (second, label("shop.org") + " II"), (other, label("maker.net"))]
    if not addressed:
        links = [("https://shop.org/item", topic), *links[1:3], ("https://shop.org/item2", topic), links[4]]
    row = ToolResult("s", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"page_url": page, "requested_url": page, "status": "completed", "read_kind": "text"}],
        "documents": [{"url": page, "publisher_collection": True, "document_title": "x", "links": [
            {"text": text, "url": url, "listing_content_link": True} for url, text in links]}]})
    workflow = SimpleNamespace(outcomes={"x": {"required": True, "status": "pending", "itemized": {
        "minimum": 3, "allow_alternative_items": True, "fields": [{"kind": "fact", "label": topic, "required": True}]}}})
    state = {"tool_registry": tools, "tool_results": [row], "user_message": topic}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"), research_context() as budget:
        budget.activate()
        read = _itemized_search_result_read(state, row, None, workflow, page_limit=limit)
    expected = [first, second, other, sale, about] if addressed else [url for url, _ in links]
    assert [p["url"] for p in read["input"]["pages"]] == expected[:limit]


@pytest.mark.parametrize("topic", ["帽子", "sombrero"])
@pytest.mark.parametrize("asked", [False, True])
def test_only_a_link_the_request_asks_for_goes_before_the_next_result(topic, asked):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)

    def capture(name, url, title, links):
        return ToolResult(name, "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
            "pages": [{"page_url": url, "requested_url": url, "status": "completed", "read_kind": "text"}],
            "documents": [{"url": url, "publisher_collection": True, "document_title": title, "links": [
                {"text": text, "url": link, "listing_content_link": True, **extra} for link, text, extra in links]}]})

    first, second = "https://engine.test/go#1", "https://engine.test/go#2"
    sale, page = "https://shop.org/sale", "https://shop.org/start"
    search = capture("s", "https://engine.test/search?q=x", "x", [
        (first, f"shop\nhttps://shop.org › p\n{topic}", {}), (sale, "α", {}), (second, f"maker\nhttps://maker.net › p\n{topic}", {})])
    listing = capture("l", page, "Shop", [(sale, "α", {"listing_candidate": True})])
    gap = {"gap_id": "g", "outcome": "x", "kind": "source_link", "evidence_needed": "α", "source_url": page}
    workflow = SimpleNamespace(outcomes={"x": {"required": True, "status": "pending", "itemized": {
        "minimum": 1, "fields": [{"kind": "source_link", "label": topic, "required": True}]}}})
    state = {"tool_registry": tools, "tool_results": [listing, search], "user_message": topic,
             "itemized_dispatched_gaps": [gap] if asked else []}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"), research_context() as budget:
        budget.activate()
        read = _itemized_search_result_read(state, search, {"x": "g"}, workflow)
    assert [row["url"] for row in read["input"]["pages"]] == ([first, sale] if asked else [first, second])


def test_a_link_below_one_result_can_be_a_result_of_another_search():
    from nullion.agent_turn.destinations import _links_below_results

    top, sale, about = ({"url": f"https://shop.org/{path}", "title": f"shop\nhttps://shop.org/{path}"} for path in ("a", "sale", "about"))
    first = [dict(top, query_index=0), dict(sale, title="Sale", query_index=0), dict(about, title="About", query_index=0)]
    assert _links_below_results(first) == {sale["url"], about["url"]}
    assert _links_below_results([*first, dict(sale, query_index=1)]) == {about["url"]}
    # Without a result above it, and on another site, a link stands for itself.
    assert not _links_below_results([dict(sale, title="Sale", query_index=1), *first[:1], {"url": "https://other.net/", "title": "Other", "query_index": 0}])


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["劇場", "teatro", "مهرجان"]), st.booleans(), st.booleans())
def test_unranked_publisher_links_use_outstanding_plan_without_losing_alternatives(topic, dated, reverse):
    from nullion.agent_turn.discovery import _listing_destinations

    field = {"kind": "fact", "required": True, "label": topic}
    if dated:
        field["date_window"] = {"start": "2026-12-22", "end": "2026-12-22"}
    record = {"url": "https://example.org/1", "title": topic + " 2026-12-22", "content_link": True}
    other = {"url": "https://example.org/2", "title": "β", "heading": True, "content_link": True}
    plan = {"description": topic, "itemized": {"fields": [field]}}
    links = [record, other] if reverse else [other, record]
    assert list(_listing_destinations(links, [plan])) == [record["url"], other["url"]]


@settings(deadline=None)
@given(st.sampled_from(["演奏", "حفلة", "teatro"]), st.booleans())
def test_directory_and_provider_use_distinct_order_from_capture_through_recovery(topic, engine):
    from types import SimpleNamespace
    from urllib.parse import quote_plus
    from nullion.agent_turn.destinations import _unattempted_public_listing_links
    from nullion.agent_turn.discovery import _planned_details, _listing_destinations
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    origin = "https://engine.test/search?q=" + quote_plus(topic) if engine else "https://directory.test/"
    links = [{"text": title, "url": f"https://publisher.org/{i}", "listing_candidate": True,
              "listing_heading_link": True, "listing_content_link": True} for i, title in enumerate(["β", topic])]
    receipt = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [{"requested_url": origin, "page_url": origin,
        "read_kind": "text", "status": "completed"}], "documents": [{"url": origin, "text": topic,
        "publisher_collection": True, "document_title": topic, "links": links, "research_link_order": [1, 0]}]})
    plan = {"required": True, "status": "pending", "description": topic, "itemized": {
        "minimum": 1, "allow_alternative_items": True, "fields": [{"kind": "fact", "label": topic}]}}
    workflow = SimpleNamespace(outcomes={"a": plan})
    turn = {"tool_registry": tools, "tool_results": [receipt], "user_message": topic}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"), research_context() as budget:
        budget.activate()
        action, = _planned_details(turn, [receipt], workflow, {"selected_tool_names": ["browser_read_pages"]})
        assert action["input"]["pages"][0]["url"] == links[0 if engine else 1]["url"]
        inventory = []
        _unattempted_public_listing_links([receipt], {}, listing_candidates=inventory, subjects=(topic,))
        if engine:
            assert [row["url"] for row in inventory] == [link["url"] for link in links]
            assert not _listing_destinations(inventory, [plan])
        else:
            assert next(iter(_listing_destinations(inventory, [plan]))) == links[1]["url"]


@settings(deadline=None)
@given(st.sampled_from(["予告編", "إعلان", "bande annonce"]), st.booleans(), st.booleans())
def test_shared_link_label_never_replaces_leading_provider_hit(label, reverse, same_source):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _itemized_search_result_read
    from nullion.agent_turn.state import preference_plan_id
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", label, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    first, second = "https://publisher.org/page", "https://publisher.org/media"
    origin = "https://publisher.org/list"
    gap = {"kind": "source_link", "evidence_needed": label, "subject": "A", "source_url": origin, "gap_id": "g"}
    receipt = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [{"requested_url": origin, "page_url": origin,
        "read_kind": "text", "status": "completed"}], "documents": [{"url": origin, "text": label,
        "links": [{"url": first, "text": "A"}, {"url": second, "text": label}]}]})
    if not same_source:
        gap["source_url"] = origin + "/other"
    hits = [{"url": first, "title": "Official"}, {"url": second, "title": label}]
    if reverse:
        hits.reverse()
    result = ToolResult("s", "web_search", "completed", {
        "result_kind": "public_search_results", "query": label, "results": hits})
    state = {"tool_registry": tools, "tool_results": [receipt, result],
             "itemized_preference_plan": preference_plan_id({}), "itemized_dispatched_gaps": [gap]}
    with research_context() as budget:
        budget.activate()
        batch = _itemized_search_result_read(state, result, {label: "g"}, SimpleNamespace(outcomes={}))
        assert [p["url"] for p in batch["input"]["pages"]] == [
            h["url"] for h in hits[:2 if same_source and not reverse else 1]]


@settings(deadline=None, max_examples=15)
@given(st.sampled_from(["演劇", "موسيقى", "exposición"]), st.booleans(), st.booleans(), st.booleans())
def test_plan_focus_reaches_linked_records_without_mixing_sibling_times(topic, reverse, optional, timing):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _planned_details
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    url = "https://example.org/list"
    links = [{"url": url + "/" + suffix, "text": title, "listing_content_link": True}
             for suffix, title in [("a", topic), ("b", "Étoile")]]
    if reverse:
        links.reverse()
    doc = {"url": url, "text": topic, "atomic_text_capture": True, "links": links,
           "section_records": [{"title": "Étoile", "detail": "夜", "listing_link_indices": [0 if reverse else 1], "url": url+"/b",
               "timestamps": [{"property": "startDate", "value": "2026-12-22T21:00:00+01:00"}]}]}
    result = ToolResult("native", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [{"page_url": url, "status": "completed",
        "requested_url": url, "read_kind": "text"}], "documents": [doc]})
    fields = [{"kind": "fact", "label": topic, "required": timing, "date_window": {
        "start": "2026-12-22", "end": "2026-12-22", "match": "schedule"}},
        {"kind": "source_link", "link_authority": "item_page", "required": not optional}]
    wf = SimpleNamespace(outcomes={"id": {"required": True, "status": "pending", "description": topic,
        "itemized": {"allow_alternative_items": True, "minimum": 1, "fields": fields}}})
    with research_context() as budget:
        budget.activate()
        read = _planned_details({"tool_registry": registry, "tool_results": [result]}, [result], wf,
                                {"selected_tool_names": ["browser_read_pages"]}, listing_only=True)
        if not timing:
            assert bool(read) == (not optional)
            return
        selected, = read[0]["input"]["pages"]
        assert selected["url"] == url + "/b"
        assert topic in selected["research_query"] and "2026-12-22" in selected["research_query"]
        assert "Étoile" in selected["research_query"]


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["映画", "أفلام", "película"]), st.sampled_from(["teatro", "बाजार", "مركز"]))
def test_dated_search_keeps_identity_when_eligibility_is_in_another_sentence(topic, publisher):
    from nullion.research_ranking import public_subject
    fields = [{"label": topic, "presentation": "item_identity"}, {"label": publisher, "qualifies_item": True}]
    hint = public_subject(f"{topic} {publisher} formato", f"{topic} privado. {publisher}. Formato.", fields)
    assert hint.split() == [topic, publisher]
    from datetime import date
    from nullion.research_ranking import public_search_queries
    fields[0]["order_by_date"] = "newest_first"
    query = f"{topic} {publisher} formato"
    assert list(public_search_queries(query, f"{topic} privado. {publisher}. Formato.", fields)) == [
        query, f"{hint} {date.today():%Y-%m}"]


@settings(deadline=None, max_examples=8)
@given(st.sampled_from(["Étoile", "落語", "ليلة"]), st.booleans())
def test_item_heading_over_category_is_navigation_only(title, reverse):
    from nullion.agent_turn.discovery import _listing_destinations

    rows = [{"url": "https://example.org/1", "title": title, "content_link": True},
            {"url": "https://example.org/2", "title": "museo", "content_link": True}]
    plan = {"description": "museo", "itemized": {"fields": [{"kind": "source_link", "label": "example",
             "link_authority": "publisher", "required": True}]}}
    ranked = _listing_destinations(rows[::-1] if reverse else rows, [plan], observed_titles=[title+" | Museo"])
    assert list(ranked) == [row["url"] for row in rows]
    assert ranked[rows[0]["url"]] == title


@settings(deadline=None, max_examples=10)
@given(st.sampled_from(["映画", "película", "أفلام"]), st.booleans())
def test_public_subject_drives_independent_required_destinations(subject, optional):
    from nullion.agent_turn.destinations import _public_plan_pages
    from nullion.plugins.browser_plugin.browser_config import configured_search_term

    scope = {"capabilities": ["web"], "selected_tool_names": ["browser_read_pages"], "evidence_policy": "fresh"}
    fields = [{"kind": "fact", "presentation": "item_identity", "label": subject},
              {"kind": "source_link", "link_authority": "publisher", "label": "Museo", "required": True},
              {"kind": "source_link", "link_authority": "publisher", "label": "Galería", "required": not optional}]
    row = {"required": True, "status": "pending", "kind": "fact", "description": subject + " Museo Montréal formato Galería",
           "itemized": {"minimum": 2, "allow_alternative_items": True, "fields": fields}}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"):
        request = subject + " Museo. Montréal. Formato Galería privado."
        urls = _public_plan_pages(scope, {"a": row}, request)
        assert [configured_search_term(url) for url in urls] == [subject+" museo montréal formato galería", subject+" museo"] + (
            [] if optional else [subject+" museo galería"])
        assert _public_plan_pages(scope, {"a": row}, request, capacity=1) == urls[:1]


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["劇場", "film", "فيلم"]), st.booleans(), st.booleans())
def test_specific_record_precedes_broad_publisher_without_erasing_it(topic, reverse, dated):
    from nullion.agent_turn.discovery import _listing_destinations

    date = "2026-12-22"
    field = {"kind": "source_link", "label": "museo", "link_authority": "publisher"}
    if dated:
        field["date_window"] = {"start": date, "end": date}
    plan = {"description": topic, "itemized": {"fields": [field]}}
    item = {"url": "https://museo.org/47", "title": "Étoile", "record_title": "Étoile",
            "timestamps": [{"property": "startDate", "value": date+"T21:00:00Z"}], "content_link": True}
    generic = {"url": "https://museo.org/"+date, "title": topic, "content_link": True}
    other = {"url": "https://other.org/6", "title": "落語", "content_link": True, "record_title": "落語"}
    rows = [generic, item, other]
    if dated:
        rows.insert(0, dict(item, title=topic, url="https://museo.org/9/"+date,
                            timestamps=[{"property": "startDate", "value": "2026-12-25T21:00:00Z"}]))
    result = list(_listing_destinations(rows[::-1] if reverse else rows, [plan]))
    assert result[0] == item["url"] and set(result) == {r["url"] for r in rows}
    if not dated:
        assert result[1] == other["url"]


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["音楽", "مسرح", "música"]), st.booleans(), st.booleans(), st.booleans(), st.sampled_from([2, 6]), st.booleans())
def test_record_fields_share_slots_by_id(topic, reverse, missing, same_title, count, unmatched):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _planned_details
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", topic, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    url = "https://example.org/list"

    fields = [{"id": k, "kind": "fact", "required": True, "label": label}
              for k, label in [("a", "prix"), ("b", "時刻")]]
    links, sections = [], []
    for n in range(count):
        indices = []
        for key, text in [("a", "prix"), ("extra", "prix"), ("b", "時刻")]:
            if unmatched and not n:
                text = topic
            if key == "b" and missing and not n:
                continue
            indices.append(len(links))
            links.append({"url": f"{url}/{n}/{key}", "text": text, "listing_content_link": True})
        sections.append({"title": topic if same_title else f"{topic} {n}", "detail": topic, "listing_link_indices": indices})
    if reverse:
        sections.reverse()
    doc = {"url": url, "atomic_text_capture": True, "text": topic, "links": links, "section_records": sections}
    result = ToolResult("native", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [{"page_url": url, "status": "completed",
        "requested_url": url, "read_kind": "text"}], "documents": [doc]})
    wf = SimpleNamespace(outcomes={"id": {"required": True, "status": "pending", "description": topic,
        "itemized": {"allow_alternative_items": True, "minimum": count, "fields": fields}}})
    with research_context() as budget:
        budget.activate()
        selected = {}
        read = _planned_details({"tool_registry": registry, "tool_results": [result]}, [result], wf,
                                {"selected_tool_names": ["browser_read_pages"]}, listing_only=True, selected=selected)

    assert len(selected) == count
    assert sum(len(keys) for title, keys in selected.values()) == count * 2 - (2 if unmatched else int(missing))
    pages = [page for batch in read for page in batch["input"]["pages"]]
    paths = [p["url"].removeprefix(url) for p in pages]
    assert {path.split("/")[1] for path in paths[:count]} == {str(i) for i in range(count)}
    assert set(paths) == {f"/{n}/{key}" for n in range(count) for key in ("a", "b")
                          if not ((missing or unmatched) and not n and key == "b")}
    assert len(read) == (2 if count == 6 else 1)
    assert all(topic in page["research_query"] for page in pages)


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["値段", "تذكرة", "prix"]), st.booleans(), st.sampled_from(["", "x", "y", "xy"]))
def test_field_navigation_keeps_outcome_ids_and_unmatched_rank(label, reverse, unmatched):
    from nullion.agent_turn.discovery import _listing_destinations
    labels = {"x": label, "y": "año"}
    if reverse:
        labels = dict(reversed(labels.items()))
    plans = [{"id": key, "itemized": {"fields": [{"id": "a", "kind": "fact",
              "label": "空" if key in unmatched else name}]}} for key, name in labels.items()]
    rows = [{"url": "https://example.org/" + k, "title": name, "json_pointer": "/" + k,
             "record_ref": ("r", k), "content_link": True} for k, name in [("y", "año"), ("x", label)]]
    assignments = {}
    duplicate = dict(rows[0], url=rows[0]["url"] + "/extra", json_pointer="/other")
    selected = _listing_destinations([rows[0], duplicate, rows[1]], plans, assignments=assignments,
                                     slots={"x": 1, "y": 1})
    assert set(list(selected)[:2]) == {r["url"] for r in rows}
    assert assignments == {
        (("r", k), (k, "a")): "https://example.org/" + k for k in labels if k not in unmatched}
    rows[0].pop("record_ref")
    rows[0]["timestamps"] = [{"property": "startDate", "value": "2026-12-22"}]
    plans[0]["itemized"]["fields"][0]["date_window"] = {"start": "2026-12-22", "end": "2026-12-22"}
    assert next(iter(_listing_destinations(rows, plans[:1]))) == rows[0]["url"]


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["公演", "حفلة", "São"]), st.booleans(), st.booleans(), st.booleans())
def test_discovery_uses_native_candidate_ids_not_duplicate_title_or_link(name, reverse, section, split):
    from nullion.request_outcomes import _listing_link_records, register_field_reference, register_excerpt_reference
    from nullion.tools import ToolResult
    url = 'https://example.org/1'
    links = [{"text": name, "url": url, "navigation_card": str(i), "listing_heading_link": True}
             for i in range(2)]
    links.append({"text": "π", "url": url, "navigation_card": "1"})
    records = [{"title": name, "listing_link_indices": [i], "detail": "π"} for i in range(2)]
    doc = {"url": url, "atomic_text_capture": True, "links": links,
           "section_records": (records[::-1] if reverse else records) if section else []}
    result = ToolResult("a", "browser_read_pages", "completed", {"documents": [doc, doc] if split else [doc]})
    rows = list(_listing_link_records(result, discovery=True))
    assert all(row["listing_subject"] == name for _, row in rows)
    ids = {ptr: row["listing_record_ref"] for ptr, row in rows}
    assert not result.response_requirements
    for d in range(1 + split):
        for i in range(2):
            root = f"/documents/{d}"
            idx = 1-i if reverse else i
            expected = (register_field_reference(result, f"{root}/section_records/{idx}/title", name) if section
                        else register_excerpt_reference(result, f"{root}/links/{i}/text", 0, name))
            assert ids[f"{root}/links/{i}/url"] == expected
        assert ids[f"{root}/links/2/url"] == ids[f"{root}/links/1/url"]
    assert len(set(ids.values())) == 2 * (1 + split)


@settings(deadline=None)
@given(st.sampled_from(["音楽", "entrée", "تذكرة"]), st.booleans())
def test_dispatch_preserves_surplus_record_ids_without_assigning_unselected_duplicates(label, reverse):
    from nullion.agent_turn.discovery import _listing_destinations

    urls = ["https://example.org/1", "https://example.org/2"]
    rows = [{"url": urls[i//2], "title": label, "record_ref": f"E{i}", "content_link": True}
            for i in range(4)]
    if reverse:
        rows.reverse()
    leads = {}
    plans = [{"id": "a", "itemized": {"fields": [{"id": "b", "label": label, "kind": "fact"}]}}]
    destinations = _listing_destinations(rows, plans, leads=leads, slots={"a": 2})
    assert list(destinations) == [rows[0]["url"], rows[2]["url"]]
    assert leads == {rows[0]["url"]: [r["record_ref"] for r in rows[:2]], rows[2]["url"]: [rows[2]["record_ref"]]}


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(["العرض", "催し", "Événement"]), st.booleans(), st.booleans(),
       st.sampled_from(["completed", "failed", "denied"]))
def test_discovery_ids_survive_only_for_owned_completed_reads(label, owner, title, status):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.request_outcomes import register_field_reference
    from nullion.research_budget import research_context

    url = "https://example.test/entry"
    doc = {"url": url, "text": label, "atomic_text_capture": True,
           "primary_heading": label, "headings": [{"level": 1, "text": label}]}
    if title:
        doc["document_title"] = label + " — Ε"
    receipt = ToolResult("receipt", "browser_read_pages", status, {
        "result_kind": "browser_page_collection", "pages": [{"page_url": url, "status": status}], "documents": [doc]})
    state = {"public_read_batch": ("linked", ("call",)), "public_candidates": {"earlier": ("prior", ())},
             "invocation_metadata": {"receipt": {"tool_use_id": "call" if owner else "other"}}}
    updates = {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(state, [receipt], None, updates, False)
    if owner and status == "completed":
        expected = tuple(register_field_reference(receipt, f"/documents/0/{key}", doc[key])
                         for key in ("document_title", "primary_heading") if key in doc)
        assert tuple(updates["public_candidates"]) == ("earlier", *expected)
        assert updates["public_candidates"]["earlier"] == ("prior", ())
        assert updates["public_candidates"][expected[-1]] == (label, ())
    else:
        assert "public_candidates" not in updates


@settings(deadline=None, max_examples=12)
@given(st.sampled_from([("New York City", "nyc"), ("Los Angeles", "LA"), ("São Paulo", "sp")]),
       st.sampled_from(["音乐", "événements", "أحداث"]), st.booleans())
def test_approved_public_query_retains_user_initials(place, subject, mixed):
    from nullion.agent_turn.destinations import _public_plan_pages
    from nullion.plugins.browser_plugin.browser_config import configured_search_term

    expanded, literal = place
    scope = {"capabilities": ["web", "connector"] if mixed else ["web"],
             "selected_tool_names": ["browser_read_pages"], "evidence_policy": "fresh"}
    plan = {"required": True, "status": "pending", "kind": "fact",
            "description": f"{subject} {expanded} extra",
            "itemized": {"allow_alternative_items": True, "fields": []}}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://query.test/search?q={searchTerms}"):
        pages = _public_plan_pages(scope, {"one": plan}, f"{subject} {literal} unrelated")
        assert [configured_search_term(page) for page in pages] == (
            [] if mixed else [f"{subject} {expanded.lower()}"])
        plan["description"] = f"shows and music events {subject}"
        pages = _public_plan_pages(scope, {"one": plan}, f"{subject} keep Sam private")
        assert [configured_search_term(page) for page in pages] == ([] if mixed else [subject])


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["Mercado", "音楽", "المسرح"]), st.booleans(), st.booleans())
def test_subject_field_spans_stay_on_their_native_receipt(name, reverse, missing):
    from nullion.research_ranking import ranked_passages

    # Two receipts can have identical pointers, names and unrelated boilerplate.
    key = ("one", "/documents/0")
    other = ("two", key[1])
    target = name + " prix 39"
    rows = [name + " index", name + " index", target]
    if reverse:
        rows.reverse()
    text = "\n\n".join(row for row in rows if not missing or row != target)
    docs = {key: text, other: name + " prix 72"}
    ranks = ranked_passages(docs, {"index"}, {name: ("prix",)})
    for owner, spans in ranks.items():
        assert len(spans) == len(set(spans))
        assert all(0 <= a < b <= len(docs[owner]) for a, b in spans)
    start, end = ranks[key][0]
    assert (target in text[start:end]) == (not missing)
    assert ranks[other] == [(0, len(docs[other]))]


@settings(deadline=None, max_examples=20)
@given(
    st.sampled_from([
        ("Find upcoming eventos in New York City tonight", "nyc", "new york city"),
        ("Eventos In New York City Tonight", "nyc", "new york city"),
        ("Find eventos in New York City, NY tonight", "nyc", "new york city"),
        ("Find eventos in (New York City) tonight", "nyc", "new york city"),
        ("Find New York City's eventos tonight", "nyc", "new york city"),
        ("Find eventos in Los Ángeles Centro tonight", "lac", "los ángeles centro"),
    ]),
    st.booleans(),
)
def test_public_plan_pages_preserves_acronym_name_spans(case, in_label):
    from nullion.agent_turn.destinations import _public_plan_pages
    from nullion.plugins.browser_plugin.browser_config import configured_search_term

    description, acronym, expanded = case
    scope = {"capabilities": ["web"], "selected_tool_names": ["browser_read_pages"], "evidence_policy": "fresh"}
    fields = [{"kind": "fact", "presentation": "item_identity", "label": description if in_label else "eventos"}]
    row = {
        "required": True,
        "status": "pending",
        "kind": "fact",
        "description": "eventos" if in_label else description,
        "itemized": {"minimum": 2, "allow_alternative_items": True, "fields": fields},
    }
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://engine.test/search?q={searchTerms}"):
        urls = _public_plan_pages(scope, {"a": row}, f"eventos in {acronym} secretword")
        assert urls
        query = configured_search_term(urls[0])
        for token in expanded.split():
            assert token in query.split()
        assert "secretword" not in query.split()
        # Standalone words already in the plan (such as "in") cannot unlock unrelated spans.
        in_only = _public_plan_pages(scope, {"a": {**row, "description": "In Northern eventos"}}, "eventos in secretword")
        assert in_only
        assert "northern" not in configured_search_term(in_only[0]).split()


def test_passage_index_preserves_provenance_metadata_and_tantivy_mmr():
    import builtins
    from nullion.research_ranking import PassageIndex, diverse_passage_indices

    texts = ["音楽 festival downtown", "مهرجان théâtre café", "other unrelated entry"]
    meta = [
        {"invocation_id": "inv-1", "source_url": "https://a.test/1", "offset": 0},
        {"invocation_id": "inv-2", "source_url": "https://b.test/2", "offset": 42},
        {"invocation_id": "inv-3", "source_url": "https://c.test/3", "offset": 99},
    ]
    index = PassageIndex(texts, metadata=meta)
    hits = index.search_metadata("音楽")
    assert hits and hits[0][0] == meta[0]
    try:
        PassageIndex(texts, metadata=meta[:2])
    except ValueError:
        pass
    else:
        raise AssertionError("Expected metadata length validation error")

    real_import = builtins.__import__

    def block_bm25s(name, *args, **kwargs):
        if name == "bm25s" or name.startswith("bm25s."):
            raise AssertionError("bm25s must not be imported by diverse_passage_indices")
        return real_import(name, *args, **kwargs)

    with patch.object(builtins, "__import__", side_effect=block_bm25s):
        picked = list(diverse_passage_indices(texts, "音楽 café", 2))
    assert len(picked) == 2 and set(picked) == {0, 1}
    assert list(diverse_passage_indices(texts, "", 2)) == [0, 1]


def test_ranked_passages_prefers_subject_match_over_broad_focus():
    from nullion.research_ranking import ranked_passages

    subject = "Étoile Noir"
    weak_focus_heavy = f"{subject} note " + "focus " * 20
    strong_subject = f"{subject} {subject} {subject} detail"
    docs = {("inv", "/documents/0"): f"{weak_focus_heavy}\n\n{strong_subject}"}
    spans = ranked_passages(docs, {"focus"}, (subject,))
    best_start, best_end = spans[("inv", "/documents/0")][0]
    assert "detail" in docs[("inv", "/documents/0")][best_start:best_end]


@pytest.mark.parametrize("request_text, description, expected", [
    ("recent documentatires last 3 weeks", "Recommend documentary films", "documentatires"),
    ("recent documentaries", "Recommend a documentary", "documentaries"),
    ("neue Dokumentarfilme", "Ein Dokumentarfilm", "dokumentarfilme"),
    ("東京の展覧会", "東京の展覧会", None),
    ("recent documentaries", "Recommend gardens", ""),
    ("films by hanson", "Films for Hansen", "films hanson"),
    ("films by johnson", "Films for johnson1", "films"),
])
def test_a_missing_query_keeps_the_subject_when_the_plan_spells_it_differently(request_text, description, expected):
    from nullion.agent_turn.destinations import _public_plan_pages
    from urllib.parse import parse_qs, urlsplit

    scope = {"selected_tool_names": ["browser_read_pages"], "capabilities": ["web"], "evidence_policy": "fresh"}
    outcomes = {"a": {"required": True, "kind": "fact", "status": "pending", "description": description,
                      "itemized": {"allow_alternative_items": True, "fields": []}}}
    with patch.dict("os.environ", NULLION_BROWSER_SEARCH_ENGINES="https://search.brave.com/search?q={searchTerms}"):
        pages = _public_plan_pages(scope, outcomes, request_text)
    if expected is None:
        assert pages
    else:
        assert (parse_qs(urlsplit(pages[0]).query)["q"][0] if pages else "") == expected
