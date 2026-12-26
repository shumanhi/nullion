"""Request-to-reply invariants shared by probes, browser reads and scheduled work."""
from tests.research_review_fixtures import prior_review

import asyncio
from collections import Counter
from types import SimpleNamespace as Object
import threading
from unittest.mock import patch

from hypothesis import example, given, settings, strategies as st
import pytest

from nullion import tools
from nullion.model_clients import AnthropicMessagesModelClient
from nullion.turn_performance import (
    browser_read_performance, current_turn_performance, measure_model_usage, measure_turn_performance,
    record_browser_usage, response_usage,
)

COUNTS = st.one_of(st.none(), st.integers(0, 2_000_000))


@given(st.integers(0, 5000), st.integers(0, 5000), COUNTS, COUNTS, st.booleans())
@example(50, 0, 0, None, False)
def test_anthropic_counts_include_fresh_write_and_read_once(fresh, output, read, write, truncated):
    counters = Object(input_tokens=fresh, output_tokens=output, cache_read_input_tokens=read,
                      cache_creation_input_tokens=write)
    result = AnthropicMessagesModelClient._parse_response(Object(
        stop_reason='max_tokens' if truncated else 'end_turn', content=[], usage=counters))
    usage = result['usage']
    assert usage['input_tokens'] == fresh + (read or 0) + (write or 0)
    assert usage['total_tokens'] == usage['input_tokens'] + output
    assert usage.get('cached_input_tokens') == read
    assert usage.get('cache_write_tokens') == write


@given(st.booleans(), st.booleans(), COUNTS)
@settings(max_examples=15, deadline=None)
def test_nested_model_on_worker_measures_only_own_reply(fail, threaded, cached):
    invocation = tools.ToolInvocation("i", "inspect", "principal", {})
    effect = tools.ToolSideEffectClass.READ if threaded else tools.ToolSideEffectClass.WRITE
    spec = tools.ToolSpec("inspect", "作業", tools.ToolRiskLevel.LOW, effect, False, 5)

    @measure_model_usage
    def create():
        assert current_turn_performance() is measurement
        if fail:
            raise ValueError("incomplete")
        return {"completion": {"usage": {"input_tokens": 31, "output_tokens": 9, "cached_input_tokens": cached}}}

    def handler(call):
        return tools.ToolResult(call.invocation_id, call.tool_name, "completed", create())

    with measure_turn_performance() as outside:
        with measure_turn_performance() as measurement:
            if fail:
                with pytest.raises(ValueError, match="incomplete"):
                    tools._invoke_tool_handler_with_timeout(spec, handler, invocation)
            else:
                tools._invoke_tool_handler_with_timeout(spec, handler, invocation)
        assert current_turn_performance() is outside and outside.total_tokens == 0
        assert measurement.total_tokens == (0 if fail else 40)
        assert measurement.cache_reported == (cached is not None and not fail)
        assert measurement.usage_missing == fail


@given(st.lists(st.tuples(st.booleans(), st.booleans(), COUNTS, COUNTS), max_size=12))
def test_turn_audit_includes_only_fresh_nested_calls_with_separate_coverage(rows):
    from scripts.live_stage_run_metrics import summarize

    pages, documents = [], []
    totals, reports = Counter(), Counter()
    fresh = 0
    for layout, reused, cached, value in rows:
        meta = {'model_calls': 1, 'model_ms': 17}
        usage = {'input_tokens': value, 'cached_input_tokens': cached}
        record_browser_usage(meta, response_usage({'usage': {} if layout else usage, 'completion': {'usage': usage}}))
        data = {'layout_discovery' if layout else 'listing_extraction': meta}
        (pages if layout else documents).append(data)
        if reused:
            data['reused_from'] = 'parent'
            continue
        fresh += 1
        for name, number in usage.items():
            if number is not None:
                totals[name] += number
                reports[name] += 1
    perf = browser_read_performance(pages, documents)
    events = [{'event_type': 'conversation.tool_timing', 'tool_name': 'browser_read_pages',
               'performance': perf, 'duration_ms': 130},
              {'event_type': 'conversation.tool_timing', 'tool_name': 'browser_run_task',
               'performance': {'model_calls': 2, 'model_ms': 43}, 'duration_ms': 150},
              {'event_type': 'conversation.model_timing', 'duration_ms': 7, 'model_attempt': 1}]
    audit = summarize(events)
    assert audit['token_usage_reported'] == dict(totals)
    assert audit['calls_reporting_each_token_count'] == dict(reports)
    assert audit['model_calls'] == fresh + 3 and audit['browser_model_calls'] == fresh + 2
    assert audit['model_ms'] == fresh * 17 + 50
    assert audit['tool_ms'] == 280


@given(st.sampled_from(['worker', 'tick', 'never_started']), st.booleans(), st.booleans())
@settings(deadline=None)
def test_shutdown_joins_admitted_producers_then_flushes_receipts(producer, failed, include_task):
    from nullion import runtime_checkpoints
    from nullion.crons import CronScheduler

    entered, proceed = threading.Event(), threading.Event()
    state = []
    runtime = object()

    def tick(*args):
        entered.set()
        if proceed.wait(2):
            state.append('tick')

    async def background():
        try:
            await asyncio.Event().wait()
        finally:
            state.append('task')

    def flush(owner, *, timeout):
        assert owner is runtime and 0 <= timeout <= 5
        state.append('flush')
        return not failed

    async def close(scheduler):
        task = asyncio.create_task(background()) if include_task else None
        await asyncio.sleep(0)
        scheduler.stop()
        asyncio.get_running_loop().call_soon(proceed.set)
        await runtime_checkpoints.drain_runtime_writes(runtime, task, scheduler=scheduler)
        assert not task or task.cancelled()

    with patch("nullion.cron_scheduler_state.read_limit", return_value=1), \
            patch.object(runtime_checkpoints, 'wait_runtime_checkpoints', side_effect=flush):
        from pathlib import Path
        scheduler = CronScheduler(tick, store_path=Path("/unused"), status_fn=tick)
        if producer != 'never_started':
            thread = threading.Thread(target=tick, daemon=True)
            if producer == 'worker':
                scheduler._running['job'] = (thread, 'ownership')
            else:
                scheduler._status_thread = thread
            thread.start()
            assert entered.wait(1)
            assert scheduler.wait_stopped(timeout=0) is False
        asyncio.run(close(scheduler))
        assert state[-1] == 'flush'
        assert ('task' in state) == include_task
        assert ('tick' in state) == (producer != 'never_started')
        assert scheduler.wait_stopped(timeout=0)


@given(st.sampled_from(["reject", "archive"]), st.booleans())
@settings(deadline=None)
def test_operator_proposal_decisions_recheck_shared_status_while_installer_runs(action, conflict):
    from nullion import operator_commands
    from nullion import builder_capabilities
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import load_runtime_store
    from pathlib import Path
    import os
    from tempfile import TemporaryDirectory

    with TemporaryDirectory() as temp, patch.dict(os.environ, {"NULLION_KEY_STORAGE": "local"}):
        path = Path(temp) / "runtime.db"
        owner = bootstrap_persistent_runtime(path)
        key = owner.store_builder_proposal(builder_capabilities.build_dependency_proposal("soundfile")).proposal_id
        client = bootstrap_persistent_runtime(path)
        handler = getattr(operator_commands, f"_{action}_builder_proposal")

        def install(*args):
            response = handler(client, key)
            assert not response.startswith(("Rejected", "Archived"))
            return {"installed": True, "installed_version": "1"}

        if conflict:
            with patch.object(builder_capabilities, "install_capability_dependency", side_effect=install):
                assert owner.accept_stored_builder_dependency_proposal(key)["installed"]
        else:
            handler(client, key)
        expected = 'accepted' if conflict else {'reject': 'rejected', 'archive': 'archived'}[action]
        assert load_runtime_store(path).builder_proposals[key].status == expected


@given(st.sampled_from(["date", "dateTime", "scalar"]), st.booleans(), st.booleans())
@settings(deadline=None)
def test_account_timestamps_bind_same_native_values_in_history_publication_and_cron(kind, partial, omitted):
    import json
    from nullion.cron_delivery import _cron_final_repair_tool_evidence
    from nullion.request_outcomes import _evidence, _resolve_excerpt_reference
    from nullion.page_answer import PageEvidence
    from nullion.retained_work_context import with_account_list_references, native_account_research_references

    day = '2027-02-04' + ('T17:45:00-05:00' if kind == 'dateTime' else '')
    start = day if kind == "scalar" else {kind: day}
    row = {"id": "current", "start": start, "summary": "確認"}
    if not omitted:
        row['end'] = start
    result = tools.ToolResult("cal", "calendar_list", "completed",
                              {"results": [row], "window_complete": not partial})
    mail = tools.ToolResult("messages", "email_search", "completed", {
        "results": [{"subject": "مراجعة", "id": "msg"}]})
    failed = tools.ToolResult("failed", "calendar_list", "failed", {"results": [row]})
    sources = [result, mail, failed]
    refs = native_account_research_references(sources, lambda _: True, budget=2400)
    assert {ref["invocation_id"] for ref in refs} == {"cal", "messages"}
    field = "start" if kind == "scalar" else f"start/{kind}"
    pointer = f"/results/0/{field}"
    key = next(ref["evidence_ref"] for ref in refs if ref["json_pointer"] == pointer)
    history = with_account_list_references(result, result.output, max_chars=8000)
    assert history['results'][0]['evidence_refs'][field] == key
    record = json.loads(_cron_final_repair_tool_evidence([result]))[0]['items'][0]
    assert record['evidence_refs']['start'] == key
    assert ('end' in record['evidence_refs']) == (not omitted)
    observed = _resolve_excerpt_reference({"evidence_ref": key}, [result])
    assert observed["value"] == day and observed["json_pointer"] == pointer

    publication = PageEvidence(())
    publication.account_references = {key: result.invocation_id}
    spec = tools.ToolSpec("calendar_list", "日程", tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.READ,
                          False, 2, capability_tags=("account_read",))
    registry = Object(get_spec=lambda _: spec)
    proof = {"evidence_ref": key}
    answer = _evidence([proof], "verified", sources, pages=publication, registry=registry, research_answer=True)
    assert answer[0]['json_pointer'] == pointer and answer[0]['value'] == day
    assert publication.resolve(proof, {"cal": result})[0] is None
    for bad in ([mail], [failed]):
        with pytest.raises(ValueError):
            _evidence([proof], "verified", bad, pages=publication, registry=registry, research_answer=True)
    with pytest.raises(ValueError):
        _evidence([proof], "verified", sources, pages=publication, registry=None, research_answer=True)


@given(st.integers(1120, 1440), st.integers(360, 810), st.booleans())
@settings(max_examples=12, deadline=None)
def test_long_selected_passage_cannot_evict_a_shorter_original_quote(size, allowance, reverse):
    import json
    from nullion.request_outcomes import register_excerpt_reference, _evidence
    from nullion.source_context_projection import bound_account_items, keep_selected_mail_excerpts

    short = 'موعد 2027-02-07'
    long = '設' * size
    source = tools.ToolResult("mail", "email_read", "completed", {
        "message": {"id": "A", "subject": '題' * 1000, "body": long + short},
        "evidence_scope": {"kind": "email_message"}})
    ids = [register_excerpt_reference(source, "/message/body", offset, quote)
           for offset, quote in ((0, long), (size, short))]
    if reverse:
        ids.reverse()
    selections = [_evidence([{'evidence_ref': identity}], 'verified', [source]) for identity in ids]
    keep_selected_mail_excerpts({}, [source], selections)
    rows, clipped = bound_account_items(source, [{"source_record_id": "A", "source_pointer": "/message",
        "title": "題" * 1000, "evidence_excerpt": long}], allowance)
    assert clipped and len(json.dumps(rows, ensure_ascii=False)) <= allowance
    assert rows[0]["source_record_id"] == "A"
    assert [item["text"] for item in rows[0]["selected_excerpts"]] == [short]


@given(st.sampled_from(["時刻", "Precio", "سعر"]), st.sampled_from(["first", "second", "other", "earlier", "old_id"]),
       st.booleans())
@settings(deadline=None)
def test_shortlist_is_one_discovery_gap_across_all_required_columns(label, reason, again):
    import nullion.agent_turn.discovery as turn_discovery
    from nullion.research_budget import research_context

    registry = tools.ToolRegistry()
    for name in ("web_search", "browser_read_pages"):
        registry.register(tools.ToolSpec(name, name, tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.READ,
                                         False, 2), lambda _: None)
    fields = [{'id': key, 'kind': 'fact', 'label': label, 'qualifies_item': True, 'required': True}
              for key in ('first', 'second')]
    outcomes = {'x': {'required': True, 'status': 'pending', 'description': label,
                       'itemized': {'minimum': 4, 'fields': fields, 'allow_alternative_items': True}}}
    gaps = turn_discovery._missing_itemized_search_plan([], outcomes)
    assert len(gaps) == 1 and gaps[0]["remaining_items"] == 4
    request = {"query": label + " 2026", "outcome": "x", "field": reason}
    if reason == "old_id":
        request["gap_id"] = "old"
    if reason == "earlier":
        request.update(field="second", outcome="previous")
    scope = {"selected_tool_names": ["web_search", "browser_read_pages"]}
    with research_context() as budget:
        decision = turn_discovery._decide_itemized_follow_up({"search_queries": [request]}, set(), outcomes, registry, budget,
            [tools.ToolResult("s", "web_search", "completed", {"query": request['query'].upper()})] if again else [],
            scope, allow_search=True,
            publication=turn_discovery._ItemizedPublicationDecision(gaps, (), True, False, True, {}))
    expected = reason in ("first", "second") and not again
    assert bool(decision["selected"]) is expected
    assert decision["dispatched"] == (gaps if expected else ())


@given(st.permutations(["雪", "جبل", "Río"]), st.sampled_from([401, 402, 403, 503]),
       st.sampled_from(["fresh", "supplied_only", "retained", "unauthorized", "other_call"]))
def test_failed_search_does_not_consume_an_untouched_comparison_or_escape_scope(subjects, status, mode):
    import nullion.agent_turn.discovery as turn_discovery

    scope = {"selected_tool_names": ["web_search"] + ([] if mode == 'unauthorized' else ["browser_read_pages"]),
             "capabilities": ["web"], "public_source_scope": mode, "evidence_policy": mode if mode == 'retained' else 'fresh'}
    receipt = tools.ToolResult('scope', 'request_tool_scope', 'completed', scope)
    search = tools.ToolResult('attempt', 'web_search', 'failed', {'status_code': status})
    fields = [{'id': 'x', 'required': True, 'kind': 'fact', 'label': '料金'}]
    outcomes = {'a': {'required': True, 'status': 'pending', 'itemized': {
        'minimum': 3, 'fields': fields, 'requested_subjects': [{'name': name} for name in subjects]}}}
    gaps = turn_discovery._missing_itemized_search_plan([], outcomes)
    assert [g['subject'] for g in gaps] == list(subjects)
    untouched = turn_discovery._pending_lookup_gaps(gaps, {g['gap_id'] for g in gaps[:2]})
    assert untouched == (gaps[2],)
    turn = {'tool_results': [receipt, search], 'itemized_fact_search_id': 'current',
            'invocation_metadata': {'attempt': {'tool_use_id': 'wrong' if mode == 'other_call' else 'current'}},
            'itemized_dispatched_gaps': (gaps[1],), 'itemized_search_plan': untouched}
    remaining = turn_discovery._blocked_lookup_plan(turn, turn_discovery._itemized_search_batch(turn, [search]).denied)
    assert remaining == (gaps[1:] if mode == 'fresh' and status != 503 else ())
    if remaining:
        assert turn_discovery._itemized_lookup_route(scope, explicit_targets=False, browser_available=True,
            stalled=False, results=[search]) == "browser"
        assert turn_discovery._itemized_lookup_route(scope, explicit_targets=False, browser_available=False,
            stalled=False, results=[search]) is None


@given(st.sampled_from(["retained", "mixed", "fresh"]), st.booleans(), st.booleans())
def test_retained_evidence_uses_only_the_latest_selected_scope(policy, reverse, have_fresh):
    import nullion.agent_turn.destinations as turn_destinations

    def scope(name):
        return tools.ToolResult(name, 'request_tool_scope', 'completed', {
            'capabilities': [], 'evidence_policy': policy, 'selected_retained_receipt_ids': [name]})

    def read(name):
        return tools.ToolResult(name, 'browser_read_pages', 'completed', {}, response_requirements={
            '_retained_observation': {'parent_turn_id': 'old'}})

    first, last = ('一', '二') if reverse else ('二', '一')
    data = [read(first), read(last), scope(first), scope(last)]
    if have_fresh:
        data.append(tools.ToolResult('current', 'browser_read_pages', 'completed', {}))
    data.append(tools.ToolResult('copy', 'browser_read_pages', 'completed', {},
                                 response_requirements={'_native_reused_observation': True}))
    selected = [r.invocation_id for r in turn_destinations._publication_receipts(data, turn_destinations._publication_scope(data))
                if r.tool_name == 'browser_read_pages']
    assert selected == ([last] if policy != "fresh" else []) + (['current'] if have_fresh else [])


@given(st.sampled_from(["browser_snapshot", "browser_extract_text", "browser_assert_page_state"]), st.sampled_from([
    "https://event.test/a", "https://event.test/a?x=1", "https://elsewhere.test/a", None]), st.booleans())
@settings(deadline=None)
def test_scoped_browser_validates_the_same_capture_it_returns(tool, observed, bound):
    from unittest.mock import AsyncMock
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools

    requested = "https://event.test/a"
    capture = {'url': observed, 'text': '前売り', 'text_visible': True, 'elements': [],
               'title': '購入', 'page_text_excerpt': '前売り', 'embedded_documents': [
                   {'url': 'https://other.test/', 'text': 'outside-source'}]}
    if tool == 'browser_assert_page_state':
        capture = {'url': observed, 'ok': True, 'forbidden': [],
                   'required': [{'expected': '前売り', 'match': '前売り'}]}
    backend = Object(run_js=AsyncMock(side_effect=[capture, {'url': 'https://other.test/'}]),
                     extract_text=AsyncMock(return_value="outside-source"))
    browser = BrowserTools(backend, BrowserSessionPool(), BrowserPolicy())
    flow = {"browser_session_id": "tab", "_runtime_supplied_sessions": {"tab": requested} if bound else {}}
    args = {"session_id": "tab"}
    if tool == 'browser_assert_page_state':
        args["required"] = ["前売り"]
    request = tools.ToolInvocation("scope", tool, "operator", args, flow_context=flow)
    result = getattr(browser, tool)(request)
    assert backend.run_js.await_count == int(bound)
    backend.extract_text.assert_not_called()
    if bound and observed == requested:
        assert result.status == 'completed', result.error
        if tool == 'browser_assert_page_state':
            assert result.output['result']['url'] == requested and result.output['verified']
        else:
            assert result.output['page_url'] == requested
        assert '前売り' in str(result.output)
    else:
        assert result.status == 'failed' and result.output.get('reason') == 'outside_supplied_sources'
        assert '前売り' not in str(result.output)
    assert 'outside-source' not in str(result.output)


@given(st.sampled_from(["browser_snapshot", "browser_click_id"]), st.sampled_from(['19:00', '空席 2', 'مكانان']),
       st.sampled_from(['ready', 'no_landmark', 'failed', 'changed', 'earlier', 'unreported']), st.booleans())
def test_browser_observation_exposes_only_a_confirmed_control_label(tool, label, status, text):
    from nullion.retained_work_context import browser_control_references
    from nullion.research_evidence_nodes import PublicationEvidence

    url = 'https://restaurant.example/availability'
    action = {'label': label, 'visible': True, 'disabled': False, 'role': 'button', 'value': 'private-value'}
    if text:
        action.update(label='internal-field', name='internal-field', text=label)
    elements = [{**action, 'disabled': True}, {**action, 'editable': True}, action,
                {**action, 'role': 'textbox'}, {**action, 'visible': False}]
    result = tools.ToolResult('c', tool, 'completed', {
        'snapshot': {'url': url if status != 'changed' else url + '/other', 'elements': elements},
        'page_url': url,
        **({'observation_status': 'completed'} if status != 'unreported' else {}),
        'observation_readiness': {'verified': status == 'ready',
                                  'reason': 'source_not_ready' if status == 'failed' else 'no_requested_landmark'},
    }, response_requirements={'_native_research_observation': True,
                              **({'_retained_observation': {'parent_turn_id': 'prior'}} if status == 'earlier' else {})})
    publication = PublicationEvidence()
    projected = browser_control_references(result, publication=publication)
    if status in ('ready', 'no_landmark') or status == 'unreported' and tool == 'browser_snapshot':
        control, = projected['displayed_actions']
        assert control['label'] == label and 'private-value' not in str(projected)
        ref, issue = publication.resolve({'evidence_ref': control['evidence_ref']}, {'c': result})
        assert issue is None and ref[0]['json_pointer'] == '/snapshot/elements/2/' + ('text' if text else 'label')
    else:
        assert projected is None


@given(st.sampled_from(["19:00", "入口", "مقاعد"]), st.integers(0, 12), st.booleans())
@settings(max_examples=9, deadline=None)
def test_targeted_inspection_displays_one_capture_then_restores_live_page(term, index, final):
    import json
    from nullion.plugins.browser_plugin.adaptive_browser import _grounding

    examined = {'source_id': 0, 'visible_text': 'long redundant context', 'text_lines': [{'index': index, 'text': term}]}
    current = {'source_id': 1, 'url': 'https://example.test/b', 'text_lines': [{'index': 0, 'text': '現在'}]}
    evidence = Object(page_state=lambda: current, pages=[], note_shown=lambda view: None, page_code_refused=False,
                      reported_so_far=dict)
    prior = {'inspected_capture': examined}
    packet = _grounding(evidence, prior, final=final)
    presented = json.loads(packet.splitlines()[-2])
    assert 'long redundant context' not in packet and 'inspected_capture' not in packet
    assert presented['page']['text_lines'] == examined['text_lines'] and packet.count(term) == 1
    assert presented['page']['source_id'] == 0
    next_turn = json.loads(_grounding(evidence, {}).splitlines()[-2])
    assert next_turn['page']['source_id'] == 1 and term not in str(next_turn)


@given(st.sampled_from(["19:00", "中庭", "مقاعد"]), st.integers(101, 210), st.integers(1, 9))
@settings(max_examples=10, deadline=None)
def test_browser_control_previews_are_bounded_searchable_and_have_stable_indexes(term, prefix, count):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, _browser_decision_page_view

    page = PageEvidence('operator', BrowserPolicy())
    controls = [{'label': '次' * 148, 'visible': True}] * prefix + [{'label': term, 'visible': True}] * count
    page.pages = [{'title': '受付', 'url': 'https://example.test/', 'visible_text': '', 'text_lines': [],
                   'controls': controls}]
    preview = _browser_decision_page_view(page.page_state())
    assert preview['controls_omitted']
    assert preview['next_control_index'] == len(preview['controls'])
    cursor, found = 0, []
    while cursor is not None:
        view = page.page_state(start_control=cursor)
        found.extend(row['control_index'] for row in view['controls'])
        previous, cursor = cursor, view.get("next_control_index")
        assert cursor is None or cursor > previous
    assert found == list(range(prefix + count))
    single = page.page_state(query=term)
    batch = page.page_state(queries=[term, "other"])
    assert single['controls'] == batch['controls']
    assert single['query_matches'][0]['matched_control_indices'][0] == prefix
    assert single['query_matches'][0]['total_control_matches'] == count
    if count > 8:
        more = page.page_state(query=term, start_control=single['query_matches'][0]['next_control_index'])
        assert more['controls'][0]['control_index'] == prefix + 8


@given(st.sampled_from([("入場券のリンクなし", "時間未定"), ("Enlaces pendientes", "Detalles pendientes"),
                        ("تعذّر العثور على الرابط", "التفاصيل")]), st.booleans())
def test_answer_captions_localize_only_existing_gaps(labels, links):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    item = ResearchItem("展示", "https://example.org/gallery", (ResearchItemField("会場", "fact", "上野"),), "")
    answer = render_research_items((item,), unavailable_links=("入場",) if links else (),
                                   unavailable_details=() if links else ("時間",),
                                   captions={"links": labels[0], "details": labels[1], "title": "別物"})
    assert "展示" in answer and "上野" in answer and "別物" not in answer
    assert (labels[0] in answer) == links
    assert (labels[1] in answer) != links



@given(st.integers(101, 410), st.sampled_from(["座席", "مواعيد", "X"]))
@settings(max_examples=8, deadline=None)
def test_long_choice_paging_preserves_selected_option_without_repeating_the_page(count, label):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserPageRead, PageEvidence, _browser_decision_page_view

    page = PageEvidence('operator', BrowserPolicy())
    choices = [{'text': label * 85, 'value': str(i), 'selected': i == count - 1} for i in range(count)]
    page.pages = [{'title': label, 'url': 'https://example.test/', 'visible_text': '', 'text_lines': [label * 9000],
                   'controls': [{'tag': 'SELECT', 'options': choices}]}]
    preview = _browser_decision_page_view(page.page_state())
    assert preview['text_lines'][0]['truncated'] and preview['controls'][0]['option_count'] == count
    assert preview['controls'][0]['selected_options'] == [choices[-1]]
    cursor, found = 0, []
    while cursor is not None:
        read = BrowserPageRead(start_control=0, start_option=cursor)
        control = page.page_state(**read.model_dump())['controls'][0]
        assert control['control_index'] == 0 and len(control['options']) < count
        found.extend(control['options'])
        previous, cursor = cursor, control.get('next_option_index')
        assert cursor is None or cursor > previous
    assert choices == found and found[-1]['selected'] and page.pages[0]['controls'][0]['options'] == choices


@given(st.sampled_from(["items", "detail"]), st.sampled_from(["invalid", "missing", "extra"]),
       st.integers(0, 1024))
@settings(deadline=None, max_examples=10)
def test_layout_usage_counts_even_when_the_model_proposes_invalid_selectors(kind, issue, cached):
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend

    url = 'https://example.org/公演'

    async def rows(*_):
        return [{"text": "団体券", "selector": ".card"}]

    def reply(**_):
        action = {"type": "tool_use", "name": "select_visible_layout", "input": {"unknown": 42}}
        return {"content": [action] * {"invalid": 1, "missing": 0, "extra": 2}[issue],
                "usage": {"input_tokens": 1024, "cached_input_tokens": cached, "total_tokens": 1100}}

    backend = PublicReadBackend(None, None, False, None, layout_client=Object(create=reply))
    backend.tabs["tab"] = Object(document=Object(url=url, evaluate=rows))
    spec = Object(selector="main", read_kind=kind, layout_goal="公演")
    layout, meta = asyncio.run(backend.propose_layout("tab", spec, url, 3))
    assert layout is None and meta["model_calls"] == meta["usage_reported_calls"] == 1
    assert meta["cached_input_tokens"] == cached and meta["total_tokens"] == 1100
    assert asyncio.run(backend.propose_layout("tab", spec, url, 3)) == (None, {"status": "unavailable"})


@given(st.sampled_from(["甲乙", "الفن", "Studio 24"]), st.booleans(),
       st.sampled_from(["missing", "other", "present", "unknown"]))
def test_only_an_unambiguous_subject_can_bind_an_unspecified_lookup_field(title, multiple, key):
    from nullion.agent_turn.discovery import _bind_itemized_searches

    alternatives = [{"gap_id": field, "outcome": "pair", "subject": title, "field": field}
                    for field in (["day", "hour"] if multiple else ["day"])]
    task = {"query": "日付", "subject": title if key != "other" else "別物"}
    if key in ("present", "unknown"):
        task["field"] = "day" if key == "present" else "elsewhere"
    results = list(_bind_itemized_searches([task], alternatives, {}))
    expected = key == "present" or key == "missing" and not multiple
    assert [row["gap_id"] for row in results] == (["day"] if expected else [])
    plan = {"pair": {"itemized": {"fields": [{"id": "day", "presentation": "synthesis"}, {"id": "hour"}]}}}
    selected = list(_bind_itemized_searches([task], alternatives, plan))
    assert [row["gap_id"] for row in selected] == (["day"] if key in ("missing", "present") else [])
    # The same subject on a separate outcome must not steal the lookup.
    other = [*alternatives, {**alternatives[0], "gap_id": "different", "outcome": "other"}]
    assert not list(_bind_itemized_searches([task], other, plan))


@given(st.sampled_from(["締切", "مواعيد", "Día"]), st.sampled_from([0, 48, 540]), st.booleans())
@settings(max_examples=10, deadline=None)
def test_mixed_account_citations_keep_headers_and_multiline_deadlines_at_the_end(label, count, batch):
    from nullion.request_outcomes import _evidence, research_findings
    from nullion.page_answer import PageEvidence
    from nullion.retained_work_context import native_account_research_references

    due = label + " 2027-02-17"
    message = {"message": {"id": "A", "from": "Team A", "subject": "通知",
                           "body": "始め\n" + "other text\n" * count + due},
               "evidence_scope": {"kind": "email_message"}}
    header = {"message": {"id": "B", "from": "Team B", "subject": "通知二"},
              "evidence_scope": {"kind": "email_message"}}
    rows = [{"status": "completed", "id": m["message"]["id"], "output": m} for m in (message, header)]
    reads = [tools.ToolResult("mail", "email_read", "completed",
              {"result_kind": "email_message_batch", "messages": rows} if batch else message)]
    references = native_account_research_references(reads, lambda _: True, budget=4800)
    assert {"Team A", "通知"} <= {r["value"] for r in references}
    if batch:
        assert {"Team B", "通知二"} <= {r["value"] for r in references}
    end = next(r for r in references if due in r["value"])
    publication = PageEvidence(())
    publication.account_references = {r["evidence_ref"]: r["invocation_id"] for r in references}
    spec = tools.ToolSpec("email_read", "通知", tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.READ,
                          False, 2, capability_tags=("account_read",))
    registry = Object(get_spec=lambda _: spec)
    proof = _evidence([{"evidence_ref": end["evidence_ref"]}], "verified", reads,
                      pages=publication, registry=registry, research_answer=True)
    outcome = {"status": "verified", "kind": "fact", "required": True, "description": label, "evidence": proof}
    shown = research_findings(Object(outcomes={"when": outcome}), reads, lambda _: True,
                              registry=registry, companion_only=True)
    assert len(shown) == 1 and due in shown[0] and '\n' not in shown[0]



@given(st.sampled_from(["completed", "failed", "approval_required", None]),
       st.sampled_from(["会場", "موعد", "Taller"]), st.booleans(), st.booleans())
def test_account_read_failure_preserves_public_facts_without_skipping_pending_operations(status, label, previous, reverse):
    from nullion.agent_turn.destinations import _captured_item_scope

    url = "https://museum.test/winter"
    source = tools.ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"requested_url": url, "page_url": url, "read_kind": "text", "status": "completed"}],
        "documents": [{"url": url, "text": label, "atomic_text_capture": True}]})
    items = [source]
    if status:
        items.append(tools.ToolResult("account", "calendar_list", status, {"results": []},
                    response_requirements={"_retained_observation": {"parent_turn_id": "older"}} if previous else {}))
    if reverse:
        items.reverse()
    outcomes = {"event": {"kind": "fact", "required": True, "itemized": {"minimum": 1, "fields": []}},
                "date": {"kind": "fact", "required": True}}
    scope = {"capabilities": ["web", "connector"], "evidence_policy": "fresh",
             "unavailable_required_tool_names": ["calendar_list"]}
    assert _captured_item_scope(scope, outcomes, items, lambda r: r.status == "completed",
                                ["calendar_list", "browser_read_pages"]) == (
                                    status in {"completed", "failed"} and not previous)
    assert not _captured_item_scope({**scope, "unavailable_required_tool_names": ["mail_list"]},
                                    outcomes, items, lambda _: True, [])
    outcomes["send"] = {"kind": "action", "required": True}
    assert not _captured_item_scope(scope, outcomes, items, lambda _: True, [])


@given(st.permutations(["甲乙", "المسرح", "Café Azul"]), st.integers(1, 3),
       st.sampled_from([None, "attempted", "duplicate", "assigned"]))
@settings(max_examples=18, deadline=None)
def test_fixed_lookup_preserves_exact_targets_through_provider_refusal(names, capacity, mode):
    import nullion.agent_turn.discovery as turn_discovery
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    registry = tools.ToolRegistry()
    registry.register(tools.ToolSpec('web_search', 'Search', tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.READ,
        False, 5, independent_batch=('queries', 'independent_queries'),
        input_schema={"properties": {"queries": {"maxItems": capacity}}}), lambda _: None)
    field = {'id': 'cost', 'required': True, 'kind': 'fact', 'label': '料金'}
    outcomes = {'list': {'required': True, 'status': 'pending', 'itemized': {
        'minimum': 3, 'fields': [field], 'one_item_per_explicit_url': mode == "assigned"}}}
    items, proposals = [], []
    for i, name in enumerate(names):
        url = f"https://example.test/show/{i}"
        items.append(_VerifiedResearchItem(
            ResearchItem(name, url, (ResearchItemField("料金", "fact", None),), ""),
            "list", {}, prior_review(False), ("list", url, ())))
        proposals.append({"query": f"{name} 料金", "subject": name, "field": "cost", "outcome": "list"})
    if mode == "duplicate":
        proposals.insert(1, dict(proposals[0]))
    scope = {"selected_tool_names": ["web_search", "browser_read_pages"],
             "capabilities": ["web"], "evidence_policy": "fresh"}
    receipts = [tools.ToolResult("s", "request_tool_scope", "completed", scope)]
    if mode == "attempted":
        receipts.append(tools.ToolResult("previous", "web_search", "completed", {"query": proposals[0]["query"]}))
    budget = Object(required_sources=set(), attempted_sources=set(), native_calls=0, limits=lambda: {"native_calls": 30})
    result = turn_discovery._decide_itemized_follow_up({"search_queries": proposals}, set(), outcomes, registry, budget,
        receipts, scope, verified_items=items, allow_search=True)
    expected = [] if mode == "assigned" else list(names[1:] if mode == "attempted" else names)[:capacity]
    dispatched = result["dispatched"]
    assert [row["subject"] for row in dispatched] == expected
    if not expected:
        assert not result["selected"]
        return
    call, bound = result["selected"]
    assert list(bound.values()) == [row["gap_id"] for row in dispatched]
    search = tools.ToolResult("failed", "web_search", "failed", {"status_code": 402})
    turn = {"tool_results": [*receipts, search], "itemized_fact_search_id": call["id"],
            "invocation_metadata": {"failed": {"tool_use_id": call["id"]}}, "itemized_dispatched_gaps": dispatched}
    assert turn_discovery._blocked_lookup_plan(turn, turn_discovery._itemized_search_batch(turn, [search]).denied) == dispatched


@given(st.integers(10, 160), st.sampled_from(["種類", "موعد", "été"]), st.booleans())
@settings(max_examples=9, deadline=None)
def test_selected_options_do_not_expand_the_preview_and_every_selection_can_be_read(size, label, huge):
    import json
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, _browser_decision_page_view

    page = PageEvidence('operator', BrowserPolicy())
    choices = [{"text": label * (850 if huge and not i else 100), "selected": True, "value": str(i)}
               for i in range(size)]
    page.pages = [{"title": label, "url": "https://example.test/", "visible_text": "", "text_lines": [],
                   "controls": [{"tag": "SELECT", "options": choices}]}]
    preview = _browser_decision_page_view(page.page_state())["controls"][0]
    assert preview["selected_option_count"] == size
    assert len(json.dumps(preview["selected_options"], ensure_ascii=False)) <= 1250
    seen = []
    while len(seen) < size:
        control = page.page_state(start_control=0, start_option=len(seen))["controls"][0]
        if "selected_options" in control:
            assert len(json.dumps(control["selected_options"], ensure_ascii=False)) <= 1250
        assert control["options"]
        seen.extend(control["options"])
    assert seen == choices


@given(st.sampled_from(["展示室", "تجربة", "Étude"]), st.integers(1, 23_000), st.booleans())
@settings(max_examples=8, deadline=None)
def test_detail_layout_call_is_counted_even_when_no_requested_subject_was_captured(label, tokens, invalid):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch

    url = "https://example.test/context"

    class Browser:
        async def navigate(self, session, target):
            assert target == url

        async def run_js(self, session, script):
            if script == "() => location.href":
                return url
            return None if invalid else {"ok": False, "url": url, "reason": "layout_unavailable"}

        async def propose_layout(self, session, request, url, remaining):
            return None, {"status": "empty", "model_calls": 1, "input_tokens": tokens}

        async def close_session(self, session):
            pass

    batch = PageReadBatch.model_validate({"pages": [{"read_kind": "detail", "url": url,
        "layout_goal": label, "expected_heading": label}]})
    rows, _, _ = asyncio.run(execute_page_batch(Browser(), BrowserPolicy(), batch, parent_session="read",
        invocation_id="one", reused_pages={}, allow_private=False, flow_context={}, budget=10, focus_public_text=True))
    assert rows[0]["status"] == "failed"
    assert browser_read_performance(rows, ()) == {"model_calls": 1, "input_tokens": tokens}


@given(st.integers(1, 8), st.sampled_from(["締切", "موعد", "Dato"]), st.booleans(), st.booleans())
@settings(max_examples=12, deadline=None)
@example(8, "締切", False, False)
@example(8, "موعد", True, True)
def test_mail_fields_get_a_fair_turn_and_reference_the_original_safe_lines(count, label, batch, prefix):
    import json
    from nullion.retained_work_context import native_account_research_references
    from nullion.redaction import redact_text

    secret = "Authorization: Bearer example-private-token-0000001234567890\n"
    assert redact_text(secret) != secret
    messages = []
    for i in range(count):
        subject, due = f"{label} {i}", f"{label} 2027-03-{i + 1:02d}"
        text = due + "\n" + "info " * 96 + "\n"
        body = secret + text if prefix else text + secret
        messages.append({"message": {"subject": subject, "body": body, "id": str(i)},
                         "evidence_scope": {"kind": "email_message"}})
    if batch:
        rows = [{"status": "completed", "id": str(i), "output": msg} for i, msg in enumerate(messages)]
        results = [tools.ToolResult("id", "email_read", "completed",
                    {"result_kind": "email_message_batch", "messages": rows})]
    else:
        results = [tools.ToolResult(str(i), "email_read", "completed", msg) for i, msg in enumerate(messages)]
    refs = native_account_research_references(results, lambda _: True, budget=4800, focus_terms={label})
    encoded = json.dumps(refs, ensure_ascii=False)
    assert len(encoded) <= 4800 and "example-private-token" not in encoded
    assert {row["value"] for row in refs if row["json_pointer"].endswith("/subject")} == {
        message["message"]["subject"] for message in messages}
    assert all(f"{label} 2027-03-{i + 1:02d}" in encoded for i in range(count)), [len(row["value"]) for row in refs]


@given(st.integers(1, 16), st.integers(1, 18))
@settings(max_examples=15, deadline=None)
@example(12, 12)
def test_ranked_page_calls_fit_the_registered_batch_size(count, available):
    from nullion.agent_turn.destinations import _public_destination_batch
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH, PageReadBatch

    registry = tools.ToolRegistry()
    registry.register(tools.ToolSpec("browser_read_pages", "Page", tools.ToolRiskLevel.LOW,
        tools.ToolSideEffectClass.READ, False, 5, independent_batch=("pages", "independent_pages")), lambda _: None)
    urls = [f"https://example.test/part/{n}" for n in range(count)]
    budget = Object(native_calls=0, limits=lambda: {"native_calls": available}, source_reservation=lambda _: set())
    call = _public_destination_batch(urls, registry, budget, max_pages=count)
    pages = PageReadBatch.model_validate(call["input"]).pages
    assert [row.url for row in pages] == urls[:min(available, MAX_PAGE_READ_BATCH)]


@given(st.permutations(["雪", "جبل", "Río"]), st.sampled_from([401, 402, 403]), st.integers(0, 2))
@settings(max_examples=10, deadline=None)
@example(["雪", "جبل", "Río"], 401, 0)
def test_denial_restores_only_refused_indices_with_their_dates(subjects, code, index):
    import nullion.agent_turn.discovery as turn_discovery

    scope = {"selected_tool_names": ["web_search", "browser_read_pages"], "evidence_policy": "fresh",
             "capabilities": ["web"]}
    receipt = tools.ToolResult("scope", "request_tool_scope", "completed", scope)
    dates = {"start": "2026-12-05", "end": "2026-12-11"}
    fields = [{"id": "x", "required": True, "kind": "fact", "label": "日付", "date_window": dates}]
    outcomes = {"a": {"required": True, "status": "pending", "itemized": {
        "minimum": 3, "fields": fields, "requested_subjects": [{"name": name} for name in subjects]}}}
    gaps = turn_discovery._missing_itemized_search_plan([], outcomes)
    rows = [{"query_index": i, "status": "completed"} for i in range(len(subjects))]
    rows[index].update(status="failed", failure_scope="tool", status_code=code)
    search = tools.ToolResult("attempt", "web_search", "completed", {"query_outcomes": rows[::-1]})
    turn = {"tool_results": [receipt, search], "itemized_fact_search_id": "current",
            "invocation_metadata": {"attempt": {"tool_use_id": "current"}}, "itemized_dispatched_gaps": gaps}
    remaining = turn_discovery._blocked_lookup_plan(turn, turn_discovery._itemized_search_batch(turn, [search]).denied)
    assert remaining == (gaps[index],)
    assert remaining[0]["subject"] == subjects[index] and remaining[0]["date_window"] == dates
    from nullion.agent_turn import discovery
    read = {"id": "read", "name": "browser_read_pages"}
    with patch.object(discovery, "_planned_itemized_fact_read", return_value=read):
        updates = discovery._research_transition(turn, Object(outcomes=outcomes), [search])
    assert updates["itemized_search_plan"] == remaining
    assert updates["itemized_dispatched_gaps"] == tuple(g for i, g in enumerate(gaps) if i != index)
    assert updates["pending_tool_batch"] == [read]




@given(st.booleans(), st.sampled_from(["قسط", "確認", "Réponse"]), st.integers(0, 90))
@settings(max_examples=12, deadline=None)
def test_scheduled_account_excerpts_use_the_same_safe_offsets_as_chat(secret_first, label, padding):
    from nullion.request_outcomes import _evidence
    from nullion.redaction import redact_text
    from nullion.source_context_projection import bound_account_items

    sensitive = "Authorization: Bearer secret-abcd1234\n"
    due = f"{label} 2027-02-01\n"
    tail = "案内 " * padding + "\n"
    body = sensitive + due + tail if secret_first else due + sensitive + tail
    result = tools.ToolResult("a", "email_read", "completed", {"message": {"subject": label, "body": body},
                               "evidence_scope": {"kind": "email_message"}})
    rows, omitted = bound_account_items(result, [{"title": label, "source_pointer": "/message",
        "evidence_excerpt": redact_text(body)}], 1800)
    assert omitted and "secret-abcd" not in str(rows)
    assert due in rows[0]["evidence_excerpt"]
    identity = rows[0]["evidence_refs"]["evidence_excerpt"]
    evidence = _evidence([{"evidence_ref": identity}], "verified", [result])
    assert due in evidence[0]["value"]


@given(st.sampled_from(("browser_assert_page_state", "browser_run_js")),
       st.sampled_from(("valid", "reused", "blocked", "denied", "failed", "negative", "credentials", "wrong")),
       st.sampled_from(("École", "博物館", "مكتبة")))
@settings(deadline=None)
def test_native_page_identity_has_one_exact_public_link(browser, mode, title):
    from nullion.request_outcomes import (
        apply_scope, append_verified_source_links, ground_research_links, research_citation_catalog,
        _evidence, _bind_single_rendered_source_link, _opened_current_research_urls, register_field_reference,
    )

    url = "https://user:secret@host.test/x" if mode == "credentials" else "https://museum.test/guide"
    if browser == "browser_run_js":
        output = {"page_identity": {"title": title if mode != "negative" else "", "url": url}}
    else:
        output = {"session_id": "s", "verified": mode != "negative", "result": {"url": url, "ok": True}}
    output.update({"args": {"url": url}, "executed": mode != "denied"})
    if mode == "blocked":
        output["goal_status"] = "blocked"
    read = tools.ToolResult("page", browser, "failed" if mode == "failed" else "completed", output,
                            response_requirements={"_native_reused_observation": mode == "reused"})
    check = Object(outcomes=apply_scope({}, {"required_outcomes": [
        {"kind": "source_link", "id": "destination", "description": title}]}, []))
    sources = _opened_current_research_urls([read])
    catalog = research_citation_catalog(check, [read], lambda _: False)
    from unittest.mock import patch
    with patch('nullion.request_outcomes._evidence', wraps=_evidence) as evidence:
        _bind_single_rendered_source_link(check, url, url, {}, [read], None, allow_retained=False)
    assert evidence.call_count <= 1
    candidates = check.outcomes['destination']['evidence']
    if mode not in ("valid", "wrong"):
        assert not sources and not candidates and url not in str(catalog)
        return
    assert sources == {url} and url in str(catalog)
    with pytest.raises(ValueError):
        _evidence([{"evidence_ref": register_field_reference(read, "/args/url", url)}],
                  "verified", [read], kind="source_link", research_answer=True)
    assert url in str(ground_research_links(title + " " + url, [read], lambda _: False))
    assert evidence.call_count == 1
    assert [(ref["invocation_id"], ref["value"]) for ref in candidates] == [("page", url)]
    assert append_verified_source_links(title, check, [read]).count(url) == 1


@given(st.sampled_from(("pdf", "document", "presentation", "spreadsheet", "file", "directory", None)),
       st.sampled_from(("full", "truncated", "blocked", "stale", "binary", "empty", "error", "skipped")),
       st.integers(1, 19))
@settings(deadline=None, max_examples=34)
@example("pdf", "full", 19)
@example("presentation", "full", 2)
@example("document", "full", 3)
@example("spreadsheet", "full", 1)
def test_full_local_file_coverage_cannot_count_an_incomplete_read_or_page(kind, mode, count):
    from nullion.request_outcomes import apply_scope, read_coverage_footer, refresh, satisfied
    from nullion.workflow_recovery import WorkflowCheckpoint

    arguments = {"capabilities": ["local_files", "connector"] if count % 2 else ["local_files"],
                 "tool_names": ["file_read"],
                 "required_outcomes": [{"kind": "read_coverage", "id": "a", "description": "完了した読み込み"}]}
    declared = apply_scope({}, arguments, [])
    workflow = WorkflowCheckpoint("count", "web:coverage", "goal", outcomes=declared)
    outcomes = WorkflowCheckpoint.restore(workflow.to_dict(), workflow_id="count",
        conversation_id="web:coverage", goal_digest="goal").outcomes
    rows = [tools.ToolResult(f"q{i}", "file_read", "completed",
             {"path": f"/a/private-file-{i}", "type": kind, "executed": mode != "skipped",
              "content": " \n" if mode == "empty" else "Résumé", "truncated": mode == "truncated",
              "content_available": mode != "binary", "goal_status": "blocked" if mode == "blocked" else "answered"},
             error="failed" if mode == "error" else None, response_requirements={"_retained_observation": mode == "stale"})
            for i in range(count)]
    rows += [rows[0], tools.ToolResult("b", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
              "pages": [{"status": "completed", "page_url": "https://sample.test/"}]})]
    refresh(outcomes, rows)
    full = kind != "directory" and mode == "full"
    assert satisfied(outcomes) == full
    assert read_coverage_footer(outcomes, rows) == (f"Files checked for this request: {count}." if full else "")


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(("retained", "blocked", "failed", "denied", "unexecuted", "reused", "complete")),
       st.booleans(), st.booleans(), st.sampled_from(("締切", "Confirmación", "مواعيد")))
def test_report_composer_never_offers_unavailable_account_content_or_inspection_handles(mode, stored, partial, label):
    from dataclasses import asdict
    import json

    from nullion.cron_delivery import _cron_final_repair_tool_evidence

    mail = {"id": "one", "status": "completed", "output": {"message": {"id": "one", "body": label},
            "evidence_scope": {"kind": "email_message"}}}
    batch = {"result_kind": "email_message_batch", "messages": [mail,
        {"id": "two", "status": "failed", "output": {"message": {"id": "two", "body": "not-a-receipt"}}}],
        "executed": mode != "unexecuted", "terminal_user_action_required": mode == "denied",
        "goal_status": "blocked" if mode == "blocked" else "partial"}
    item = tools.ToolResult("receipt", "email_read", "failed" if partial else "completed", batch,
                            error="failed" if mode == "failed" and not partial else None, response_requirements={
                                "_retained_observation": mode == "retained", "_native_reused_observation": mode == "reused"})
    [row] = json.loads(_cron_final_repair_tool_evidence([asdict(item) if stored else item]))
    eligible = mode == "complete" or partial and mode == "failed"
    assert (label in str(row)) == eligible
    assert (row.get("invocation_id") == "receipt") == eligible
    assert "not-a-receipt" not in str(row)
    assert bool(row.get("completed_children")) == (eligible and partial)
    assert (row["status"] == "completed") == (eligible and not partial)


@settings(max_examples=18, deadline=None)
@given(st.sampled_from(("مواعيد", "決済", "Renouvellement")), st.integers(500, 990),
       st.sampled_from(("browser_extract_items", "browser_read_pages", "browser_extract_text")),
       st.booleans())
def test_partial_mail_selection_survives_report_composition_without_becoming_completion(label, width, tool, early):
    from nullion.agent_turn.destinations import _captured_item_scope, _companion_account_sources
    from nullion.cron_delivery import _cron_final_repair_tool_evidence
    from nullion.request_outcomes import (
        apply_scope, current_run_verified_evidence, research_findings, register_excerpt_reference, satisfied,
    )
    from nullion.page_answer import PageEvidence
    from nullion.source_context_projection import keep_selected_mail_excerpts

    excerpt = f"{label} 2027-03-14"
    before = "段落 " * width
    body = before + excerpt + "\n" + "abc " * width
    account = tools.ToolResult("mail", "email_read", "failed",
        {"result_kind": "email_message_batch", "messages": [
            {"status": "failed", "id": "q", "output": {}},
            {"status": "completed", "id": "r", "output": {"message": {"id": "r", "body": body},
              "evidence_scope": {"kind": "email_message"}}}]}, error="missing q")
    page = tools.ToolResult("page", tool, "failed", {"executed": not early}, error="failure")
    spec = tools.ToolSpec("email_read", "資料", tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.READ,
                          False, 2, capability_tags=("account_read",))
    registry = Object(get_spec=lambda name: spec if name == "email_read" else None)
    outcome = {"kind": "fact", "status": "pending", "required": True, "description": label, "evidence": []}
    results = [page, account]
    outcomes = {"public": {**outcome, "itemized": {"fields": [], "minimum": 1}}, "private": outcome}
    companions = _companion_account_sources(Object(outcomes=outcomes), results, registry)
    assert companions == (account,)
    assert _captured_item_scope({"capabilities": ["web", "connector"], "evidence_policy": "fresh"},
        outcomes, results, lambda _: False, ["email_read", tool], companion_read=True) == (not early)
    key = register_excerpt_reference(account, "/messages/1/output/message/body", len(before), excerpt)
    publication = PageEvidence(())
    publication.account_references = {key: "mail"}
    outcomes = apply_scope(outcomes, {"outcome_updates": [{"id": "private", "status": "verified",
        "evidence": [{"evidence_ref": key}]}]}, results, registry=registry, research_answer=True, pages=publication)
    assert not satisfied(outcomes) and outcomes["private"]["status"] == "pending"
    assert not list(current_run_verified_evidence(outcomes, results))
    assert excerpt in str(research_findings(Object(outcomes=outcomes), results, lambda _: False,
                                           registry=registry, companion_only=True))
    keep_selected_mail_excerpts(outcomes, results, [])
    assert excerpt in _cron_final_repair_tool_evidence([account])
    assert not list(current_run_verified_evidence(outcomes, results))



@given(st.sampled_from(["", "\t ", "\n", "\u3000"]), st.sampled_from(["shape", "unknown", "empty", "title", "blanks"]),
       st.sampled_from(["資料", "Café", "العنوان"]))
@settings(max_examples=14, deadline=None)
def test_document_schema_matches_renderer_and_empty_writes_leave_current_file_untouched(space, mode, label):
    from pathlib import Path
    from tempfile import TemporaryDirectory

    from lxml import html

    with TemporaryDirectory() as work:
        document = Path(work) / "final.html"
        write = tools._build_document_create_handler(work, include_principal_workspace=False)
        args = {"output_path": str(document), "title": label}
        payload = {"shape": {"paragraphs": space}, "unknown": {"sections": [{"heading": label, "details": label}]},
                   "title": {}, "empty": {"sections": [{"heading": label, "body": space}]},
                   "blanks": {"paragraphs": [space], "sections": [], "tables": []}}[mode]
        document.write_text("previous")
        denied = write(tools.ToolInvocation("bad", "document_create", "web:one", {**args, **payload}))
        assert denied.status == "failed" and denied.output["executed"] is False
        assert denied.output["recovery"]["kind"] == "correct_arguments" and label not in str(denied.output)
        assert document.read_text() == "previous"
        urls = ["https://example.org/first", "https://example.org/second"]
        sections = [{"heading": f"{label} ①", "paragraphs": [f"{label} 29 {urls[0]}"]},
                    {"heading": f"{label} ②", "body": f"{label} 43", "paragraphs": [urls[1]]}]
        result = write(tools.ToolInvocation("good", "document_create", "web:one", {**args, "sections": sections}))
        assert result.status == "completed", result
        doc = html.fromstring(document.read_text())
        assert all(f"{label} {value}" in doc.text_content() for value in (29, 43))
        assert doc.xpath("//a/@href") == urls


@settings(max_examples=12, deadline=None)
@given(st.sampled_from([".pdf", ".docx", ".html", ".xlsx"]), st.booleans(), st.booleans())
def test_scheduled_first_writer_receives_its_actual_schema(extension, from_roles, offered):
    import json
    import os
    from nullion import code_mode

    registry = tools.ToolRegistry()
    for name, outputs in (("document_create", (".pdf", ".docx", ".html")), ("spreadsheet_create", (".xlsx",))):
        registry.register(tools.ToolSpec(name, name, tools.ToolRiskLevel.MEDIUM, tools.ToolSideEffectClass.WRITE, False,
            3, code_mode_allowed=True, produced_artifact_extensions=outputs), lambda _: None)
    flow = {"scheduled_task_run": True}
    if from_roles:
        flow["scheduled_artifact_deliverables"] = [{"role": "file", "required": True, "extension": extension}]
    else:
        flow["required_artifact_extensions"] = [extension]
    definitions = [row for row in registry.list_tool_definitions() if offered or row["name"] != "document_create"]
    with patch.dict(os.environ, NULLION_CODE_MODE="on"):
        program = code_mode.offer_code_mode(definitions, registry, state={"tool_flow_context": flow})[-1]
    signatures = json.loads(program["description"].split("Compact scoped signatures: ", 1)[1])
    assert ("document_create" in signatures) == offered
    if offered and extension != ".xlsx":
        schema = signatures["document_create"]["input_schema"]
        assert "paragraphs" in schema["properties"]["sections"]["items"]["properties"]
    assert ("input_schema" in signatures["spreadsheet_create"]) == (extension == ".xlsx")


@settings(max_examples=20, deadline=None)
@given(st.sampled_from(["博物館", "pièce", 'სახლი', 'a"bc', "part\\two"]),
       st.integers(800, 5000), st.booleans())
def test_json_literal_lookup_keeps_the_matched_area_of_a_long_child(label, offset, missing):
    import json
    from nullion.retained_work_context import inspect_retained, _publication_inspection_excerpts

    source = tools.ToolResult("capture", "browser_extract_items", "completed", {
        "items": [{"description": "d" * offset + label + "p" * offset}]})
    target = "absent" if missing else label
    answer = inspect_retained({"requests": [
        {"invocation_id": "capture", "json_pointer": "/items", "contains": target, "length": 450}]},
        [source], source_completed=lambda _: True)
    [row] = answer["windows"]
    assert row["encoding"] == "json"
    if missing:
        assert row["inspection_status"] == "no_literal_match" and not row["content"]
    else:
        needle = json.dumps(label, ensure_ascii=False)[1:-1]
        assert needle in row["content"] and row["shown_chars"] <= 450
        assert _publication_inspection_excerpts([row], {"capture": source}, budget=2000, focus_terms=()) is None


@settings(max_examples=20, deadline=None)
@given(st.sampled_from(["連絡先", "Datos", "مسرح"]), st.booleans(),
       st.sampled_from(["root", "failed", "duplicate", "missing", "reused"]), st.booleans())
def test_listing_ownership_keeps_the_original_native_row_and_independent_text(label, reverse, mode, linked):
    from copy import deepcopy
    from nullion.retained_work_context import _compact_browser_listings, research_document_context
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.agent_turn.destinations import _captured_item_scope

    source, other, doc = "https://museum.test/1", "https://museum.test/2", "https://museum.test/guide"
    item = {"title": label, "price_text": "€72", **({"url": source + "/r"} if linked else {})}
    if mode == "root":
        output = {"result_kind": "browser_item_collection", "coverage": {"scope_found": True},
                  "page": {"url": source}, "items": [item]}
        result = tools.ToolResult("r", "browser_extract_items", "completed", output)
        index = 0
    else:
        page = {"status": "completed", "read_kind": "items", "page_url": source, "atomic_item_capture": True}
        pages = [page, {"status": "completed", "page_url": doc, "read_kind": "text"}]
        pages.append(dict(page, page_url=other, status="failed" if mode == "failed" else "completed",
                          reused_from="older" if mode == "reused" else None, atomic_item_capture=mode != "missing"))
        if mode == "duplicate":
            pages.append(dict(page, page_url=other))
        items = [dict(item, source_page_url=source), dict(item, source_page_url=other, title="unavailable")]
        if reverse:
            items.reverse()
        index = int(reverse)
        output = {"result_kind": "browser_page_collection", "pages": pages, "items": items,
                  "documents": [{"url": doc, "atomic_text_capture": True, "text": "独立した資料 8261"}]}
        result = tools.ToolResult("r", "browser_read_pages", "completed", output)
    original = deepcopy(output)
    store = PublicationEvidence()
    [row] = _compact_browser_listings(result, 3600, publication=store)["listing_headlines"]
    assert row["title"] == label and row["listing_url"] == source
    assert ("destination_url" in row) == linked
    price, _ = store.read({"evidence_ref": row["price_text_evidence_ref"]}, {"r": result})
    assert price["value"] == "€72" and price["json_pointer"] == f"/items/{index}/price_text"
    proof, _ = store.read({"evidence_ref": row["title_evidence_ref"]}, {"r": result})
    assert proof["json_pointer"] == f"/items/{index}/title"
    assert _captured_item_scope({"capabilities": ["connector", "web"], "evidence_policy": "fresh"},
        {"a": {"kind": "fact", "required": True, "itemized": {"minimum": 2}}},
        [result], lambda _: True, [result.tool_name])
    if mode != "root":
        from dataclasses import replace

        for capture in [result, replace(result, output={**output, "items": [items[1 - index]]})]:
            diagnostics = {}
            packet = research_document_context([capture], lambda _: True, max_chars=12000,
                publication=PublicationEvidence(), include_inspected_text=True, diagnostics=diagnostics,
                allow_partial_documents=True, allow_partial_pages=True)
            assert "8261" in str(packet) and "unavailable" not in str(packet), diagnostics
    assert output == original



@settings(max_examples=10, deadline=None)
@given(st.sampled_from(("商品", "Places", "أماكن")), st.booleans(), st.booleans(), st.booleans())
@example("商品", True, False, False)
def test_selector_preserves_a_canonical_alias_only_when_the_native_urls_are_identical(title, same, explicit, include):
    from unittest.mock import AsyncMock
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    url = "https://list.test/item"
    canonical = url if same else "https://list.test/related"
    fields = ["title"] + (["canonical_url"] if include else []) + (["url"] if explicit else [])
    result = {"title": title, "url": "https://list.test/", "items": [{"title": title, "url": url,
        "canonical_url": canonical}], "coverage": {"scope_found": True, "truncated": False,
        "candidate_count": 1, "returned_count": 1}}
    backend = Object(run_js=AsyncMock(return_value=result))
    browser = BrowserTools(backend=backend, pool=BrowserSessionPool(), policy=BrowserPolicy())
    invocation = tools.ToolInvocation("read", "browser_extract_items", "web:selector", {
        "session_id": "one", "section_heading": title, "fields": fields})
    response = browser.browser_extract_items(invocation)
    assert response.status == "completed", response
    [item] = response.output["items"]
    assert item.get("canonical_url") == (canonical if include else None)
    assert item.get("url") == (url if include and same or explicit else None)


@settings(max_examples=16, deadline=None)
@given(st.integers(1, 48), st.integers(700, 1650), st.booleans())
@example(30, 850, True)
def test_coverage_is_bounded_and_later_fact_bindings_keep_the_full_distinct_count(count, width, browser):
    from nullion.request_outcomes import apply_scope, read_coverage_footer, refresh, satisfied, stored_outcomes

    tool = "browser_read_pages" if browser else "file_read"
    plan = {"capabilities": ["connector", "web" if browser else "local_files"],
            "tool_names": ["file_search", tool],
            "required_outcomes": [{"id": "c", "kind": "read_coverage", "description": "調査"},
                                  {"id": "x", "kind": "fact", "description": "現状"}]}
    declared = apply_scope({}, plan, [])
    results = [tools.ToolResult("irrelevant", "file_read" if browser else "browser_read_pages", "completed",
        {"path": "/other", "content": "x"} if browser else {"result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "page_url": "https://unrelated.test/"}]})]
    refresh(declared, results)
    assert declared["c"]["status"] == "pending"
    for ix in range(count):
        path = f"/{ix}/" + "a" * width
        data = {"path": path, "content": "記事"} if not browser else {"result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "page_url": "https://catalog.test" + path}]}
        results.append(tools.ToolResult(f"s{ix}", tool, "completed", data))
    results += [results[-1], tools.ToolResult("r", "calendar_list", "completed", {"results": [{"summary": "会議"}]})]
    refresh(declared, results)
    assert stored_outcomes(declared)[1] < 4000
    updated = apply_scope(declared, {"outcome_updates": [{"id": "x", "status": "verified", "evidence": [
        {"invocation_id": "r", "json_pointer": "/results/0/summary", "value": "会議"}]}]}, results)
    assert satisfied(updated)
    assert read_coverage_footer(updated, results) == (
        f"{'Pages' if browser else 'Files'} checked for this request: {count}.")


@settings(max_examples=24, deadline=None)
@given(st.sampled_from(("retained", "reused", "blocked", "not_run", "failed", "valid")),
       st.sampled_from(("calendar_list", "file_read")), st.booleans(), st.sampled_from(("Oporto", "春分の日", "वसंत")))
@example("retained", "calendar_list", True, "春分の日")
@example("not_run", "file_read", False, "वसंत")
def test_all_report_projections_share_current_receipt_eligibility(mode, tool, saved, marker):
    from dataclasses import asdict
    from nullion.cron_delivery import _cron_final_repair_tool_evidence, _cron_structured_html_evidence_records
    from nullion.request_outcomes import apply_scope
    from nullion.retained_work_context import native_account_research_references

    receipt = tools.ToolResult("r", tool, "failed" if mode == "failed" else "completed", {
        "results": [{"id": "abc", "summary": marker, "description": marker, "htmlLink": "https://example.test/"}],
        "content": marker, "source_record_collections": [{"path": ["results"], "identity_fields": ["id"]}],
        "executed": mode != "not_run", "goal_status": "blocked" if mode == "blocked" else "answered"},
        response_requirements={"_retained_observation": mode == "retained", "_native_reused_observation": mode == "reused"})
    rows = [asdict(receipt) if saved else receipt]
    available = mode == "valid"
    assert (marker in str(_cron_structured_html_evidence_records(rows))) == available
    assert (marker in _cron_final_repair_tool_evidence(rows)) == available
    if tool == "calendar_list":
        refs = native_account_research_references([receipt], lambda _: True, budget=2000)
        assert bool(refs) == available
        if not available:
            outcomes = apply_scope({}, {"required_outcomes": [{"id": "x", "description": "開館"}]}, [])
            with pytest.raises(ValueError):
                apply_scope(outcomes, {"outcome_updates": [{"id": "x", "status": "verified", "evidence": [
                    {"invocation_id": "r", "json_pointer": "/results/0/summary", "value": marker}]}]}, [receipt])


@settings(max_examples=18, deadline=None)
@given(st.sampled_from(("retained", "blocked", "skipped", "wrong_id", "wrong_account", "current")),
       st.booleans(), st.booleans())
def test_only_a_new_success_for_the_same_message_can_complete_a_failed_mail_read(mode, saved, first):
    from dataclasses import asdict
    from nullion.cron_delivery import _current_cron_receipts, _unresolved_mail_batch

    def message(name):
        return {"message": {"id": name, "body": "資料"}, "evidence_scope": {"kind": "email_message"}}

    batch = tools.ToolResult("b", "email_read", "failed", {"provider_id": "main",
        "result_kind": "email_message_batch", "messages": [
            {"id": "one", "status": "completed", "output": message("one")},
            {"id": "two", "status": "failed", "output": message("two")}]}, "partial")
    retry = tools.ToolResult("r", "email_read", "completed", {
        **message("three" if mode == "wrong_id" else "two"),
        "provider_id": "other" if mode == "wrong_account" else "main",
        "executed": mode != "skipped", "goal_status": "blocked" if mode == "blocked" else "answered"},
        response_requirements={"_retained_observation": mode == "retained"})
    reads = [retry, batch] if first else [batch, retry]
    assert _unresolved_mail_batch(list(map(asdict, reads)) if saved else reads) == (first or mode != "current")
    assert batch not in _current_cron_receipts(reads)


@settings(max_examples=20, deadline=None)
@given(st.sampled_from(["журнал", "Λίστα", "部分", '["date"]']), st.booleans(), st.booleans())
def test_inspected_json_and_text_retain_the_displayed_publication_nodes(needle, combined, fresh):
    import json
    from nullion.retained_work_context import inspect_retained, research_document_context, INSPECT_TOOL
    from nullion.research_evidence_nodes import PublicationEvidence

    site = "https://guide.test/page"
    body = "More text " * 60 + "826501\n" + "Another fragment. " * 7
    read = tools.ToolResult("doc", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "page_url": site, "read_kind": "text"}],
        "documents": [{"url": site, "text": body, "atomic_text_capture": True, "details": {"area": needle}}]})
    requests = [{"invocation_id": "doc", "json_pointer": "/documents/0/details", "length": 300, "contains": needle}]
    if combined:
        requests.append({"invocation_id": "doc", "json_pointer": "/documents/0/text", "offset": 572, "length": 110})
    out = inspect_retained({"requests": requests}, [read], source_completed=lambda _: True)
    inspected = tools.ToolResult("step", INSPECT_TOOL, "completed", out)
    publication = PublicationEvidence()
    diagnostics = {}
    packet = research_document_context([read, inspected], lambda r: r is read,
        max_chars=14800, include_inspected_text=True, publication=publication, diagnostics=diagnostics,
        fresh_inspections={"step"} if fresh else set())
    assert packet, diagnostics
    views = json.loads(packet["content"][0]["text"].splitlines()[-2])
    inspection = next(v for v in views if "current_inspected_windows" in v or "inspected_evidence_fields" in v)
    if fresh:
        windows = inspection["current_inspected_windows"]
        refs = [r for w in windows for k in ("evidence_fields", "evidence_blocks") for r in w.get(k, ())]
    else:
        refs = inspection["inspected_evidence_fields"] + inspection.get("inspected_evidence_blocks", [])
    resolved = [publication.read({"evidence_ref": ref["evidence_ref"]}, {"doc": read}) for ref in refs]
    assert all(resolved), refs
    values = [result[0]["value"] for result in resolved]
    assert needle in values and any("826501" in value for value in values) == combined, refs


@settings(deadline=None)
@given(st.sampled_from(['fact', 'source_link']), st.booleans(), st.booleans())
def test_browser_plan_transfers_current_purpose_once(kind, lookup, reading):
    from nullion.agent_turn.reply import _model_result
    gap = {'kind': kind, 'gap_id': '甲'}
    state = {'itemized_search_plan': (gap,), 'itemized_dispatched_gaps': ({'gap_id': '乙'},)}
    turn = Object(state=state, usage={}, registry=None, results=[], recovery_scopes=(), verified_delivery=False,
                  checkpoint=None, iterations=1)
    prepared = Object(turn=turn, source=Object(inspection_available=False), prompt=Object(),
                      writer=Object(sections=False, browser_lookup=lookup))
    attempt = Object(phase='research', response={}, planning_lookup=True)
    parsed = Object(stop_reason='tool_use', errors=[], findings=[], accepted=False, content=[
        {'type': 'tool_use', 'name': 'browser_read_pages' if reading else 'list_crons', 'id': 'a',
         'input': {'pages': [{'url': 'https://a.test'}]}}])
    updates = _model_result(prepared, attempt, parsed)
    if lookup and reading:
        assert updates['itemized_dispatched_gaps'] == ()
        assert updates['itemized_fact_read_ids'] == ('a',)
        assert (state | updates)['itemized_search_plan'] == (gap,)
    else:
        assert 'itemized_dispatched_gaps' not in updates


@given(st.sampled_from(('会議', 'درس', 'Atelier')), st.booleans(), st.sampled_from(('current', 'changed', 'absent')))
@settings(deadline=None)
def test_refresh_resolves_each_outcome_once_and_preserves_unaffected_proof(label, pending, mode):
    from unittest.mock import patch
    from nullion.request_outcomes import _evidence, apply_scope, refresh

    rows = [tools.ToolResult(key, 'calendar_list', 'completed', {'results': [{'summary': label}]})
            for key in ('a', 'b')]
    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': key, 'kind': 'fact', 'description': label + key} for key in ('a', 'b')]}, [])
    for key in outcomes:
        outcomes[key]['evidence'] = [{'invocation_id': key, 'json_pointer': '/results/0/summary', 'value': label}]
    if not pending:
        refresh(outcomes, rows)
        assert all(row['status'] == 'verified' for row in outcomes.values())
    if mode == 'changed':
        rows[0].output['results'][0]['summary'] = '別'
    if mode == 'absent':
        rows.pop(0)
    with patch('nullion.request_outcomes._evidence', wraps=_evidence) as evidence:
        refresh(outcomes, rows)
    assert evidence.call_count == 2
    assert outcomes['b']['status'] == 'verified'
    assert (outcomes['a']['status'] == 'verified') == (mode == 'current')
    assert bool(outcomes['a']['evidence']) == (pending or mode == 'current')


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans())
def test_partial_report_decision_is_local_to_one_delivery(timeout, caption, approved):
    from nullion import cron_delivery as cron

    result = dict(model_timed_out=timeout, response_fulfilled=False, cron_verified_attachment_caption_replaced=caption)
    with patch.object(cron, '_partial_cron_report_available', return_value=approved) as check:
        reason = cron.cron_delivery_block_reason(result, '報告', ['report.html'])
        assert check.call_count == 1
        if not approved:
            assert reason == ('cron_run_model_timeout' if timeout else 'cron_run_unfulfilled_delivery_contract')
        check.return_value = False
        assert cron.cron_structured_result_block_reason(result, ['report.html']) == 'cron_run_unfulfilled_delivery_contract'
        assert check.call_count == 2


@settings(deadline=None)
@given(st.lists(st.sampled_from(['一.html', '二.htm', '三.pdf', '四.zip']), min_size=1, max_size=10))
def test_mixed_file_receipts_preserve_order_once(paths):
    from nullion.messaging_turn_graph import _completed_file_write_artifact_paths

    rows = [Object(tool_name='file_write', status='completed', output={'path': p}) for p in paths]
    rows.insert(0, Object(tool_name='file_write', status='failed', output={'path': '失敗.html'}))
    assert _completed_file_write_artifact_paths(rows) == tuple(dict.fromkeys(paths))


@settings(deadline=None)
@given(st.sampled_from(['調査', 'نظر', 'Búsqueda']), st.booleans())
def test_execution_and_fulfillment_share_one_review(request_text, complete):
    from nullion import execution_review_evidence as evidence
    from nullion.response_fulfillment_contract import evaluate_response_execution_outcome
    from nullion.runtime_store import RuntimeStore

    results = [tools.ToolResult('x', 'web_search', 'completed', {'query': request_text})]
    assert evidence.record_execution_review(results, request_text, '結果', complete=complete)
    with patch.object(evidence, 'reviewed_execution_evidence', wraps=evidence.reviewed_execution_evidence) as check:
        evaluate_response_execution_outcome(store=RuntimeStore(), conversation_id='x', user_message=request_text,
                                            reply='結果', tool_results=iter(results))
        check.assert_called_once_with(results, request_text, '結果')


@settings(deadline=None)
@given(st.integers(2, 6), st.sampled_from(['mutated', 'replaced', 'missing', 'policy', 'restore', 'requirement']))
def test_observers_reuse_browser_facts_only_for_an_unchanged_snapshot(repeats, change):
    from copy import deepcopy
    from nullion import request_outcomes, search_coverage
    from nullion.workflow_recovery import WorkflowCheckpoint, observe_state

    read = tools.ToolResult('read', 'browser_read_pages', 'completed', {'text': '書店'})
    row = {'kind': 'fact', 'description': '店', 'required': True, 'status': 'verified',
           'evidence': [{'invocation_id': 'read', 'json_pointer': '/text',
                         'receipt': request_outcomes._receipt(read), 'value': '書店'}]}
    checkpoint = WorkflowCheckpoint('w', 'c', 'g', outcomes={'r': row})
    state = dict(workflow_checkpoint=checkpoint, tool_registry=tools.ToolRegistry(), tool_results=[read])
    with patch.object(request_outcomes, 'refresh', wraps=request_outcomes.refresh) as refresh, patch.object(
            search_coverage, 'discovery_ledger', wraps=search_coverage.discovery_ledger) as discover:
        for _ in range(repeats):
            observe_state(state)
        assert refresh.call_count == discover.call_count == 1
        assert row['status'] == 'verified'
        if change == 'restore':
            state['workflow_checkpoint'] = WorkflowCheckpoint.restore(deepcopy(checkpoint.to_dict()),
                workflow_id='w', conversation_id='c', goal_digest='g')
        elif change == 'policy':
            read.response_requirements = {'_retained_observation': {'id': 'old'}}
        elif change == 'missing':
            state['tool_results'] = []
        elif change == 'requirement':
            row['required'] = False
        elif change == 'replaced':
            state['tool_results'] = [tools.ToolResult('read', read.tool_name, 'failed', read.output)]
        else:
            read.output['text'] = '映画'
        current = observe_state(state)
        assert refresh.call_count == 2
        assert discover.call_count == (1 if change == 'requirement' else 2)
        assert (current.outcomes['r']['status'] == 'verified') == (change in {'restore', 'requirement'})


@settings(deadline=None, max_examples=80)
@given(st.sampled_from(['香水', 'éditions', 'عطر']), st.sampled_from([
    'valid', 'unknown', 'stale', 'wrong', 'assigned', 'unrequested', 'read', 'repeated', 'ambiguous', 'name', 'source', 'field', 'outcome']), st.booleans())
@example('香水', 'unknown', False)
def test_fixed_followup_starts_only_its_own_missing_search(label, mode, with_subject):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _ItemizedContinuation
    from nullion.research_budget import research_context
    registry = tools.ToolRegistry()
    for tool in ('web_search', 'browser_read_pages'):
        registry.register(tools.ToolSpec(tool, tool, tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.READ,
            False, 5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    field = {'id': 'url', 'kind': 'source_link', 'required': mode != 'unrequested', 'label': label}
    outcomes = {'p': {'status': 'pending', 'required': True, 'itemized': {
        'minimum': 4, 'one_item_per_explicit_url': mode == 'assigned', 'fields': [field]}}}
    scope = {'selected_tool_names': ['browser_read_pages', 'web_search'], 'evidence_policy': 'mixed'}
    query = label + ' 42'
    proposal = {'field': 'wrong' if mode == 'wrong' else 'url', 'query': query,
                'outcome': 'q' if mode == 'unknown' else 'p'}
    if mode in ('field', 'ambiguous'):
        del proposal['outcome']
    if mode == 'outcome':
        del proposal['field']
    if mode == 'ambiguous':
        outcomes['q'] = outcomes['p']
    if mode == 'source':
        outcomes['p']['itemized']['item_sources'] = [{'title': label, 'urls': ['https://example.test/1']}]
    if mode == 'name':
        outcomes['p']['itemized']['requested_subjects'] = [{'name': label + '2', 'evidence_name': label + '2'}]
    if with_subject:
        proposal['subject'] = label
    if mode == 'stale':
        proposal['gap_id'] = 'G' + '0' * 24
    results = [tools.ToolResult('s', 'request_tool_scope', 'completed', scope)]
    if mode == 'repeated':
        results.append(tools.ToolResult('t', 'web_search', 'completed', {'query': query}))
    with research_context() as budget:
        result = _decide_itemized_follow_up({'search_queries': [proposal, proposal]}, set(), outcomes,
            registry, budget, results, scope, request=label, continuation=_ItemizedContinuation(
                turn={'tool_results': results}, reviewing_candidates=False, has_iteration=True,
                lookup_route='search' if mode != 'read' else None))
    if mode in ('valid', 'field', 'outcome'):
        call, targets = result['selected']
        assert call['name'] == 'web_search' and call['input'] == {'query': query}
        assert targets == ({query: label} if with_subject else {})
    else:
        assert not result['selected']


@given(st.permutations(['甲', '乙', None]), st.booleans(), st.integers(0, 2), st.booleans())
def test_search_read_recomputes_count_after_review_and_preserves_named_work(subjects, found, index, mixed):
    from nullion.agent_turn import discovery

    gaps = tuple({'subject': name, 'gap_id': str(index)} for index, name in enumerate(subjects))
    turn = {'itemized_search_plan': gaps, 'itemized_dispatched_gaps': gaps if mixed else (gaps[index],), 'tool_results': []}
    read = {'id': 'r', 'name': 'browser_read_pages'} if found else None
    with patch.object(discovery, '_planned_itemized_fact_read', return_value=read):
        from nullion.tools import ToolResult

        receipt = ToolResult("a", "web_search", "completed", {"candidates": []})
        update = discovery._research_transition(turn, None, [receipt])
    assert (turn | update)['itemized_search_plan'] == tuple(g for g in gaps if mixed or g != gaps[index] or not found)


@given(st.permutations(['a', 'b']), st.integers(1, 5))
def test_exhaustion_only_reads_unfinished_batch_outcomes(order, minimum):
    from nullion.agent_turn import discovery

    outcomes = {key: {'required': True, 'status': 'pending' if key == 'b' else 'verified',
                      'itemized': {'minimum': minimum, 'allow_alternative_items': True, 'fields': []}}
                for key in order}
    turn = {'itemized_fact_search_id': 'search', 'itemized_fact_search_targets': dict.fromkeys(order),
            'itemized_dispatched_gaps': tuple({'outcome': key} for key in order)}
    with patch.object(discovery, '_planned_itemized_fact_read') as read:
        discovery._remaining_shortlist_read(turn, [], Object(outcomes=outcomes), (), outcomes, pending_only=True)
        assert read.call_args.args[0]['itemized_fact_search_targets'] == {'b': None}
        assert read.call_args.kwargs['page_limit'] == minimum
    assert len(turn['itemized_fact_search_targets']) == 2


@given(st.sampled_from(["日時", "Horario", "Tider"]), st.integers(1, 5), st.booleans())
def test_research_rows_keep_prose_links_and_shared_limits_together(label, count, partial):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
    items = tuple(ResearchItem(f"店{i}", f"https://museum.test/{i}",
        tuple(ResearchItemField(label, "fact", str(j), statement=f"情報{i}-{j}。") for j in range(count)),
        "", unconfirmed_eligibility=(label,) if partial or not i else ()) for i in range(2))
    text = render_research_items(items)
    assert text.count(label) == 1
    if partial:
        assert text.index(label) < text.index("店0")
    for i in range(2):
        group = next(part for part in text.split("\n\n") if f"店{i}" in part)
        assert group.count(f"情報{i}-") == count
        assert f"https://museum.test/{i}" in group
        # The link closes the item on a line of its own.
        assert group.index("\n[") > group.index(f"情報{i}-")


@given(st.sampled_from(["住所", "Ubicación", "Plats"]))
def test_search_pages_do_not_stand_below_an_item_as_sources(label):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    a, b = ("https://www.google.com/search?q=" + term for term in ("gallery", "address"))
    field = ResearchItemField(label, "fact", "南", source_url=b, statement="南。")
    with patch.dict("os.environ", {"NULLION_BROWSER_SEARCH_ENGINES": "https://www.google.com/search?q={searchTerms}"}):
        reply = render_research_items((ResearchItem("展示", a, (field,), ""),))
    assert "展示" in reply and "南。" in reply and "http" not in reply and "Search results" not in reply


@pytest.mark.parametrize("engine", ["https://suche.test/finden?q=", "https://www.google.com/search?q="])
@given(label=st.sampled_from(["住所", "Ubicación", "Plats"]), first=st.booleans())
def test_a_results_page_is_never_named_like_a_publisher(engine, label, first):
    from nullion.request_outcomes import _render_citation_markers
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    page, search = "https://museum.test/list?q=kunst", engine + "museum"
    host = engine.split("/")[2].removeprefix("www.")
    with patch.dict("os.environ", {"NULLION_BROWSER_SEARCH_ENGINES":
                                  "https://suche.test/finden?q={searchTerms} https://www.google.com/search?q={searchTerms}"}):
        source, other = (search, page) if first else (page, search)
        reply = render_research_items((ResearchItem("展示", source, (
            ResearchItemField(label, "fact", "南", source_url=other),), ""),))
        prose = _render_citation_markers("南 [[E0123456789abcde1]] 北 [[E0123456789abcde2]]", {
            "E0123456789abcde1": ("source_link", search, None, False), "E0123456789abcde2": ("source_link", page, None, False)})
        # A store or a map with a query in its address is somebody's own page, and so is an item's confirmed page.
        for own in ("https://www.google.com/maps/place/x?q=museum", "https://www.amazon.com/dp/B0?keywords=museum"):
            named = render_research_items((ResearchItem("展示", own, (ResearchItemField(label, "fact", "南"),), ""),))
            assert "Search results" not in named + _render_citation_markers(
                "南 [[E0123456789abcde1]]", {"E0123456789abcde1": ("source_link", own, None, False)}), named
        confirmed = render_research_items((ResearchItem("展示", page, (ResearchItemField(
            label, "source_link", search, source_url=search, link_authority="item_page"),), "", source_is_supporting=True),))
        assert search in confirmed and "Search results" not in confirmed, confirmed
    for text in (reply, prose):
        # The page itself is named after its site, a results page never.
        assert text.count(f"({page})") == 1 and "[museum.test]" in text and f"[{host}]" not in text, text
    assert search not in reply and prose.count(f"[Search results]({search})") == 1


@given(st.sampled_from(["fresh", "retained", "mixed"]), st.booleans(), st.booleans(), st.booleans())
def test_inherited_fresh_scope_can_publish_current_receipts_without_granting_tools(policy, valid, recorded, parent):
    from nullion.agent_turn.destinations import _publication_scope, _captured_item_scope
    from nullion.turn_context_policy import TurnToolScopeDecision

    registry = Object(turn_tool_scope_decision=TurnToolScopeDecision(valid=valid, evidence_policy=policy))
    url = "https://exhibit.test/11"
    rows = [tools.ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "page_url": url, "read_kind": "detail"}],
        "documents": [{"url": url, "text": "展示 乙", "atomic_text_capture": True}]},
        response_requirements={"_retained_observation": {"parent_turn_id": "previous"}} if parent else {})]
    if recorded:
        rows.append(tools.ToolResult("scope", "request_tool_scope", "completed",
                                   {"capabilities": ["web"], "evidence_policy": "fresh"}))
    rows.append(tools.ToolResult("update", "request_tool_scope", "completed", {"scope_changed": False}))
    scope = _publication_scope(rows, registry=registry)
    outcomes = {"e": {"required": True, "kind": "fact", "itemized": {"minimum": 1}}}
    assert _captured_item_scope(scope, outcomes, rows, lambda r: True, []) == (
        not parent and (recorded or valid and policy == "fresh"))
    if not recorded:
        assert not scope.get("capabilities") and not scope.get("selected_tool_names")


@given(st.booleans(), st.booleans(), st.booleans())
def test_python_failure_offers_scoped_native_reads_only_until_progress(scheduled, failed, progressed):
    from nullion import code_mode
    from tests.test_code_mode import registry

    reg = registry()
    results = [tools.ToolResult("p", "code_mode", "failed" if failed else "completed",
                               {"reason": "code_mode_python_error" if failed else None})]
    if progressed:
        results.append(tools.ToolResult("n", "read", "completed", {"value": "確認"}))
    state = {"tool_results": results, "code_mode_session_id": "s",
             "tool_flow_context": {"scheduled_task_run": scheduled}}
    with patch.dict("os.environ", {"NULLION_CODE_MODE": "on"}):
        menu = {d["name"] for d in code_mode.offer_code_mode(reg.list_tool_definitions(), reg, state=state)}
    assert ("read" in menu) == (failed and not progressed)
    assert "write" not in menu


@given(st.booleans(), st.booleans(), st.sampled_from([None, 1, 2]), st.booleans())
def test_sourced_program_native_handoff_is_scoped_and_reversible(scheduled, sourced, left, unavailable):
    from nullion import code_mode
    from tests.test_code_mode import registry

    reg = registry()
    state = {'tool_results': [tools.ToolResult('p', 'code_mode', 'failed', {
        'reason': 'code_mode_python_error', 'execution_error': {'remaining_corrections': left}})],
        'code_mode_session_id': 's', 'code_mode_unavailable_tools': ['read'] if unavailable else [],
        'tool_flow_context': {'scheduled_task_run': scheduled, 'artifact_focus_min_source_results': int(sourced)}}
    with patch.dict("os.environ", {"NULLION_CODE_MODE": "on"}):
        menu = {d['name'] for d in code_mode.offer_code_mode(reg.list_tool_definitions(), reg, state=state)}
    native = scheduled and sourced and left == 1 and not unavailable
    assert ('code_mode' not in menu) == native
    assert ('read' in menu) != unavailable
    assert 'write' not in menu
    if native:
        assert '_code_mode_offered' not in state['completion_requirement_contract_cache']
        assert '_code_mode_schemas' not in state['completion_requirement_contract_cache']


@given(st.booleans(), st.sampled_from(["fresh", "mixed", "retained"]), st.booleans(),
       st.sampled_from([None, "web", "connector"]), st.booleans(), st.booleans())
def test_public_capture_uses_current_web_selection(valid, policy, mixed, selected, live, pages):
    from nullion.agent_turn.execution import _public_page_capture
    from nullion.turn_context_policy import TurnToolScopeDecision

    decision = TurnToolScopeDecision(valid=valid, evidence_policy=policy,
        web_action="live_research" if live else "browser_interaction",
        requested_tool_names=("file_read",) if mixed else (),
        required_tool_names=("browser_read_pages",) if pages else ())
    rows = [tools.ToolResult("scope", "request_tool_scope", "completed",
            {"capabilities": [selected], "available_tools": ["browser_read_pages"]})] if selected else []
    expected = selected == "web" if selected else valid and policy == "fresh" and live and pages and not mixed
    assert _public_page_capture(rows, decision) is expected
    rows.append(tools.ToolResult("update", "request_tool_scope", "completed", {"scope_changed": False}))
    assert _public_page_capture(rows, decision) is expected
    rows.append(tools.ToolResult("reset", "request_tool_scope", "completed",
                                 {"available_tools": [], "capabilities": ["web"]}))
    assert not _public_page_capture(rows, decision)
    assert not _public_page_capture([], None)
