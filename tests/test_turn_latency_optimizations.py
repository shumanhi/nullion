from copy import deepcopy
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize('setting', ['chat_streaming_enabled', 'thinking_display_enabled'])
@pytest.mark.parametrize('value', [None, True, False])
def test_indexed_session_settings_never_fall_back_to_full_history(setting, value, monkeypatch):
    from nullion import chat_operator
    from nullion.runtime_store import RuntimeStore
    store = RuntimeStore()
    def forbidden(*args, **kwargs): raise AssertionError('Full history copied in finalization')
    monkeypatch.setattr(RuntimeStore, 'list_conversation_events', forbidden)
    if value is not None:
        store.add_conversation_event({'conversation_id':'telegram:77',
            'event_type':'conversation.session_settings', setting:value})
    getter = (chat_operator._session_chat_streaming_setting if setting=='chat_streaming_enabled'
              else chat_operator._session_thinking_display_setting)
    assert getter(SimpleNamespace(store=store), chat_id='77') is value


def registry(effect='read', approval=False):
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    tools = ToolRegistry()
    tools.register(ToolSpec('reader', 'Read independent pages', ToolRiskLevel.LOW,
        ToolSideEffectClass(effect), approval, 30, input_schema=PageReadBatch.model_json_schema(),
        independent_batch=('pages', 'independent_pages'), batch_item_required_fields=('url',)),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {}))
    return tools


def calls():
    return [{'id':str(i), 'type':'tool_use', 'name':'reader',
             'input':{'pages':[{'url':f'https://example.test/{i}'}], 'independent_pages':True}}
            for i in range(2)]


def test_explicit_independent_model_plan_is_batched_without_mutating_it():
    from nullion.tool_batching import coalesce_independent_reads
    original = calls(); before = deepcopy(original)
    combined, plans = coalesce_independent_reads(original, registry())
    assert original == before and len(combined) == 1
    assert combined[0]['input']['pages'] == [row['input']['pages'][0] for row in before]
    assert plans == [{'tool_name':'reader', 'model_tool_use_ids':['0','1'],
                      'executed_tool_use_id':'0', 'item_count':2}]


@pytest.mark.parametrize('case', ['dependent', 'current_tab', 'session', 'invalid', 'write', 'approval', 'intervening'])
def test_batching_keeps_dependencies_permissions_and_invalid_calls_separate(case):
    from nullion.tool_batching import coalesce_independent_reads
    content = calls()
    if case=='dependent': content[1]['input']['independent_pages'] = False
    if case=='current_tab': content[1]['input']['pages'] = [{}]
    if case=='session': content[1]['input']['session_id'] = 'other-task'
    if case=='invalid': content[1]['input']['pages'][0]['read_kind'] = 'mutation'
    if case=='intervening': content.insert(1, {'type':'text', 'text':'別の手順'})
    result, plans = coalesce_independent_reads(content, registry('write' if case=='write' else 'read', case=='approval'))
    assert result == content and not plans


def test_batching_respects_declared_array_limit():
    from nullion.tool_batching import coalesce_independent_reads
    tools = registry()
    limit = tools.get_spec('reader').input_schema['properties']['pages']['maxItems']
    content = [{**calls()[0], 'id': str(i)} for i in range(limit + 2)]
    combined, plans = coalesce_independent_reads(content, tools)
    assert [len(row['input']['pages']) for row in combined] == [limit, 2]
    assert sum(row['item_count'] for row in plans) == len(content)


def test_incremental_command_receipt_preserves_ids_without_a_chat_head(tmp_path):
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import checkpoint_runtime_conversation_events, load_runtime_store
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    runtime.store.add_conversation_ingress_id('telegram:77','input-1')
    runtime.store.add_committed_idempotency_key('telegram:77','action-1')
    checkpoint_runtime_conversation_events(runtime.store,runtime.checkpoint_path,conversation_id='telegram:77')
    restored=load_runtime_store(runtime.checkpoint_path)
    assert restored.has_conversation_ingress_id('telegram:77','input-1')
    assert restored.has_committed_idempotency_key('telegram:77','action-1')


def test_adapter_rejected_read_plan_is_not_coalesced():
    from nullion.tool_batching import coalesce_independent_reads
    tools=registry();tools.get_spec('reader').independent_batch_validator=lambda *args:False
    content=calls()
    assert coalesce_independent_reads(content,tools)==(content,[])


@pytest.mark.parametrize('effect,approval,artifacts,compact', [
    ('read',False,(),True), ('write',False,(),False),
    ('read',True,(),False), ('read',False,('.png',),False),
])
def test_initial_registered_read_scope_uses_metadata_for_compact_context(effect,approval,artifacts,compact):
    from nullion.chat_operator import _turn_tool_scope_uses_compact_delivery_contract
    tools=registry(effect,approval)
    tools.get_spec('reader').produced_artifact_extensions=artifacts
    tools.turn_tool_scope_decision=SimpleNamespace(requested_tool_names=('reader',))
    assert _turn_tool_scope_uses_compact_delivery_contract(tools) is compact


def test_page_read_tool_schema_allows_explicit_listings_among_independent_reads():
    from jsonschema import Draft202012Validator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema

    schema = Draft202012Validator(page_read_batch_schema())
    direct = {"url": "https://example.test/current", "read_kind": "text"}
    follow = {**direct, "follow_link_text": "開く"}
    assert schema.is_valid({"pages": [{}]})
    assert schema.is_valid({"pages": [follow]})
    assert schema.is_valid({"pages": [direct, {**direct, "url": "https://example.test/other"}],
                            "independent_pages": True})
    assert schema.is_valid({"pages": [follow, direct], "independent_pages": True})
    assert not schema.is_valid({"pages": [{"follow_link_text": "開く"}]})
    assert not schema.is_valid({"pages": [{}, direct]})
    assert not schema.is_valid({"pages": [{**direct, "retain_link_source": {}}]})
    listing = {**direct, "read_kind": "listing"}
    assert schema.is_valid({"pages": [listing]})
    assert schema.is_valid({"pages": [{**listing, "max_items": 12}]})
    assert schema.is_valid({"pages": [listing, direct], "independent_pages": True})
    assert schema.is_valid({"pages": [{**listing, "max_items": 13}]})
    assert not schema.is_valid({"pages": [{**listing, "max_items": 101}]})
    assert not schema.is_valid({"pages": [{**listing, "follow_link_text": "開く"}]})
    assert not schema.is_valid({"pages": [{"read_kind": "listing"}]})



def test_fresh_discovery_keeps_only_unattempted_observed_destinations():
    from nullion.agent_turn.destinations import _unattempted_public_listing_links
    from nullion.request_outcomes import _unopened_source_link_repair_targets, apply_scope, register_field_reference
    from nullion.tools import ToolResult
    import pytest

    urls = ['https://catalog.example/作品', 'https://catalog.example/already-tried']
    search = ToolResult('discovery', 'web_search', 'completed', {
        'result_kind': 'public_search_results', 'results': [{'url': url} for url in urls]})
    failed = ToolResult('read', 'browser_read_pages', 'failed', {})
    assert _unattempted_public_listing_links([search, failed], {
        'read': {'arguments': {'pages': [{'url': urls[1]}]}},
    }) == {urls[0]}
    declared = apply_scope({}, {'required_outcomes': [
        {'id': 'source', 'kind': 'source_link', 'description': '作品の出典'}]}, [])
    update = {'id': 'source', 'status': 'verified', 'evidence': [{
        'invocation_id': 'discovery', 'json_pointer': '/results/0/url', 'value': urls[0]}]}
    submission = {'answer': urls[0], 'outcome_updates': [update]}
    with pytest.raises(ValueError, match='page actually read'):
        apply_scope(declared, submission, [search])
    errors = [{'id': 'source'}]
    assert not _unopened_source_link_repair_targets(submission, errors, declared, [search], None)
    update['evidence'] = [{'evidence_ref': register_field_reference(search, '/results/0/url', urls[0])}]
    assert _unopened_source_link_repair_targets(submission, errors, declared, [search], None) == {urls[0]}
    update['evidence'][0]['quote'] = urls[1]
    assert not _unopened_source_link_repair_targets(submission, errors, declared, [search], None)


@pytest.mark.parametrize('second_reason,needs_recovery', [
    ('no_usable_search_results', False), ('source_timeout', True),
])
def test_empty_public_search_batch_preserves_dependency_failures(second_reason, needs_recovery):
    from nullion.agent_turn.destinations import _public_research_source_recovery
    from nullion.tools import ToolResult

    receipt = ToolResult('batch', 'web_search', 'failed', {
        'result_kind': 'public_search_results', 'reason': 'web_search_failed', 'failure_scope': 'invocation',
        'queries': ['入場券', 'billetterie'], 'results': [], 'completed_queries': 0, 'requested_queries': 2,
        'query_outcomes': [
            {'query_index': index, 'status': 'failed', 'reason': reason, 'failure_scope': 'invocation',
             'result_count': 0, 'candidates': []}
            for index, reason in enumerate(('no_usable_search_results', second_reason))
        ],
    })
    assert _public_research_source_recovery([receipt], {'web_search'}) == (
        needs_recovery, None if needs_recovery else [])


def test_public_research_tracks_exact_failed_targets_across_unrelated_reads():
    from nullion.agent_turn.destinations import _public_research_source_recovery
    from nullion.tools import ToolResult

    tool = "browser_read_pages"
    failed_url = "https://example.test/b"

    def capture(identity, status, url, *, final_url=None):
        return ToolResult(identity, tool, status, {
            "result_kind": "browser_page_collection",
            "pages": [{"status": status, "requested_url": url, "page_url": final_url}],
        })

    results = [capture("a", "completed", "https://example.test/a"),
               capture("b", "failed", failed_url),
               capture("c", "completed", "https://example.test/c")]
    assert _public_research_source_recovery(results, {tool}) == (True, None)
    results.append(capture("b-retry", "completed", failed_url, final_url="https://example.test/b-final"))
    assert _public_research_source_recovery(results, {tool}) == (False, [])

    failed_child = {"status": "failed", "requested_url": failed_url, "read_kind": "detail",
                    "failure_reason": "source_timeout", "page_url": "https://example.test/b-redirect"}
    partial = capture("partial", "completed", "https://example.test/a")
    partial.output["pages"].append(failed_child)
    assert _public_research_source_recovery([partial], {tool}) == (True, [failed_child])
    success = capture("success", "completed", failed_url, final_url="https://example.test/other-final")
    success.output["pages"][0]["read_kind"] = "detail"
    assert _public_research_source_recovery([partial, success], {tool}) == (False, [])
    unrelated = capture("unrelated", "completed", "https://example.test/other",
                        final_url=failed_child["page_url"])
    assert _public_research_source_recovery([partial, unrelated], {tool}) == (True, [failed_child])

    scoped = {**failed_child, "read_constraints": {"selector": "article", "expected_heading": "公開予定"}}
    partial.output["pages"][-1] = scoped
    assert _public_research_source_recovery([partial], {tool}) == (True, [scoped])
    assert _public_research_source_recovery([partial, success], {tool}) == (True, [scoped])
    success.response_requirements = {"_native_page_read_constraints": {"0": scoped["read_constraints"]}}
    assert _public_research_source_recovery([partial, success], {tool}) == (False, [])
    success.output["pages"][0]["read_kind"] = "text"
    assert _public_research_source_recovery([partial, success], {tool}) == (True, [scoped])
    routed = {**failed_child, "requested_url": "https://example.test/app#/A"}
    partial.output["pages"][-1] = routed
    other_route = capture("other-route", "completed", "https://example.test/app#/B")
    other_route.output["pages"][0]["read_kind"] = "detail"
    assert _public_research_source_recovery([partial, other_route], {tool}) == (True, [routed])

    for recovery in ({"requires_user_choice": True}, {"coverage": {"scope_found": False}},
                     {"followed_link": {"destination_url": failed_child["page_url"]}}):
        partial.output["pages"][-1] = {**scoped, **recovery}
        assert _public_research_source_recovery([partial], {tool}) == (True, None)


def test_listing_destination_discovery_handles_invalid_browser_page_arguments():
    from nullion.agent_turn.destinations import _unattempted_public_listing_links
    from nullion.tools import ToolResult

    listing = "https://example.test/listing"
    child = "https://example.test/listing#/child"
    results = [
        ToolResult("malformed", "browser_read_pages", "failed", {"reason": "invalid_tool_arguments"}),
        ToolResult("listing", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "read_kind": "text", "page_url": listing}],
            "documents": [{"url": listing, "text": "展示会", "links": [{"url": child, "text": "資料"}]}],
        }),
    ]
    metadata = {"malformed": {"arguments": {"pages": 2}},
                "listing": {"arguments": {"pages": [{"url": listing}]}}}
    assert _unattempted_public_listing_links(results, metadata) == {child}
