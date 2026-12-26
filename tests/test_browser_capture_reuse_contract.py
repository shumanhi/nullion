from nullion.conversation_history_tools import _recent_browser_snapshot, compact_history_search_output
from nullion.plugins.browser_plugin.browser_use_adapter import _browser_decision_page_view
from nullion.source_observation_contract import compact_source_observations


def capture(url, timestamp, price):
    return {
        "result_kind": "source_observations", "report_status": "completed", "page_url": url,
        "captured_documents": [{"source_url": url, "captured_at": timestamp, "visible_text_verified": True, "main_document_text": price + "\nOtra opción $35"}],
        "observations": [{"label": "Precio", "value": price, "quote": price, "semantic_role": "entity",
                          "source_url": url, "captured_at": timestamp, "evidence_path": "/internal/capture.png"}],
    }


def test_snapshot_age_workspace_and_exact_evidence():
    url = "https://example.com/results"
    raw = capture(url, 1000, "$20")
    raw["captured_documents"] += [{"source_url": url, "captured_at": 1001, "main_document_text": "Unverified state"}]
    output = compact_source_observations(raw, retain_result_page=True)
    assert "retained_result_page" not in compact_source_observations(raw)
    event = {"conversation_id": "web:one", "workspace_id": "workspace_one", "turn_id": "older",
             "tool_results": [{"tool_name": "browser_run_task", "status": "completed", "output": output,
                               "invocation_id": "original"}]}

    class Store:
        events = [event]

        def list_recent_conversation_events_after_reset(self, conversation_id, *, event_type, limit):
            assert (conversation_id, event_type, limit) == ("web:one", "conversation.chat_turn", 8)
            return self.events

    store = Store()
    snapshot = _recent_browser_snapshot(store, "web:one", "workspace_one", 60, now=1050)
    assert snapshot["source_invocation_id"] == "original"
    assert snapshot["page"]["text"] == "$20\nOtra opción $35"
    assert "evidence_path" not in snapshot["observations"][0]
    assert _recent_browser_snapshot(store, "web:one", "workspace_one", 49, now=1050)["reason"] == "no_fresh_verified_browser_evidence"
    assert _recent_browser_snapshot(store, "web:one", "workspace_other", 60, now=1050)["reason"] == "no_recent_browser_lookup"
    legacy_output = compact_source_observations(raw)
    legacy_output["sources"][0]["main_document_text"] = "$20\nOtra opción $35"
    legacy_event = {**event, "tool_results": [{**event["tool_results"][0], "output": legacy_output}]}
    store.events = [legacy_event]
    assert _recent_browser_snapshot(store, "web:one", "workspace_one", 60, now=1050)["page"] == snapshot["page"]
    store.events.append({**event, "tool_results": [{"tool_name": "browser_extract_text", "status": "failed",
                                                  "output": {"reason": "source_not_ready"}}]})
    assert _recent_browser_snapshot(store, "web:one", "workspace_one", 60, now=1050)["reason"] == "latest_browser_lookup_incomplete"
    store.events.pop()
    store.events.append({**event, "tool_results": [{"tool_name": "browser_run_task", "status": "failed"}]})
    assert _recent_browser_snapshot(store, "web:one", "workspace_one", 60, now=1050)["reason"] == "latest_browser_lookup_incomplete"
    compact = compact_history_search_output({"result_kind": "retained_browser_snapshot", **snapshot}, max_chars=210)
    assert "page" not in compact and compact["page_omitted"]


def test_browser_decision_preview_preserves_exact_references_and_selected_option():
    options = [{"value": str(i), "selected": i == 2} for i in range(200)]
    lines = [{"index": i + 5, "text": "電車" * 100} for i in range(100)]
    state = {"source_id": 9, "source_url": "https://example.com", "text_lines": lines,
             "next_start_line": 105, "visible_text": "duplicate",
             "controls": [{"tag": "SELECT", "control_index": 7, "options": options, "text": "long catalog"}]}
    view = _browser_decision_page_view(state)
    assert view["source_id"] == 9 and view["text_lines"] == lines[:len(view["text_lines"])]
    assert view["next_start_line"] == 5 + len(view["text_lines"])
    assert "visible_text" not in view
    assert view["controls"] == [{"tag": "SELECT", "control_index": 7, "option_count": 200, "selected_option_count": 1,
                                "selected_options": [{"value": "2", "selected": True}]}]
    assert state["controls"][0]["options"] == options



def test_retained_native_page_requires_atomic_url_and_keeps_region():
    from nullion.source_context_projection import native_single_page_snapshot

    url = "https://example.test/observations"
    page = {"status": "completed", "page_url": url}
    document = {"url": url, "selector": "#結果", "text": "選択肢 37", "captured_at": 1000,
                "truncated": False, "atomic_text_capture": True}
    output = {"result_kind": "browser_page_collection", "pages": [page], "documents": [document]}
    assert native_single_page_snapshot(output) == {
        "source_url": url, "selector": "#結果", "text": "選択肢 37", "captured_at": 1000}
    for override in ({"atomic_text_capture": False}, {"url": "https://example.test/other"}, {"truncated": True}):
        assert native_single_page_snapshot({**output, "documents": [{**document, **override}]}) is None


def test_native_item_snapshot_requires_complete_scope_and_matching_origin():
    from nullion.source_context_projection import native_single_page_snapshot

    url = "https://example.test/observations"
    coverage = {"scope_found": True, "truncated": False, "candidate_count": 2, "returned_count": 2,
                "selector": "#結果", "section_heading": "最新"}
    page = {"status": "completed", "page_url": url, "read_kind": "items", "atomic_item_capture": True,
            "captured_at": 1000, "coverage": coverage}
    rows = [{"source_page_url": url, "compact_text": label} for label in ("選択肢 37", "選択肢 73")]
    output = {"result_kind": "browser_page_collection", "pages": [page], "items": rows}
    snapshot = native_single_page_snapshot(output)
    assert snapshot == {"source_url": url, "selector": "#結果", "section_heading": "最新", "captured_at": 1000,
                        "items": [{"compact_text": row["compact_text"]} for row in rows]}
    for override in ({"atomic_item_capture": False}, {"coverage": {**coverage, "truncated": True}},
                     {"coverage": {**coverage, "returned_count": 1}}):
        assert native_single_page_snapshot({**output, "pages": [{**page, **override}]}) is None
    assert native_single_page_snapshot({**output, "items": [rows[0], {**rows[1], "source_page_url":
        "https://example.test/other"}]}) is None


def test_saved_browser_lookup_uses_owned_capture_behind_same_turn_alias():
    from nullion.conversation_history_tools import browser_snapshot_from_events

    url = 'https://example.test/record'
    page = {'page_url': url, 'status': 'completed', 'read_kind': 'text'}
    document = {'url': url, 'text': '保存した記録。', 'captured_at': 1000,
                'truncated': False, 'atomic_text_capture': True}
    output = {'result_kind': 'browser_page_collection', 'pages': [page], 'documents': [document]}
    first = {'invocation_id': 'original', 'tool_name': 'browser_read_pages', 'status': 'completed', 'output': output}
    origin = {'invocation_id': 'original', 'page_index': 0, 'document_index': 0}
    alias = {**first, 'invocation_id': 'cached', 'output': {**output, 'pages': [{**page, 'reused_from': origin}],
            'documents': [{**document, 'reused_from': origin}]}, 'response_requirements': {
                '_native_reused_observation': {'same_request': True, 'external_read_executed': False}}}

    def snapshot(rows, max_age=60):
        return browser_snapshot_from_events([{'conversation_id': 'web:one', 'workspace_id': 'workspace_one',
            'turn_id': 'current', 'tool_results': rows}], 'web:one', 'workspace_one', max_age, now=1050)

    assert snapshot([first, alias])['source_invocation_id'] == 'original'
    assert snapshot([first, alias])['page']['captured_at'] == 1000
    assert snapshot([first, alias], max_age=20)['reason'] == 'no_fresh_verified_browser_evidence'
    assert snapshot([alias])['reason'] == 'no_fresh_verified_browser_evidence'
    failure = {**first, 'invocation_id': 'failed-read', 'status': 'failed'}
    assert snapshot([first, failure, alias])['reason'] == 'latest_browser_lookup_incomplete'
