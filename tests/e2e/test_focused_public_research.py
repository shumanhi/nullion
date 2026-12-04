"""Bounded public research keeps the material sources when further reads would exceed its scope."""
import asyncio
import json
import os
import statistics
import time
from datetime import UTC, datetime

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


def test_scoped_public_search_avoids_a_round_trip_for_fresh_and_related_research(tmp_path, monkeypatch, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.connections import workspace_id_for_principal
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences
    from nullion.tools import (
        ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin,
    )
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    save_preferences({"outbound_request_mode": "allow_all"})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "planned-public-read", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC),
    ))
    monkeypatch.setenv("NULLION_PROVIDER_BINDINGS", "search_plugin=brave_search_provider")
    monkeypatch.setenv("NULLION_BRAVE_SEARCH_API_KEY", "local-fixture-key")
    sources = {"展覧会の候補": "https://gallery.test/east", "الغرف الفنية": "https://gallery.test/west"}
    old_url = "https://gallery.test/previous"
    historical_body = "前の展覧会は終了しました。" + "詳しい記録があります。" * 500
    unverified_url = "https://gallery.test/unverified"
    previous_action = "RECORDED-PARENT-ACTION-37"
    fact = "次の展示は4月に開催されます。"
    searches, reads = [], []
    scope_recovery_cases = {"retained-miss", "retained-refused", "retained-direct", "retained-unrelated",
                            "retained-malformed", "retained-limited"}
    registry = ToolRegistry()

    def search(query, limit):
        searches.append(query)
        return [{"url": sources[query], "title": query, "snippet": fact}]

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append((invocation.invocation_id, urls))
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "page_url": url, "read_kind": "text"} for url in urls],
            "documents": [{"url": url, "text": fact} for url in urls],
        })

    monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **kwargs: {"web_searcher": search})
    register_search_plugin(registry, web_searcher=search)
    registry.register(ToolSpec("browser_read_pages", "Public page fixture", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), read)

    class Model:
        def __init__(self, queries, planned, related, early_replies, scope_only, policy):
            self.queries, self.planned, self.related = queries, planned, related
            self.early_replies = early_replies
            self.scope_only = scope_only
            self.policy = policy
            self.steps = 0
            self.scope_preflights = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                self.scope_preflights += 1
                # Historical bug: the classifier settled on retained evidence with
                # no fresh tools before seeing whether the parent covered this ask.
                return text('{"evidence_policy":"retained","web_action":"none","confidence":1}')
            self.steps += 1
            if self.scope_only:
                if self.steps == 1:
                    return call("request_tool_scope", {
                        "capabilities": ["web"], "tool_names": ["web_search", "browser_read_pages"],
                    })
                if self.scope_only == 2 and self.steps == 3:
                    return call("browser_read_pages", {"pages": [{"url": old_url, "read_kind": "text"}]})
            step = self.steps - bool(self.scope_only) - int(self.scope_only == 2 and self.steps > 3)
            if step <= self.early_replies:
                assert not kwargs.get("text_delta_callback")
                if self.scope_only and step == 2:
                    return text("展覧会の候補があります。")
                return text(f"展覧会の候補 {unverified_url}")
            step -= self.early_replies
            if step == 1:
                if self.related:
                    assert old_url in str(kwargs["messages"])
                    assert "observation policy is undecided" in str(kwargs["messages"])
                    if self.policy == "retained":
                        assert previous_action in str(kwargs["messages"])
                    assert historical_body[:64] not in str(kwargs["messages"]), [
                        (message["role"], block.get("text", "")[:170])
                        for message in kwargs["messages"] for block in message["content"]
                        if historical_body[:64] in block.get("text", "")
                    ]
                if self.policy in scope_recovery_cases:
                    return call("request_tool_scope", {"capabilities": [], "evidence_policy": "retained",
                        "required_outcomes": [{"id": "open_sources", "kind": "source_link",
                                               "description": "新しい候補の出典"},
                            {"id": "old_status", "kind": "fact", "description": "前の展示の状況"}]})
                if self.policy == "retained":
                    capabilities = ["web"] if self.queries else []
                    return call("request_tool_scope", {
                        "capabilities": capabilities, "evidence_policy": "retained",
                        **({"required_outcomes": [{"id": "old-exhibition", "kind": "fact",
                            "description": "前に観測した展覧会の結果"}]} if not capabilities else {}),
                    })
                return call("request_tool_scope", {
                    "capabilities": ["web"], "tool_names": ["web_search", "browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "research_effort": "standard",
                    **({"initial_public_search": self.queries} if self.planned else {}),
                    **({"evidence_policy": "mixed"} if self.policy == "mixed" else {}),
                    "required_outcomes": [{"id": "open_sources", "kind": "source_link",
                                           "description": "Opened source for each current option"}],
                })
            if self.policy == 'retained-direct' and step == 2:
                assert 'request_tool_scope' in {tool['name'] for tool in kwargs['tools']}
                evidence = next(json.loads(block['text'].splitlines()[-2])
                                for message in kwargs['messages'] for block in message['content']
                                if 'request_continuation_tool_evidence' in block.get('text', ''))
                self.parent_receipt = next(row['invocation_id'] for row in evidence['records']
                                           if row['tool_name'] == 'browser_read_pages')
                return call('request_tool_scope', {'initial_public_search': self.queries})
            if self.policy in scope_recovery_cases - {'retained-direct'} and step <= 3:
                if step == 3:
                    tools = {tool['name'] for tool in kwargs['tools']}
                    expected = {'present_research_answer'} if self.policy == 'retained-unrelated' else {
                        'request_tool_scope', 'present_research_answer'}
                    assert tools == expected, tools
                    if self.policy == 'retained-miss':
                        return call('request_tool_scope', {'initial_public_search': self.queries})
                    if self.policy == 'retained-malformed':
                        return call('request_tool_scope', {'initial_public_search': [self.queries[0], self.queries[0] + ' ']})
                    return text('確認できませんでした。')
                evidence = next(json.loads(block['text'].splitlines()[-2])
                                for message in kwargs['messages'] for block in message['content']
                                if 'request_continuation_tool_evidence' in block.get('text', ''))
                receipt = next(row for row in evidence['records'] if row['tool_name'] == 'browser_read_pages')
                failed_pointer = '/documents/0/missing' if self.policy == 'retained-unrelated' else '/documents/0/url'
                failed_url = old_url if self.policy == 'retained-unrelated' else unverified_url
                return call('present_research_answer', {'answer': f'新しい候補 {unverified_url}',
                    'outcome_updates': [{'id': 'open_sources', 'status': 'verified', 'evidence': [{
                        'invocation_id': receipt['invocation_id'], 'json_pointer': failed_pointer,
                        'value': failed_url}]}, {'id': 'old_status', 'status': 'verified', 'evidence': [{
                        'invocation_id': receipt['invocation_id'], 'json_pointer': '/documents/0/text',
                        'value': '前の展覧会は終了しました。', 'text_match': 'unique_substring'}]}]})
            if self.policy == "retained":
                assert historical_body[:64] in str(kwargs["messages"])
                if not self.queries:
                    assert 'present_research_answer' in {tool['name'] for tool in kwargs['tools']}
                    evidence = next(json.loads(block['text'].splitlines()[-2])
                                    for message in kwargs['messages'] for block in message['content']
                                    if 'request_continuation_tool_evidence' in block.get('text', ''))
                    receipt = next(row for row in evidence['records'] if row['tool_name'] == 'browser_read_pages')
                    return call('present_research_answer', {'answer': f'前の展覧会は終了しました。 {old_url}',
                        'outcome_updates': [{'id': 'old-exhibition', 'status': 'verified', 'evidence': [{
                            'invocation_id': receipt['invocation_id'], 'json_pointer': '/documents/0/text',
                            'value': '前の展覧会は終了しました。', 'text_match': 'unique_substring',
                        }]}]})
                return text(f"前の展覧会は終了しました。 {old_url}")
            if step == 2 and not self.planned:
                time.sleep(.25)
                return call("web_search", {"queries": self.queries, "independent_queries": True})
            urls = [sources[query] for query in self.queries]
            if not reads:
                assert set(searches) == set(self.queries)
                if self.related:
                    assert (historical_body[:64] in str(kwargs["messages"])) == (
                        self.policy in {"mixed", "retained-miss", "retained-direct"})
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"} for url in urls]})
            identity, _ = reads[-1]
            retained = [{'id': 'old_status', 'status': 'verified', 'evidence': [{
                'invocation_id': self.parent_receipt, 'json_pointer': '/documents/0/text',
                'value': '前の展覧会は終了しました。', 'text_match': 'unique_substring',
            }]}] if self.policy == 'retained-direct' else []
            return call("present_research_answer", {
                "answer": ('前の展覧会は終了しました。\n' if retained else '') + fact + "\n" + "\n".join(urls),
                "outcome_updates": [{"id": "open_sources", "status": "verified", "evidence": [
                    {"invocation_id": identity, "json_pointer": f"/documents/{index}/url", "value": url}
                    for index, url in enumerate(urls)
                ]}, *retained],
            })

    elapsed = {}
    for index, (prompt, queries, planned, related, early_replies, scope_only, policy) in enumerate((
        ("ほかにどんな展示がありますか？", list(sources), False, False, 0, False, "fresh"),
        ("現在の展示の候補を探してください。", list(sources), True, False, 0, False, "fresh"),
        ("ابحث عن معرض آخر مشابه", [next(iter(sources))], True, True, 0, False, "mixed"),
        ("ماذا تقترح أيضًا؟", [next(iter(sources))], True, True, 1, False, "mixed"),
        ("ほかにはどこがおすすめですか？", [next(iter(sources))], True, True, 2, False, "mixed"),
        ("هل هناك معارض أخرى؟", [next(iter(sources))], True, True, 2, 1, "mixed"),
        ("اعثر على اقتراح آخر", [next(iter(sources))], True, True, 2, 2, "mixed"),
        ("今の展示を新しく調べてください。", [next(iter(sources))], True, True, 0, False, "fresh"),
        ("その前の確認結果をもう一度教えて。", [], False, True, 0, False, "retained"),
        ("ذكّرني بنتيجة المعرض السابق.", [old_url], False, True, 0, False, "retained"),
        ("別の候補の出典も教えてください。", [next(iter(sources))], True, True, 0, False, "retained-miss"),
        ("この記録の範囲で候補の出典はありますか？", [next(iter(sources))], True, True, 0, False, "retained-refused"),
        ("¿Cuáles son las fuentes de las demás opciones?", [next(iter(sources))], True, True, 0, False, "retained-direct"),
        ("前に示した出典を教えてください。", [next(iter(sources))], True, True, 0, False, "retained-unrelated"),
        ("¿Puedes buscar otra fuente?", [next(iter(sources))], True, True, 0, False, "retained-malformed"),
        ("¿Qué fuentes respaldan las otras opciones?", [next(iter(sources))], True, True, 0, False, "retained-limited"),
    )):
        searches.clear()
        reads.clear()
        conversation = f"web:planned-public-search:{index}"
        model = Model(queries, planned, related, early_replies, scope_only, policy)
        runtime.model_client = model
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            body = {"text": prompt, "conversation_id": conversation}
            if related:
                parent = runtime.process_conversation_message(conversation_id=conversation, chat_id=conversation,
                    user_message="この展示はいつまで？", turn_id="research-parent").turn
                runtime.store.add_conversation_event({
                    "event_type": "conversation.chat_turn", "conversation_id": conversation,
                    "workspace_id": workspace_id_for_principal(conversation), "turn_id": parent.turn_id,
                    "created_at": datetime.now(UTC).isoformat(), "user_message": parent.user_message,
                    "assistant_reply": "前の展覧会は終了しました。", "response_fulfilled": True,
                    "tool_results": [{"invocation_id": "parent-read", "tool_name": "browser_read_pages",
                        "status": "completed", "output": {"result_kind": "browser_page_collection",
                            "pages": [{"status": "completed", "read_kind": "text", "page_url": old_url}],
                            "documents": [{"url": old_url, "text": historical_body}]}},
                    *([{"invocation_id": "parent-action", "tool_name": "browser_click_element",
                        "status": "completed", "output": {"action_receipt": {"id": previous_action}}}]
                      if policy == "retained" else [])],
                })
                # The shared ingress already validated the identity of this linked goal.
                from nullion.conversation_runtime import ConversationTurnDisposition
                from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy
                from nullion import chat_operator
                decision = TurnDispatchDecision(TurnDispatchPolicy.WAIT_FOR_ACTIVE, (parent.turn_id,),
                    ConversationTurnDisposition.BACKGROUND_FOLLOW_UP, "model_structured_background_follow_up")
                original = chat_operator._render_chat_turn
                with monkeypatch.context() as patch:
                    if policy == 'retained-limited':
                        patch.setenv('NULLION_RESEARCH_TOOL_CALLS', '1')
                    def dispatch(*args, **kwargs):
                        return original(*args, **{**kwargs, "turn_dispatch_decision": decision})
                    patch.setattr(chat_operator, "_render_chat_turn", dispatch)
                    started = time.monotonic()
                    response = client.post("/api/chat", json=body)
            else:
                started = time.monotonic()
                response = client.post("/api/chat", json=body)
            elapsed[index] = time.monotonic() - started
        assert response.status_code == 200, response.text
        turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
        assert unverified_url not in response.json()["text"]
        if policy in {'retained-refused', 'retained-unrelated', 'retained-malformed', 'retained-limited'}:
            expected_steps = 2 if policy in {'retained-limited', 'retained-unrelated'} else 3
            assert turn['response_fulfilled'] is False and model.steps == expected_steps and not searches and not reads, policy
            assert [row['output'].get('evidence_policy') for row in turn['tool_results']
                    if row['tool_name'] == 'request_tool_scope'] == ['retained']
            assert '前の展覧会は終了しました。' in response.json()['text']
            continue
        if early_replies == 2:
            assert turn["response_fulfilled"] is False
            assert not searches and model.steps == 2 + scope_only
            expected_tools = [("request_tool_scope", "completed")] if scope_only else []
            if scope_only == 2:
                assert [urls for _, urls in reads] == [[old_url]]
                expected_tools.append(("browser_read_pages", "completed"))
            else:
                assert not reads
            assert [(row["tool_name"], row["status"]) for row in turn["tool_results"]] == expected_tools
            continue
        if turn["response_fulfilled"] is not True:
            pytest.fail(json.dumps({
                "case": index, "steps": model.steps, "scope_preflights": model.scope_preflights,
                "searches": searches, "reads": reads, "reply": response.json()["text"],
                "tools": [(row["tool_name"], row["status"], row.get("error"), (row.get("output") or {}).get("reason"))
                          for row in turn["tool_results"]],
            }, ensure_ascii=False))
        if policy == "retained":
            assert model.scope_preflights == 0 and model.steps == 2
            assert not searches and not reads and old_url in response.json()["text"]
            continue
        assert len(reads) == 1 and set(searches) == set(queries), (reads, searches)
        assert all(sources[query] in response.json()["text"] for query in queries)
        assert model.steps == (5 if policy == 'retained-miss' else 4 if policy == 'retained-direct' or not planned else 3) + early_replies
        if policy in {'retained-miss', 'retained-direct'}:
            assert [row['output'].get('evidence_policy') for row in turn['tool_results']
                    if row['tool_name'] == 'request_tool_scope'] == ['retained', 'mixed']
        if policy == 'retained-direct':
            assert '前の展覧会は終了しました。' in response.json()['text']
        if related:
            assert model.scope_preflights == 0
            assert [row["invocation_id"] for row in turn["tool_results"]
                    if row["tool_name"] == "browser_read_pages"
                    and not (row.get("response_requirements") or {}).get("_retained_observation")] == [reads[0][0]]
        record_property(f"scoped_search_latency_seconds_{index}", elapsed[index])
    assert elapsed[0] - elapsed[1] > .15, elapsed


@pytest.mark.parametrize("structured_publication", [True, False])
def test_focused_assessment_preserves_material_evidence_and_plain_turns(
        tmp_path, monkeypatch, record_property, structured_publication):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    for key in ('NULLION_RESEARCH_TOOL_CALLS', 'NULLION_RESEARCH_MODEL_CALLS'):
        monkeypatch.delenv(key, raising=False)
    product = 'https://vendor.test/unit'
    terms = 'https://vendor.test/terms'
    corroboration = 'https://independent.test/unboxing'
    evidence = {product: 'A preorder requires a refundable ¥200 deposit.', terms: 'The reservation deposit is refundable.',
        corroboration: 'An independent reviewer received a unit. Reliability testing has not started.'}
    extra = [f'https://optional.test/background/{n}' for n in range(10)]
    reads = []
    registry = ToolRegistry()

    def read(invocation):
        urls = [row['url'] for row in invocation.arguments['pages']]
        reads.append((invocation.invocation_id, urls))
        if any(url in extra for url in urls):
            time.sleep(.6)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': len(urls), 'requested_pages': len(urls),
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in urls],
            'documents': [{'url': url, 'text': evidence.get(url, 'Generic background.')} for url in urls],
        })

    registry.register(ToolSpec('browser_read_pages', 'Fixture public reader', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def __init__(self, *, plain):
            self.plain = plain

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            if self.plain:
                self.steps += 1
                return text('READY37')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'research_effort': 'focused',
                    'research_questions': ['予約条件', '独立した裏付け'],
                    **({'required_outcomes': [{'id': 'terms', 'description': '予約条件'},
                                              {'id': 'review', 'description': '独立した裏付け'}]}
                       if structured_publication else {})})
            if self.steps in (2, 3):
                urls = list(evidence) if self.steps == 2 else extra
                return call('browser_read_pages', {'pages': [{'url': u} for u in urls], 'independent_pages': True})
            assert self.steps == 4
            assert 'browser_read_pages' not in {tool['name'] for tool in kwargs.get('tools', ())}
            if not structured_publication:
                final_prompt = kwargs['messages'][-1]['content'][-1]['text']
                assert 'Already captured from the requested source' in final_prompt
                assert evidence[product] in final_prompt and product in final_prompt
                assert terms not in final_prompt and corroboration not in final_prompt
                return text(f'Deposit: refundable ¥200. Reliability remains unverified. {product} {terms} {corroboration}')
            return call('present_research_answer', {
                'answer': f'The product has an independently observed unit. The deposit is refundable. '
                          f'Reliability remains unverified. {terms} {corroboration}',
                'outcome_updates': [
                    {'id': outcome, 'status': 'verified', 'evidence': [{
                        'invocation_id': reads[-1][0], 'json_pointer': f'/documents/{index}/text',
                        'value': evidence[url]}]}
                    for outcome, index, url in (('terms', 1, terms), ('review', 2, corroboration))],
            })

    timings = {'research': [], 'plain': []}
    for index, (prompt, plain) in enumerate((
            (f'¿Es de fiar este producto? {product}', False),
            ('READY37を返して。', True),
            (f'この製品は信頼できる？ {product}', False),
            ('Responde READY37.', True))):
        model = Model(plain=plain)
        runtime.model_client = model
        conversation = f'web:focused-public:{index}'
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            started = time.monotonic()
            result = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
            timings['plain' if plain else 'research'].append(time.monotonic() - started)
            assert result.status_code == 200
            body = result.json()
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        assert turn['response_fulfilled'] is True and not body.get('approval_id'), body
        if plain:
            assert body['text'] == 'READY37' and not turn['tool_results'] and model.steps == 1
            continue
        assert 'refundable' in body['text'] and 'Reliability remains unverified' in body['text']
        assert terms in body['text'] and corroboration in body['text']
        if not structured_publication:
            assert '¥200' in body['text'] and product in body['text']
        actual = [r for r in turn['tool_results'] if r['tool_name'] == 'browser_read_pages']
        assert len(actual) == 2 and actual[0]['output']['completed_pages'] == 3
        assert actual[1]['output']['executed'] is False
        assert actual[1]['output']['reason'] == 'research_budget_exhausted'
    assert [urls for _, urls in reads] == [list(evidence)] * 2
    record_property('elapsed_seconds', timings)
    assert statistics.mean(timings['plain']) < 1 and max(timings['research']) < 2, timings


def test_focused_cutoff_keeps_native_producer_for_pending_artifact(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass,
                               ToolSpec, _build_file_write_handler)
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    for key in ('NULLION_RESEARCH_TOOL_CALLS', 'NULLION_RESEARCH_MODEL_CALLS'):
        monkeypatch.delenv(key, raising=False)
    conversation = 'web:focused-report'
    path = artifact_root_for_principal(conversation) / 'report.html'
    path.parent.mkdir(parents=True, exist_ok=True)
    source = 'https://vendor.test/safety'
    fact = 'The product was inspected on 2028-04-09.'
    markup = (f'<!doctype html><html><head><title>Informe</title></head><body>'
              f'<p>{fact}</p><a href="{source}">Fuente</a></body></html>')
    reads, writes = [], []

    def read(invocation):
        reads.append(invocation.arguments['pages'])
        assert reads[-1] == [{'url': source}]
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': 1, 'requested_pages': 1,
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': source}],
            'documents': [{'url': source, 'text': fact, 'document_title': 'Inspection record'}],
        })

    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('browser_read_pages', 'Fixture public reader', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)
    write_file = _build_file_write_handler(tmp_path, allowed_roots=(tmp_path,))

    def write(invocation):
        result = write_file(invocation)
        writes.append(result)
        return result

    registry.register(ToolSpec('file_write', 'Save verified report', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, capability_tags=('local_files',)), write)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            tools = {tool['name'] for tool in kwargs.get('tools', ())}
            if 'select_attachment_format' in tools:
                return call('select_attachment_format', {'extension': None, 'confidence': 1})
            if 'select_artifact_delivery' in tools:
                return call('select_artifact_delivery', {'status': 'selected', 'selected_ids': ['a0']})
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['browser_read_pages', 'file_write'],
                    'required_tool_names': ['browser_read_pages'],
                    'research_effort': 'focused', 'research_questions': ['Fecha verificada'],
                    'required_outcomes': [{'id': 'report', 'kind': 'artifact', 'description': 'Informe adjunto'}]})
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [{'url': source}]})
            if self.steps == 3:
                return call('browser_read_pages', {'pages': [
                    {'url': f'https://optional.test/{i}'} for i in range(12)], 'independent_pages': True})
            if self.steps == 4:
                assert 'file_write' in tools and 'browser_read_pages' not in tools
                return call('file_write', {'path': str(path), 'content': markup})
            if self.steps == 5:
                saved, = writes
                reply = call('request_tool_scope', {'capabilities': [], 'outcome_updates': [{
                    'id': 'report', 'status': 'verified', 'evidence': [{
                        'invocation_id': saved.invocation_id, 'json_pointer': '/artifact_path',
                        'value': saved.output['artifact_path']}]}]})
                reply['content'][0]['id'] = 'report-outcome-binding'
                return reply
            return text(f'Informe adjunto.\nMEDIA:{path}')

    model = Model()
    runtime.model_client = model
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={
            'text': f'Comprueba el registro {source} y adjunta el informe.', 'conversation_id': conversation})
        assert response.status_code == 200, response.text
        body = response.json()
        artifact, = body['artifacts']
        downloaded = client.get(artifact['url'])
        assert downloaded.status_code == 200 and downloaded.content == path.read_bytes()
        assert fact in downloaded.text and f'href="{source}"' in downloaded.text
    assert len(reads) == 1 and not body.get('approval_id')
    turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    assert turn['response_fulfilled'] is True, turn
    assert any(row['tool_name'] == 'browser_read_pages'
               and row['output'].get('reason') == 'research_budget_exhausted' for row in turn['tool_results'])
    assert [row['status'] for row in turn['tool_results'] if row['tool_name'] == 'file_write'] == ['completed']


def test_linked_listing_roundup_finishes_without_citation_repair(tmp_path, monkeypatch, record_property):
    import json
    import sqlite3
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    source = 'https://bulletin.test/'
    destinations = [source + 'bridge', source + 'library']
    titles = ['El puente reabre el viernes', '図書館が開館時間を延長']
    listing = '\n'.join(titles)
    reads = []

    def read(invocation):
        page, = invocation.arguments['pages']
        assert page['url'] == source and page['read_kind'] in {'text', 'items'}
        reads.append(invocation.invocation_id)
        records = ([{'url': url, 'title': title, 'source_page_url': source}
                    for url, title in zip(destinations, titles)] if page['read_kind'] == 'items' else [])
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': 1, 'requested_pages': 1,
            'pages': [{'status': 'completed', 'read_kind': page['read_kind'], 'page_url': source}],
            **({'items': records} if records else {'documents': [{'url': source, 'text': listing,
                            'links': [{'url': url, 'text': label} for url, label in zip(destinations, titles)]}]}),
        })

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read bulletin fixture', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def __init__(self, *, mode):
            self.mode = mode

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'research_effort': 'focused', 'required_outcomes': [
                        {'id': 'titles', 'kind': 'fact', 'description': '掲載項目'},
                        {'id': 'destinations', 'kind': 'listed_link', 'description': 'Enlaces de las noticias'},
                    ]})
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [{'url': source,
                    'read_kind': 'items' if self.mode == 'items-implicit' else 'text'}]})
            answer = f'{titles[0]} — {destinations[0]}\n{titles[1]}'
            if self.mode in {'implicit', 'scope-update', 'items-implicit'}:
                answer += f' — [Texto original]({destinations[1]})'
            if self.steps == 3:
                facts = ([(f'/items/{i}/title', title) for i, title in enumerate(titles)]
                         if self.mode == 'items-implicit' else [('/documents/0/text', listing)])
                updates = [{'id': 'titles', 'status': 'verified', 'evidence': [
                    {'invocation_id': reads[-1], 'json_pointer': pointer, 'value': value}
                    for pointer, value in facts]}]
                if self.mode not in {'implicit', 'items-implicit'}:
                    updates.append({'id': 'destinations', 'status': 'verified', 'evidence': [
                        {'invocation_id': reads[-1],
                         'json_pointer': f'/documents/0/links/{1 - i if self.mode == "stale" else i}/url',
                         'value': url} for i, url in enumerate(destinations)]})
                if self.mode == 'scope-update':
                    update = call('request_tool_scope', {'capabilities': [], 'outcome_updates': updates})
                    update['content'][0]['id'] = 'bind-listing-evidence'
                    return update
                return call('present_research_answer', {'answer': answer, 'outcome_updates': updates})
            if self.steps == 4 and self.mode == 'scope-update':
                return text(answer)
            # Represent a slow model repair round if the runtime asks for one.
            time.sleep(1.6)
            return text('UNNECESSARY_CITATION_REPAIR')

    elapsed = []
    examples = (
        ('exact', f'Dame los titulares con sus enlaces de {source}'),
        ('stale', f'{source} の最新の見出しをリンク付きで教えて'),
        ('implicit', f'Donne les titres et les liens de {source}'),
        ('scope-update', f'{source}의 최신 제목과 링크를 알려 줘.'),
        ('items-implicit', f'Berätta vilka rubriker som visas på {source} och länka till dem.'),
    )
    for index, (mode, prompt) in enumerate(examples):
        model = Model(mode=mode)
        runtime.model_client = model
        conversation = f'web:listed-link:{index}'
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            started = time.monotonic()
            response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
            elapsed.append(time.monotonic() - started)
            assert response.status_code == 200
            body = response.json()
        turns = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        assert model.steps == (4 if mode == 'scope-update' else 3), (mode, body)
        assert 'UNNECESSARY_CITATION_REPAIR' not in body['text'], body
        assert turns[-1]['response_fulfilled'] is True
        assert not body.get('approval_id') and not body.get('artifacts')
        assert all(title in body['text'] for title in titles)
        assert 'Opened source' not in body['text']
        assert all(body['text'].count(f'[Link from the listing]({url}) (destination unchecked)') == 1
                   for url in destinations)
        expected_tools = ['request_tool_scope', 'browser_read_pages']
        if mode == 'scope-update':
            expected_tools.append('request_tool_scope')
        assert [row['tool_name'] for row in turns[-1]['tool_results']] == expected_tools
        runtime.checkpoint(force=True)
        with sqlite3.connect(runtime.checkpoint_path) as db:
            payload, = db.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id = ?',
                                  (conversation,)).fetchone()
        links = json.loads(payload)['outcomes']['destinations']
        assert links['kind'] == 'listed_link' and links['status'] == 'verified'
        assert [(ref['invocation_id'], ref['json_pointer'], ref['value']) for ref in links['evidence']] == [
            (reads[-1], f'/items/{i}/url' if mode == 'items-implicit' else f'/documents/0/links/{i}/url', url)
            for i, url in enumerate(destinations)]
    assert len(reads) == len(examples)
    record_property('listed_roundup_elapsed_seconds', elapsed)
    assert statistics.mean(elapsed) < 1.0 and max(elapsed) < 1.6, elapsed


@pytest.mark.parametrize(('execution_layer', 'effort', 'question', 'second_read'), [
    ('off', 'standard', '¿Qué está confirmado sobre este producto?', None),
    ('on', 'standard', 'この製品について確認できたことは？', None),
    ('off', 'focused', 'Wat is er bevestigd over dit product?', None),
    ('on', 'extended', 'Que sait-on de ce produit après une enquête approfondie ?', None),
    ('on', 'standard', 'Vilka uppgifter kan styrkas om den här produkten?', 'discovered'),
    ('on', 'standard', 'Vergelijk de twee geraadpleegde pagina’s.', 'complete-batch'),
    ('on', 'standard', '請查閱這兩份紀錄，說明各自證實了什麼。', 'explicit'),
    ('on', 'standard', 'Geef de officiële bron voor dit keuringsrapport.', 'official-destination'),
    ('on', 'standard', 'Comienza en la ficha y busca el certificado oficial.', 'seeded-destination'),
    ('on', 'standard', 'Läs sammanfattningen och verifiera det officiella certifikatet.', 'partial-destination'),
    ('off', 'standard', '以前の記録と、新しく確認した記録を使って結果を教えて。', 'retained'),
    ('off', 'standard', 'この調査記録で確認できた内容は？', 'scope-between-inspections'),
    ('off', 'standard', 'هل تثبت السجلات نتيجة الاختبار؟', 'pending-fact-after-inspections'),
    ('off', 'standard', 'Vad visar mätprotokollet?', 'alternating-inspections'),
    ('on', 'standard', '¿El registro confirma el certificado independiente?', 'alternating-inspections-with-destination'),
    ('off', 'standard', 'この資料が確認した内容を教えてください。', 'productive-inspections-across-scope'),
    ('off', 'standard', 'هل توجد شهادة مستقلة؟', 'new-reader-after-inspections'),
    ('off', 'standard', '公式資料のリンクは？', 'new-reader-for-source-link'),
    ('on', 'standard', 'Qu’est-ce que le rapport de mesure établit ?', 'fresh-inspection-consumed'),
    ('on', 'standard', 'Vad fastställer mätprotokollet?', 'fresh-inspection-expanded'),
    ('on', 'standard', '¿Qué establecen los dos tramos del informe?', 'fresh-inspection-with-linked-context'),
    ('off', 'standard', '追加の検査証明書は確認できますか？', 'outcome-update-keeps-reader'),
], ids=['standard-direct', 'standard-code-mode', 'focused-direct', 'extended-code-mode',
        'fresh-read-reset', 'compact-after-complete-batch', 'explicit-second-target', 'official-destination-still-open',
        'explicit-seed-is-not-destination', 'failed-batch-child-keeps-recovery', 'quoted-mixed-retained',
        'scope-between-inspections', 'pending-fact-after-inspections', 'alternating-inspections',
        'alternating-inspections-with-destination', 'productive-inspections-across-scope',
        'new-reader-after-inspections', 'new-reader-for-source-link', 'fresh-inspection-consumed',
        'fresh-inspection-expanded', 'fresh-inspection-with-linked-context', 'outcome-update-keeps-reader'])
def test_retained_inspection_yields_to_protected_public_answer(
        tmp_path, monkeypatch, record_property, execution_layer, effort, question, second_read):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator, TurnContinuationEvidence
    from nullion.chat_operator import _RevisionContinuationRegistry
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', execution_layer)
    for setting in ('NULLION_RESEARCH_TOOL_CALLS', 'NULLION_RESEARCH_MODEL_CALLS'):
        monkeypatch.delenv(setting, raising=False)
    source = 'https://vendor.test/inspection'
    additional = 'https://laboratory.test/certification'
    claim = 'The product passed the independent electrical inspection.'
    certificate = 'Independent certificate on file.'
    linked_inspections = second_read == 'fresh-inspection-with-linked-context'
    document = claim + '\n' + '\n'.join(
        f'Inspection record {row:03d} describes historical testing and measurement conditions.'
        for row in range(440 if linked_inspections else 400)
    )
    expanded_packet = second_read == 'fresh-inspection-expanded' or linked_inspections
    consumes_fresh_inspection = second_read == 'fresh-inspection-consumed' or expanded_packet
    requested_offset = 7200
    requested_length = 12_000 if linked_inspections else (9000 if expanded_packet else 1500)
    requested_offsets = (requested_offset, 20_000) if linked_inspections else (requested_offset,)
    observed_line = document[requested_offset:requested_offset + requested_length].splitlines()[1]
    last_line = document[requested_offsets[-1]:requested_offsets[-1] + requested_length].splitlines()[1]
    reads = []
    alternating = second_read in {'alternating-inspections', 'alternating-inspections-with-destination'}
    outcome_bookkeeping = second_read == 'outcome-update-keeps-reader'
    pending_fact_read = outcome_bookkeeping or second_read in {
        'pending-fact-after-inspections', 'alternating-inspections-with-destination'}

    def page_capture(urls):
        return {
            'result_kind': 'browser_page_collection',
            'completed_pages': len(urls), 'requested_pages': len(urls),
            'items': [],
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in urls],
            'documents': [{'url': url, 'text': document, 'document_title': claim,
                           **({'atomic_text_capture': True, 'text_length': len(document), 'truncated': False,
                               'observed_text': document[:1200]} if consumes_fresh_inspection else {}),
                           'links': [{'url': additional, 'text': 'Independent certificate', 'heading_link': True}]
                                    if second_read in {'seeded-destination', 'alternating-inspections-with-destination'} else [],
                           'link_coverage': {'scope_found': True}} if url == source
                          else {'url': url, 'text': certificate} for url in urls],
        }

    def read(invocation):
        urls = [page['url'] for page in invocation.arguments['pages']]
        reads.append((invocation.invocation_id, urls))
        if second_read == 'partial-destination' and source in urls:
            output = page_capture([source])
            output['requested_pages'] = 2
            output['pages'].append({'status': 'failed', 'read_kind': 'text', 'requested_url': additional,
                                    'error': 'Fixture connection interrupted'})
        else:
            output = page_capture(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', output)

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Fixture public reader', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)
    source_only = second_read == 'new-reader-for-source-link'
    extra_reader = source_only or second_read == 'new-reader-after-inspections'
    fetches = []
    navigations = []
    if extra_reader:
        def navigate(invocation):
            navigations.append(invocation.arguments['url'])
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                              {'result_kind': 'browser_navigation', 'page_url': navigations[-1]})

        def fetch(invocation):
            assert navigations == [additional]
            assert invocation.arguments == {'selector': 'main'}
            fetches.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                              {'result_kind': 'browser_rendered_text', 'page_url': navigations[-1], 'text': certificate})

        registry.register(ToolSpec('browser_navigate', 'Fixture navigation', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={
                'type': 'object', 'properties': {'url': {'type': 'string'}}, 'required': ['url'],
                'additionalProperties': False,
            }), navigate)
        registry.register(ToolSpec('browser_extract_text', 'Fixture alternate reader', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={
                'type': 'object', 'properties': {'selector': {'type': 'string'}}, 'additionalProperties': False,
            }), fetch)
    inspection_tool = 'inspect_retained_evidence'
    final_tool = 'present_research_answer'
    prior_url = 'https://vendor.test/archived-inspection'
    earlier = page_capture([source])
    earlier['pages'][0]['page_url'] = earlier['documents'][0]['url'] = prior_url
    retained = ToolResult('parent-native-read', 'browser_read_pages', 'completed', earlier, response_requirements={
        '_retained_observation': {'parent_turn_id': 'quoted-parent-turn', 'observed_at': '2026-01-01T00:00:00Z',
                                  'original_invocation_id': 'parent-native-read'}})
    expected_inspections = 0 if second_read == 'complete-batch' else (3 if second_read == 'discovered' or effort == 'extended' else 2)
    repeated_fixture = second_read == 'scope-between-inspections' or pending_fact_read or alternating
    protected_expected = effort != 'extended' and not extra_reader and not repeated_fixture and second_read not in {
        'explicit', 'retained', 'official-destination', 'seeded-destination', 'partial-destination',
        'complete-batch',
    }
    plan = [('read', source), ('inspect', 0)] if expected_inspections else [('read', source)]
    if second_read == 'discovered':
        plan.append(('read', additional))
    plan.extend(('inspect', 240 * index) for index in range(1, expected_inspections))
    if second_read in {'explicit', 'official-destination', 'seeded-destination', 'partial-destination'}:
        plan.append(('read', additional))
    prompt = f'{question} {source}'
    if second_read == 'explicit':
        prompt += f' {additional}'
    if second_read == 'official-destination':
        prompt = question
    if extra_reader or second_read == 'productive-inspections-across-scope':
        plan = [('read', source), ('inspect', 0), ('scope', None), ('inspect', 240)]
        if extra_reader:
            plan.extend([('navigate', additional), ('fetch', None)])
    if second_read == 'retained':
        prompt = question
        plan = [('inspect', 0), ('inspect', 240), ('read', source)]
    if repeated_fixture:
        next_offset = 240 if alternating else 0
        plan = [('read', source), ('inspect', 0), ('inspect', 0), ('scope', None), ('inspect', next_offset)]
        if alternating:
            plan.append(('inspect', next_offset))
        if pending_fact_read:
            plan.append(('read', additional))
    if consumes_fresh_inspection:
        plan[-1] = ('inspect', requested_offset)
    if outcome_bookkeeping:
        plan = [('read', source), ('update_outcome', None), ('read', additional)]

    class Orchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            if linked_inspections:
                kwargs['tool_flow_context'] = {**(kwargs.get('tool_flow_context') or {}),
                    'known_user_context': 'Contexto conservado del estudio. ' * 100,
                    'user_profile_context': 'Preferencias de presentación del informe. ' * 100}
            if second_read == 'retained':
                continuation = TurnContinuationEvidence(kwargs['conversation_id'], kwargs['principal_id'],
                    ('quoted-parent-turn',), (retained,), retained_read_context={
                        'evidence_policy': 'undecided', 'records': [{'invocation_id': retained.invocation_id}]})
                scope = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(
                    current_user_message=prompt, context_linked=True, retained_read_available=True))
                kwargs['tool_registry'] = _RevisionContinuationRegistry(scope, continuation)
            return super().run_turn(**kwargs)

    class Model:
        steps = 0
        final_tools = None
        handoff_error = None
        alternate_tools = None

        def _tool(self, name, arguments):
            reply = (call('code_mode', {'tool_names': [name], 'code': f'call_tool({name!r}, {arguments!r})'})
                     if execution_layer == 'on' else call(name, arguments))
            reply['content'][0]['id'] = f'research-step-{self.steps}'
            return reply

        def _inspection(self, offset, pointer='/documents/0/text'):
            offsets = requested_offsets if offset == requested_offset else (offset,)
            return self._tool(inspection_tool, {'requests': [{
                'invocation_id': retained.invocation_id if second_read == 'retained' else reads[0][0],
                'json_pointer': pointer,
                'offset': start, 'length': requested_length if offset == requested_offset else 150,
            } for start in offsets]})

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'research_effort': effort,
                    **({'evidence_policy': 'mixed'} if second_read == 'retained' else {}),
                    'required_outcomes': [
                        *([] if source_only else [
                            {'id': 'inspection', 'kind': 'fact', 'description': 'Independent inspection result'}]),
                        *([] if extra_reader and not source_only or pending_fact_read else [
                            {'id': 'report', 'kind': 'source_link', 'description': 'Opened inspection record'}]),
                        *([{'id': 'record', 'kind': 'fact', 'description': 'Measurement record detail'}]
                          if consumes_fresh_inspection else []),
                        *([{'id': 'comparison', 'kind': 'fact', 'description': 'Comparación de observaciones'}]
                          if linked_inspections else []),
                    ],
                })
            tools = {tool['name'] for tool in kwargs.get('tools', ())}
            plan_index = self.steps - 2
            if plan_index < len(plan):
                operation, value = plan[plan_index]
                if operation == 'update_outcome':
                    return call('request_tool_scope', {'capabilities': [], 'tool_names': [],
                        'required_outcomes': [{'id': 'inspection', 'kind': 'fact',
                                               'description': 'Independent inspection result'}],
                        'outcome_updates': [{'id': 'inspection', 'status': 'pending'}]})
                if operation == 'scope':
                    return call('request_tool_scope', {'capabilities': ['web'],
                        'tool_names': ['browser_read_pages', 'browser_navigate', 'browser_extract_text']
                        if extra_reader else ['browser_read_pages'],
                        'required_tool_names': ['browser_read_pages']})
                if operation == 'navigate':
                    self.alternate_tools = tools
                    if 'browser_navigate' not in tools or inspection_tool in tools:
                        return text('Alternate reader unavailable')
                    return self._tool('browser_navigate', {'url': value})
                if operation == 'fetch':
                    assert 'browser_extract_text' in tools
                    return self._tool('browser_extract_text', {'selector': 'main'})
                assert ('code_mode' if execution_layer == 'on' else
                        ('browser_read_pages' if operation == 'read' else inspection_tool)) in tools, tools
                if operation == 'read':
                    if pending_fact_read and not outcome_bookkeeping and value == additional:
                        assert inspection_tool not in tools and 'browser_read_pages' in tools
                    if second_read in {'official-destination', 'seeded-destination'} and value == additional:
                        assert final_tool in tools
                        assert 'code_mode' in tools and inspection_tool not in tools
                        assert 'Required source links remain open.' in str(kwargs['messages'])
                        assert 'Current outcomes and selected conversation context' in str(kwargs['messages'])
                        assert not any(block.get('type') == 'tool_result'
                                       for message in kwargs['messages'] for block in message['content'])
                    if second_read in {'partial-destination', 'complete-batch'}:
                        if value == source:
                            return self._tool('browser_read_pages', {'independent_pages': True,
                                'pages': [{'url': url, 'read_kind': 'text'} for url in (source, additional)]})
                        assert 'Fixture connection interrupted' in str(kwargs['messages'])
                        assert 'A source read failed' in str(kwargs['messages'])
                        assert 'Current outcomes and selected conversation context' not in str(kwargs['messages'])
                    return self._tool('browser_read_pages', {'pages': [{'url': value, 'read_kind': 'text'}]})
                if consumes_fresh_inspection and value == requested_offset:
                    packet = next(block['text'] for message in kwargs['messages'] for block in message['content']
                                  if block.get('text', '').startswith('Retained native document evidence'))
                    views = json.loads(packet.splitlines()[-2])
                    current = next(row for view in views for row in view.get('documents', ())
                                   if row['source_url'] == source)
                    captured = current['rendered_text']
                    assert captured['captured_chars'] == captured['total_chars'] == len(document)
                    assert captured['selector'] == 'body' and current['text_pointer'] != captured['json_pointer']
                    return self._inspection(value, captured['json_pointer'])
                return self._inspection(value)
            if second_read == 'complete-batch':
                assert 'Current outcomes and selected conversation context' in str(kwargs['messages'])
                assert not any(block.get('type') == 'tool_result'
                               for message in kwargs['messages'] for block in message['content'])
                assert 'code_mode' in tools and final_tool in tools
            if self.final_tools is None:
                self.final_tools = tools
                expect_fast_answer = protected_expected or second_read in {
                    'scope-between-inspections', 'alternating-inspections'}
                if expect_fast_answer and (inspection_tool in tools or 'code_mode' in tools):
                    time.sleep(1.6)
                    return self._inspection(240 * expected_inspections)
            answer = f'{claim}\n{source}'
            facts = [{'invocation_id': reads[0][0], 'json_pointer': '/documents/0/document_title', 'value': claim}]
            links = [{'invocation_id': reads[0][0], 'json_pointer': '/documents/0/url', 'value': source}]
            if pending_fact_read or second_read in {'explicit', 'official-destination', 'seeded-destination',
                                                    'partial-destination', 'complete-batch'}:
                answer += f'\n{certificate}\n{additional}'
                call_index, document_index = (0, 1) if second_read == 'complete-batch' else (1, 0)
                document_pointer = f'/documents/{document_index}'
                facts.append({'invocation_id': reads[call_index][0], 'json_pointer': document_pointer + '/text', 'value': certificate})
                links.append({'invocation_id': reads[call_index][0], 'json_pointer': document_pointer + '/url', 'value': additional})
            if extra_reader:
                facts.append({'invocation_id': fetches[0], 'json_pointer': '/text', 'value': certificate})
                answer += f'\n{certificate} {additional}'
                if source_only:
                    links = [{'invocation_id': fetches[0], 'json_pointer': '/page_url', 'value': additional}]
            result = {'answer': answer, 'outcome_updates': [
                *([] if source_only else [{'id': 'inspection', 'status': 'verified', 'evidence': facts}]),
                *([] if extra_reader and not source_only or pending_fact_read else [
                    {'id': 'report', 'status': 'verified', 'evidence': links}]),
            ]}
            if protected_expected:
                try:
                    messages = kwargs['messages']
                    if not linked_inspections:
                        assert len(json.dumps(messages, ensure_ascii=False)) < (23_000 if expanded_packet else 12_000)
                    assert not any(block.get('type') == 'tool_result' for message in messages for block in message['content'])
                    evidence = next(block['text'] for message in messages for block in message['content']
                                    if block.get('text', '').startswith('Retained native document evidence'))
                    views = json.loads(evidence.splitlines()[-2])
                    if consumes_fresh_inspection:
                        windows = [item for entry in views for item in entry.get('current_inspected_windows', [])]
                        assert [window['offset'] for window in windows] == list(requested_offsets)
                        assert all(window['content'] == document[start:start + requested_length]
                                   for window, start in zip(windows, requested_offsets, strict=True))
                        if linked_inspections:
                            context = next(block['text'] for message in messages for block in message['content']
                                           if 'Current outcomes and selected conversation context' in block.get('text', ''))
                            assert 32_000 < len(context) + len(evidence) < 44_000
                    spans = [span for entry in views for span in entry.get('inspected_evidence_blocks', [])]
                    assert any('Inspection record' in span.get('text', '') for span in spans), spans
                    native_document = next(row for entry in views for row in entry.get('documents', [])
                                           if row['source_url'] == source)
                    title_id = native_document['title_evidence_ref']
                    result['outcome_updates'][1]['evidence'] = [{'evidence_ref': native_document['opened_source_evidence_ref']}]
                    result['answer'] = 'Conclusión basada en el informe.'
                    result['source_groups'] = [{'subject': 'Inspección', 'fields': [
                        {'label': 'Resultado', 'evidence': {'evidence_ref': title_id}}]}]
                    if consumes_fresh_inspection:
                        proofs = [{'evidence_ref': window['evidence_blocks'][0]['evidence_ref'], 'quote': line}
                                  for window, line in zip(windows,
                                      (observed_line, last_line) if linked_inspections else (observed_line,), strict=True)]
                        del result['outcome_updates']
                        outcome_ids = ['inspection', 'record']
                        refs = [proof['evidence_ref'] for proof in proofs]
                        if linked_inspections:
                            outcome_ids.append('comparison')
                            refs = [block['evidence_ref'] for window, count in zip(windows, (5, 2), strict=True)
                                    for block in window['evidence_blocks'][:count]]
                        result['proofs'] = [
                            {'outcomes': outcome_ids, 'refs': refs},
                            {'outcomes': ['report'], 'refs': [native_document['opened_source_evidence_ref']]},
                        ]
                        result['source_groups'][0]['fields'].extend({'label': 'Registro', 'evidence': proof} for proof in proofs)
                except Exception as error:
                    self.handoff_error = error
            return call(final_tool, result)

    model = Model()
    runtime.model_client = model
    conversation = 'web:retained-public-research'
    with TestClient(create_app(runtime, Orchestrator(model_client=model), registry)) as client:
        start = time.monotonic()
        response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
        elapsed = time.monotonic() - start
    assert response.status_code == 200, response.text
    if model.handoff_error is not None:
        raise model.handoff_error
    body = response.json()
    turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    inspections = [row for row in turn['tool_results'] if row['tool_name'] == inspection_tool]
    expected_windows = [150] * expected_inspections
    if repeated_fixture:
        expected_windows = [150, 0, 150, 0] if alternating else [150, 0, 0]
    if outcome_bookkeeping:
        expected_windows = []
        assert any(row['tool_name'] == 'request_tool_scope' and row['output'].get('scope_changed') is False
                   for row in turn['tool_results'])
    if consumes_fresh_inspection:
        expected_windows[-1] = requested_length * len(requested_offsets)
        assert observed_line in body['text'] and last_line in body['text'], body
        publication_event, = [event for event in runtime.store.list_conversation_events(conversation)
                              if event['event_type'] == 'conversation.model_timing' and 'research_publication_chars' in event]
        publication = publication_event['research_publication_chars']
        assert publication['proofs'] > 0 and 'outcome_updates' not in publication
        assert bool(publication_event['compact_research_projection'].get('fresh_window_extra_chars')) == expanded_packet
        if linked_inspections:
            import sqlite3

            # The model boundary above checks the full windows. The durable
            # chat audit stores a preview for a receipt of this size.
            audit = inspections[-1]['output']
            assert audit['truncated'] is True and audit['original_chars'] >= expected_windows[-1]
            expected_windows[-1] = None
            runtime.checkpoint(force=True)
            with sqlite3.connect(runtime.checkpoint_path) as db:
                saved, = db.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id = ?',
                                   (conversation,)).fetchone()
            checkpoint = json.loads(saved)
            references = checkpoint['outcomes']['comparison']['evidence']
            assert len(references) == 7 and references == checkpoint['outcomes']['record']['evidence']
            assert all(checkpoint['outcome_evidence_pool'][index]['invocation_id'] == reads[0][0] for index in references)
    assert [(row['status'], row['output'].get('new_window_chars')) for row in inspections] == [
        ('completed', size) for size in expected_windows], (
            body, [(row['tool_name'], row['status'], row['output'].get('reason'),
                    row['output'].get('evidence_policy')) for row in turn['tool_results']])
    budget = next(event for event in runtime.store.list_conversation_events(conversation)
                  if event['event_type'] == 'conversation.research_budget')
    if extra_reader:
        assert fetches, (model.alternate_tools, [
            {key: row['output'].get(key) for key in ('selected_tool_names', 'available_tools', 'capabilities')}
            for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope'])
    assert model.steps == len(plan) + 2, (body, model.final_tools)
    assert claim in body['text'] and source in body['text'] and turn['response_fulfilled'] is True, (
        body, model.final_tools, reads, [(row['tool_name'], row['status'], row['output'].get('reason'))
                                      for row in turn['tool_results']])
    if second_read == 'complete-batch':
        assert [urls for _, urls in reads] == [[source, additional]]
    elif second_read == 'partial-destination':
        assert [urls for _, urls in reads] == [[source, additional], [additional]]
    elif pending_fact_read or second_read in {'discovered', 'explicit', 'official-destination', 'seeded-destination'}:
        assert [urls for _, urls in reads] == [[source], [additional]]
    else:
        assert [urls for _, urls in reads] == [[source]]
    if second_read in {'explicit', 'official-destination', 'seeded-destination', 'partial-destination'}:
        assert certificate in body['text'] and additional in body['text'], body
    if protected_expected:
        assert final_tool in model.final_tools
        assert not {inspection_tool, 'code_mode', 'browser_read_pages'} & model.final_tools
        assert budget['reason'] == 'retained_inspection_limit', budget
    elif second_read in {'scope-between-inspections', 'alternating-inspections'}:
        assert inspection_tool not in model.final_tools
    elif pending_fact_read:
        assert certificate in body['text'] and additional in body['text']
    elif extra_reader:
        assert len(fetches) == 1 and certificate in body['text']
    elif second_read == 'retained':
        assert 'browser_read_pages' in model.final_tools and budget['reason'] != 'retained_inspection_limit'
        assert all(row['output']['windows'][0]['invocation_id'] == retained.invocation_id for row in inspections)
    else:
        assert 'code_mode' in model.final_tools
    record_property('retained_public_research_elapsed_seconds', elapsed)
    assert elapsed < 1.6, elapsed


@pytest.mark.parametrize(("mixed", "retry", "wide", "partial", "parent_policy"), [
    (False, False, False, False, None), (True, False, False, False, None),
    (True, "provider", False, False, None), (True, False, True, False, None), (True, False, True, True, None),
    (False, False, False, False, "mixed"), (False, False, False, False, "fresh"),
    (False, "citation", False, False, None), (True, "coverage", True, True, None),
    (False, "citation-exhausted", False, True, "fresh"),
    (True, "long-context", False, False, None),
    (False, "same-page-labels", True, False, None),
    (False, "missing-label", True, False, None),
    (False, "same-page-labels", True, True, None),
    (False, "document-labels", True, False, None),
    (False, "mixed-labels", False, False, None),
    (False, "listing-labels", False, False, None),
    (False, "missing-listed-links", False, False, None),
], ids=["structured", "mixed", "mixed-provider-retry", "five-current-sources", "partial-mixed-batch",
        "mixed-with-partial-parent-detail", "fresh-scope-drops-parent-detail", "same-page-citation-repair",
        "verified-read-coverage-keeps-compact-packet", "exhausted-citation-keeps-fact-sources",
        "large-linked-request-context-stays-with-native-sources", "five-native-page-labels",
        "missing-page-label-keeps-targeted-inspection", "available-page-labels-survive-failed-source",
        "text-capture-publishes-same-page-labels", "mixed-capture-publishes-detail-and-document-labels",
        "mixed-capture-publishes-detail-and-listing-evidence", "link-rejection-preserves-verified-page-labels"])
def test_public_research_publishes_current_detail_fields_from_one_batch(tmp_path, monkeypatch, record_property,
                                                                      mixed, retry, wide, partial, parent_policy):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator, TurnContinuationEvidence
    from nullion.chat_operator import _RevisionContinuationRegistry
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END as context_boundary
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    urls = ("https://vendor.test/exhibition", "https://gallery.test/exhibition")
    values = ("€19.50", "€23.50")
    titles = ("北の展示", "南の展示")
    if wide:
        urls += tuple(f"https://venue.test/exhibition/{index}" for index in range(3))
        values += ("€24.00", "€36.90", "€42.00")
        titles += ("東の展示", "西の展示", "中央の展示")
    detail_count = 1 if mixed and not wide else 2
    labels_only = retry in {"same-page-labels", "missing-label", "mixed-labels", "listing-labels"}
    needs_inspection = retry == "missing-label"
    missing_listed_links = retry == "missing-listed-links"
    document_labels = retry in {"document-labels", "mixed-labels", "missing-listed-links"}
    label_prefix = "公開展示の資料と会場についての補足情報。 " * 90
    if labels_only and not document_labels:
        detail_count = len(urls)
    if retry == "document-labels" or missing_listed_links:
        detail_count = 0
    if retry == "mixed-labels":
        urls += ("https://venue.test/exhibition/east",)
        values += ("€24.00",)
        titles += ("東の展示",)
    exhausted_citation = retry == "citation-exhausted"
    large_context = retry == "long-context"
    known_context = "ユーザーから共有された過去の背景。" * 280 + context_boundary * 12 + "背景の末尾"
    profile_context = "保存された関心と希望に関する情報。" * 310 + "希望の末尾"
    metadata_only = ("https://venue.test/selector-only", "https://venue.test/navigation-only")
    listed_only = "https://venue.test/linked-without-reading"
    failed_url = "https://venue.test/unavailable"
    redirected = "https://venue.test/unavailable-redirect"
    listing_url = "https://venue.test/agenda"
    listing_title = "展示カレンダーの掲載"
    reads = []
    previous, previous_price = "https://archive.test/previous", "€13.00"
    previous_other = "https://archive.test/previous-second"
    provenance = {"parent_turn_id": "quoted-parent", "observed_at": "2026-01-02T00:00:00Z",
                  "original_invocation_id": "parent-detail"}
    parent = ToolResult("quoted-parent-detail", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "read_kind": "detail", "page_url": url}
                  for url in (previous, previous_other)]
                 + [{"status": "failed", "read_kind": "detail", "requested_url": failed_url}],
        "details": [{"source_page_url": url, "title": "過去の展示", "price": previous_price,
                     "observed_text": "古い展示情報。" * 1000, "description": "旧展覧会の説明。" * 1000}
                    for url in (previous, previous_other)],
        "source_record_collections": [{"path": ["details"], "identity_fields": ["source_page_url"],
            "cardinality": "many", "context_fields": ["title", "price", "observed_text", "description"]}],
    }, response_requirements={"_retained_observation": provenance})

    def read(invocation):
        reads.append(invocation)
        output = {
            "result_kind": "browser_page_collection",
            "requested_pages": len(urls), "completed_pages": len(urls), "items": [],
            "pages": [{"status": "completed", "read_kind": "detail" if i < detail_count else "text",
                       "page_url": url} for i, url in enumerate(urls)],
            "details": [{"source_page_url": urls[i], "title": titles[i], "price": values[i],
                         "details": "開館時間の記録。" * 1000} for i in range(detail_count)],
            "documents": [{"url": urls[i], "text": values[i]} for i in range(detail_count, len(urls))],
            "source_record_collections": [{"path": ["details"], "identity_fields": ["source_page_url"],
                "cardinality": "many", "context_fields": ["title", "price", "details"]}],
        }
        if labels_only:
            output["source_record_collections"][0]["context_fields"] += ["observed_text", "description"]
            for i, detail in enumerate(output["details"]):
                label = f"入場料 {values[i]}"
                detail.pop("price")
                detail.update(observed_text=label_prefix, description=label_prefix, details=label_prefix,
                    record={"url": urls[i], "links": [{"url": listed_only, "text": "未確認 €99.99"}]})
                if needs_inspection and i == detail_count - 1:
                    detail["details"] += label
                else:
                    detail["record"]["links"].append({"url": urls[i], "text": label})
        if document_labels:
            if not detail_count:
                output["source_record_collections"].clear()
            output["source_record_collections"].append({"path": ["documents"], "identity_fields": ["url"],
                "cardinality": "many", "context_fields": ["text", "links"]})
            for i, document in enumerate(output["documents"], start=detail_count):
                label = f"入場料 {values[i]}"
                if missing_listed_links:
                    label = f"{titles[i]}\n{label}"
                document.update(text=label_prefix, links=[
                    *({"url": f"https://other.test/{index}?id=" + "x" * 150, "text": "関連情報"} for index in range(20)),
                    {"url": urls[i], "text": label},
                ])
        if retry == "listing-labels":
            output["pages"].insert(0, {"status": "completed", "read_kind": "items", "page_url": listing_url,
                                      "atomic_item_capture": True})
            output["items"] = [{"source_page_url": listing_url, "source_index": i,
                                "title": listing_title, "url": url} for i, url in enumerate(urls)]
            output["source_record_collections"].append({"path": ["items"],
                "identity_fields": ["source_page_url", "source_index"], "cardinality": "many",
                "context_fields": ["title", "url"]})
            output["requested_pages"] += 1
            output["completed_pages"] += 1
        if partial:
            output["requested_pages"] += 1
            output["pages"].append({"status": "failed", "read_kind": "detail",
                "requested_url": failed_url, "page_url": redirected, "failure_reason": "source_timeout",
                "read_constraints": {"expected_heading": "公開予定"}})
        if exhausted_citation:
            output["requested_pages"] += len(metadata_only)
            output["completed_pages"] += len(metadata_only)
            output["pages"].extend({"status": "completed", "read_kind": "text", "page_url": url}
                                   for url in metadata_only)
            output["documents"].extend([
                {"url": metadata_only[0], "text": "選択領域", "selector": "main"},
                {"url": metadata_only[1], "text": "一覧", "links": [{"url": listed_only, "text": "外部"}]},
            ])
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Fixture public reader", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), read)

    class Model:
        steps = 0
        packet = None
        corrected_submission = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "research_effort": "standard",
                    **({"evidence_policy": "mixed"} if parent_policy == "mixed" else {}),
                    "required_outcomes": [
                        {"id": "prices", "kind": "fact", "description": "The ticket prices captured for the requested exhibitions"},
                        ({"id": "exhibitions", "kind": "fact", "description": "確認できた展示"}
                         if exhausted_citation else
                         {"id": "sources", "kind": "listed_link" if missing_listed_links else "source_link",
                          "description": "The ticket pages opened"}),
                        *([{"id": "archived", "kind": "fact", "description": "Recorded historical ticket price"}]
                          if parent_policy == "mixed" else []),
                        *([{"id": "coverage", "kind": "read_coverage", "description": "調べたページ数"}]
                          if retry == "coverage" else []),
                    ]})
            if self.steps == 2:
                pages = [{"url": url, "read_kind": "detail" if i < detail_count else "text"}
                         for i, url in enumerate(urls)]
                if retry == "listing-labels":
                    pages.insert(0, {"url": listing_url, "read_kind": "items"})
                if exhausted_citation:
                    pages.extend({"url": url, "read_kind": "text"} for url in metadata_only)
                if partial:
                    pages.append({"url": failed_url, "read_kind": "detail", "expected_heading": "公開予定"})
                return call("browser_read_pages", {"pages": pages})
            blocks = [block for message in kwargs["messages"] for block in message["content"]]
            if exhausted_citation and self.steps == 4:
                assert any(block.get("text", "").startswith("Citation correction data") for block in blocks)
                return call("present_research_answer", self.corrected_submission)
            if missing_listed_links and self.steps == 4:
                return call("present_research_answer", self.corrected_submission)
            if retry == "citation" and self.steps == 4:
                correction = next(block["text"] for block in blocks
                                  if block.get("text", "").startswith("Citation correction data"))
                [problem] = json.loads(correction.splitlines()[-2])
                assert problem["id"] == "prices"
                assert {row["source_url"] for row in problem["same_page_evidence"]} == {urls[0]}
                exact_price = next(row["evidence_ref"] for row in problem["same_page_evidence"]
                                   if row["field"] == "price" and row["value"] == values[0])
                self.corrected_submission["outcome_updates"][0]["evidence"][0] = {"evidence_ref": exact_price}
                return call("present_research_answer", self.corrected_submission)
            packet = next((block["text"] for block in blocks
                           if block.get("text", "").startswith("Retained native document evidence")), None)
            if packet is None or any(block["type"] == "tool_result" for block in blocks):
                time.sleep(1.75)
                return text("Fixture full-history synthesis")
            assert [tool["name"] for tool in kwargs["tools"]].count("inspect_retained_evidence") == 1
            if retry == "provider" and self.steps == 3:
                raise OSError("Fixture transient provider error")
            self.packet = packet
            if exhausted_citation:
                assert "Prove facts with native content. Put any requested link" in kwargs["system"]
                details = [record for view in json.loads(packet.splitlines()[-2])
                           for record in view.get("detail_records", ())]
                self.corrected_submission = {
                    "answer": "確認できた展示です。",
                    "outcome_updates": [
                        {"id": "exhibitions", "status": "verified", "evidence": [
                            *({"evidence_ref": entry["fields"]["title"]["evidence_ref"]} for entry in details),
                            {"invocation_id": reads[0].invocation_id, "json_pointer": "/documents/0/selector",
                             "value": "main"},
                            {"invocation_id": reads[0].invocation_id, "json_pointer": "/documents/1/links/0/url",
                             "value": listed_only},
                        ]},
                        {"id": "prices", "status": "verified", "evidence": [
                            {"invocation_id": reads[0].invocation_id, "json_pointer": "/pages/0/page_url", "value": urls[0]}]},
                    ],
                }
                return call("present_research_answer", self.corrected_submission)
            if mixed:
                assert "確認した展示" in str(kwargs["messages"])
            if large_context:
                context_block = next(block["text"] for block in blocks
                                     if "Current outcomes and selected conversation context" in block.get("text", ""))
                context = json.loads(context_block.splitlines()[-2])["request_context"]
                assert context_block.count(context_boundary) == 1
                assert context["known_user_context"] == known_context
                assert context["user_profile_context"] == profile_context
                assert "関連する過去の記録。" not in str(kwargs["messages"])
            if partial:
                context = next(block["text"] for block in blocks
                               if "Current outcomes and selected conversation context" in block.get("text", ""))
                failure, = json.loads(context.splitlines()[-2])["failed_pages"]
                assert failure == {"status": "failed", "requested_url": failed_url, "page_url": redirected,
                                   "read_kind": "detail", "failure_reason": "source_timeout",
                                   "read_constraints": {"expected_heading": "公開予定"}}
            views = json.loads(packet.splitlines()[-2])
            if retry == "listing-labels":
                assert any(row["title"] == listing_title
                           for view in views for row in view.get("listing_headlines", ()))
            parent_views = [view for view in views if "provenance" in view]
            historical_updates = []
            if parent_policy == "mixed":
                [parent_view] = parent_views
                assert parent_view["provenance"] == {"kind": "parent_observation",
                    "observed_at": provenance["observed_at"], "incomplete_capture": True}
                historical, second_historical = parent_view["detail_records"]
                assert [historical["source_url"], second_historical["source_url"]] == [previous, previous_other]
                for record in (historical, second_historical):
                    assert "opened_source_evidence_ref" not in record
                    assert record["fields"]["price"]["value"] == previous_price
                    assert record["additional_detail_fields"] == ["description"]
                    assert record["detail_inspection_request"]["invocation_id"] == parent.invocation_id
                assert failed_url not in packet
                historical_updates.append({"id": "archived", "status": "verified",
                    "evidence": [{"evidence_ref": historical["fields"]["price"]["evidence_ref"]}]})
            else:
                assert not parent_views and previous not in packet
            details = [record for view in views if "provenance" not in view
                       for record in view.get("detail_records", ())]
            facts = {row["source_url"]: {"evidence_ref": row["fields"]["price"]["evidence_ref"]}
                     for row in details if "price" in row["fields"]}
            if labels_only:
                assert len(details) == detail_count and "€99.99" not in packet
                for row in details:
                    if "same_page_labels" in row:
                        [label] = row["same_page_labels"]
                        facts[row["source_url"]] = {"evidence_ref": label["evidence_ref"]}
                if needs_inspection:
                    assert urls[-1] not in facts
                    if self.steps == 3:
                        return call("inspect_retained_evidence", {"requests": [{
                            "invocation_id": reads[0].invocation_id, "json_pointer": f"/details/{detail_count - 1}/details",
                            "offset": len(label_prefix), "length": 80}]})
                    assert values[-1] in packet
                    facts[urls[-1]] = {"invocation_id": reads[0].invocation_id,
                        "json_pointer": f"/details/{detail_count - 1}/details",
                        "value": f"入場料 {values[-1]}", "text_match": "unique_substring"}
            links = {row["source_url"]: row["opened_source_evidence_ref"] for row in details}
            for view in views:
                for document in view.get("documents", ()):
                    url = document["source_url"]
                    if document_labels:
                        label = next(link for link in document["links"] if link["url"] == url)
                        facts[url] = {"evidence_ref": label["label_evidence_ref"]}
                    else:
                        facts[url] = {"evidence_ref": document["text_windows"][0]["evidence_ref"]}
                    links[url] = document["opened_source_evidence_ref"]
            submission = {
                "answer": "展示の入場料を確認しました。",
                "source_groups": [
                    *({"subject": title, "fields": [{"label": "入場料", "evidence": facts[url]}]}
                      for url, title in zip(urls, titles, strict=True)),
                    *([{"subject": "過去の展示", "fields": [
                        {"label": "以前の入場料", "evidence": historical_updates[0]["evidence"][0]}]}]
                      if historical_updates else []),
                ],
                "outcome_updates": [
                    *({"id": outcome, "status": "verified",
                       "evidence": [refs[url] for url in urls]}
                      for outcome, refs in (("prices", facts),
                          ("sources", {url: {"evidence_ref": ref} for url, ref in links.items()}))),
                    *historical_updates,
                ],
            }
            if retry == "citation":
                self.corrected_submission = submission
                submission["outcome_updates"][0]["evidence"][0] = {
                    "invocation_id": reads[0].invocation_id, "json_pointer": "/pages/0/page_url", "value": urls[0],
                }
            if missing_listed_links:
                submission.pop("source_groups")
                self.corrected_submission = submission
            return call("present_research_answer", submission)

    class Orchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            if mixed:
                kwargs["tool_flow_context"] = {**(kwargs.get("tool_flow_context") or {}),
                    **({"known_user_context": known_context, "user_profile_context": profile_context}
                       if large_context else {}),
                    "selected_request_context": {"parent_turn_id": "quoted-parent",
                        "turns": [{"user": "美術の展示はどこですか？", "assistant": "確認した展示"}]},
                    "request_context": {"reference_kind": "saved_chat_lookup",
                        "saved_history_context": "関連する過去の記録。" * 1400}}
            if parent_policy:
                parent_scope = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(
                    current_user_message=kwargs["user_message"], context_linked=True, retained_read_available=True))
                continuation = TurnContinuationEvidence(kwargs["conversation_id"], kwargs["principal_id"],
                    ("quoted-parent",), (parent,), retained_read_context={
                        "evidence_policy": "undecided" if parent_policy == "mixed" else "mixed",
                        "records": {parent.invocation_id: provenance}})
                kwargs["tool_registry"] = _RevisionContinuationRegistry(parent_scope, continuation)
            return super().run_turn(**kwargs)

    model = Model()
    with TestClient(create_app(runtime, Orchestrator(model_client=model), registry)) as client:
        start = time.monotonic()
        response = client.post("/api/chat", json={"text": "指定した展示の入場料を比較してください。",
                                                  "conversation_id": "web:structured-detail-research"})
        elapsed = time.monotonic() - start
    assert response.status_code == 200, response.text
    turn = runtime.store.list_recent_conversation_events("web:structured-detail-research",
                                                         event_type="conversation.chat_turn")[-1]
    if missing_listed_links:
        assert turn["response_fulfilled"] is False
        reply = response.json()["text"]
        assert all(value in reply for value in (*values, *titles, *urls)), reply
        assert len(reads) == 1
        return
    if exhausted_citation:
        reply = response.json()["text"]
        assert turn["response_fulfilled"] is False
        assert "Verified sources" in reply and all(url in reply for url in urls)
        assert all(url not in reply for url in (failed_url, redirected, previous, previous_other, *metadata_only, listed_only))
        assert model.steps == 4 and len(reads) == 1
        return
    if turn["response_fulfilled"] is not True:
        timings = runtime.store.list_recent_conversation_events(
            "web:structured-detail-research", event_type="conversation.model_timing")
        pytest.fail(json.dumps({
            "reply": response.json()["text"],
            "tools": [(row["tool_name"], row["status"], row.get("error"),
                       (row.get("output") or {}).get("evidence_policy")) for row in turn["tool_results"]],
            "model": [(row.get("iteration"), row.get("tool_names"), row.get("compact_research_handoff_skip"),
                       row.get("compact_research_projection")) for row in timings],
        }, ensure_ascii=False))
    assert model.steps == 3 + (retry in {"provider", "citation", "missing-label"}) and len(reads) == 1
    if large_context:
        timings = runtime.store.list_recent_conversation_events(
            "web:structured-detail-research", event_type="conversation.model_timing")
        publication, = [event for event in timings if "research_publication_chars" in event]
        assert publication["compact_research_projection"]["request_metadata_chars"] > 8_000
    if retry == "coverage":
        assert "Pages checked for this request: 5." in response.json()["text"]
    assert "開館時間の記録。" * 1000 not in model.packet and len(model.packet) <= 8700
    for value in (*values, *urls, *titles):
        assert value in response.json()["text"]
    if partial:
        assert failed_url not in response.json()["text"] and redirected not in response.json()["text"]
    if parent_policy:
        assert (previous_price in response.json()["text"]) == (parent_policy == "mixed")
        assert ("2026-01-02" in response.json()["text"]) == (parent_policy == "mixed")
        assert previous not in response.json()["text"]
    assert sum(row["tool_name"] == "inspect_retained_evidence" for row in turn["tool_results"]) == needs_inspection
    record_property("detail_research_elapsed_seconds", elapsed)
    assert elapsed < 1.6, elapsed


@pytest.mark.parametrize("invalid_citation", [False, True])
def test_mixed_research_packet_preserves_values_through_publication(tmp_path, monkeypatch, invalid_citation):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    catalog = "https://source.test/catalogue"
    article = "https://source.test/review"
    titles = ("Nord", "Sud", "Est")
    urls = tuple(f"https://source.test/exposition/{title.lower()}" for title in titles)
    prices = ("19,50 €", "23,50 €", "27,50 €")
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        if len(reads) == 1:
            prose = "Le catalogue présente les expositions en cours et leur programme.\n" * 150
            output = {
                "pages": [{"status": "completed", "read_kind": "items", "page_url": catalog,
                           "atomic_item_capture": True},
                          {"status": "completed", "read_kind": "text", "page_url": article}],
                "items": [{"source_page_url": catalog, "source_index": index, "title": f"Exposition {index}",
                           "url": f"{catalog}/{index}", "compact_text": "Programme de la semaine. " * 14}
                          for index in range(20)],
                "documents": [{"url": article, "document_title": "Guide des expositions", "text": prose,
                               "text_length": len(prose), "truncated": False, "atomic_text_capture": True,
                               "links": [{"url": f"{article}/{index}?ref=" + "r" * 40,
                                          "text": f"Exposition {index}", "heading_link": True}
                                         for index in range(72)]}],
            }
        else:
            output = {
                "pages": [{"status": "completed", "read_kind": "detail", "page_url": url} for url in urls],
                "details": [{"source_page_url": url, "title": title, "price": price,
                             "observed_text": "Présentation de l’exposition. " * 70}
                            for url, title, price in zip(urls, titles, prices, strict=True)],
                "source_record_collections": [{"path": ["details"], "identity_fields": ["source_page_url"],
                    "cardinality": "many", "context_fields": ["title", "price", "observed_text"]}],
            }
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                          {"result_kind": "browser_page_collection", **output})

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Read public captures", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), read)

    class Model:
        steps = 0
        packet = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "required_outcomes": [
                        {"id": "prices", "kind": "fact", "description": "Tarifs affichés"},
                        {"id": "sources", "kind": "source_link", "description": "Pages des expositions"},
                        *([{"id": "hours", "kind": "fact", "description": "Horaires confirmés"}]
                          if invalid_citation else []),
                    ]})
            if self.steps == 2:
                return call("browser_read_pages", {"pages": [{"url": catalog, "read_kind": "items"},
                                                              {"url": article, "read_kind": "text"}]})
            if self.steps == 3:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "detail"} for url in urls]})
            blocks = [block for message in kwargs["messages"] for block in message["content"]]
            packet = next((block.get("text") for block in blocks
                           if block.get("text", "").startswith("Retained native document evidence")), None)
            if packet is None or any(block["type"] == "tool_result" for block in blocks):
                time.sleep(1.75)
                return text("La synthèse a perdu le dossier de preuves.")
            self.packet = packet
            views = json.loads(packet.splitlines()[-2])
            assert any(view.get("listing_headlines") for view in views)
            assert any(doc["source_url"] == article for view in views for doc in view.get("documents", ()))
            records = [row for view in views for row in view.get("detail_records", ())]
            assert [row["source_url"] for row in records] == list(urls)
            return call("present_research_answer", {"answer": "Voici les tarifs affichés.", "source_groups": [
                {"subject": row["fields"]["title"]["value"], "fields": [
                    {"label": "Tarif", "evidence": {"evidence_ref": row["fields"]["price"]["evidence_ref"]}}]}
                for row in records
            ], "outcome_updates": [
                {"id": "prices", "status": "verified", "evidence": [
                    {"evidence_ref": row["fields"]["price"]["evidence_ref"]} for row in records]},
                {"id": "sources", "status": "verified", "evidence": [
                    {"evidence_ref": row["opened_source_evidence_ref"]} for row in records]},
                *([{"id": "hours", "status": "verified", "evidence": [
                    {"invocation_id": reads[-1], "json_pointer": "/details/0/closing_time", "value": "99:99"}]}]
                  if invalid_citation else []),
            ]})

    model = Model()
    conversation = "web:mixed-publication"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), tools)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": "Compare les tarifs des expositions.",
                                                   "conversation_id": conversation})
        elapsed = time.monotonic() - started
    assert response.status_code == 200, response.text
    reply = response.json()["text"]
    assert model.packet and len(model.packet) <= 8700 and model.steps == 4, reply
    assert len(reads) == 2 and elapsed < 1.6
    assert all(value in reply for value in (*prices, *urls)) and "99:99" not in reply, reply
    [turn] = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
    assert turn["response_fulfilled"] is not invalid_citation


def test_native_listing_answers_across_publishers_without_a_writer(tmp_path, monkeypatch, record_property):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import json
    import threading

    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    titles = ('Versión 37 publicada', '署名付きの更新情報', 'Changes for the next release')
    article_cards = ''.join(f'<article><header><h2><a href="/story/{i}">{title}</a></h2></header></article>'
                            for i, title in enumerate(titles[1:], 1))
    article_rows = (f'<a href="/story/0"><h1>{titles[0]}</h1>'
                    '<time datetime="2026-01-01">1 Jan</time></a>') + article_cards
    index_rows = ''.join(f'<a href="/update/{i}"><h3>{title}</h3></a>' for i, title in enumerate(titles))
    unstructured_rows = ''.join(
        f'<li><a href="/feature/{i}"><span>Subscriber edition</span><div>{title}</div>'
        f'<p>More background on the story.</p></a></li>' for i, title in enumerate(titles))
    nuisance = ('<nav><h2><a href="/menu">Menu</a></h2></nav>'
                '<h2 hidden><a href="/hidden">Hidden row</a></h2>'
                '<h2><a href="https://other.test/ads">Syndication</a></h2>')

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            if self.path == '/publisher':
                rows = article_rows
            elif self.path == '/archive-index':
                rows = ('<a href="/archive"><h1>Release archive</h1>'
                        '<time datetime="unknown">Unknown</time></a>') + article_cards
            elif self.path == '/features':
                links = ''.join(f'<a href="/navigation/{i}">Navigation {i}</a>' for i in range(210))
                rows = f'<nav>{links}</nav><section><ul>{unstructured_rows}</ul></section>'
            elif self.path == '/catalog':
                items = ''.join(f'<li><a title="Heuristic item label" href="/feature/{i}">{title}</a></li>'
                                for i, title in enumerate(titles))
                wrapped_target = f'http://127.0.0.1:{self.server.server_port}/feature/rewritten'
                wrapped = f'<li><a href="/redirect/click?url={wrapped_target}">Redirect item label</a></li>'
                rows = f'<section><h1>Publications</h1><ul>{items}{wrapped}</ul></section>'
            elif self.path == '/short-headings':
                choices = ''.join(f'<a href="/choice/{i}">Other link {i}</a>' for i in range(70))
                rows = choices + ''.join(f'<article><a href="/short/{i}">'
                    f'<h2 style="display:inline">{title}</h2><span> — 1 January</span></a></article>'
                    for i, title in enumerate(('AI', '速報')))
            elif self.path == '/empty':
                rows = '<p>No items yet</p>'
            else:
                rows = (f'<section id="post-list" style="opacity:0">{index_rows}</section>'
                        '<script>setTimeout(() => {document.querySelector("#post-list").style.opacity = 1}, '
                        '650)</script>')
            self.wfile.write(f'<main>{nuisance}{rows}</main>'.encode())

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f'http://127.0.0.1:{server.server_port}'
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    policy = BrowserPolicy()
    policy.block_private = False
    registry = ToolRegistry()
    register_browser_tools(registry, policy=policy)

    class Model:
        steps = 0

        def __init__(self, url, count, planned, failure, plain=False):
            self.url = url
            self.count = count
            self.planned = planned
            self.failure = failure
            self.plain = plain
            self.select_calls = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if not kwargs.get('tools'):
                return text('{}')
            self.steps += 1
            names = [tool['name'] for tool in kwargs['tools']]
            if 'select_listing_rows' in names:
                self.select_calls += 1
                if not self.plain:
                    assert names == ['select_listing_rows'] and len(kwargs['messages']) == 1
                    assert kwargs['max_tokens'] == 384 and kwargs['timeout'] <= 12.0
                else:
                    assert 'present_research_answer' in names and len(kwargs['messages']) > 1
                packet = next(line for line in kwargs['messages'][-1]['content'][0]['text'].splitlines()
                              if line.startswith('[['))
                rows = json.loads(packet)
                assert not any(word in packet for word in (
                    'Hidden row', 'Syndication', '/feature/', 'Heuristic item label', 'Redirect item label'))
                ids = [choice for choice, _, label in rows if label in titles]
                if self.failure == 'duplicate':
                    ids = [ids[0], ids[0]]
                if self.failure == 'provider':
                    raise TimeoutError('fixture transport timeout')
                if self.failure == 'plain_mixed':
                    receipt = next(row['invocation_id'] for row in runtime.store.list_conversation_events(self.conversation)
                                   if row.get('tool_name') == 'browser_read_pages'
                                   and row.get('event_type') == 'conversation.tool_timing')
                    answer = call('present_research_answer', {
                        'answer': f'The captured index mentions {titles[0]}. {self.url}',
                        'outcome_updates': [
                            {'id': 'titles', 'status': 'verified', 'evidence': [{
                                'invocation_id': receipt, 'json_pointer': '/documents/0/text',
                                'value': titles[0], 'text_match': 'unique_substring'}]},
                            {'id': 'source', 'status': 'verified', 'evidence': [{
                                'invocation_id': receipt, 'json_pointer': '/documents/0/url', 'value': self.url}]},
                        ]})
                    answer['content'].extend(call('select_listing_rows', {
                        'ids': [999], 'requested_count': None})['content'])
                    return answer
                return call('select_listing_rows', {'ids': ids, **({'requested_count': None} if self.plain else {})})
            if self.steps == 1:
                links = ([{'id': f'link_{i}', 'kind': 'listed_link', 'description': f'Item URL {i}'}
                          for i in range(self.count)] if self.planned else
                         [{'id': 'links', 'kind': 'listed_link', 'description': 'Item links from the listing.'}])
                outcomes = [{'id': 'titles', 'kind': 'fact', 'description': 'Visible linked titles.'}]
                outcomes.extend([{'id': 'source', 'kind': 'source_link', 'description': 'Captured homepage.'}]
                                if self.plain else links)
                scope = call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'research_effort': 'focused',
                    **({'listing_snapshot': {'url': self.url, 'max_items': self.count}} if self.planned else {}),
                    'required_outcomes': outcomes})
                if self.plain:
                    page = {'url': self.url}
                    if self.failure != 'plain_items':
                        page['read_kind'] = 'text'
                    read = call('browser_read_pages', {'pages': [page]})
                    scope['content'].extend(read['content'])
                return scope
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [
                    {'url': self.url, 'read_kind': 'listing', 'max_items': self.count, 'listing_outcome_ids': ['titles', 'links']}]})
            # Simulate the previously expensive third call.
            time.sleep(1.75)
            return text('Writer fallback')

    elapsed = []
    try:
        for index, (request, path, target, count, failure, expected) in enumerate((
            ('¿Cuáles son los tres títulos del índice?', '/publisher', '/story/', 3, None, 3),
            ('更新一覧を三つ教えてください。', '/releases', '/update/', 3, None, 3),
            ('更新一覧を五つ教えてください。', '/releases', '/update/', 5, None, 3),
            ('Cinco títulos recientes del índice.', '/releases', '/update/', 5, 'provider', 3),
            ('Tres publicaciones recientes del índice.', '/archive-index', '/story/', 3, None, 2),
            ('أحدث ثلاثة عناوين', '/features', '/feature/', 3, None, 3),
            ('ما أحدث العناوين؟', '/features', '/feature/', 3, 'plain', 3),
            ('最近の見出しを教えてください。', '/catalog', '/feature/', 3, 'plain_items', 3),
            ('¿Menciona el índice la versión 37?', '/features', '/feature/', 3, 'plain_mixed', 3),
            ('更新一覧を三つ教えてください。', '/features', '/feature/', 3, 'duplicate', 0),
            ('¿Cuáles son los tres últimos títulos?', '/features', '/feature/', 3, 'provider', 0),
            ('更新一覧を三つ教えてください。', '/short-headings', '/short/', 3, 'provider', 2),
            ('ما أحدث ثلاثة عناوين؟', '/empty', '/feature/', 3, None, 0),
        )):
            url = base + path
            plain = failure in {'plain', 'plain_items', 'plain_mixed'}
            planned = not plain and path in {'/publisher', '/features', '/short-headings', '/empty'}
            model = Model(url, count, planned, failure, plain=plain)
            conversation = f'web:listing-snapshot:{index}'
            model.conversation = conversation
            with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
                started = time.monotonic()
                response = client.post('/api/chat', json={'text': f'{request} {url}', 'conversation_id': conversation})
                seconds = time.monotonic() - started
            assert response.status_code == 200, response.text
            visible = response.json()['text']
            turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
            reads = [row for row in turn['tool_results'] if row['tool_name'] == 'browser_read_pages']
            assert len(reads) == 1 and reads[0]['status'] == 'completed', reads
            selection = path in {'/archive-index', '/features', '/catalog', '/short-headings'} or count == 5
            assert model.steps == (1 if planned or plain else 2) + selection, (model.steps, visible)
            assert model.select_calls == selection
            if failure == 'plain_items':
                page, = reads[0]['output']['pages']
                assert page['read_kind'] == 'items' and page['atomic_item_capture'] is True
            assert turn['response_fulfilled'] is (expected == count), (turn['response_fulfilled'], visible)
            if failure == 'plain_mixed':
                assert titles[0] in visible and url in visible and 'Linked pages unchecked.' not in visible
                continue
            assert 'Linked pages unchecked.' in visible and url in visible
            expected_titles = ('AI', '速報') if path == '/short-headings' else titles
            assert sum(f'[{title}]({base}{target}{i})' in visible
                       for i, title in enumerate(expected_titles)) == expected, visible
            assert all(value not in visible for value in ('/menu', '/hidden', 'other.test', 'Subscriber edition'))
            if expected:
                assert seconds < 3, (path, seconds)
                elapsed.append(seconds)
        record_property('elapsed_seconds', elapsed)
        assert statistics.mean(elapsed) < 2.2, elapsed
    finally:
        registry.run_cleanup_hooks()
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("mode", [
    "recover", "complete", "failed", "unowned", "listed-proof", "wrong-proof",
    "fragment", "left-one", "rendered", "model-limit", "redirect-first",
])
def test_related_research_reads_only_selected_listing_destinations(tmp_path, monkeypatch, mode, record_property):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    origin = "https://gallery.test/index"
    first, second = "https://gallery.test/first", "https://gallery.test/second"
    if mode == "fragment":
        origin, first, second = (f"https://gallery.test/catalog#/{fragment}" for fragment in ("index", "first", "second"))
    if mode == "left-one":
        monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "2")
    other, unknown = "https://gallery.test/other", "https://unknown.test/page"
    redirected_candidate = "https://previous.test/exhibition"
    redirected = mode == "redirect-first"
    observed = "木曜日と金曜日の午後4時に開館します。"
    listing_text = "候補はこれらの展示です。" * 500
    calls = []
    destination_batch = {
        "left-one": [second],
        "listed-proof": [first, second],
    }.get(mode, [second, first])
    registry = ToolRegistry()

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        calls.append((invocation.invocation_id, urls))
        if urls == [redirected_candidate] and redirected:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                "result_kind": "browser_page_collection", "completed_pages": 0,
                "pages": [{"status": "failed", "read_kind": "detail", "requested_url": redirected_candidate,
                           "page_url": "https://previous.test/", "failure_reason": "expected_detail_heading_missing"}],
            }, error="The requested pages could not be read")
        if urls == [origin]:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection",
                "pages": [{"status": "completed", "read_kind": "text", "page_url": origin}],
                "documents": [{"url": origin, "text": listing_text,
                               "links": [{"url": url, "text": url.rsplit("/", 1)[-1]}
                                         for url in (first, second, other)]}],
            })
        assert urls == destination_batch
        assert invocation.arguments["independent_pages"] is True
        if mode == "failed":
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                              {"reason": "source_timeout"}, error="Fixture destination unavailable")
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url} for url in urls],
            "documents": [{"url": url, "text": observed} for url in urls],
        })

    registry.register(ToolSpec("browser_read_pages", "Fixture reader", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
        independent_batch=("pages", "independent_pages"), input_schema={"type": "object"}), read)

    class Orchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            kwargs["tool_flow_context"] = {**(kwargs.get("tool_flow_context") or {}),
                                           "related_observation_scope_deferred": True}
            if mode == "model-limit":
                kwargs["tool_flow_context"]["execution_model_call_budget"] = {"limit": 5, "baseline": 0}
            return super().run_turn(**kwargs)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {
                    "capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [
                        {"id": "hours", "kind": "fact", "description": "展示の営業時間"},
                        *([{"id": "source", "kind": "source_link", "description": "展示の出典"}]
                          if mode in {"listed-proof", "wrong-proof"} else []),
                        *([{"id": "index_link", "kind": "listed_link", "description": "一覧の項目"}]
                          if mode == "rendered" else []),
                    ],
                })
            if self.steps == 2:
                if redirected:
                    return call("browser_read_pages", {"pages": [{"url": redirected_candidate, "read_kind": "detail"}]})
                return call("browser_read_pages", {"pages": [{"url": origin, "read_kind": "text"}]})
            if redirected:
                if self.steps == 3:
                    return call("browser_read_pages", {"pages": [{"url": origin, "read_kind": "text"}]})
                if self.steps == 4:
                    messages = str(kwargs["messages"])
                    assert "Current outcomes and selected conversation context" in messages
                    assert "failed_pages" in messages and redirected_candidate in messages and second in messages
                    return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"}
                        for url in (second, first)], "independent_pages": True})
                assert self.steps == 5 and len(calls) == 3
                return call("present_research_answer", {"answer": f"{observed} {second} {first}", "outcome_updates": [
                    {"id": "hours", "status": "verified", "evidence": [
                        {"invocation_id": calls[2][0], "json_pointer": "/documents/0/text", "value": observed}]}]})
            if self.steps in (3, 4):
                return call("inspect_retained_evidence", {"requests": [{
                    "invocation_id": calls[0][0], "json_pointer": "/documents/0/text",
                    "offset": (self.steps - 3) * 500, "length": 150,
                }]})
            if self.steps == 5:
                assert "browser_read_pages" in {tool["name"] for tool in kwargs["tools"]}
                assert "inspect_retained_evidence" not in {tool["name"] for tool in kwargs["tools"]}
            if mode == "complete":
                return call("present_research_answer", {"answer": f"一覧の内容を確認しました。 {origin}",
                    "outcome_updates": [{"id": "hours", "status": "verified", "evidence": [
                        {"invocation_id": calls[0][0], "json_pointer": "/documents/0/text",
                         "value": listing_text[:20], "offset": 0}]}]})
            if mode in {"recover", "listed-proof", "fragment", "left-one"} and len(calls) == 2:
                updates = [{"id": "hours", "status": "verified", "evidence": [
                    {"invocation_id": calls[1][0], "json_pointer": f"/documents/{index}/text", "value": observed}
                    for index in range(len(destination_batch))]}]
                if mode == "listed-proof":
                    updates.append({"id": "source", "status": "verified", "evidence": [
                        {"invocation_id": calls[1][0], "json_pointer": "/documents/0/url", "value": first}]})
                return call("present_research_answer", {
                    "answer": f"{observed} " + " ".join(destination_batch), "outcome_updates": updates})
            candidates = {"rendered": "", "unowned": unknown}.get(mode, f"{second} {first} {unknown}")
            updates = []
            if mode in {"listed-proof", "wrong-proof", "rendered"}:
                update_id = "index_link" if mode == "rendered" else "source"
                updates.append({"id": update_id, "status": "verified", "evidence": [{
                    "invocation_id": calls[0][0], "json_pointer": "/documents/0/links/0/url",
                    "value": unknown if mode == "wrong-proof" else first}]})
            return call("present_research_answer", {"answer": f"候補を確認しました。 {candidates}", "outcome_updates": updates})

    model = Model()
    conversation = f"web:listing-destination-{mode}"
    with TestClient(create_app(runtime, Orchestrator(model_client=model), registry)) as client:
        began = time.monotonic()
        response = client.post("/api/chat", json={"text": "ほかの展示の営業時間も調べてください。", "conversation_id": conversation})
        elapsed = time.monotonic() - began
    assert response.status_code == 200, response.text
    recovered = mode in {"recover", "listed-proof", "fragment", "left-one", "redirect-first"}
    expected_reads = [[origin], destination_batch] if recovered or mode == "failed" else [[origin]]
    if redirected:
        expected_reads.insert(0, [redirected_candidate])
    assert [urls for _, urls in calls] == expected_reads, (
        response.json()["text"], model.steps,
        [(row.get("iteration"), row.get("compact_research_handoff_skip"), row.get("compact_research_projection"))
         for row in runtime.store.list_recent_conversation_events(
             conversation, event_type="conversation.model_timing")],
    )
    turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
    assert turn["response_fulfilled"] is (recovered or mode == "complete"), response.json()
    if recovered:
        assert model.steps == (5 if redirected else 6)
        assert observed in response.json()["text"]
        assert all(url in response.json()["text"] for url in destination_batch)
    assert unknown not in response.json()["text"]
    record_property("related_listing_recovery_seconds", elapsed)
    assert elapsed < 1.6


def test_briefing_reuses_empty_reads_and_keeps_listing_evidence(tmp_path, monkeypatch, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import read_pages, reusable_text_pages
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_research_document_recovery import evidence_packet

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    listings = ("https://public.test/north", "https://public.test/south")
    destinations = tuple(f"{url}/story" for url in listings)
    headlines = ("開館情報が更新されました", "افتتاح المعرض الأسبوع المقبل")
    navigations, results = [], []

    class Backend:
        urls = {}

        async def navigate(self, session, url):
            if url in navigations:
                await asyncio.sleep(.75)
            navigations.append(url)
            self.urls[session] = url

        async def run_js(self, session, script):
            url = self.urls[session]
            if script == '() => location.href':
                return url
            return {"url": url, "text": "", "links": [], "link_coverage": {"scope_found": True}}

        async def close_session(self, session):
            self.urls.pop(session, None)

    owner = BrowserTools(backend=Backend(), pool=BrowserSessionPool(), policy=BrowserPolicy())

    def read(invocation):
        if invocation.arguments["pages"][0]["read_kind"] == "items":
            listing = ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection",
                "pages": [{"status": "completed", "read_kind": "items", "atomic_item_capture": True,
                           "page_url": url} for url in listings],
                "items": [{"source_page_url": url, "url": child, "title": title,
                           "compact_text": f"{title} · {'a' * 2400}"}
                          for url, child, title in zip(listings, destinations, headlines, strict=True)],
            })
            results.append(listing)
        else:
            results.append(read_pages(owner, invocation))
        return results[-1]

    registry = ToolRegistry()
    registry.register(ToolSpec(
        "browser_read_pages", "Read the selected public pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 30, capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        same_request_read_cache=True, read_batch_reuse=lambda invocation, receipts: reusable_text_pages(owner, invocation, receipts),
        input_schema={"type": "object"}), read)

    class Model:
        steps = 0

        error = None

        def create(self, **kwargs):
            try:
                return self.respond(**kwargs)
            except Exception as error:
                if self.error is None:
                    self.error = error
                raise

        def respond(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "required_outcomes": [
                        {"id": "headlines", "description": "掲載された見出し"},
                        {"id": "source", "description": "配信元", "kind": "source_link"},
                    ]})
            if self.steps == 2:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "items"} for url in listings],
                    "independent_pages": True})
            if self.steps in (3, 4):
                reply = call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text",
                    "max_text_chars": 18000 if self.steps == 3 else 20000} for url in destinations],
                    "independent_pages": True})
                reply["content"][0]["id"] += str(self.steps)
                return reply
            assert self.steps == 5
            packet = evidence_packet(kwargs["messages"])
            rows = next(entry["listing_headlines"] for entry in packet if "listing_headlines" in entry)
            assert [row["title"] for row in rows] == list(headlines)
            assert set(next(entry["attempted_without_text"] for entry in packet if "attempted_without_text" in entry)) == set(destinations)
            inventory_message = next(part["text"] for message in kwargs["messages"] for part in message["content"]
                                     if isinstance(part, dict) and part.get("text", "").startswith("Citation inventory ("))
            inventory = json.loads(inventory_message.splitlines()[2])
            source_refs = [key for key, row in inventory.items() if row["kind"] == "source_link"]
            assert {inventory[key]["url"] for key in source_refs} == set(listings)
            return call("present_research_answer", {"answer": "\n".join(headlines), "proofs": [
                {"outcomes": ["headlines"], "refs": [row["title_evidence_ref"] for row in rows]},
                {"outcomes": ["source"], "refs": source_refs},
            ]})

    model = Model()
    conversation = "web:atomic-listing-briefing"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": "最近の動きを教えてください。", "conversation_id": conversation})
        elapsed = time.monotonic() - started
    if model.error:
        raise model.error
    assert response.status_code == 200, response.text
    assert all(title in response.json()["text"] for title in headlines)
    assert all(url in response.json()["text"] for url in listings)
    assert all(url not in response.json()["text"] for url in destinations)
    assert navigations == list(destinations)
    assert model.steps == 5 and elapsed < 1.3
    assert results[-1].output["reused_pages"] == 2
    turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
    assert turn["response_fulfilled"] is True
    record_property("briefing_seconds", elapsed)
