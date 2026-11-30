"""Keep native page facts through the public answer and timeout routes."""
import json
import os
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_web_research_publishes_grouped_values_from_native_reads(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    subjects = [('北', '¥1180', 'https://results.test/north'), ('南', '¥1370', 'https://results.test/south')]
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': len(subjects),
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for _, _, url in subjects],
            'documents': [{'url': url, 'text': f'{name}\n合計 {value}', 'links': []}
                          for name, value, url in subjects],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('browser_read_pages', 'Read the selected sources', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=False):
                return response
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'totals', 'description': 'それぞれの合計'}]})
            if self.steps == 2:
                return call('browser_read_pages', {})
            assert self.steps == 3
            fields = [{'invocation_id': reads[0], 'json_pointer': f'/documents/{index}/text',
                       'text_match': 'unique_substring', 'value': value}
                      for index, (_, value, _) in enumerate(subjects)]
            return call('present_research_answer', {
                'answer': '差額は ¥190 です。',
                'source_groups': [{'subject': name, 'fields': [{'label': '合計', 'evidence': field}]}
                                  for (name, _, _), field in zip(subjects, fields, strict=True)],
                'outcome_updates': [{'id': 'totals', 'status': 'verified', 'evidence': fields}],
            })

    model = Model()
    conversation = 'web:grouped-native-values'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'text': '北と南の合計を比べてください。', 'conversation_id': conversation})
        assert response.status_code == 200, response.text
        published = response.json()['text']
        north, south, summary = published.split('\n\n')
        for section, (name, value, url) in zip((north, south), subjects, strict=True):
            assert name in section and value in section and url in section
        assert '¥1370' not in north and '¥1180' not in south and '¥190' in summary
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        assert turn['response_fulfilled'] is True and len(reads) == 1 and model.steps == 3


@pytest.mark.parametrize('repair_succeeds', [False, True])
def test_scoped_empty_citation_repair_keeps_the_successful_fallback(tmp_path, monkeypatch, repair_succeeds):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    url = 'https://results.test/options'
    selected = '#selected'
    facts = '北\n合計 ¥1180\n南\n価格未掲載'
    reads = {}

    def read(invocation):
        selector = invocation.arguments['selector']
        reads[selector] = invocation.invocation_id
        value = facts if selector == selected else ''
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_rendered_text', 'page_url': url, 'selector': selector,
            'length': len(value), 'text': value, 'link_coverage': {'scope_found': True},
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('browser_extract_text', 'Read a rendered region', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)), read)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=False):
                return response
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': ['browser_extract_text'], 'required_outcomes': [
                        {'id': 'empty', 'description': '最初の領域の表示を確認する'},
                        {'id': 'facts', 'description': '確認できた比較情報'}]})
            if self.steps in (2, 3):
                output = call('browser_extract_text', {'selector': '#initial' if self.steps == 2 else selected})
                output['content'][0]['id'] += str(self.steps)
                return output
            assert self.steps in (4, 5)
            packet = json.dumps(kwargs['messages'], ensure_ascii=False)
            assert reads['#initial'] in packet and '/text' in packet
            if self.steps == 5:
                assert 'verified_empty_regions' in packet
            corrected = self.steps == 5 and repair_succeeds
            return call('present_research_answer', {
                'answer': '北は ¥1180。南の価格は未掲載です。' if corrected else '未検証: 南は ¥10。',
                'findings': [{'text': line, 'evidence': [{'invocation_id': reads[selected],
                    'json_pointer': '/text', 'value': line, 'text_match': 'unique_substring'}]}
                    for line in ('合計 ¥1180', '価格未掲載')],
                'outcome_updates': [
                    {'id': 'empty', 'status': 'verified', 'evidence': [{'invocation_id': reads['#initial'],
                        'json_pointer': '/text' if corrected else '/missing', 'value': ''}]},
                    {'id': 'facts', 'status': 'verified', 'evidence': [{'invocation_id': reads[selected],
                        'json_pointer': '/text', 'value': facts}]},
                ],
            })

    model = Model()
    conversation = 'web:fallback-citation'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'text': '確認済みの候補を比較してください。', 'conversation_id': conversation})
        reply = response.json()['text']
        assert response.status_code == 200 and '¥1180' in reply and '未掲載' in reply, reply
        assert '北' in reply and '南' in reply
        assert '未検証: 南は ¥10' not in reply
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        assert turn['response_fulfilled'] is repair_succeeds and model.steps == 5 and len(reads) == 2


def evidence_packet(messages):
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END

    for message in reversed(messages):
        for block in message.get("content") or ():
            text = block.get("text", "") if isinstance(block, dict) else ""
            if text.startswith("Retained native document evidence."):
                body = text.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1]
                return json.loads(body.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0])
    raise AssertionError("No displayed evidence packet")


@pytest.mark.parametrize("kind,failure", [("browser_page_collection", None), ("source_observations", None),
                                            ("browser_page_collection", TimeoutError), ("source_observations", ConnectionError),
                                            ("browser_page_collection", "empty"),
                                            ("browser_page_collection", "short_writing"),
                                            ("browser_page_collection", "required_action")])
def test_document_evidence_survives_empty_rows_and_final_model_failure(tmp_path, monkeypatch, kind, failure):
    from nullion import research_budget
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    if failure:
        monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "1")
    short_writing = failure in {"short_writing", "required_action"}
    required_action = failure == "required_action"
    monkeypatch.setenv("NULLION_RESEARCH_WRITING_SECONDS", "60" if short_writing else "10")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    offset = 0.
    monkeypatch.setattr(research_budget, "time", SimpleNamespace(monotonic=lambda: time.monotonic()+offset))
    url = "https://example.test/listado"
    quote = "Aceite de verbena de 50 ml, 4,7 estrellas, 122 reseñas, 11 €."
    padding = "Navegación de cuenta. " * 220
    native_text = padding + quote + " " + padding
    pointer = ("/documents/0/text" if kind == "browser_page_collection"
               else "/captured_documents/0/main_document_text")
    reads = []
    actions = []

    def fetch(invocation):
        nonlocal offset
        reads.append(invocation.invocation_id)
        if failure:
            offset += 2.1
        if kind == "browser_page_collection":
            output = {"result_kind": kind, "items": [], "details": [], "completed_pages": 1,
                "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
                "source_record_collections": [{"path": ["documents"], "identity_fields": ["url"], "context_fields": ["text"]}],
                "documents": [{"url": url, "text": native_text, "links": []}]}
        else:
            output = {"result_kind": kind, "goal_status": "blocked", "report_status": "blocked",
                "observations": [], "captured_documents": [{"record_kind": "captured_page_document",
                    "source_url": url, "visible_text_verified": True, "main_document_text": native_text}]}
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read a native browser document", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",),
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]}), fetch)
    if required_action:
        def save(invocation):
            actions.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "action_receipt": {"type": "action_receipt", "summary": "Nota guardada"},
            })

        registry.register(ToolSpec("save_fixture_note", "Save the checked result", ToolRiskLevel.LOW,
                                   ToolSideEffectClass.WRITE, False, 2,
                                   capability_tags=("web", "explicit_scope_only"),
                                   input_schema={"type": "object", "properties": {}}), save)
    runtime.active_tool_registry = registry

    class Model:
        steps = 0
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            self.steps += 1
            try:
                if self.steps == 1:
                    names = ["browser_read_pages"]
                    outcomes = [{"id": "listing", "description": "Precio, tamaño y valoración"}]
                    if required_action:
                        names.append("save_fixture_note")
                        outcomes.append({"id": "saved", "kind": "action", "description": "Guardar la nota"})
                    return call("request_tool_scope", {"capabilities": ["web"], "tool_names": names,
                        "required_tool_names": names, "required_outcomes": outcomes})
                if self.steps == 2:
                    return call("browser_read_pages", {"url": url})
                if self.steps == 3:
                    context = str(kwargs["messages"])
                    assert quote in context and pointer in context and reads[0] in context
                    excerpt = next(window for item in evidence_packet(kwargs["messages"]) for document in item["documents"]
                        for window in document["text_windows"] if quote in window["value"])
                    updates = [{"id": "listing", "status": "verified", "evidence": [
                        {"evidence_ref": excerpt["evidence_ref"], "quote": quote}]}]
                    if failure:
                        if short_writing:
                            budget = research_budget.current_budget()
                            budget.model_returned(11.)
                            budget.writing_started -= 21.
                        scope = {"capabilities": [], "outcome_updates": updates}
                        if required_action:
                            scope.update(capabilities=["web"],
                                         tool_names=["browser_read_pages", "save_fixture_note"],
                                         required_tool_names=["browser_read_pages", "save_fixture_note"])
                        return call("request_tool_scope", scope)
                    assert "present_research_answer" in {tool["name"] for tool in kwargs["tools"]}
                    return call("present_research_answer", {"answer": quote, "outcome_updates": updates})
                assert failure
                if required_action:
                    if self.steps == 4:
                        assert "Final answer pass" not in kwargs["system"]
                        assert "save_fixture_note" in {row["name"] for row in kwargs["tools"]}
                        return call("save_fixture_note", {})
                    if self.steps == 5:
                        updated = call("request_tool_scope", {"capabilities": [], "outcome_updates": [
                            {"id": "saved", "status": "verified", "evidence": [{"invocation_id": actions[0],
                             "json_pointer": "/action_receipt/type", "value": "action_receipt"}]}]})
                        updated["content"][0]["id"] = "scope-save-note"
                        return updated
                    assert self.steps == 6
                    return {"content": [{"type": "text", "text": quote + " Nota guardada."}], "stop_reason": "end_turn"}
                if short_writing:
                    assert self.steps == 4 and "Final answer pass" in kwargs["system"]
                    assert kwargs.get("timeout", 0) >= 30
                    assert {row["name"] for row in kwargs["tools"]} == {"present_research_answer"}
                    return call("present_research_answer", {"answer": quote, "outcome_updates": []})
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise
            if failure == "empty":
                remaining_tools = {tool["name"] for tool in kwargs["tools"]}
                if "Final answer pass" not in kwargs["system"]:
                    raise TimeoutError("make the remaining pass final")
                assert not remaining_tools - {"present_research_answer"}
                return {"content": [], "stop_reason": "end_turn"}
            raise failure("synthetic writer failure")

    model = Model()
    conversation = "web:source-recovery"
    app = create_app(runtime, AgentOrchestrator(model_client=model), registry)
    prompt = "¿Qué precio, tamaño y valoración tiene el aceite?"
    if required_action:
        prompt += " Guarda también una nota con el resultado."
    with TestClient(app) as client:
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        if model.error:
            raise model.error
        assert response.status_code == 200 and quote in response.json()["text"], response.text
        if short_writing:
            assert response.json()["type"] == "message" and not response.json().get("approval_id")
        elif failure:
            assert "Here’s what I could verify" in response.json()["text"]
    assert len(reads) == 1
    if failure:
        assert model.steps >= 4
    if failure == "empty":
        assert "didn’t produce a complete answer" in response.json()["text"]
    elif short_writing:
        assert model.steps == (6 if required_action else 4)
        assert len(actions) == int(required_action)
        events = runtime.store.list_conversation_events(conversation)
        turn = next(event for event in events if event.get("event_type") == "conversation.chat_turn")
        assert turn["response_fulfilled"] is True
        assert not any(event.get("event_type") == "conversation.model_failure" for event in events)
    elif failure:
        events = runtime.store.list_conversation_events(conversation)
        assert any(event.get("error_type") == failure.__name__ and event.get("execution_id")
                   and (failure is not TimeoutError or event.get("research_phase") == "final_answer")
                   for event in events if event.get("event_type") == "conversation.model_failure")
    else:
        assert model.steps == 3


@pytest.mark.parametrize("code_mode,prompt,structured", [
    (False, "Compara el precio y la valoración.", False),
    (True, "価格と評価を比べてください。", False),
    (True, "قارن السعر والتقييم.", False),
    (True, "¿Hay un tamaño mayor? Dame el enlace.", True),
    (False, "大きいサイズのリンクを教えてください。", True),
])
def test_inspected_excerpt_finishes_research_without_citation_retries(
        tmp_path, monkeypatch, record_property, code_mode, prompt, structured):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if code_mode else "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    url = "https://example.test/listings"
    quote = "4.8 de 5 · 19 €"
    selected = f"Verbena B · {quote}"
    paragraph = "Verbena B · " + "Información de la opción. " * 8 + quote
    source = f"Verbena A · {quote}\n" + "Información general.\n" * 210 + paragraph + "\n" + "Condiciones.\n" * 430
    start = source.index(paragraph)
    link = "https://example.test/verbena/grande?ref=" + "x" * 370
    label = "Verbena B — tamaño grande"
    links = [{"text": "Opciones pequeñas", "url": "https://example.test/verbena/pequena"},
             {"text": label, "url": link}]
    reads = []

    def fetch(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "items": [], "details": [], "completed_pages": 1,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
            "source_record_collections": [{"path": ["documents"], "identity_fields": ["url"], "context_fields": ["text"]}],
            "documents": [{"url": url, "text": source, "links": links if structured else []}],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read a native listing", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",), code_mode_allowed=True,
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"]}), fetch)
    runtime.active_tool_registry = registry

    class Model:
        steps = 0
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            self.steps += 1
            try:
                return self.step(kwargs)
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise

        def step(self, kwargs):
            def native(name, arguments):
                if code_mode:
                    expression = f"call_tool({name!r}, {arguments!r})['output']"
                    response = call("code_mode", {"tool_names": [name], "code": expression})
                    response["content"][0]["id"] += f"-{self.steps}"
                    return response
                return call(name, arguments)

            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "row", "description": prompt}]})
            if self.steps == 2:
                return native("browser_read_pages", {"url": url})
            if self.steps == 3:
                return native("inspect_retained_evidence", {"requests": [{
                    "invocation_id": reads[0], "json_pointer": "/documents/0/links" if structured else "/documents/0/text",
                    "offset": 0 if structured else start, "length": 2400,
                }]})
            assert self.steps == 4, "A citation retry reached the provider"
            packet = evidence_packet(kwargs["messages"])
            if structured:
                assert link in str(kwargs["messages"])
                references = {field["field"]: field["evidence_ref"]
                              for item in packet for field in item.get("inspected_evidence_fields", ())
                              if field["invocation_id"] == reads[0]}
                proof = [{"evidence_ref": references[f"/documents/0/links/1/{field}"]} for field in ("text", "url")]
                return call("present_research_answer", {"answer": f"{label} [Ver oferta]({link})", "outcome_updates": [
                    {"id": "row", "status": "verified", "evidence": proof},
                ]})
            blocks = [block for item in packet for block in item.get("inspected_evidence_blocks", ())]
            block = next((block for block in blocks if block["starts_with"].startswith("Verbena B")), None)
            assert block, blocks
            assert quote not in block["starts_with"] and paragraph in str(kwargs["messages"])
            return call("present_research_answer", {"answer": selected, "outcome_updates": [
                {"id": "row", "status": "verified", "evidence": [{"evidence_ref": block["evidence_ref"], "quote": quote}]},
            ]})

    model = Model()
    conversation = "web:inspected-citation"
    app = create_app(runtime, AgentOrchestrator(model_client=model), registry)
    with TestClient(app) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        elapsed = time.monotonic() - started
        if model.error:
            raise model.error
        assert response.status_code == 200 and (label if structured else selected) in response.json()["text"], response.text
        if structured:
            assert link in response.json()["text"]
        assert elapsed < 4, elapsed
        record_property("inspected_citation_seconds", elapsed)
    assert model.steps == 4 and len(reads) == 1
    with sqlite3.connect(runtime.checkpoint_path) as conn:
        payload, = conn.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id=?", (conversation,)).fetchone()
    outcome = json.loads(payload)["outcomes"]["row"]
    assert outcome["status"] == "verified"
    if structured:
        assert [(row["invocation_id"], row["value"]) for row in outcome["evidence"]] == [
            (reads[0], label), (reads[0], link)]
    else:
        proof, = outcome["evidence"]
        assert proof["invocation_id"] == reads[0] and proof["offset"] == start + paragraph.index(quote)


@pytest.mark.parametrize("repeated_inspections", [False, True])
def test_multi_page_research_bounds_provider_context_and_reuses_early_source(
        tmp_path, monkeypatch, record_property, repeated_inspections):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    urls = [f"https://example.test/region/{index}" for index in range(5)]
    quote = "西口の入場料は大人37ユーロ。"
    body = "".join(f"Listing {row:03d} · 지역 경로, apertura de la taquilla.\n" for row in range(138))
    quote_offset = len(body) // 3
    sources = {url: body + f"Region reference {index}." for index, url in enumerate(urls)}
    sources[urls[0]] = body[:quote_offset] + "\n" + quote + "\n" + body[quote_offset:]
    reads = []

    def fetch(invocation):
        url = invocation.arguments["url"]
        reads.append((url, invocation.invocation_id))
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "items": [], "details": [], "completed_pages": 1,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url}],
            "documents": [{"url": url, "text": sources[url], "links": []}],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read a native listing", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",), code_mode_allowed=True,
        input_schema={"type": "object", "properties": {"url": {"type": "string"}},
                      "required": ["url"]}), fetch)
    runtime.active_tool_registry = registry
    # Simulate an upstream provider that takes longer on oversized request
    # histories. Measure the model-facing projection and the public response.
    slow_context_chars = 52_000 if repeated_inspections else 50_000

    class Model:
        def __init__(self):
            self.reset()

        def reset(self, research=True):
            self.research = research
            self.sizes = []
            self.error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            size = len(json.dumps(kwargs["messages"], ensure_ascii=False))
            self.sizes.append(size)
            if size > slow_context_chars:
                time.sleep(.6)
            try:
                return self.respond(kwargs, len(self.sizes))
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise

        def respond(self, kwargs, step):
            messages = kwargs["messages"]
            if not self.research:
                return {"content": [{"type": "text", "text": "Bonjour !"}], "stop_reason": "end_turn"}
            if step == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "ticket", "description": "Tarif adulte, entrée ouest"}]})
            if step >= 2 + len(urls):
                code_mode = next(tool for tool in kwargs["tools"] if tool["name"] == "code_mode")
                scoped_tools = code_mode["input_schema"]["properties"]["tool_names"]["items"].get("enum", ())
                inspection_available = "inspect_retained_evidence" in scoped_tools
            if step <= 1 + len(urls):
                code = f"call_tool('browser_read_pages', {{'url': {urls[step - 2]!r}}})['output']"
            elif step <= 2 + len(urls) + 2 * repeated_inspections:
                if step == 2 + len(urls):
                    assert quote not in json.dumps(messages, ensure_ascii=False)
                assert inspection_available
                code = ("call_tool('inspect_retained_evidence', "
                    f"{{'requests': [{{'invocation_id': {reads[0][1]!r}, "
                    f"'json_pointer': '/documents/0/text', 'offset': {quote_offset + 1}, "
                    f"'length': {len(quote)}}}]}})['output']")
            else:
                assert step == 3 + len(urls) + 2 * repeated_inspections
                assert inspection_available is not repeated_inspections
                assert quote in json.dumps(messages, ensure_ascii=False)
                proof = next(block["evidence_ref"] for item in evidence_packet(messages)
                    for block in item.get("inspected_evidence_blocks", ())
                    if block["invocation_id"] == reads[0][1])
                table = f"| 観測 | 記録 |\n| --- | --- |\n| 料金 | {quote} |"
                return call("present_research_answer", {"answer": table, "outcome_updates": [
                    {"id": "ticket", "status": "verified", "evidence": [{"evidence_ref": proof, "quote": quote}]},
                ]})
            tool_name = "browser_read_pages" if step <= 1 + len(urls) else "inspect_retained_evidence"
            response = call("code_mode", {"tool_names": [tool_name], "code": code})
            response["content"][0]["id"] += f"-{step}"
            return response

    model = Model()
    research_elapsed, plain_elapsed, peaks = [], [], []
    app = create_app(runtime, AgentOrchestrator(model_client=model), registry)
    with TestClient(app) as client:
        for index, prompt in enumerate(("複数の会場を調べ、西口の料金を教えて。", "Compare ces salles et trouve le tarif à l’ouest.")):
            model.reset()
            reads.clear()
            conversation = f"web:bounded-research-{index}"
            start = time.perf_counter()
            response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
            research_elapsed.append(time.perf_counter() - start)
            if model.error:
                raise model.error
            assert response.status_code == 200 and quote in response.json()["text"], response.text
            assert f"| 観測 | 記録 |\n| --- | --- |\n| 料金 | {quote} |" in response.json()["text"]
            assert [url for url, _ in reads] == urls and len(model.sizes) == 8 + 2 * repeated_inspections
            with sqlite3.connect(runtime.checkpoint_path) as conn:
                payload, = conn.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id=?",
                                        (conversation,)).fetchone()
            outcome = json.loads(payload)["outcomes"]["ticket"]
            proof, = outcome["evidence"]
            assert outcome["status"] == "verified"
            assert proof["invocation_id"] == reads[0][1] and proof["value"] == quote
            peaks.append(max(model.sizes))

            model.reset(research=False)
            start = time.perf_counter()
            response = client.post("/api/chat", json={"text": "Bonjour !", "conversation_id": f"web:plain-{index}"})
            plain_elapsed.append(time.perf_counter() - start)
            assert response.status_code == 200 and response.json()["text"] == "Bonjour !"
            assert len(model.sizes) == 1

    record_property("peak_model_message_chars", max(peaks))
    record_property("mean_research_seconds", sum(research_elapsed) / len(research_elapsed))
    record_property("mean_plain_seconds", sum(plain_elapsed) / len(plain_elapsed))
    assert max(peaks) <= slow_context_chars, peaks
    assert sum(research_elapsed) / len(research_elapsed) < 6, research_elapsed
    assert sum(plain_elapsed) / len(plain_elapsed) < 1, plain_elapsed


@pytest.mark.parametrize("prompt,action,expected_calls", [
    ("Compare les tarifs et recommande une option.", "clean", 3),
    ("料金を比較して、おすすめを教えてください。", "repair", 4),
    ("قارن الأسعار واقترح الخيار الأفضل.", "invalid", 4),
    ("Compara las tarifas y recomienda una opción.", "omit", 4),
])
def test_comparison_cites_captured_passages_in_the_answer(
        tmp_path, monkeypatch, record_property, prompt, action, expected_calls):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    quotes = {"north": "Option nord · 24 € par personne", "south": "南のプラン・一人あたり38ユーロ"}
    urls = {key: f"https://example.test/{key}" for key in quotes}
    reads, calls = [], []
    unsupported = "Unverified draft: the second option costs 5 euros."
    answer = "24 € contre 38 € — option nord."

    def fetch(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "items": [], "details": [], "completed_pages": 2,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url} for url in urls.values()],
            "documents": [{"url": urls[key], "text": quote + "\n" + "Conditions générales.\n" * 400,
                           "links": []} for key, quote in quotes.items()],
        })

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("browser_read_pages", "Read two native source documents", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=("web",),
        input_schema={"type": "object", "properties": {"urls": {"type": "array", "items": {"type": "string"}}},
                      "required": ["urls"]}), fetch)
    runtime.active_tool_registry = registry

    class Model:
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            calls.append(len(calls) + 1)
            try:
                return self.step(kwargs, calls[-1])
            except Exception as exc:
                if self.error is None:
                    self.error = exc
                raise

        def step(self, kwargs, step):
            if step == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "required_outcomes": [
                        {"id": key, "description": key} for key in quotes
                    ] + [{"id": "comparison", "description": prompt, "kind": "computation"}]})
            if step == 2:
                return call("browser_read_pages", {"urls": list(urls.values())})
            tools = {tool["name"] for tool in kwargs["tools"]}
            assert "present_research_answer" in tools
            passages = {row["value"]: row["evidence_ref"]
                        for item in evidence_packet(kwargs["messages"]) for document in item["documents"]
                        for window in document["text_windows"] for row in window.get("passages", ())}
            refs = {key: {"evidence_ref": passages[quote]} for key, quote in quotes.items()}
            if step == 4:
                assert tools == {"present_research_answer"}
                correction = kwargs["messages"][-1]["content"][0]["text"]
                assert refs["south"]["evidence_ref"] in correction and quotes["south"] in correction
                assert quotes["south"] not in kwargs["system"]
            else:
                assert step == 3
            if action == "omit" and step == 4:
                return call("present_research_answer", {"answer": unsupported, "outcome_updates": []})
            invalid = action in {"invalid", "omit"} or action == "repair" and step == 3
            south = {**refs["south"], "quote": "5 euros"} if invalid else refs["south"]
            marker = "cite" + "".join(ref["evidence_ref"] for ref in refs.values())
            return call("present_research_answer", {"answer": unsupported if invalid else f"{answer} {marker}",
                "findings": [{"text": unsupported, "evidence": [refs["north"]]}] if invalid else [],
                "outcome_updates": [
                    {"id": "north", "status": "verified", "evidence": [refs["north"]]},
                    {"id": "south", "status": "verified", "evidence": [south]},
                    *([] if invalid else [{"id": "comparison", "status": "verified", "evidence": list(refs.values())}]),
                ]})

    model = Model()
    conversation = "web:comparison-citations"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        elapsed = time.monotonic() - started
    if model.error:
        raise model.error
    assert response.status_code == 200, response.text
    reply = response.json()["text"]
    partial = action in {"invalid", "omit"}
    assert (quotes["north"] if partial else answer) in reply, reply
    assert "citeE" not in reply
    assert unsupported not in reply
    assert len(reads) == 1 and len(calls) == expected_calls
    assert elapsed < 4, elapsed
    record_property("comparison_citation_seconds", elapsed)
    with sqlite3.connect(runtime.checkpoint_path) as conn:
        payload, = conn.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id=?", (conversation,)).fetchone()
    outcomes = json.loads(payload)["outcomes"]
    assert outcomes["north"]["status"] == "verified"
    assert outcomes["north"]["evidence"][0]["value"] == quotes["north"]
    if partial:
        assert outcomes["south"]["status"] == outcomes["comparison"]["status"] == "pending"
    else:
        assert outcomes["south"]["status"] == outcomes["comparison"]["status"] == "verified"
        assert [ref["value"] for ref in outcomes["comparison"]["evidence"]] == list(quotes.values())
