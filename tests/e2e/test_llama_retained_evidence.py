"""The shared chat boundary consumes bounded native evidence and publishes the result."""
import json
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('mode', ['signed_in', 'file_report', 'markdown_report', 'action'])
def test_owned_evidence_reaches_the_web_answer_or_report(tmp_path, monkeypatch, mode):
    from datetime import UTC, datetime
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_read_handler, _build_file_write_handler)
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('fixture-files', GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.FILESYSTEM_ACCESS, PolicyMode.ALLOW, str(tmp_path) + '/*', 'fixture', datetime.now(UTC)))
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_MODEL_TOOL_RESULT_MAX_CHARS', '10000')
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    fact = '更新コードは紫の風です。'
    file_report = mode in {'file_report', 'markdown_report'}
    markdown_captures = []
    body = 'Données de référence. ' * 700
    document = '\n'.join([body, fact, body])
    source = tmp_path / 'observaciones.txt'
    if mode == 'markdown_report':
        from llama_index.core.node_parser import MarkdownNodeParser

        parse = MarkdownNodeParser.get_nodes_from_documents

        def trace_parsed_sections(parser, documents, **kwargs):
            nodes = parse(parser, documents, **kwargs)
            markdown_captures.extend(node.text for node in nodes)
            return nodes

        monkeypatch.setattr(MarkdownNodeParser, 'get_nodes_from_documents', trace_parsed_sections)
        document = f'# Référence\n\n{body}\n\n## Mise à jour\n\n{fact}\n\n## Archives\n\n{body}'
        source = tmp_path / 'observaciones.md'
    source.write_text(document)
    conversation = f'web:owned-evidence:{mode}'
    report = artifact_root_for_principal(conversation) / 'resumen.html'
    report.parent.mkdir(parents=True, exist_ok=True)
    webpage = 'https://private.test/observations'
    output_html = f'<html><body><h1>{fact}</h1><p>Observaciones verificadas.</p></body></html>'
    invoked, completed_receipts = [], []
    if file_report:
        name, capability = 'file_read', 'local_files'
        read_file = _build_file_read_handler(tmp_path, allowed_roots=(tmp_path,))

        def handle(invocation):
            invoked.append(invocation.tool_name)
            result = read_file(invocation)
            completed_receipts.append(result)
            return result

        registry.register(ToolSpec('file_write', 'Save report', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
            False, 5, capability_tags=('local_files',), produced_artifact_extensions=('.html',)),
            _build_file_write_handler(tmp_path, allowed_roots=(tmp_path,)))
        request = f'Lee {source.name}, genera un informe HTML y adjunta el archivo.'
        args = {'path': str(source)}
    elif mode == 'signed_in':
        name, capability = 'browser_extract_text', 'web'

        def handle(invocation):
            invoked.append(invocation.tool_name)
            result = ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                {'page_url': webpage, 'session_id': 'existing-authorized-session', 'text': document})
            completed_receipts.append(result)
            return result

        request = '開いているアカウントページの更新情報を要約してください。'
        args = {}
    else:
        name, capability = 'file_write', 'local_files'
        action_record = tmp_path / 'fixture-action-record'
        summary = 'La sesión se trasladó al jueves.'
        receipt = {'type': 'action_receipt', 'action': 'updated', 'object_type': 'record',
            'object_id': 'record-42', 'summary': summary, 'details': ['Hora confirmada 16:00.'],
            'changes': [{'field': 'day', 'old': 'lunes', 'new': 'jueves'}]}

        def handle(invocation):
            invoked.append(invocation.tool_name)
            action_record.write_text(invocation.arguments['content'])
            result = ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'message': summary, 'changes': receipt['changes'], 'action_receipt': receipt})
            completed_receipts.append(result)
            return result

        request = 'Cambia el día y explica lo que cambió.'
        args = {'path': str(action_record), 'content': 'jueves'}
    side_effect = ToolSideEffectClass.WRITE if mode == 'action' else ToolSideEffectClass.READ
    registry.register(ToolSpec(name, 'Authorized native tool', ToolRiskLevel.LOW, side_effect, False, 5,
                               capability_tags=(capability,), replay_safe_after_completion=mode == 'action'), handle)

    class Model:
        step = 0
        seen = False

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            names = {tool['name'] for tool in options.get('tools', [])}
            if 'select_attachment_format' in names:
                return call('select_attachment_format', {'extension': None, 'confidence': 1})
            self.step += 1
            if self.step == 1:
                scope = {'capabilities': [capability], 'tool_names': [name], 'required_tool_names': [name]}
                if file_report:
                    scope['tool_names'].append('file_write')
                    scope['required_tool_names'].append('file_write')
                    scope['artifact_extensions'] = ['.html']
                return call('request_tool_scope', scope)
            if self.step == 2:
                return call(name, args)
            if self.step == 3:
                serialized = json.dumps(options['messages'], ensure_ascii=False)
                if mode == 'action':
                    blocks = [json.loads(part['text']) for row in options['messages'] for block in row['content']
                        if block.get('type') == 'tool_result' for part in block.get('content', ())]
                    view, = [row['output'] for row in blocks if isinstance(row.get('output'), dict)
                             and 'action_receipt' in row['output']]
                    assert view['action_receipt'] == receipt and 'message' not in view and 'changes' not in view
                    self.seen = True
                    return text(f'{summary} Hora confirmada 16:00.')
                assert 'text_windows' in serialized and 'available_chars' in serialized and fact in serialized
                assert len(serialized) < len(document)
                assert 'inspect_retained_evidence' in names
                self.seen = True
                if file_report:
                    return call('file_write', {'path': str(report), 'content': output_html})
                return text(f'{fact} {webpage}')
            if 'select_artifact_delivery' in names:
                return call('select_artifact_delivery', {'status': 'selected', 'artifact_ids': ['a0']})
            return text(f'{fact} {report}')

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation, 'text': request})
        assert response.status_code == 200, response.text
        visible = response.json()
        assert invoked == [name] and model.seen, visible
        if file_report:
            assert fact in report.read_text()
            assert len(visible['artifacts']) == 1, visible
            attachment, = visible['artifacts']
            assert client.get(attachment['url']).content == report.read_bytes()
            if mode == 'markdown_report':
                assert any(fact in section and section in document for section in markdown_captures)
        elif mode == 'signed_in':
            assert fact in visible['text']
        else:
            assert 'jueves' in visible['text'] and '16:00' in visible['text']
        turn, = [row for row in runtime.store.list_conversation_events(conversation)
                 if row['event_type'] == 'conversation.chat_turn']
        native, = [row for row in turn['tool_results'] if row['tool_name'] == name]
        assert native['status'] == 'completed'
        if mode == 'action':
            assert native['output']['action_receipt'] == receipt
            assert action_record.read_text() == 'jueves'
        else:
            assert native['invocation_id'] == completed_receipts[0].invocation_id
            assert completed_receipts[0].output['text' if mode == 'signed_in' else 'content'] == document


def test_scheduled_report_delivers_a_fact_from_a_retained_file_passage(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_read_handler, _build_file_write_handler)
    from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_MODEL_TOOL_RESULT_MAX_CHARS', '10000')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('file_read', 'Read source', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, capability_tags=('local_files',)), _build_file_read_handler(allowed_roots=(tmp_path,)))
    registry.register(ToolSpec('file_write', 'Write report', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, capability_tags=('local_files',), produced_artifact_extensions=('.html',)),
        _build_file_write_handler(allowed_roots=(tmp_path,)))
    phrase = '点検済みの値は 47。'
    source = tmp_path / 'measurements.txt'
    source.write_text('\n'.join(['Registro de inspección. ' * 700, phrase, 'Registro de inspección. ' * 700]))
    path = artifact_root_for_principal('telegram:2222') / 'report.html'
    html = f'<html><body><h1>点検結果</h1><p>{phrase}</p></body></html>'
    job = crons.add_cron('点検結果', '* * * * *', '記録を読み、HTMLの点検レポートを添付してください。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}],
        })

    class Model:
        step = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.step += 1
            if self.step == 1:
                if any(tool['name'] == 'request_tool_scope' for tool in options.get('tools', ())):
                    return call('request_tool_scope', {'capabilities': ['local_files'], 'tool_names': ['file_read', 'file_write'],
                        'required_tool_names': ['file_read', 'file_write'],
                        'artifact_deliverables': [{'role': 'file', 'extension': '.html'}]})
                self.step = 2
            if self.step == 2:
                return call('file_read', {'path': str(source)})
            if self.step == 3:
                packet = json.dumps(options['messages'], ensure_ascii=False)
                self.packet = packet
                assert 'text_windows' in packet and phrase in packet
                return call('file_write', {'path': str(path), 'content': html})
            return text(f'{phrase}\nMEDIA:{path}')

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    packet = getattr(model, 'packet', '')
    assert result['execution_outcome']['status'] == 'succeeded', (
        result['execution_outcome'], model.step, len(packet), 'text_windows' in packet, phrase in packet, packet[-2200:])
    delivered, = [row['bytes'] for row in deliveries if 'bytes' in row]
    assert delivered == path.read_bytes() and phrase.encode() in delivered
    assert sum(r.tool_name == 'file_read' for r in result['tool_results']) == 1
