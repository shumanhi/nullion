"""Real runner, persistence, Web UI and scheduled delivery; external sources/models scripted."""
import json
import os

import pytest

from tests.e2e.test_reviewed_failure_boundaries import isolated
from tests.e2e.test_universal_outcome_review_boundary import text

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker product boundary')


@pytest.mark.parametrize('failure_point', ['execution', 'artifact', 'publication', 'publication-partial'])
def test_web_orchestrator_exception_never_starts_another_execution(tmp_path, monkeypatch, failure_point):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator, TurnResult
    from nullion.artifacts import artifact_root_for_runtime
    from nullion.execution_outcome import prepare_answer
    from nullion.tools import ToolRegistry, ToolResult
    from nullion.web_app import create_app

    runtime, _ = isolated(tmp_path, monkeypatch)
    artifact = artifact_root_for_runtime(runtime) / "summary.txt"
    registry = ToolRegistry()
    calls = []
    answer = '確認済みの値は 7 です。'
    prompt = '選択した情報を summary.txt にまとめて。' if failure_point == 'artifact' else '選択した情報を確認して。'

    class FaultingOrchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            calls.append(kwargs['user_message'])
            if failure_point == 'artifact' and len(calls) == 1:
                artifact.parent.mkdir(parents=True, exist_ok=True)
                artifact.write_text(answer, encoding='utf-8')
                record = kwargs['tool_result_callback']
                record(ToolResult('scope-1', 'request_tool_scope', 'completed', {
                    'artifact_extensions': ['.txt'], 'required_tool_names': ['file_write'],
                }))
                record(ToolResult('file-1', 'file_write', 'completed', {'path': str(artifact)}))
                raise ValueError('private fixture detail')
            if failure_point == 'execution' and len(calls) == 1:
                raise ValueError('private fixture detail')
            complete = failure_point == 'publication'
            result = TurnResult('fixture-turn', answer, response_fulfilled=complete)
            result.prepared_answer = prepare_answer(kwargs['user_message'], answer, [], complete=complete)
            return result

        def review_turn_result(self, result, **kwargs):
            raise ValueError('private fixture detail')

    conversation = 'web:single-execution-failure'
    with TestClient(create_app(runtime, FaultingOrchestrator(model_client=object()), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation, 'text': prompt})
        if failure_point == 'artifact':
            payload, = response.json()['artifacts']
            assert payload['name'] == 'summary.txt'
            download = client.get(payload['url'])
            assert download.status_code == 200
            assert download.content == answer.encode()

    assert response.status_code == 200, response.text
    assert calls == [prompt]
    visible = response.json()['text']
    assert 'private fixture detail' not in visible
    if failure_point.startswith('publication'):
        assert visible == answer
    elif failure_point == 'execution':
        assert 'The request stopped before I could finish.' in visible
    event, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    if failure_point == 'artifact':
        assert any(row['tool_name'] == 'file_write' and row['status'] == 'completed' for row in event['tool_results'])
    else:
        assert event['assistant_reply'] == visible
    failure, = [row for row in event['tool_results'] if row['tool_name'] == 'model_tools']
    assert event['response_fulfilled'] is (failure_point == 'publication')
    assert failure['status'] == 'failed'
    assert failure['output']['error_type'] == 'ValueError'
    assert failure['output']['last_completed_phase']
    assert failure['output']['failure_site'].startswith('test_shared_failure_outcome_delivery.py:')
