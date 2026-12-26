"""A reply that presents two finished files sends both, whatever a later choice between versions says."""
import json
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


def _svg(label):
    return f'<svg xmlns="http://www.w3.org/2000/svg" width="200" height="100"><text x="4" y="40">{label}</text></svg>'


@pytest.mark.parametrize('prompt, intro, first, second', [
    ('Kannst du ein Bild von einem Pfau machen?', 'Hier ist dein Pfau in zwei Fassungen: das Bild und eine Karte mit Text.', '**Original**', '**Karte mit Text**'),
    ('孔雀の絵を作ってください。', '孔雀を二つの形で用意しました。元の絵と文字入りのカードです。', '元の絵', '文字入りカード'),
])
@pytest.mark.parametrize('goal_open', [False, True])
def test_every_presented_file_reaches_the_person(tmp_path, monkeypatch, prompt, intro, first, second, goal_open):
    from fastapi.testclient import TestClient
    from nullion import chat_store, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifact_lifecycle import delivery_manifest
    from nullion.artifacts import artifact_root_for_principal
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler

    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / 'home'))
    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path / 'none.env'))
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    chat_store._store = None
    conversation = 'web:presented-files'
    root = artifact_root_for_principal(conversation)
    root.mkdir(parents=True, exist_ok=True)
    original, card, working = root / 'pfau.svg', root / 'pfau-karte.svg', root / 'entwurf.svg'
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('file_write', 'Write requested files', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 10),
                      _build_file_write_handler(tmp_path, allowed_roots=[tmp_path]))

    class Provider:
        phase = 0

        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            names = {row['name'] for row in kwargs.get('tools', [])}

            def tool(name, data, key='x'):
                return {'type': 'tool_use', 'id': f'{name}{self.phase}{key}', 'name': name, 'input': data}

            if 'select_artifact_delivery' in names:
                # The choice that lost the card: only one version of "the" picture.
                return {'stop_reason': 'tool_use', 'content': [tool('select_artifact_delivery', {
                    'status': 'selected', 'selected_ids': ['a0'], 'reason': 'Only this one was requested.',
                    'required_html_variants': []})]}
            if not names:
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '{}'}]}
            self.phase += 1
            assert self.phase < 12, 'The request never ended'
            if self.phase == 1:
                return {'stop_reason': 'tool_use', 'content': [tool('request_tool_scope', {
                    'capabilities': ['local_files'], 'tool_names': ['file_write'], 'required_tool_names': ['file_write'],
                    'artifact_extensions': ['.svg'],
                    **({'required_outcomes': [{'id': 'bild', 'kind': 'artifact', 'description': 'Ein Bild'}]} if goal_open else {})})]}
            if self.phase == 2:
                return {'stop_reason': 'tool_use', 'content': [
                    tool('file_write', {'path': str(path), 'content': _svg(path.stem)}, path.stem)
                    for path in (working, original, card)]}
            return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text':
                f'🦚 {intro}\n\n{first}\nMEDIA:{original}\n\n{second}\nMEDIA:{card}'}]}

    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    model = Provider()
    runtime.model_client = model
    with TestClient(web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)) as client:
        response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
        assert response.status_code == 200, response.text
        data = response.json()
        # Both pictures arrive. The working copy, which the reply never presented, does not.
        assert {row['name'] for row in data['artifacts']} == {original.name, card.name}, data
        for row in data['artifacts']:
            assert client.get(row['url']).content == _svg(row['name'].removesuffix('.svg')).encode()
        assert first in data['text'] and second in data['text']
    turns = [event for event in runtime.store.list_conversation_events(conversation)
             if event.get('event_type') == 'conversation.chat_turn']
    assert set(delivery_manifest(turns[-1]['tool_results'])) == {str(original), str(card)}
