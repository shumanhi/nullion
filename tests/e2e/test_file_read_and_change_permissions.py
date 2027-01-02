"""In a chat on Balanced, a lasting yes to reading a file doesn't change it, and Permissions names each yes."""
import json
import os

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_approval_resume_delivery_contracts import setup_terminal
from tests.e2e.test_strict_security_level import Model

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


def test_reading_and_changing_are_asked_listed_and_taken_back_apart(tmp_path, tmp_path_factory, monkeypatch):
    from nullion import preferences
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
    preferences._PREFS_PATH.write_text(json.dumps({'approval_strictness': 'balanced', 'sentinel_risk_level': 4}))
    target = tmp_path_factory.mktemp('outside') / '計画.txt'
    target.write_text('old')
    model = Model('file_read', None)
    runtime.model_client = model
    runtime.checkpoint(force=True)

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        def status():
            return client.get('/api/status?full=1').json()

        def waiting():
            return [row for row in status()['approvals'] if row['status'] == 'pending']

        for tool, arguments, kind in (('file_read', {'path': str(target)}, 'read'),
                                      ('file_write', {'path': str(target), 'content': 'new'}, 'change')):
            model.tool, model.arguments, model.asked = tool, arguments, False
            client.post('/api/chat', json={'text': '計画', 'conversation_id': f'web:{kind}'})
            card, = waiting()
            assert target.read_text() == 'old'
            reply = client.post(f"/api/approve/{card['approval_id']}", json={'mode': 'always'})
            assert reply.status_code == 200, reply.text
        assert target.read_text() == 'new' and not waiting()

        def allowed():
            return {row['file_access']: row['rule_id'] for row in status()['boundary_rules']
                    if row['active'] and row['boundary_kind'] == 'filesystem_access'}

        rules = allowed()
        assert set(rules) == {'read', 'change'}
        assert client.post(f"/api/permissions/boundary-rule/{rules['change']}/revoke").status_code == 200
        assert set(allowed()) == {'read'}
