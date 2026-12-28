"""Real chat route, scheduler store and core execution discovery; provider is fake."""
from __future__ import annotations
from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
import pytest
pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='container E2E only')

def _request_scope(kw, name, capability, **options):
    tools = {tool['name']: tool for tool in kw['tools']}
    schema = tools['request_tool_scope']['input_schema']
    assert name in schema['properties']['tool_names']['items']['enum']
    return {'stop_reason': 'tool_use', 'content': [{
        'type': 'tool_use', 'id': 'scope', 'name': 'request_tool_scope',
        'input': {'capabilities': [capability], 'tool_names': [name],
                  'required_tool_names': [name], **options},
    }]}


def test_core_exec_scope_preserves_real_runtime_approval_gate(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry,ToolSpec,ToolResult,ToolRiskLevel,ToolSideEffectClass
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE','off')
    monkeypatch.setenv('NULLION_DATA_DIR',str(tmp_path))
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db');executed=[]
    registry=ToolRegistry()
    registry.register(ToolSpec(name='terminal_exec',description='Core execution',risk_level=ToolRiskLevel.HIGH,
        side_effect_class=ToolSideEffectClass.WRITE,requires_approval=True,timeout_seconds=1,
        input_schema={'type':'object','properties':{'command':{'type':'string'}}}),
        lambda inv:executed.append(inv) or ToolResult(inv.invocation_id,inv.tool_name,'completed',{'stdout':'fixture'}))
    class Model:
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            if 'terminal_exec' not in {t['name'] for t in kw.get('tools', [])}:
                return _request_scope(kw, 'terminal_exec', 'local_shell')
            return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'exec','name':'terminal_exec',
                'input':{'command':'printf fixture'}}]}
    provider=Model();runtime.model_client=provider
    app=web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=provider),registry=registry)
    with TestClient(app) as client:
        response=client.post('/api/chat',json={'text':'実行してください。','conversation_id':'web:core-approval'})
        assert response.status_code==200,response.text
        assert response.json()['type']=='approval_required',response.json()
        assert not executed
        events=[e for e in runtime.store.events if e.event_type=='tool.invocation.denied']
        assert events[-1].payload['tool_name']=='terminal_exec'
        assert events[-1].payload['reason']=='approval_required'
        approvals=runtime.store.list_approval_requests()
        assert len(approvals)==1 and approvals[0].context['tool_name']=='terminal_exec'
        runtime.checkpoint(force=True)
        from nullion.runtime_persistence import load_runtime_store
        stored=load_runtime_store(tmp_path/'runtime.db')
        assert stored.get_approval_request(approvals[0].approval_id) is not None
