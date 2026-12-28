"""Real chat route, SQLite restart, saved code execution and visible replies."""
from tests.workflow_provider_protocol import workflow_provider_reply
from datetime import UTC, datetime
import json
import os

import pytest

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Container E2E only')


def setup(tmp_path,monkeypatch,grant=True):
    from nullion import chat_store
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import create_core_tool_registry
    from nullion.approvals import create_permission_grant
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL
    for key,value in {'NULLION_HOME':tmp_path/'home','NULLION_ENV_FILE':tmp_path/'home'/'.env',
        'NULLION_WORKSPACE_STORAGE_ROOT':tmp_path/'storage','NULLION_TASK_PLANNER_FEED_MODE':'off',
        'NULLION_ACTIVITY_TRACE_ENABLED':'0','NULLION_MEMORY_ENABLED':'0','NULLION_CHAT_STARTUP_WARMUP':'0',
        'NULLION_TERMINAL_ENABLED':'1'}.items():monkeypatch.setenv(key,str(value))
    monkeypatch.setattr(chat_store,'_store',None)
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    registry=create_core_tool_registry(workspace_root=tmp_path)
    runtime.active_tool_registry=registry
    if grant:
        runtime.store.add_permission_grant(create_permission_grant(approval_id='fixture',principal_id=OPERATOR_PERMISSION_PRINCIPAL,
            permission='tool:terminal_exec',granted_by='fixture',granted_at=datetime.now(UTC)))
    return runtime,registry


def last_output(kwargs,name):
    for message in reversed(kwargs['messages']):
        for item in reversed(message.get('content',[]) if isinstance(message.get('content'),list) else []):
            if item.get('type')=='tool_result' and item.get('tool_use_id')==name:
                content=item['content']
                if isinstance(content,list):content='\n'.join(b.get('text','') for b in content if b.get('type')=='text')
                payload=json.loads(content)
                return payload.get('output',payload)
    raise AssertionError(f'Missing {name} output')


def test_real_terminal_schema_failure_exception_and_approval_resume(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.tools import ToolExecutor,ToolInvocation
    from nullion.web_app import create_app
    from test_reusable_tools import definition
    runtime,registry=setup(tmp_path,monkeypatch,grant=False)
    saved=registry.invoke(ToolInvocation('save','local_tool_save','web:review',definition()))
    args={'name':'sum_values','revision':saved.output['revision'],'arguments':{'values':[4,8]}}
    blocked=ToolExecutor(store=runtime.store,registry=registry).invoke(ToolInvocation('run','local_tool_run','web:review',args))
    assert blocked.status=='denied' and blocked.output['requires_approval'],blocked
    aid=blocked.output['approval_id'];approval=runtime.store.get_approval_request(aid)
    assert approval.resource=='terminal_exec'
    assert approval.context['tool_arguments']['saved_tool']['revision']==saved.output['revision']
    # Approving the exact nested command runs actual Python, never a mocked tool body.
    runtime.checkpoint(force=True)
    with TestClient(create_app(runtime,None,registry)) as client:
        accepted=client.post('/api/approve/'+aid,json={'mode':'once'})
        assert accepted.status_code==200,accepted.text
    from nullion.approvals import create_permission_grant
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL
    runtime.store.add_permission_grant(create_permission_grant(approval_id='fixture',principal_id=OPERATOR_PERMISSION_PRINCIPAL,
        permission='tool:terminal_exec',granted_by='fixture',granted_at=datetime.now(UTC)))
    for source,reason in [('def run(arguments):\n    return {"total":"wrong"}', 'output_schema_mismatch'),
                          ('def run(arguments):\n    raise RuntimeError("synthetic tool error")','execution_failed')]:
        changed=definition();changed.update(source=source,expected_revision=args['revision'])
        save=registry.invoke(ToolInvocation('update','local_tool_save','web:review',changed))
        args['revision']=save.output['revision']
        result=ToolExecutor(store=runtime.store,registry=registry).invoke(ToolInvocation('run','local_tool_run','web:review',args))
        assert result.status=='failed' and result.output['reason']==reason,result
        exact=registry.invoke(ToolInvocation('read','local_tool_read','web:review',{'name':'sum_values'}))
        assert exact.output['successful_runs']==0 and exact.output['failed_runs']==1


@pytest.mark.parametrize('mode',['once','always'])
def test_chat_approval_resumes_saved_revision_without_granting_blanket_shell(tmp_path,monkeypatch,mode):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app
    from nullion.tools import ToolInvocation,ToolExecutor
    from test_reusable_tools import definition
    from test_memory_and_document_recall_contract import ScriptedProvider,response,tool
    runtime,registry=setup(tmp_path,monkeypatch,grant=False)
    saved=registry.invoke(ToolInvocation('save','local_tool_save','web:review',definition()))
    args={'name':'sum_values','revision':saved.output['revision'],'arguments':{'values':[6,7]}}
    class Model(ScriptedProvider):
        steps=0
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            aux=self.auxiliary(kw)
            if aux is not None:return aux
            self.steps+=1
            if self.steps==1:return tool('request_tool_scope',{'capabilities':['local_tools']})
            if self.steps==2:return tool('local_tool_run',args)
            assert last_output(kw,'local_tool_run')['result']=={'total':13}
            return response('Total: 13. The saved tool completed.')
    model=Model();runtime.model_client=model
    with TestClient(create_app(runtime,AgentOrchestrator(model_client=model),registry)) as client:
        result=client.post('/api/chat',json={'text':'操作 51','conversation_id':'web:review'})
        payload=result.json()
        assert payload.get('type')=='approval_required',payload
        aid=payload['approval_id']
        approval=runtime.store.get_approval_request(aid)
        assert approval.context['tool_name']=='terminal_exec' and 'command' in approval.context['tool_arguments']
        assert approval.context['delegated_resume']['tool_name']=='local_tool_run'
        result=client.post('/api/approve/'+aid,json={'mode':mode})
        assert result.status_code==200,result.text
        history=client.get('/api/chat/history/web:review').json()
        assert 'Total: 13.' in str(history),(result.text,history)
    # Even an Always choice is for this reviewed command/revision, not any shell command.
    executor=ToolExecutor(store=runtime.store,registry=registry)
    other=executor.invoke(ToolInvocation('other','terminal_exec','web:review',{'command':'printf unrelated'}))
    assert other.status=='denied' and other.output.get('requires_approval'),other
    repeated=executor.invoke(ToolInvocation('repeat','local_tool_run','web:review',args))
    assert repeated.status==('completed' if mode=='always' else 'denied'),repeated
    changed=definition();changed.update(source='def run(arguments):\n    return {"total": 99}',expected_revision=args['revision'])
    update=registry.invoke(ToolInvocation('update','local_tool_save','web:review',changed))
    newer=executor.invoke(ToolInvocation('new-code','local_tool_run','web:review',{**args,'revision':update.output['revision']}))
    assert newer.status=='denied' and newer.output.get('requires_approval'),newer
