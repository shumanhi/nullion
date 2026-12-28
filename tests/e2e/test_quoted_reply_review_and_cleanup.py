"""Real Telegram ingress/review and real cron terminal execution boundaries."""
from tests.workflow_provider_protocol import workflow_provider_reply
import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace
import time
import pytest

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Container E2E only')

def text(value):return {'stop_reason':'end_turn','content':[{'type':'text','text':value}]}
def call(name,args):return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':name+'-id','name':name,'input':args}]}

def isolate(tmp_path,monkeypatch):
    from nullion import crons,chat_store
    from nullion.runtime import bootstrap_persistent_runtime
    for key in ['NULLION_HOME','NULLION_DATA_DIR','NULLION_WORKSPACE_STORAGE_ROOT']:
        monkeypatch.setenv(key,str(tmp_path/key))
    for key in ['NULLION_MEMORY_ENABLED','NULLION_ACTIVITY_TRACE_ENABLED']:monkeypatch.setenv(key,'false')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE','off')
    # Only the engine of the test browser, which has none. A test that searches names its own.
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES',os.environ.get('NULLION_BROWSER_SEARCH_ENGINES') or 'default')
    monkeypatch.setattr(crons,'_RUNTIME_DB_PATH',tmp_path/'runtime.db');chat_store._store=None
    return bootstrap_persistent_runtime(tmp_path/'runtime.db')



@pytest.mark.parametrize('personal',[False,True])
def test_scheduled_terminal_source_cleanup_does_not_ask_or_delete(tmp_path,monkeypatch,personal):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,_build_terminal_exec_handler
    from nullion.policy import BoundaryKind,GLOBAL_PERMISSION_PRINCIPAL,BoundaryPolicyRule,PolicyMode
    from datetime import datetime,UTC
    runtime=isolate(tmp_path,monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('files',GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.FILESYSTEM_ACCESS,PolicyMode.ALLOW,'*','fixture',datetime.now(UTC)))
    registry=ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('terminal_exec','Run terminal',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,15),
        _build_terminal_exec_handler(workspace_root=tmp_path,allowed_roots=(tmp_path,)))
    class Model:
        phase=0
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.phase+=1
            if self.phase==1:return call('terminal_exec',{'command':"python -c 'print(\"x\" * 6000)'",'network_mode':'inherit'})
            if self.phase==2:
                # The overview of everything read stands after the result, so the result is not always the last message.
                raw=next(block['content'] for message in reversed(kw['messages']) if isinstance(message['content'],list)
                    for block in message['content'] if block.get('type')=='tool_result')
                if isinstance(raw,list):raw=''.join(block.get('text','') for block in raw)
                result=json.loads(raw);result=result.get('output',result)
                self.path=next(item['path'] for item in result['artifact_descriptors'] if item['kind']=='terminal_output')
                target=str(tmp_path/'personal.txt') if personal else self.path
                return call('terminal_exec',{'command':'rm -f '+target,'network_mode':'inherit'})
            assert 'runtime_source_retained' in json.dumps(kw['messages']), json.dumps(kw['messages'][-1])
            return text('Completed the scheduled check.')
    (tmp_path/'personal.txt').write_text('keep')
    model=Model()
    from nullion.cron_delivery import run_cron_delivery_workflow,CronRunDeliveryCallbacks,cron_delivery_block_reason
    from nullion import crons
    job=crons.add_cron('確認','0 8 * * *','定期確認',enabled=False,delivery_channel='web',delivery_target='telegram:123')
    turns=[];delivered=[]
    def run_agent(job,conversation):
        result=AgentOrchestrator(model_client=model).run_turn(conversation_id=conversation,principal_id=conversation,
            user_message=job.task,conversation_history=[],tool_registry=registry,policy_store=runtime.store,approval_store=runtime.store,
            tool_flow_context={'scheduled_task_run':True})
        turns.append(result)
        return {'text':result.final_text,'tool_results':result.tool_results,'artifacts':result.artifacts,
            'suspended_for_approval':result.suspended_for_approval,'response_fulfilled':result.response_fulfilled}
    def save(job,conversation,value,artifacts,result):delivered.append(value);return True
    receipt=run_cron_delivery_workflow(job,label='Scheduled task',callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job:'web',delivery_target=lambda job,channel:'telegram:123',run_agent_turn=run_agent,
        record_event=lambda *args,**kwargs:None,block_reason=cron_delivery_block_reason,
        save_web_delivery=save,send_platform_delivery=lambda *args:True,health_store_path=tmp_path/'runtime.db'))
    result=turns[-1]
    assert bool(delivered) is not personal
    if not personal:assert 'Completed the scheduled check.' in delivered[0]
    assert Path(model.path).exists() and (tmp_path/'personal.txt').read_text()=='keep'
    if personal:
        assert result.suspended_for_approval
        assert runtime.store.list_approval_requests()
    else:
        assert not result.suspended_for_approval,result
        assert result.tool_results[-1].output['reason']=='runtime_source_retained'
        assert not runtime.store.list_approval_requests()
