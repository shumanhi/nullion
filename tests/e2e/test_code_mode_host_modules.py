"""Host modules compose through the real chat API, native files and SQLite."""
import os

import pytest

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E')


@pytest.mark.parametrize('prompt',['保存してください','Guarda el resultado','احفظ النتيجة'])
@pytest.mark.parametrize('failure',['import','python'])
def test_repeated_program_errors_end_the_real_run_without_replaying_write(tmp_path,monkeypatch,prompt,failure):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,ToolResult
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate,call
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime=isolate(tmp_path,monkeypatch);monkeypatch.setenv('NULLION_CODE_MODE','on')
    registry=ToolRegistry();writes=[]
    def save(inv):
        writes.append(inv.invocation_id)
        (tmp_path/'prepared.txt').write_text('verified-37')
        return ToolResult(inv.invocation_id,inv.tool_name,'completed',{'saved':True})
    registry.register(ToolSpec('prepare_record','Prepare a record',ToolRiskLevel.LOW,ToolSideEffectClass.WRITE,False,5,
        input_schema={'type':'object'}),save)
    class Model:
        phase=0
        def create(self,**kwargs):
            protocol=workflow_provider_reply(kwargs,completion=True)
            if protocol is not None:return protocol
            self.phase+=1
            limit=2 if failure=='import' else 3
            assert self.phase<=limit,'Program failures consumed further model iterations'
            tail=f'import missing_package_{self.phase}' if failure=='import' else f'missing_variable_{self.phase}'
            code=("saved=call_tool('prepare_record', {})\n" if self.phase==1 else '')+tail
            selected=call('code_mode',{'tool_names':['prepare_record'],'code':code})
            selected['content'][0]['id']=f'program-{self.phase}';return selected
    model=Model()
    result=AgentOrchestrator(model_client=model).run_turn(conversation_id='telegram:host-budget',principal_id='telegram_chat',
        user_message=prompt,conversation_history=[],tool_registry=registry,policy_store=runtime.store,approval_store=runtime.store)
    assert model.phase==(2 if failure=='import' else 3) and len(writes)==1
    assert not result.suspended_for_approval and not result.reached_iteration_limit
    assert ('unsupported Python imports' if failure=='import' else 'Python errors') in result.final_text
    assert not result.response_fulfilled
    assert (tmp_path/'prepared.txt').read_text()=='verified-37'
    programs=[r for r in result.tool_results if r.tool_name=='code_mode']
    assert programs[-1].output['reason']==('code_mode_import_recovery_exhausted' if failure=='import' else 'code_mode_python_recovery_exhausted')


@pytest.mark.parametrize('fault',['memory','watchdog'])
def test_unusable_worker_stops_without_replaying_confirmed_native_write(tmp_path,monkeypatch,fault):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,ToolResult
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate,call
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime=isolate(tmp_path,monkeypatch);monkeypatch.setenv('NULLION_CODE_MODE','on')
    if fault=='watchdog':
        # Change only the external worker deadline; use the real subprocess,
        # executor, durable journal and model/receipt boundary throughout.
        import pydantic_monty
        pool=pydantic_monty.Monty
        def short_deadline(*args,**kwargs):
            kwargs['request_timeout']=.5
            return pool(*args,**kwargs)
        monkeypatch.setattr(pydantic_monty,'Monty',short_deadline)
    writes=[];registry=ToolRegistry()
    def save(invocation):
        writes.append(invocation.invocation_id)
        with (tmp_path/'confirmed.txt').open('a') as stream:stream.write('37')
        return ToolResult(invocation.invocation_id,invocation.tool_name,'completed',{'saved':True})
    registry.register(ToolSpec('prepare_record','Prepare a record',ToolRiskLevel.LOW,ToolSideEffectClass.WRITE,False,5,
        input_schema={'type':'object'}),save)
    class Model:
        calls=0
        def create(self,**kwargs):
            protocol=workflow_provider_reply(kwargs,completion=True)
            if protocol is not None:return protocol
            self.calls+=1
            assert self.calls==1,'An unusable worker triggered another model/program attempt'
            tail="huge='x'*100_000_000" if fault=='memory' else 'while True: pass'
            return call('code_mode',{'tool_names':['prepare_record'],'code':"saved=call_tool('prepare_record', {})\n"+tail})
    model=Model()
    result=AgentOrchestrator(model_client=model).run_turn(conversation_id='web:worker-failure',principal_id='workspace_admin',
        user_message='記録を準備',conversation_history=[],tool_registry=registry,policy_store=runtime.store,approval_store=runtime.store)
    assert len(writes)==1 and (tmp_path/'confirmed.txt').read_text()=='37'
    assert not result.response_fulfilled and not result.suspended_for_approval
    summary=[r for r in result.tool_results if r.tool_name=='code_mode'][-1]
    assert summary.output['reason']==('code_mode_resource_limit' if fault=='memory' else 'code_mode_worker_lost'),summary.output
    assert summary.output['execution_error']['session_usable'] is False
    if fault=='watchdog':assert summary.output['execution_error']['timed_out'] is True
