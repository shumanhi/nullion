"""Real agent/scheduler/store/delivery boundary; only provider calls are faked."""
from __future__ import annotations

from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
from datetime import UTC, datetime

import pytest

from test_scheduled_report_completion import setup_runtime, telegram_boundary, run_scheduled, text_response, tool_response

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


@pytest.mark.parametrize('mode', ['complete','blocked','approval'])
def test_html_report_executes_account_action_and_preserves_approval_before_file_delivery(tmp_path,monkeypatch,mode):
    from nullion.crons import CronJob
    from nullion.tools import create_plugin_tool_registry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from nullion.policy import BoundaryKind,GLOBAL_PERMISSION_PRINCIPAL,BoundaryPolicyRule,PolicyMode
    from nullion.artifacts import artifact_path_for_generated_workspace_file
    runtime=setup_runtime(tmp_path,monkeypatch); registry=create_plugin_tool_registry(workspace_root=tmp_path,allowed_roots=[tmp_path])
    path=artifact_path_for_generated_workspace_file(principal_id='telegram:2222',suffix='.html',stem='complete')
    for kind in (BoundaryKind.OUTBOUND_NETWORK,BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(rule_id=kind.value,principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind,mode=PolicyMode.ALLOW,selector='*',created_by='fixture',created_at=datetime.now(UTC)))
    writes=[]
    def read(call):return ToolResult(call.invocation_id,call.tool_name,'completed',{
        'title':'Recorded reading','sensor':{'reading':37.5,'unit':'C','observed_at':'2030-11-04T19:30:00Z'}})
    def write(call):
        if mode=='blocked':return ToolResult(call.invocation_id,call.tool_name,'failed',{},error='External account unavailable')
        writes.append(call.arguments['id'])
        return ToolResult(call.invocation_id,call.tool_name,'completed',{'id':'B','action_receipt':{'type':'action_receipt','object_id':'B'}})
    registry.register(ToolSpec('lookup_reading','Read source',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,2),read)
    registry.register(ToolSpec('create_record','Create required record',ToolRiskLevel.HIGH if mode=='approval' else ToolRiskLevel.LOW,
        ToolSideEffectClass.ACCOUNT_WRITE,mode=='approval',2),write)
    initial='<!doctype html><html><body><h1>Reading</h1><p>37.5 C at 2030-11-04T19:30:00Z</p><p>Record B pending</p></body></html>'
    complete=initial.replace('Record B pending','Record B created')
    class Model:
        step=0;reviews=0
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kw.get('tools'):
                payload=json.loads(kw['messages'][0]['content'][0]['text'])
                assert payload.get('existing_html') is None, 'Completed reports must not require a second model review'
                return text_response(json.dumps({'requirements_satisfied':False,'html':''}))
            self.step+=1
            if self.step==1:return tool_response('lookup_reading',{})
            if self.step==2:return tool_response('create_record',{'id':'B'})
            if mode=='blocked':return text_response('The account service is unavailable. The report could not be completed.')
            if self.step==3:return tool_response('file_write',{'path':str(path),'content':complete})
            return text_response('Report attached.')
    deliveries,send=telegram_boundary(monkeypatch);model=Model()
    job=CronJob(id='html-actions',name='完全',task='記録を読み、Bを作成して、数値・単位・日時と作成結果をHTMLで報告。',
        schedule='0 * * * *',delivery_channel='telegram',delivery_target='2222',artifact_delivery_options={
            'required_artifact_extensions':['.html'],'html_image_delivery_mode':'file'})
    result=run_scheduled(job,model,runtime,registry,send)
    assert model.reviews==0
    assert all(attempt.get('phase')!='review' for attempt in result.get('cron_artifact_review_attempts',[]))
    if mode=='complete':
        assert writes==['B'] and result['execution_outcome']['execution_succeeded']
        assert len(deliveries)==1 and 'bytes' in deliveries[0]
        assert b'37.5 C' in deliveries[0]['bytes'] and b'Record B created' in deliveries[0]['bytes']
    elif mode=='approval':
        assert writes==[] and deliveries==[] and result['cron_delivery_status']=='paused_for_approval'
        assert runtime.store.get_approval_request(result['approval_id']).status.value=='pending'
    else:
        assert writes==[] and len(deliveries)==1 and 'bytes' not in deliveries[0]
        assert '37.5' not in deliveries[0]['text'] and result['execution_outcome']['execution_succeeded'] is False
