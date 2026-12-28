"""Actual Deep Agents graph, registry and Telegram publication boundary."""
import asyncio
import os
from datetime import UTC,datetime

import pytest
from test_scheduled_report_completion import setup_runtime,telegram_boundary,text_response,tool_response

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Container E2E only')


@pytest.mark.asyncio
async def test_delegated_upload_failure_never_announces_complete_delivery(tmp_path,monkeypatch):
    from nullion.task_queue import TaskRecord,TaskGroup,TaskRegistry,TaskStatus,TaskPriority,TaskResult
    from nullion.result_aggregator import ResultAggregator
    from nullion.mini_agent_runner import ProgressUpdate
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    from nullion.artifacts import artifact_path_for_generated_workspace_file
    runtime=setup_runtime(tmp_path,monkeypatch);deliveries,_=telegram_boundary(monkeypatch)
    paths=[];tasks=[]
    for index in range(2):
        path=artifact_path_for_generated_workspace_file(principal_id='telegram:2222',suffix='.txt',stem='report-'+str(index))
        path.write_text('Complete verified report '+str(index));paths.append(str(path))
        tasks.append(TaskRecord('file-'+str(index),'uploads','telegram:2222','telegram:2222','Report '+str(index),
            'Create verified report',TaskStatus.COMPLETE,TaskPriority.NORMAL,['file_write'],[],
            result=TaskResult('file-'+str(index),'success',artifacts=[str(path)]),metadata={'artifact_role':'deliverable'}))
    group=TaskGroup('uploads','telegram:2222','Deliver both complete .txt report files.',tasks=tasks)
    registry=TaskRegistry();await registry.add_group(group);order=[]
    async def deliver(conversation,text,**kw):
        if kw.get('is_status'):return True
        order.append(('file' if kw.get('is_artifact') else 'text',text))
        if kw.get('is_artifact') and text==paths[1]:return False
        payload='MEDIA:'+text if kw.get('is_artifact') else text
        return await _send_operator_telegram_delivery('fixture-token','2222',payload,principal_id=conversation)
    aggregator=ResultAggregator(deliver_fn=deliver,task_registry=registry,min_progress_interval_s=0)
    await aggregator._handle(ProgressUpdate(agent_id='agent',task_id='file-1',group_id='uploads',kind='task_complete'))
    assert [kind for kind,_ in order]==['file','file','text']
    assert group.planner_metadata['delivery_status']=='failed'
    assert group.planner_metadata['undelivered_artifacts']==paths[1:]
    assert len([d for d in deliveries if 'bytes' in d])==1
    assert 'couldn’t deliver' in deliveries[-1]['text'] or "couldn't deliver" in deliveries[-1]['text']
    assert 'complete result' in deliveries[-1]['text'] and 'retry' in deliveries[-1]['text']
    assert 'Complete verified report' not in deliveries[-1]['text']
