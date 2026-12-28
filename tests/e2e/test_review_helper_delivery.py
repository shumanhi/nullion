"""Reviewer criticism cannot take over real chat routing, history or delivery."""
import asyncio
import os

import pytest

from tests.e2e.test_universal_outcome_review_boundary import ReasoningProvider,runtime_and_registry,text

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker product boundary')


@pytest.mark.asyncio
async def test_stop_after_children_finish_prevents_helper_from_restarting_execution(tmp_path):
    from nullion.result_aggregator import ResultAggregator,GroupState
    from nullion.task_queue import TaskGroup,TaskRecord,TaskResult,TaskRegistry,TaskStatus,TaskPriority
    from nullion.agent_orchestrator import AgentOrchestrator
    registry=TaskRegistry()
    task=TaskRecord('child','group','web:stop','web:stop','Read','Report value',
        TaskStatus.COMPLETE,TaskPriority.NORMAL,['resource_read'],[],
        result=TaskResult('child','success','Observed value: 7.'))
    group=TaskGroup('group','web:stop','Report value and unit',tasks=[task])
    await registry.add_group(group)
    runner=AgentOrchestrator(model_client=None);runner._task_registry=registry
    # The child is already terminal, but its helper is still preparing output.
    assert await runner.cancel_conversation('web:stop')==0
    assert group.cancel_requested
    class Provider:
        def create(self,**kw):
            return text({'status':'partial','answer':'Observed value: 7.',
                'evaluated_task_ids':['child'],'missing_outcomes':['Unit missing.'],
                'assistance_plan':{'kind':'execution_improvement',
                    'task_ids':['child'],'tool_names':['resource_read']}})
    wire=[]
    async def deliver(_conversation,value,**kw):wire.append(value);return True
    aggregator=ResultAggregator(deliver_fn=deliver,task_registry=registry,model_client=Provider(),
        outbox_path=tmp_path/'outbox.db')
    await aggregator._on_group_complete(GroupState('group','web:stop',group.original_message),group)
    assert not group.planner_metadata.get('outcome_recovery_attempted')
    assert any('Observed value: 7.' in value for value in wire)
    assert task.status == TaskStatus.COMPLETE and task.result.output == 'Observed value: 7.'
