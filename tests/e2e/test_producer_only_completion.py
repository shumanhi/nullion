"""The real producer, persistence and transports finish without quality graders."""
import os
from datetime import UTC, datetime

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, run_scheduled, telegram_boundary, text_response, tool_response

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('prompt', ['対象を更新してください。', 'Actualiza el destino seleccionado.'])
def test_native_approval_survives_without_quality_review(tmp_path, monkeypatch, prompt):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approvals import approve, create_permission_grant
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult, ToolRegistry
    runtime = setup_runtime(tmp_path, monkeypatch)
    writes = []
    registry = ToolRegistry()
    def execute(inv):
        writes.append(inv.arguments)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value':37})
    registry.register(ToolSpec('resource_write', 'Update selected resource', ToolRiskLevel.HIGH,
        ToolSideEffectClass.WRITE, True, 5), execute)
    class Provider:
        def create(self, **kw):
            assert not any(tag in str(kw.get('system')) for tag in
                ('semantic completion reviewer', 'material-requirements planner', 'Workflow action preflight.'))
            if not writes: return tool_response('resource_write', {'target':'selected'})
            return text_response('Updated value: 37.')
    runner = AgentOrchestrator(model_client=Provider())
    kwargs = dict(conversation_id='web:native-approval', principal_id='web:native-approval',
        user_message=prompt, tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store)
    first = runner.run_turn(**kwargs, conversation_history=[])
    assert first.suspended_for_approval and first.approval_id and writes == []
    stored = runtime.store.get_suspended_turn(first.approval_id)
    runtime.store.add_approval_request(approve(runtime.store.get_approval_request(first.approval_id), decided_by='fixture'))
    runtime.store.add_permission_grant(create_permission_grant(approval_id=first.approval_id,
        principal_id=kwargs['principal_id'], permission='tool:resource_write', granted_by='fixture'))
    # Old paused results must not bring a quality verdict back into the workflow.
    first.response_presentation = {'outcome_review_role':'helper', 'review_failed':True}
    result = runner.resume_turn(**kwargs, previous_result=first, messages_snapshot=stored.messages_snapshot)
    assert writes == [{'target':'selected'}]
    assert result.response_fulfilled and result.final_text == 'Updated value: 37.'
    assert result.outcome_review_receipt is None and result.completion_review_handoff is None
    assert not result.response_presentation.get('review_failed')
