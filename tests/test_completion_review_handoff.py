
from nullion.agent_turn.reports import _completion_review_request_context
from nullion.tools import ToolRegistry, ToolResult


from hypothesis import given, strategies as st


@given(st.lists(st.text(max_size=64), max_size=5))
def test_saved_delivery_history_is_explicit_in_every_review_context(receipts):
    history = {'job_id': 'job-1', 'conversation_id': 'web:one', 'receipt_count': 0,
        'no_prior_delivered_messages': True, 'receipts': receipts}
    execution = {'phase': 'execute_saved_task', 'saved_task_id': 'job-1', 'prior_delivery_history': history}
    context = _completion_review_request_context({'tool_flow_context': {
        'scheduled_task_run': True, 'scheduled_execution_context': execution}})
    assert 'prior_delivery_history' not in context
    assert context['scheduled_execution_context']['prior_delivery_history'] == history
    assert 'prior_delivery_history' not in _completion_review_request_context({'tool_flow_context': {
        'scheduled_task_run': False, 'scheduled_execution_context': execution}})






def test_saved_source_context_survives_but_a_new_pending_choice_takes_precedence():
    from nullion.agent_turn.policy import _completion_review_scope_contract
    from nullion.cron_execution_tools import CronExecutionToolRegistry
    selected = {'source_evidence_verified':True, 'connector_source_user_requested':True,
        'source_selection_required':False,'active_connector_providers':[{'provider_id':'selected'}]}
    registry = CronExecutionToolRegistry(ToolRegistry(), source_scope_contract=selected)
    scope = _completion_review_scope_contract(registry, [])
    assert scope['source_evidence_verified'] and scope['connector_source_user_requested']
    scope = _completion_review_scope_contract(registry, [ToolResult('choose','request_tool_scope','completed',
        {'source_selection_required':True,'source_evidence_verified':False,'connector_source_user_requested':False})])
    assert scope['source_selection_required'] and not scope['source_evidence_verified']
    assert not scope['connector_source_user_requested']
