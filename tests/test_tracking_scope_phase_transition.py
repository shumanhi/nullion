import pytest

from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolInvocation
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision


def registry():
    base = ToolRegistry()
    for name, tags in [('create_cron', ('scheduler', 'cron')), ('create_live_tracker', ('live_tracking',))]:
        base.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 2,
            capability_tags=tags), lambda inv: pytest.fail('Selecting visibility must not execute a mutation'))
    return ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(),
        tool_scope_decision=TurnToolScopeDecision(tracking_mode='clarify', valid=True))


@pytest.mark.parametrize('name,mode', [('create_cron', 'recurring'), ('create_live_tracker', 'live')])
def test_exact_registered_creation_plan_resolves_previous_tracking_clarification(name, mode):
    result, scoped = registry().apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:選択',
        {'capabilities': ['scheduler_mutate' if mode == 'recurring' else 'live_tracking'],
         'tool_names': [name], 'required_tool_names': [name]}))
    assert result.status == 'completed'
    assert scoped.turn_tool_scope_decision.tracking_mode == mode
    assert name in {row['name'] for row in scoped.list_tool_definitions()}
    assert scoped.can_invoke_tool(name)


@pytest.mark.parametrize('arguments', [
    {'tool_names': ['create_cron'], 'tracking_mode': 'clarify'},
    {'tool_names': ['create_cron', 'create_live_tracker']},
    {'capabilities': ['scheduler_read']},
])
def test_an_unresolved_or_explicitly_requested_choice_does_not_select_creation(arguments):
    result, scoped = registry().apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:選択', arguments))
    assert result.output['reason'] == 'live_tracking_needs_details'
    assert scoped.turn_tool_scope_decision.tracking_mode == 'clarify'
    assert not scoped.can_invoke_tool('create_cron') and not scoped.can_invoke_tool('create_live_tracker')


from hypothesis import given, strategies as st


@given(st.sampled_from(['調査', 'Résultats', 'النتائج']), st.booleans(), st.booleans(), st.sampled_from([None, False, True]))
def test_tracking_choice_preserves_only_read_only_research(subject, fact, write, action):
    from nullion.live_tracking_tools import pending_tracking_clarification
    base = ToolRegistry()
    for name, effect in [('browser_read_pages', ToolSideEffectClass.READ), ('browser_click_id', ToolSideEffectClass.WRITE), ('create_live_tracker', ToolSideEffectClass.WRITE)]:
        base.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2,
            capability_tags=('web',) if name != 'create_live_tracker' else ('live_tracking',)),
            lambda inv: pytest.fail('No execution during planning'))
    scoped = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(), tool_scope_decision=TurnToolScopeDecision(valid=True))
    result, updated = scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:選択', {
        'tracking_mode': 'clarify', 'capabilities': ['web', 'live_tracking'] if write else ['web'],
        'tool_names': ['browser_read_pages'] + (['create_live_tracker'] if write else []),
        'required_outcomes': ([{'id':'a', 'kind':'fact', 'description':subject}] if fact else [])
            + ([{'id':'b', 'kind':'action', 'description':subject, 'required':action}] if action is not None else [])}))
    if fact:
        assert result.output['deferred_outcome_ids'] == (['b'] if action is not None else [])
    assert bool(result.output.get('tracking_question_deferred')) == fact
    assert pending_tracking_clarification([result])
    assert not updated.can_invoke_tool('create_live_tracker')
    if fact:
        assert updated.can_invoke_tool('browser_read_pages')
        assert not updated.can_invoke_tool('browser_click_id')
        assert result.output['capabilities'] == ['web']
        assert 'create_live_tracker' not in result.output['available_tools']
        for name, mode in (('create_live_tracker', 'live'), ('create_cron', 'recurring')):
            attempt, still = updated.apply_scope_request(ToolInvocation('later', 'request_tool_scope', 'web:選択', {
                'tracking_mode': mode, 'capabilities': ['live_tracking'], 'tool_names': [name]}))
            assert attempt.status == 'failed' and attempt.output['executed'] is False
            assert not still.can_invoke_tool(name)


@given(st.sampled_from(['時間', 'horario', 'résultat']), st.sampled_from(['request', 'answer', 'receipt', 'unchanged']))
def test_only_bound_answer_survives_choice_sanitization(subject, mutation):
    from nullion.tools import ToolResult
    from nullion.live_tracking_tools import _duration_clarification
    from nullion.request_delivery_requirements import record_reviewed_choice_reply
    from nullion.response_sanitizer import sanitize_user_visible_reply

    output = _duration_clarification()
    receipt = ToolResult('t', 'create_live_tracker', 'failed', output)
    reply = subject + ' 42\n\n' + output['clarification']
    record_reviewed_choice_reply([receipt], subject, reply)
    if mutation == 'receipt':
        receipt.invocation_id = 'other'
    result = sanitize_user_visible_reply(user_message=subject + ('?' if mutation == 'request' else ''),
        reply=reply + ('!' if mutation == 'answer' else ''), tool_results=[receipt])
    assert (subject + ' 42' in result) == (mutation == 'unchanged')
    assert result.count(output['user_question']) == 1
    from nullion.messaging_adapters import _sanitize_platform_visible_text
    visible = _sanitize_platform_visible_text(result, tool_results=[receipt])
    assert (subject + ' 42' in visible) == (mutation == 'unchanged')
    assert visible.count(output['user_question']) == 1


def test_tracking_action_cannot_shadow_a_fact():
    base = ToolRegistry()
    base.register(ToolSpec('browser_read_pages', 'read', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                           False, 2, capability_tags=('web',)), lambda inv: pytest.fail('unexpected read'))
    scoped = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(), tool_scope_decision=TurnToolScopeDecision(valid=True))
    result, _ = scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:選択', {
        'tracking_mode': 'clarify', 'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
        'required_outcomes': [{'id': 'a', 'kind': kind, 'description': '調査'} for kind in ('fact', 'action')]}))
    assert not result.output.get('deferred_outcome_ids')
