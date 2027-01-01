"""An inspection, an incomplete answer and an object's schema grant no write effects."""
from types import SimpleNamespace
from dataclasses import replace

import pytest

from nullion import chat_operator as chat
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolSpec, ToolRiskLevel, ToolSideEffectClass
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision, correctable_action_goals, start_waits_for_change


def registry():
    result = ToolRegistry()
    for name, effect in [('list_crons', ToolSideEffectClass.READ), ('toggle_cron', ToolSideEffectClass.WRITE),
                         ('run_cron', ToolSideEffectClass.WRITE), ('terminal_exec', ToolSideEffectClass.DANGEROUS_EXEC)]:
        result.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2),
            lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {}))
    return result


def scoped(action='inspect'):
    return ScopedTurnToolRegistry(registry(), evidence=TurnToolEvidence(),
        tool_scope_decision=TurnToolScopeDecision(scheduler_action=action,
            requested_tool_names=('list_crons',), valid=True))


@pytest.mark.parametrize('capability,tool,action', [('scheduler_mutate','toggle_cron','mutate'),
                                                   ('scheduler_run','run_cron','run')])
@pytest.mark.parametrize('explicit_action', [True, False])
def test_inspection_cannot_escalate_through_scope_discovery(capability, tool, action, explicit_action):
    current = scoped()
    arguments = {'capabilities':[capability], 'tool_names':[tool], 'required_tool_names':[tool]}
    if explicit_action: arguments['scheduler_action'] = action
    result, widened = current.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:501',arguments))
    assert result.status == 'denied'
    assert result.output['reason'] == 'turn_effect_not_authorized'
    assert widened is current and not widened.can_invoke_tool(tool)
    assert widened.can_invoke_tool('terminal_exec')  # Existing execution approval policy still applies.


def test_declared_mutation_survives_inspection_then_exact_continuation():
    current = scoped('mutate')
    read, current = current.apply_scope_request(ToolInvocation('read','request_tool_scope','web:501',
        {'capabilities':['scheduler_read'],'tool_names':['list_crons']}))
    assert read.status == 'completed'
    write, current = current.apply_scope_request(ToolInvocation('write','request_tool_scope','web:501',
        {'capabilities':['scheduler_mutate'],'tool_names':['toggle_cron'],'scheduler_toggle_enabled':False}))
    assert write.status == 'completed' and current.can_invoke_tool('toggle_cron')


@pytest.mark.parametrize('prompt', ['Any news about the observer?', '監視の状況は？', '¿Cómo va el seguimiento?'])
@pytest.mark.parametrize('incomplete', [False, True])
def test_mutation_recovery_never_reclassifies_inspection_or_schema(prompt, incomplete, monkeypatch):
    current = scoped()
    initial = SimpleNamespace(final_text="I cannot access the live source; the current observation is unknown.",
        tool_results=[ToolResult('list','list_crons','completed',{'crons':[{'id':'a','enabled':True}]} )],
        artifacts=[], suspended_for_approval=False, response_fulfilled=not incomplete)
    def forbidden(**kwargs):
        raise AssertionError('An inspection must not invoke a mutation classifier or retry')
    monkeypatch.setattr(chat,'build_turn_tool_scope_decision', forbidden)
    result, same, retried = chat._run_chat_turn_scheduler_mutation_fallback_retry(
        initial_result=initial, base_history=[], active_tool_registry=current,
        base_tool_registry=current._delegate, model_client=object(), user_message=prompt,
        evidence=TurnToolEvidence(), run_turn=forbidden)
    assert result is initial and same is current and not retried


def test_unscoped_object_metadata_is_not_a_mutation_plan(monkeypatch):
    current = registry()
    initial = SimpleNamespace(final_text='The scheduler mutation tool is not available in this turn.',
        tool_results=[ToolResult('list','list_crons','completed',{'crons':[{'id':'a','enabled':True}]})],
        artifacts=[], suspended_for_approval=False)
    def forbidden(**kwargs): raise AssertionError('No current-turn mutation contract')
    monkeypatch.setattr(chat,'build_turn_tool_scope_decision',forbidden)
    result, _, retried = chat._run_chat_turn_scheduler_mutation_fallback_retry(
        initial_result=initial,base_history=[],active_tool_registry=current,model_client=object(),
        user_message='操作 41',evidence=TurnToolEvidence(),run_turn=forbidden)
    assert result is initial and not retried


def test_run_contract_cannot_escalate_to_mutation():
    current = scoped('run')
    result, same = current.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:501',
        {'tool_names':['toggle_cron'], 'required_tool_names':['toggle_cron']}))
    assert result.status == 'denied' and same is current


def test_reconstructed_registry_cannot_replace_contract_with_a_larger_discovery_scope():
    current = scoped()
    decision = replace(current.turn_tool_scope_decision, scheduler_action='mutate',
        requested_tool_names=('list_crons','toggle_cron'))
    recovered = ScopedTurnToolRegistry(current._delegate, evidence=TurnToolEvidence(), tool_scope_decision=decision)
    assert not recovered.can_invoke_tool('toggle_cron')
    denied = recovered.invoke(ToolInvocation('bad','toggle_cron','web:501',{'id':'a','enabled':False}))
    assert denied.status == 'denied'


def test_old_registry_mutation_plan_does_not_override_current_inspection(monkeypatch):
    old = scoped('mutate')
    current = scoped()
    initial = SimpleNamespace(final_text='現在の結果は不明です。', tool_results=[
        ToolResult('list','list_crons','failed',{},error='Source unavailable')],
        artifacts=[], suspended_for_approval=False)
    result, _, retried = chat._run_chat_turn_scheduler_mutation_fallback_retry(
        initial_result=initial,base_history=[],active_tool_registry=current,base_tool_registry=old,
        model_client=object(),user_message='1',evidence=TurnToolEvidence(numbered_option_selected=True),
        run_turn=lambda *a: pytest.fail('Prior plan cannot grant a write'))
    assert result is initial and not retried


def test_new_turn_with_explicit_structured_mutation_has_its_own_contract():
    inspected = scoped()
    # A numeric selection is authorized by its current typed continuation plan,
    # never by recognizing words in the numeric reply or a past assistant draft.
    current = ScopedTurnToolRegistry(inspected._delegate,
        evidence=TurnToolEvidence(numbered_option_selected=True, current_user_message='2'),
        tool_scope_decision=TurnToolScopeDecision(scheduler_action='mutate', valid=True))
    result, widened = current.apply_scope_request(ToolInvocation('scope','request_tool_scope','web:501',
        {'capabilities':['scheduler_mutate'],'tool_names':['toggle_cron'],'scheduler_toggle_enabled':False}))
    assert result.status == 'completed' and widened.can_invoke_tool('toggle_cron')
    assert inspected.turn_tool_scope_decision.allowed_scheduler_actions == ('inspect',)


@pytest.mark.parametrize('both', [True, False])
@pytest.mark.parametrize('explicit_action', [True, False])
def test_a_plan_that_changes_a_job_and_starts_it_may_do_both_in_that_order(both, explicit_action):
    current = ScopedTurnToolRegistry(registry(), evidence=TurnToolEvidence())
    plan = {'capabilities': ['scheduler_mutate', *(['scheduler_run'] if both else [])], 'tool_names': ['toggle_cron']}
    if explicit_action:
        plan['scheduler_action'] = 'mutate'
    result, current = current.apply_scope_request(ToolInvocation('plan', 'request_tool_scope', 'web:501', plan))
    assert result.status == 'completed'
    # The change comes first. The start needs its own request.
    assert current.can_invoke_tool('toggle_cron') and not current.can_invoke_tool('run_cron')
    start, current = current.apply_scope_request(ToolInvocation('start', 'request_tool_scope', 'web:501',
        {'capabilities': ['scheduler_run'], 'scheduler_action': 'run', 'tool_names': ['run_cron']}))
    # The old version of the job is never started in place of the changed one.
    changes = {status: [ToolResult('change', 'toggle_cron', status, {})] for status in ('completed', 'failed', 'denied')}
    assert [start_waits_for_change(current, rows) for rows in ([], *changes.values())] == [both, False, both, both]
    assert (start.status, current.can_invoke_tool('run_cron')) == (('completed', True) if both else ('denied', False))


ACTIONS = [('scheduler_mutate', 'toggle_cron'), ('scheduler_run', 'run_cron')]
GOAL = {'id': 'do', 'kind': 'action', 'description': '今すぐ実行'}


def ask(current, capability, tool, goals, *, nothing_read=False, **more):
    return current.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:501',
        {'capabilities': [capability], 'tool_names': [tool], **more},
        flow_context={'_correctable_action_goals': goals, '_nothing_read_yet': nothing_read}))


@pytest.mark.parametrize('first', ['inspect', 'run', 'mutate'])
@pytest.mark.parametrize('capability,tool', ACTIONS)
def test_a_wrong_first_choice_is_corrected_in_the_same_request(capability, tool, first):
    for goals, more in ((['do'], {}), ([], {'nothing_read': True, 'required_outcomes': [GOAL]})):
        result, widened = ask(scoped(first), capability, tool, goals, **more)
        assert result.status == 'completed' and widened.can_invoke_tool(tool), (goals, result)
        other, = {name for _, name in ACTIONS} - {tool}
        assert not widened.can_invoke_tool(other), 'Only the action that was asked for opens.'
        assert not start_waits_for_change(widened, []), 'A start never waits for a change that nobody planned.'


def test_with_several_goals_a_change_joins_a_start_and_comes_first():
    result, current = ask(scoped('run'), 'scheduler_mutate', 'toggle_cron', ['change', 'start'])
    assert result.status == 'completed' and current.can_invoke_tool('toggle_cron')
    start, current = ask(current, 'scheduler_run', 'run_cron', None)
    assert start.status == 'completed' and start_waits_for_change(current, [])
    # The other way round, the start could run the old version.
    denied, _ = ask(scoped('mutate'), 'scheduler_run', 'run_cron', ['change', 'start'], nothing_read=True)
    other, _ = ask(scoped('mutate'), 'scheduler_run', 'run_cron', ['a'], nothing_read=True, required_outcomes=[GOAL])
    bare, _ = ask(scoped('mutate'), 'scheduler_run', 'run_cron', [], nothing_read=True)
    assert denied.status == other.status == bare.status == 'denied'
    # Sending the same plan again can't work here, so the advice is another one.
    advice = [row.output['recovery']['instruction'] for row in (denied, other, bare)]
    assert advice[0] == advice[1] != advice[2]


@pytest.mark.parametrize('capability,tool', ACTIONS)
def test_nothing_that_was_read_can_add_an_action(capability, tool):
    for goals, nothing_read, declared in (([], True, []), ([], True, [{**GOAL, 'required': False}]), ([], True, [{**GOAL, 'kind': 'fact'}]),
                                          ([], False, [GOAL]), (None, False, [GOAL])):
        current = scoped()
        result, same = ask(current, capability, tool, goals, nothing_read=nothing_read, required_outcomes=declared)
        assert result.status == 'denied' and same is current and not same.can_invoke_tool(tool), (goals, declared)
        assert result.output['recovery']['approval_bypass'] is False
    # A job has nobody to ask, so it gets no advice.
    assert 'recovery' not in current.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:501',
        {'capabilities': [capability], 'tool_names': [tool], 'required_outcomes': [GOAL]}))[0].output


def test_a_correction_that_fails_opens_nothing():
    current = scoped()
    # The correction itself is fine, but no earlier result is there to keep to.
    result, same = ask(current, 'scheduler_run', 'run_cron', ['do'], evidence_policy='retained')
    assert (result.status, result.output['reason']) == ('failed', 'retained_receipt_selection_required')
    assert same is current and same.turn_tool_scope_decision.allowed_scheduler_actions == ('inspect',)


def test_only_goals_planned_before_reading_count():
    def row(name, number=0, **output): return ToolResult(f'{name}-{number}', name, 'completed', output)
    plan, jobs = row('request_tool_scope'), row('list_crons', crons=[{'id': 'a', 'task': 'x', 'creator_relation': 'self'}])
    said = {plan.invocation_id: {'arguments': {'required_outcomes': [GOAL]}}}
    late = row('request_tool_scope', 1)
    assert correctable_action_goals([], {}) == [] and correctable_action_goals([plan], said) == ['do']
    assert correctable_action_goals([plan, jobs], said) == ['do']
    assert correctable_action_goals([plan, jobs, late], {late.invocation_id: said[plan.invocation_id]}) is None
    everyone = row('list_crons', crons=[], inventory_scope={'workspace_scope': 'all_authorized_workspaces'})
    assert correctable_action_goals([plan, everyone], said) is None
    for relation in ('other_users', 'unknown', 'recorded', None):
        assert correctable_action_goals([plan, row('list_crons', crons=[{'creator_relation': relation}])], said) is None
    for name in ('browser_read_pages', 'email_read', 'terminal_exec', 'toggle_cron'):
        assert correctable_action_goals([plan, row(name)], said) is None


@pytest.mark.parametrize('names,opens', [(['run_cron'], True), (['run_cron', 'toggle_cron'], False), ([], False)])
def test_a_plan_that_looks_first_may_name_the_one_action_that_follows(names, opens):
    current = ScopedTurnToolRegistry(registry(), evidence=TurnToolEvidence())
    plan, current = current.apply_scope_request(ToolInvocation('plan', 'request_tool_scope', 'web:501',
        {'capabilities': ['scheduler_read'], 'scheduler_action': 'inspect', 'tool_names': ['list_crons', *names],
         'required_outcomes': [GOAL]}, flow_context={'_correctable_action_goals': [], '_nothing_read_yet': True}))
    assert plan.status == 'completed' and not current.can_invoke_tool('run_cron')
    # Also after a page was read, because the plan named it before.
    start, current = ask(current, 'scheduler_run', 'run_cron', None)
    assert current.can_invoke_tool('run_cron') is opens and start.status == ('completed' if opens else 'denied')
