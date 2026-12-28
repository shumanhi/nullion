"""A public question takes the same way whatever form its first plan has: search, whole pages, then the answer."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn import discovery
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

ASKED = 'Behalte das Wetter im Auge, jede Stunde bis Mittwoch 12 Uhr. Und welche Züge fahren am Mittwoch, mit Preis?'
TRACKING = {'create_live_tracker': ('live_tracking',), 'create_cron': ('scheduler', 'cron'), 'cancel_cron': ('scheduler', 'cron')}


def accepted(names, mode, *, quote=None, tracked='fact', again=False, asked=ASKED, kinds=('fact', 'action'), **decision):
    base = ToolRegistry()
    for name, tags, effect in [
            ('browser_read_pages', ('web',), ToolSideEffectClass.READ), ('weather_forecast', ('weather',), ToolSideEffectClass.READ),
            ('browser_run_task', ('web',), ToolSideEffectClass.WRITE), ('send_note', ('notes',), ToolSideEffectClass.WRITE),
            *((name, tags, ToolSideEffectClass.WRITE) for name, tags in TRACKING.items())]:
        base.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2, capability_tags=tags), lambda _: None)
    scoped = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(current_user_message=asked),
                                    tool_scope_decision=TurnToolScopeDecision(valid=True, **decision))
    plan = ToolInvocation('plan', 'request_tool_scope', 'web:a', {
        'capabilities': ['web', 'live_tracking' if mode == 'live' else 'scheduler_mutate'], 'tracking_mode': mode,
        'tool_names': ['browser_read_pages', *names], 'required_tool_names': ['browser_read_pages', *names],
        **({'tracking_details_quote': quote} if quote else {}), **({'tracked_fact_id': tracked} if tracked else {}),
        'required_outcomes': [{'id': kind, 'kind': kind, 'description': kind} for kind in kinds]})
    if again:
        _, scoped = scoped.apply_scope_request(plan)
    return scoped.apply_scope_request(plan)


@pytest.mark.parametrize(('names', 'mode', 'extra', 'waits'), [
    (['create_live_tracker'], 'live', {}, True),
    (['create_live_tracker', 'browser_run_task'], 'live', {}, True),
    (['create_cron'], 'recurring', {}, True),
    (['create_live_tracker'], 'live', {'quote': 'bis Mittwoch 18 Uhr'}, True),  # Not what the person wrote.
    (['create_live_tracker'], 'live', {'quote': 'BIS  Mittwoch 12 Uhr'}, False),
    (['create_live_tracker'], 'live', {'kinds': ('action',)}, False),  # Only a tracker was asked for.
    (['create_live_tracker'], 'live', {'tracking_answer': {'tracking_mode': 'live'}}, False),  # The choice was just made.
    (['cancel_cron'], 'recurring', {}, False),
    (['create_live_tracker', 'send_note'], 'live', {}, False),  # The note still has to go out.
])
def test_tracking_waits_below_the_answer_unless_the_person_settled_it(names, mode, extra, waits):
    result, scoped = accepted(names, mode, **extra)
    assert bool(result.output.get('tracking_question_deferred')) is waits
    if waits:
        assert result.output['capabilities'] == ['web'] and result.output['deferred_outcome_ids'] == ['action']
        assert not any(scoped.can_invoke_tool(name) for name in names)


def named(plan=(), *, asked=ASKED, rows=None, results=(), **turn):
    scope = ToolResult('plan', 'request_tool_scope', 'completed', {
        'capabilities': ['weather', 'web'], 'evidence_policy': 'fresh', 'required_tool_names': ['browser_read_pages'],
        'selected_tool_names': ['browser_read_pages', 'weather_forecast'], **dict(plan)}, None)
    outcomes = rows or {'züge': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Züge am Mittwoch mit Preis'}}
    state = {'tool_results': [scope, *results], 'user_message': asked, 'tool_registry': SimpleNamespace(), **turn}
    discovery._name_missing_search(state, [scope], SimpleNamespace(outcomes=outcomes))
    planned = (scope.response_requirements or {}).get('_planned_reads') or {}
    assert planned.get('search', []) == scope.output.get('initial_public_search', [])
    return planned.get('search')


def fact(text, **extra):
    return {'kind': 'fact', 'required': True, 'status': 'pending', 'description': text, **extra}


def test_a_plan_without_a_search_gets_its_open_questions():
    assert named() == ['Züge am Mittwoch mit Preis']
    assert named({'required_tool_names': ['weather_forecast']}, rows={'a': fact('Züge'), 'b': fact('Wetter')}) == ['Züge', 'Wetter']


@pytest.mark.parametrize('case', [
    {'plan': {'evidence_policy': 'retained'}}, {'plan': {'browser_only': True}}, {'plan': {'public_source_scope': 'supplied_only'}},
    {'plan': {'required_tool_names': ['browser_read_pages', 'browser_run_task']}},
    {'plan': {'required_tool_names': ['weather_forecast']}},  # The forecast alone answers it.
    {'plan': {'capabilities': ['web', 'connector']}},
    {'asked': 'Was steht auf https://bahn.test/plan?'},
    {'rows': {'a': fact('Züge'), 'b': {**fact('Notiz'), 'kind': 'action'}}},
    {'rows': {'a': fact('Züge für anna@example.test')}},
    {'rows': {'a': fact('Züge ab Haus 4711')}, 'tool_flow_context': {'user_profile_context': 'Ringstraße 4711'}},
    {'tool_registry': SimpleNamespace(_evidence=SimpleNamespace(has_attachments=True))},
    {'results': [ToolResult('m', 'memory_search', 'completed', {}, None)]},
])
def test_no_search_is_added_where_something_else_answers_or_private_words_would_leave(case):
    assert named(case.pop('plan', ()), **case) is None


@pytest.mark.parametrize(('states', 'settled'), [([], False), (['failed'], False), (['failed', 'failed'], True), (['failed', 'completed'], True)])
def test_a_forecast_that_keeps_failing_does_not_hold_the_answer_back(states, settled):
    assert discovery.forecast_settled([ToolResult(str(n), 'weather_forecast', state, {}, None) for n, state in enumerate(states)]) is settled


@pytest.mark.parametrize(('case', 'first'), [
    ({}, True),
    ({'kinds': ('fact',)}, False),  # One part on one site is the worker's own task.
    ({'kinds': ('fact', 'action')}, False),
    ({'address': True}, False),
    ({'site_values': ['Hinfahrt']}, False),  # Its turn came.
    ({'browser_only': True}, False),
])
def test_pages_come_before_the_worker_when_a_plan_has_several_parts(case, first):
    base = ToolRegistry()
    for name, tags, effect in [('browser_read_pages', ('web',), ToolSideEffectClass.READ),
                               ('weather_forecast', ('weather',), ToolSideEffectClass.READ),
                               ('browser_run_task', ('web',), ToolSideEffectClass.WRITE)]:
        base.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2, capability_tags=tags), lambda _: None)
    scoped = ScopedTurnToolRegistry(
        base, evidence=TurnToolEvidence(current_user_message=ASKED, has_url_target=case.get('address', False)),
        tool_scope_decision=TurnToolScopeDecision(valid=True))
    result, _ = scoped.apply_scope_request(ToolInvocation('plan', 'request_tool_scope', 'web:a', {
        'capabilities': ['web', 'weather'], 'tool_names': ['browser_run_task', 'weather_forecast'],
        'required_tool_names': ['browser_run_task', 'weather_forecast'], 'evidence_policy': 'fresh',
        **{key: case[key] for key in ('browser_only', 'site_values') if key in case},
        'required_outcomes': [{'id': str(n), 'kind': kind, 'description': kind}
                              for n, kind in enumerate(case.get('kinds', ('fact', 'fact')))]}))
    assert result.status == 'completed'
    needed = set(result.output['required_tool_names'])
    assert ('browser_read_pages' in needed and 'browser_run_task' not in needed) is first
    assert not first or 'browser_read_pages' in result.output['selected_tool_names']


@pytest.mark.parametrize('tracked', [None, 'action', 'x'])
def test_a_plan_that_forgets_how_the_watched_thing_stands_is_corrected_once(tracked):
    result, _ = accepted(['create_live_tracker'], 'live', tracked=tracked)
    assert result.status == 'failed' and result.output['recovery']['kind'] == 'correct_arguments'
    # The answer never waits for a second correction.
    result, _ = accepted(['create_live_tracker'], 'live', tracked=tracked, again=True)
    assert result.status == 'completed' and result.output['tracking_question_deferred']


@pytest.mark.parametrize('second', [
    [('trains', 'fact'), ('weather', 'fact'), ('watch', 'action')], [('trains', 'fact'), ('weather', 'fact'), ('later', 'action')],
    [('trains', 'fact'), ('weather', 'fact')], [('trains', 'fact'), ('watch', 'action')], [('züge', 'fact'), ('wetter', 'fact')]])
def test_a_plan_that_was_sent_back_leaves_no_goal_open(second):
    from nullion.workflow_recovery import WorkflowCheckpoint

    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    facts = {name for name, kind in second if kind == 'fact'}
    for call, status, output, rows in [
            ('one', 'failed', {'reason': 'tracked_fact_missing'}, [('trains', 'fact'), ('watch', 'action')]),
            ('two', 'completed', {'capabilities': ['web'], 'selected_tool_names': ['browser_read_pages'], 'tracking_question_deferred': True,
                                  'deferred_outcome_ids': [name for name, kind in second if kind == 'action']}, second)]:
        checkpoint.observe([ToolResult(call, 'request_tool_scope', status, output)], {call: {'arguments': {
            'capabilities': ['web'], 'required_outcomes': [{'id': n, 'kind': k, 'description': n} for n, k in rows]}}}, None, user_message=ASKED)
    assert {name for name, row in checkpoint.outcomes.items() if row['required']} == facts
