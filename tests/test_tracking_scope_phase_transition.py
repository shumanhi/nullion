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
        'tracked_fact_id': 'a',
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


@pytest.mark.parametrize('action', [None, 'mutate'])
@pytest.mark.parametrize('other', [None, 'delete_cron'])
def test_every_part_that_only_needs_a_read_is_answered_before_the_question(action, other):
    base = ToolRegistry()
    for name, effect in [('browser_read_pages', ToolSideEffectClass.READ), ('weather_forecast', ToolSideEffectClass.READ),
                         ('create_cron', ToolSideEffectClass.WRITE), ('delete_cron', ToolSideEffectClass.WRITE)]:
        base.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2),
                      lambda inv: pytest.fail('No execution during planning'))
    scoped = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(), tool_scope_decision=TurnToolScopeDecision(valid=True))
    result, updated = scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:選択', {
        'tracking_mode': 'clarify', 'capabilities': ['web', 'weather', 'scheduler_mutate'], 'scheduler_action': action,
        'tracked_fact_id': 'a',
        'tool_names': ['browser_read_pages', 'weather_forecast', 'create_cron', *([other] if other else [])],
        'required_outcomes': [{'id': 'a', 'kind': 'fact', 'description': '列車'}, {'id': 'b', 'kind': 'action', 'description': '天気'}]}))

    # Another change in the same request still waits for the answer.
    assert bool(result.output.get('tracking_question_deferred')) == (other is None)
    assert not updated.can_invoke_tool('create_cron') and not updated.can_invoke_tool('delete_cron')
    if other is None:
        assert result.output['deferred_outcome_ids'] == ['b']
        assert updated.can_invoke_tool('browser_read_pages') and updated.can_invoke_tool('weather_forecast')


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


_PICKS = [{'tracking_mode': 'live', 'duration_seconds': 7200}, {'tracking_mode': 'recurring'}]


@given(settings=st.one_of(st.none(), st.just(_PICKS), st.lists(st.one_of(st.none(), st.integers(), st.dictionaries(
           st.sampled_from(['tracking_mode', 'interval_seconds']), st.sampled_from(['live', 'recurring', 60]))), max_size=4)),
       choices=st.one_of(st.none(), st.lists(st.sampled_from(['甲', 'b', 'ج']), max_size=4, unique=True)),
       option=st.one_of(st.none(), st.integers(-2, 9)), label=st.sampled_from([None, '甲', 'b', 'ج']),
       parent=st.sampled_from([None, 'question', 'newer', 'missing']),
       disposition=st.sampled_from(['continue', 'revise', 'independent', 'background_follow_up']),
       created=st.sampled_from([None, 'direct', 'later', 'failed', 'unrelated']))
def test_a_tracking_choice_counts_only_for_its_own_open_menu(settings, choices, option, label, parent, disposition, created):
    from types import SimpleNamespace
    from nullion.conversation_runtime import ConversationTurnDisposition
    from nullion.turn_dispatch_choices import tracking_choice_answer

    rows = [{'turn_id': 'question', 'choice_settings': settings, 'numbered_choices': choices},
            {'turn_id': 'newer', 'numbered_choices': ['甲', 'b'], 'parent_turn_id': 'question' if created == 'later' else None}]
    if created:
        rows.append({'turn_id': 'made', 'parent_turn_id': {'later': 'newer', 'unrelated': None}.get(created, 'question'),
                     'tool_results': [{'tool_name': 'create_live_tracker', 'status': 'failed' if created == 'failed' else 'completed'}]})
    store = SimpleNamespace(list_recent_conversation_events_after_reset=lambda *_, **__: rows)
    turn = SimpleNamespace(parent_turn_id=parent, disposition=ConversationTurnDisposition(disposition))
    question, answer = tracking_choice_answer(store, 'web:選択', turn, option=option, label=label)
    valid = (settings is not None and choices is not None and len(settings) == len(choices)
             and any(isinstance(row, dict) and row.get('tracking_mode') for row in settings))
    if (parent != 'question' or disposition not in ('continue', 'revise') or not valid or created in ('direct', 'later')):
        assert (question, answer) == (None, None)
    elif option is None or label is None:
        assert question is rows[0] and answer == {}
    elif 1 <= option <= len(choices) and choices[option - 1] == label:
        picked = settings[option - 1]
        assert question is rows[0] and answer == (picked if isinstance(picked, dict) else {})
    else:
        assert (question, answer) == (None, None)


@given(st.fixed_dictionaries({}, optional={
    'public_source_scope': st.just('supplied_only'), 'browser_only': st.just(True),
    'requested_artifact_extensions': st.just(('.pdf',)), 'required_embedded_media_extensions': st.just(('.png',)),
    'source_artifact_delivery_requested': st.just(True), 'required_tool_names': st.just(('create_cron',)),
    'skill_pack_action': st.just('connector')}))
def test_only_a_plain_public_read_plan_can_skip_planning(extra):
    from nullion.turn_context_policy import only_public_reads_requested

    scoped = ScopedTurnToolRegistry(ToolRegistry(), evidence=TurnToolEvidence(),
        tool_scope_decision=TurnToolScopeDecision(valid=True, **extra))
    assert only_public_reads_requested(scoped) is not bool(extra)
    assert not only_public_reads_requested(None)


@pytest.mark.parametrize('arguments,name', [
    ({'interval_seconds': 600}, 'interval_seconds'),
    ({'interval_seconds': 1, 'duration_seconds': 86400}, 'duration_seconds'),
    ({'interval_seconds': 1, 'expires_at': '2999-01-01T00:00:00+00:00'}, 'expires_at')])
def test_a_detail_given_before_the_question_is_kept_with_every_choice(arguments, name, tmp_path):
    from nullion.live_tracking_tools import register_live_tracker_tools

    base = ToolRegistry()
    base.live_tracker_store_path = tmp_path / 'runtime.db'
    register_live_tracker_tools(base)
    result = base.invoke(ToolInvocation('create', 'create_live_tracker', 'web:選択',
        {'name': '空席', 'probe': [], 'matcher': {}, **arguments}))
    assert result.output['reason'] == 'live_tracking_needs_details', result
    assert all(row[name] == arguments[name] for row in result.output['choice_settings'])


@given(parent=st.sampled_from([None, 'question', 'picked', 'other']), message=st.sampled_from(['1', '１', '2', 'はい', '']),
       newer=st.booleans(), state=st.sampled_from([(None, False), ('card', False), ('card', True)]))
def test_only_the_same_pick_shows_its_open_card_again(parent, message, newer, state):
    from types import SimpleNamespace
    from unittest.mock import patch
    from nullion import turn_dispatch_choices as choices

    rows = [{'turn_id': 'question', 'numbered_choices': ['甲', 'b'], 'user_message': '1'},
            {'turn_id': 'picked', 'parent_turn_id': 'question', 'user_message': '1'}]
    if newer:
        rows.append({'turn_id': 'newer', 'user_message': '天気は？'})
    store = SimpleNamespace(list_recent_conversation_events_after_reset=lambda *_, **__: rows)
    with patch.object(choices, 'request_card', lambda _store, _chat, turn_id: state if turn_id == 'picked' else (None, False)):
        found = choices.repeated_choice_card(store, 'web:選択', parent, message)
    same = message in ('1', '１') and (parent in ('question', 'picked') or parent is None and not newer)
    assert found == (state if same else (None, False))
