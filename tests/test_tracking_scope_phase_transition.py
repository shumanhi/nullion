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


class _Events:
    def __init__(self, *rows):
        self.rows = [{'event_type': 'conversation.chat_turn', **row} for row in rows]

    def list_recent_conversation_events_after_reset(self, _chat, *, event_type, limit):
        return [row for row in self.rows if row['event_type'] == event_type][-limit:]

    def add_conversation_event(self, row):
        self.rows.append(row)


def _pick(store, turn_id, parent, message='1', offered=True):
    from types import SimpleNamespace
    from nullion.turn_dispatch_choices import continue_once

    return continue_once(store, 'web:選択', SimpleNamespace(turn_id=turn_id, parent_turn_id=parent), message, offered=offered)


def test_the_same_continue_starts_a_request_only_once():
    store = _Events({'turn_id': 'question', 'numbered_choices': ['続ける', '終わる'], 'user_message': 'q'})
    assert _pick(store, 'other', 'question', '3', offered=False) is None
    assert _pick(store, 'first', 'question') is None
    assert _pick(store, 'first', 'question') is None, 'The same turn may come through again'
    assert _pick(store, 'second', 'question', '１') == {}, 'The first one is still at work'
    done = {'event_type': 'conversation.chat_turn', 'turn_id': 'first', 'parent_turn_id': 'question', 'assistant_reply': '済み',
            'response_fulfilled': True}
    store.add_conversation_event(done)
    # As a reply to the old menu, right after the continued request, and right after this very answer.
    assert _pick(store, 'third', 'question') == done
    assert _pick(store, 'fourth', 'first', offered=False) == done
    store.add_conversation_event({**done, 'turn_id': 'fourth', 'assistant_reply': 'もう済み'})
    assert _pick(store, 'fifth', None, offered=False) == done
    assert _pick(store, 'sixth', 'first', '2', offered=False) is None and _pick(store, 'seventh', 'first', 'はい', offered=False) is None


@pytest.mark.parametrize('reply', [
    {'assistant_reply': 'どちら？\n\n1. 甲\n2. 乙'}, {'assistant_reply': '残り', 'numbered_choices': ['続ける', '終わる']},
    {'assistant_reply': '何人？', 'response_fulfilled': False}, {'assistant_reply': '何人？', 'needs_input': True}])
def test_a_menu_of_the_continued_request_keeps_its_numbers(reply):
    store = _Events({'turn_id': 'question', 'numbered_choices': ['続ける', '終わる'], 'user_message': 'q'})
    assert _pick(store, 'first', 'question') is None
    store.add_conversation_event({'event_type': 'conversation.chat_turn', 'turn_id': 'first', 'parent_turn_id': 'question',
                                  'response_fulfilled': True, **reply})
    assert _pick(store, 'answer', 'first', offered=False) is None and _pick(store, 'answer', None, offered=False) is None
    if 'numbered_choices' in reply:
        assert _pick(store, 'answer', 'first') is None


def test_two_picks_at_the_same_moment_start_one_request():
    from concurrent.futures import ThreadPoolExecutor

    store = _Events({'turn_id': 'question', 'numbered_choices': ['続ける', '終わる'], 'user_message': 'q'})
    with ThreadPoolExecutor(8) as pool:
        found = list(pool.map(lambda number: _pick(store, f'turn-{number}', 'question'), range(8)))
    assert found.count(None) == 1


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


_SAVED_CHANGES = ['toggle_cron', 'update_cron', 'delete_cron', 'update_reminder', 'delete_reminder',
                  'stop_live_tracker', 'update_live_tracker', 'delete_live_tracker']
_INVENTORIES = ['list_crons', 'list_reminders', 'list_live_trackers']


def _scheduling_scope(**decision):
    base = ToolRegistry()
    for name in [*_SAVED_CHANGES, *_INVENTORIES, 'create_cron', 'set_reminder', 'run_cron', 'create_live_tracker',
                 'resume_live_tracker', 'email_send']:
        read = name in _INVENTORIES
        base.register(ToolSpec(name, name, ToolRiskLevel.LOW,
            ToolSideEffectClass.READ if read else ToolSideEffectClass.WRITE, False, 2,
            capability_tags=('live_tracking' if 'live_tracker' in name else 'scheduler',
                             *(('scheduler_inventory',) if read else ()))),
            lambda inv: pytest.fail('No execution during planning'))
    return ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(),
        **({'tool_scope_decision': TurnToolScopeDecision(valid=True, **decision)} if decision else {}))


def _plan(scoped, *names, mode=None):
    """Plan these tools the way the model does, with the capabilities that belong to them."""
    jobs = [name for name in names if 'live_tracker' not in name and name != 'run_cron']
    action = 'mutate' if jobs else 'run' if 'run_cron' in names else None
    trackers = [name for name in names if 'live_tracker' in name]
    # A plan that only names a list of jobs beside a tracker change declares reading jobs, which a later plan cannot widen.
    lists = (['list_crons', 'list_reminders'] if action else []) + (['list_live_trackers'] if trackers else [])
    return scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'web:a', {
        'tool_names': [*lists, *names], 'required_tool_names': list(names),
        'capabilities': ([f'scheduler_{action}'] if action else [])
                        + (['live_tracking'] if trackers else []),
        **({'scheduler_action': action} if action else {}), **({'tracking_mode': mode} if mode else {})}))


@given(st.lists(st.sampled_from(_SAVED_CHANGES), min_size=1, unique=True),
       st.sampled_from([None, 'unspecified', 'live']), st.integers(0, 8))
def test_any_mix_of_saved_jobs_reminders_and_trackers_changes_in_one_plan_or_two(changes, mode, cut):
    scoped = _scheduling_scope()
    for names in filter(None, (changes[:cut], changes[cut:])):
        result, scoped = _plan(scoped, *names, mode=mode)
        assert result.status == 'completed', result
        assert not set(names).intersection(result.output.get('unavailable_required_tool_names') or ())
    decision = scoped.turn_tool_scope_decision
    # A tracker change beside an edited job may be meant for that job, so it is open and not required.
    waits = {name for names in (changes[:cut], changes[cut:]) if 'update_cron' in names
             for name in names if 'live_tracker' in name}
    assert all(scoped.can_invoke_tool(name) for name in changes)
    assert set(changes) - waits <= set(decision.required_tool_names)
    # What no plan names stays closed.
    for name in {'email_send', 'delete_cron', 'delete_reminder', 'delete_live_tracker'} - set(changes):
        assert not scoped.can_invoke_tool(name)


@pytest.mark.parametrize('mode', [None, 'live', 'recurring'])
@pytest.mark.parametrize('change', ['stop_live_tracker', 'update_live_tracker', 'resume_live_tracker', 'delete_live_tracker'])
def test_a_tracker_change_named_with_a_new_job_waits_for_that_job(change, mode):
    result, scoped = _plan(_scheduling_scope(), 'create_cron', change, mode=mode)
    assert result.status == 'completed', result
    assert scoped.can_invoke_tool('create_cron') and not scoped.can_invoke_tool(change)
    assert scoped.turn_tool_scope_decision.required_tool_names == ('create_cron',)
    # The model learns what is closed and how to open it.
    assert change in result.output['message'] and 'without create_cron' in result.output['message']
    # A plan of its own says that it is meant for now. The new job stays.
    result, scoped = _plan(scoped, change, mode=mode)
    assert result.status == 'completed' and scoped.can_invoke_tool(change)
    assert scoped.can_invoke_tool('create_cron')


@pytest.mark.parametrize('first,second', [
    ('stop_live_tracker', 'set_reminder'), ('set_reminder', 'stop_live_tracker'),
    ('stop_live_tracker', 'create_cron'), ('create_cron', 'stop_live_tracker')])
def test_a_new_job_or_reminder_and_a_tracker_change_stay_in_either_order(first, second):
    result, scoped = _plan(_scheduling_scope(), first)
    assert result.status == 'completed', result
    result, scoped = _plan(scoped, second)
    assert result.status == 'completed', result
    assert scoped.can_invoke_tool(first) and scoped.can_invoke_tool(second)
    assert {first, second} <= set(scoped.turn_tool_scope_decision.required_tool_names)


@pytest.mark.parametrize('other', ['set_reminder', 'run_cron'])
@pytest.mark.parametrize('mode', [None, 'live'])
@pytest.mark.parametrize('answer', [None, {}])  # {} is a reply in the user's own words to the tracking question.
def test_a_reminder_or_a_start_beside_a_tracker_change_stays(other, mode, answer):
    result, scoped = _plan(_scheduling_scope(tracking_answer=answer), other, 'stop_live_tracker', mode=mode)
    assert result.status == 'completed', result
    assert scoped.can_invoke_tool(other) and scoped.can_invoke_tool('stop_live_tracker')
    assert 'waits for' not in result.output['message']


def test_stopping_a_tracker_does_not_settle_how_a_new_one_watches():
    _, scoped = _plan(_scheduling_scope(), 'stop_live_tracker')
    assert scoped._tracking_details_missing('live', ['create_live_tracker'], None)
    _, scoped = _plan(_scheduling_scope(tracking_mode='live'), 'list_live_trackers')
    assert not scoped._tracking_details_missing('live', ['create_live_tracker'], None)


def test_changing_a_saved_tracker_still_prepares_its_reading():
    _, scoped = _plan(_scheduling_scope(), 'create_cron')
    _, scoped = _plan(scoped, 'update_live_tracker')
    assert scoped.turn_tool_scope_decision.tracking_mode == 'live' and scoped.can_invoke_tool('create_cron')


def test_a_new_live_tracker_replaces_only_the_new_job_planned_before():
    _, scoped = _plan(_scheduling_scope(), 'create_cron', 'toggle_cron')
    result, scoped = _plan(scoped, 'create_live_tracker', mode='live')
    assert result.status == 'completed', result
    assert scoped.can_invoke_tool('create_live_tracker') and scoped.can_invoke_tool('toggle_cron')
    assert not scoped.can_invoke_tool('create_cron')
    assert 'create_cron' not in scoped.turn_tool_scope_decision.required_tool_names


def test_a_recurring_job_does_not_require_the_live_tracker_that_is_closed_beside_it():
    result, scoped = _plan(_scheduling_scope(), 'create_cron', 'create_live_tracker', mode='recurring')
    assert result.status == 'completed' and not scoped.can_invoke_tool('create_live_tracker')
    assert scoped.turn_tool_scope_decision.required_tool_names == ('create_cron',)


def test_a_live_plan_cannot_add_a_job_change_the_request_did_not_declare():
    scoped = _scheduling_scope(scheduler_action='inspect', scheduler_effect_actions=('inspect',))
    result, still = _plan(scoped, 'toggle_cron', 'stop_live_tracker', mode='live')
    assert result.status == 'denied' and not still.can_invoke_tool('toggle_cron')
