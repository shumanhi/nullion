"""What was read is shown whatever form the plan had, and a tracking question never takes the place of an answer."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.execution import _ToolBatch, _ToolCall
from nullion.live_tracking_tools import _duration_clarification, pending_tracking_clarification, tracking_mode_clarification
from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

from test_page_answer import NOTE, PRICE, SITE, answer, item, page, plan, read, shown, when

TIMES = page('Montag bis Freitag\nZug|801|803\nAbfahrt|6:14|6:46\n\nSamstag und Sonntag\nZug|901|903\nAbfahrt|7:10|8:10', url=SITE + 'plan')
FARES = page('Zone 7\nEinfach $21.75 $16.00\nMonat $480', url=SITE + 'preise')
TIMED = when('2026-12-30', '2026-12-30', match='schedule', start_time='00:00', end_time='11:59', timezone='America/New_York')


def trains(heading=None, start='2026-12-30T06:14', fares=FARES):
    first = item('Zug 801', ('day', '6:14', 'P1', '6:14|6:46', start), ('price', '$21.75', 'P2', 'Einfach $21.75 $16.00'))
    second = item('Zug 803', ('day', '6:46', 'P1', '6:14|6:46'), ('price', '$21.75', 'P2', 'Einfach $21.75 $16.00'))
    if heading:
        for row in (first, second):
            row['facts'][0]['heading'] = heading
    return answer(plan(TIMED, PRICE, NOTE), [first, second], read(TIMES, fares))


def field(found, label):
    return next(row for row in found.presentation.fields if row.label == label)


def test_a_price_for_every_entry_stays_when_its_page_names_none_of_them():
    for found in trains():
        assert '$21.75' in shown(found, 'Preis') and not field(found, 'Preis').confirmed


def test_a_price_of_a_page_that_names_another_entry_is_still_not_taken():
    for fares in (page('Zug 803\n$21.75 $16.00\nEinfach $21.75 $16.00', url=SITE + 'preise'),):
        first, _ = trains(fares=fares)
        assert shown(first, 'Preis') is None


@pytest.mark.parametrize(('heading', 'start', 'confirmed'), [
    ('Montag bis Freitag', '2026-12-30T06:14', True), (None, '2026-12-30T06:14', False),
    ('Werktags', '2026-12-30T06:14', False),  # Not on the page.
    ('Montag bis Freitag', '2026-12-30T18:14', False),  # Outside the requested hours.
])
def test_a_weekly_timetable_counts_by_the_heading_that_the_writer_names(heading, start, confirmed):
    first, _ = trains(heading, start)
    assert '6:14' in shown(first, 'Datum') and field(first, 'Datum').confirmed is confirmed


def test_a_closing_beside_the_timetable_keeps_the_mark():
    closed = page(TIMES['text'].replace('Zug|801', 'Kein Betrieb December 28 - January 2\nZug|801'), url=SITE + 'plan')
    row = item('Zug 801', ('day', '6:14', 'P1', '6:14|6:46', '2026-12-30T06:14'))
    row['facts'][0]['heading'] = 'Montag bis Freitag'
    found, = answer(plan(TIMED, NOTE), [row], read(closed))
    assert not field(found, 'Datum').confirmed


def test_a_holiday_note_far_from_the_timetable_keeps_the_mark():
    filler = '\n'.join(f'Halt {number}' for number in range(300))
    for note, confirmed in (('Geschlossen am 1. Januar 2027', False), ('Geschlossen am 25. Dezember 2026', True),
                            ('Geschlossen 12/28 - 1/3', False), ('Geschlossen 12/28 - 1/3, 1/18', False),
                            ('Closed December 28, 2026 - January 2, 2027', False), ('Kein Betrieb 11/27/26 & 1/18/27', True)):
        timetable = page(f"{TIMES['text']}\n{filler}\n{note}", url=SITE + 'plan')
        window = when('2027-01-01', '2027-01-01', match='schedule', start_time='00:00', end_time='11:59', timezone='America/New_York')
        row = item('Zug 801', ('day', '6:14', 'P1', '6:14|6:46', '2027-01-01T06:14'))
        row['facts'][0]['heading'] = 'Montag bis Freitag'
        found, = answer(plan(window, NOTE), [row], read(timetable))
        assert '6:14' in shown(found, 'Datum') and field(found, 'Datum').confirmed is confirmed


def test_a_mark_that_every_entry_would_have_is_one_line():
    def entry(name, sure):
        return ResearchItem(name, SITE + name, (
            ResearchItemField('Preis', 'fact', None, source_url=SITE + 'preise', statement=f'{name} $21.75'),
            ResearchItemField('Dauer', 'fact', '1 h' if sure else None, source_url=SITE + name, statement='' if sure else f'{name} 1 h')), '')
    text = render_research_items((entry('A', True), entry('B', False)))
    mark = 'confirm this on the page'
    assert text.count(mark) == 2 and text.count(mark + ':** Preis') == 1
    assert all('$21.75 (' not in line for line in text.splitlines())
    assert render_research_items((entry('A', True),)).count(mark) == 1


def scope(**extra):
    base = ToolRegistry()
    for name, effect, tag in (('browser_read_pages', ToolSideEffectClass.READ, 'web'), ('create_live_tracker', ToolSideEffectClass.WRITE, 'live_tracking'),
                              ('send_note', ToolSideEffectClass.WRITE, 'note')):
        base.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 2, capability_tags=(tag,)), lambda inv: pytest.fail('unexpected call'))
    return ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(), tool_scope_decision=TurnToolScopeDecision(
        valid=True, web_action='live_research', **{'tracking_mode': 'live', 'requested_tool_names': ('browser_read_pages', 'create_live_tracker'),
                                                   'required_tool_names': ('browser_read_pages', 'create_live_tracker'), **extra}))


def goal(kind, status='pending'):
    return {'kind': kind, 'required': True, 'status': status, 'description': kind}


ASKING = [('request_tool_scope', tracking_mode_clarification()), ('create_live_tracker', _duration_clarification()),
          ('update_live_tracker', _duration_clarification()), ('resume_live_tracker', _duration_clarification())]


def asked(name, output, goals, *, waiting=None, registry=None, results=()):
    state = {'principal_id': 'p', 'conversation_id': 'web:c', 'user_message': '列車と天気', 'cleanup_scope': 's',
             'tool_registry': registry or scope(), 'tool_results': list(results), **({'waiting_answer': waiting} if waiting else {}),
             'workflow_checkpoint': SimpleNamespace(revision=1, outcomes=goals)}
    batch = _ToolBatch(state, [])
    call = _ToolCall('ask', name, {})
    call.result = ToolResult('ask', name, 'completed' if name == 'request_tool_scope' else 'failed', dict(output))
    batch.results.append(call.result)
    ended = []
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr('nullion.agent_turn.execution._complete_agent_turn', lambda frame, **kwargs: ended.append(kwargs) or {})
        patch.setattr(_ToolBatch, 'activity', lambda *_: None)
        first = batch.requested_input(call)
        again = batch.requested_input(call) if first is None else None
    return batch, call, first, again, ended


@pytest.mark.parametrize(('name', 'output'), ASKING)
def test_no_tracking_question_ends_a_request_that_still_has_something_to_answer(name, output):
    goals = {'trains': goal('fact'), 'weather': goal('action')}
    batch, call, first, again, ended = asked(name, output, goals)
    assert first is None and len(ended) == 1 and again is not None  # Held back once, never in a circle.
    # The answer is still owed, the tracking waits for the choice, and completion finds the question.
    assert set(goals) == {'trains'} and pending_tracking_clarification(batch.results)['clarification'] == output['clarification']
    assert batch.registry is batch.state['tool_registry']
    assert batch.registry.can_invoke_tool('browser_read_pages') and not batch.registry.can_invoke_tool('create_live_tracker')
    assert not batch.registry.turn_tool_scope_decision.required_tool_names.count('create_live_tracker')


@pytest.mark.parametrize(('name', 'output'), ASKING)
def test_pages_without_a_recorded_goal_are_answered_first_too(name, output):
    assert asked(name, output, {}, results=[read(page('6:14'))])[2] is None


@pytest.mark.parametrize(('goals', 'extra'), [
    ({}, {}), ({'weather': goal('action')}, {}), ({'trains': goal('fact', 'verified')}, {}),
    ({'trains': goal('fact')}, {'registry': scope(tracking_question_deferred=True)}),
])
def test_the_question_ends_a_request_with_nothing_left_to_answer(goals, extra):
    assert asked('request_tool_scope', tracking_mode_clarification(), goals, **extra)[2] is not None


def test_another_change_stays_open_beside_the_question():
    goals = {'trains': goal('fact'), 'note': goal('action')}
    asked('request_tool_scope', tracking_mode_clarification(), goals, registry=scope(required_tool_names=('create_live_tracker', 'send_note')))
    assert set(goals) == {'trains', 'note'}


def test_the_page_behind_such_a_line_is_linked_once():
    def entry(name):
        return ResearchItem(name, SITE + name, (
            ResearchItemField('Dauer', 'fact', '1 h', source_url=SITE + name),
            ResearchItemField('Preis', 'fact', None, source_url='https://fares.example.org/7', statement=f'{name} $21.75')), '')
    text = render_research_items((entry('A'), entry('B'), entry('C')))
    assert text.count('https://fares.example.org/7') == 1 and text.count('$21.75') == 3


def test_a_price_from_a_table_takes_only_the_name_of_its_own_cell():
    fares = page('Zone 7\nRidge|-|-|One-Way $21.75 $16.00', url=SITE + 'preise')
    row = item('Zug 801', ('price', '$21.75', 'P2', 'Ridge|-|-|One-Way $21.75 $16.00'), ('note', '6:14', 'P1', '6:14|6:46'))
    found, = answer(plan(PRICE, NOTE), [row], read(TIMES, fares))
    assert shown(found, 'Preis') == 'One-Way $21.75'


@pytest.mark.parametrize('plan_mode', ['live', 'recurring', 'clarify'])
def test_a_waiting_question_still_lets_the_answer_open_what_it_needs(plan_mode):
    from nullion.tools import ToolInvocation

    held = asked('request_tool_scope', tracking_mode_clarification(), {'sunrise': goal('fact')}, registry=scope(
        requested_tool_names=(), required_tool_names=()))[0].registry
    plan = {'tracking_mode': plan_mode, 'capabilities': ['web', 'live_tracking'], 'scheduler_action': 'mutate',
            'tool_names': ['browser_read_pages', 'create_live_tracker'], 'required_tool_names': ['create_live_tracker'],
            'required_outcomes': [{'id': 'sunrise', 'kind': 'fact', 'description': '日の出'},
                                  {'id': 'watch', 'kind': 'action', 'description': '天気'}]}
    result, opened = held.apply_scope_request(ToolInvocation('later', 'request_tool_scope', 'web:c', plan))
    assert result.status == 'completed' and not pending_tracking_clarification([result])
    assert opened.can_invoke_tool('browser_read_pages') and not opened.can_invoke_tool('create_live_tracker')
    assert opened.turn_tool_scope_decision.tracking_question_deferred
    assert plan['tool_names'] == ['browser_read_pages', 'create_live_tracker']
