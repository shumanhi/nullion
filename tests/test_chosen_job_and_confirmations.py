"""A number picks a saved job by its ID in the normal run, and all confirmations share one check and one way out."""
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from nullion import chat_operator
from nullion.agent_turn import native
from nullion.agent_turn.receipts import _delegated_scheduler_run_arguments_from_list_result
from nullion.tools import ToolResult

REPLY = 'Which scheduled task should I run?\n\n1. Report\n2. Report for Monday\n\nReply with the number.'


def _runtime(matches, *, reply=REPLY, reason='cron_selection_required', turn='asked'):
    event = {'turn_id': turn, 'assistant_reply': reply, 'tool_results': [
        {'tool_name': 'run_cron', 'status': 'failed', 'output': {'reason': reason, 'matches': matches}}]}
    return SimpleNamespace(store=SimpleNamespace(
        list_recent_conversation_events_after_reset=lambda *_, **__: [event]))


def _chosen(runtime, number, option, *, asked_in='asked', asked_with=None):
    return chat_operator._chosen_cron_id(
        runtime, conversation_id='c', number=number, option=option, asked_in=asked_in, asked_with=asked_with)


def _jobs(*names):
    return [{'selection_index': index, 'id': f'job-{index}', 'name': name} for index, name in enumerate(names, 1)]


THREE = _jobs('Report', 'Report for Monday', 'Mail')


@pytest.mark.parametrize('number,option,expected', [
    (1, 'Report', 'job-1'), (2, 'Report for Monday (turned off)', 'job-2'), (2, '**Report for Monday**', 'job-2'),
    (3, 'Something else', None), (None, None, None)])
def test_the_chosen_name_decides(number, option, expected):
    assert _chosen(_runtime(THREE), number, option) == expected
    assert _chosen(_runtime(THREE), number, option, asked_in=None, asked_with=REPLY) == expected
    assert _chosen(_runtime(THREE), number, option, asked_in='another turn') is None
    assert _chosen(_runtime(THREE, reason='cron_already_running'), number, option) is None


def test_a_list_shown_in_another_order_still_picks_the_job_that_was_read():
    # The person saw "Report for Monday" as number 1.
    assert _chosen(_runtime(THREE), 1, 'Report for Monday') == 'job-2'


@pytest.mark.parametrize('matches,number,option', [
    (THREE, 3, 'Mail (runs before Report for Monday)'),
    (_jobs('Report', 'Weekly sales Report'), 2, 'Sales Report (weekly)'),
    (_jobs('option', 'Mail'), 2, 'Structured numbered-option selection'),
])
def test_another_name_inside_an_option_is_never_picked(matches, number, option):
    assert _chosen(_runtime(matches), number, option) is None


@pytest.mark.parametrize('above,answer,expected', [
    ('Report for Monday already ran today. Which one should I run?', '3', 'job-3'),
    ('You said Report for Monday. Which one?', '1', 'job-1'),
    ('You said Report for Monday. Which one?', '01', 'job-1'),
])
def test_the_text_above_the_list_names_no_job(above, answer, expected):
    from nullion.intent_router import _matching_numbered_options

    reply = f'{above}\n\n1. Report\n2. Report for Monday\n3. Mail\n\nReply with the number.'
    number, groups, _ = _matching_numbered_options(answer, reply)
    option = '\n'.join(groups[0][number])
    assert _chosen(_runtime(THREE, reply=reply), number, option, asked_in=None, asked_with=reply) == expected


@pytest.mark.parametrize('number,expected', [(1, 'job-1'), ('2', 'job-2'), (3, None)])
def test_two_jobs_with_the_same_name_are_told_apart_by_their_number(number, expected):
    assert _chosen(_runtime(_jobs('日報', '日報')), number, '日報') == expected


@settings(max_examples=80, deadline=None)
@given(names=st.lists(st.text(st.characters(whitelist_categories=('L', 'N')), min_size=1, max_size=12), min_size=2, max_size=6, unique=True),
       data=st.data())
def test_an_id_is_only_given_for_the_job_that_was_shown(names, data):
    number = data.draw(st.integers(1, len(names)))
    shuffled = data.draw(st.permutations(_jobs(*names)))
    assert _chosen(_runtime(shuffled), number, names[number - 1]) == f'job-{number}'


def test_a_name_that_fits_two_jobs_runs_the_picked_one():
    asked = ToolResult('run', 'run_cron', 'failed', {'reason': 'cron_selection_required', 'matches': _jobs('Report', 'Report')})
    go_on = lambda chosen, results: _delegated_scheduler_run_arguments_from_list_result(
        asked, state={'tool_flow_context': {'scheduler_target_id': chosen}}, tool_registry=None, tool_results=results)
    assert go_on('job-2', [asked]) == ({'id': 'job-2'}, 'user_selected')
    assert go_on('job-9', [asked]) is None
    assert go_on(None, [asked]) is None
    # A job that has started is never started again.
    assert go_on('job-2', [ToolResult('first', 'run_cron', 'completed', {'id': 'job-2'}), asked]) is None


def test_the_saved_id_is_used_after_a_lookup():
    decision = SimpleNamespace(scheduler_action='run', scheduler_selection_policy='user_selected',
                               required_tool_names=('run_cron',), requested_tool_names=('run_cron',))
    registry = SimpleNamespace(turn_tool_scope_decision=decision, can_invoke_tool=lambda name: True)
    listing = ToolResult('list', 'list_crons', 'completed', {'crons': [{'id': 'a', 'name': 'Report'}], 'query': 'Report'})
    arguments = lambda context: _delegated_scheduler_run_arguments_from_list_result(
        listing, state={'tool_flow_context': context}, tool_registry=registry, tool_results=[listing])
    assert arguments({'scheduler_target_id': 'b'}) == ({'id': 'b'}, 'user_selected')
    assert arguments({}) == ({'id': 'a'}, 'user_selected')


def test_a_picked_job_begins_with_the_tool_that_starts_it():
    from nullion.tools import ToolRegistry, register_cron_tools
    from nullion.turn_context_policy import TurnToolEvidence, picked_job_registry

    evidence = TurnToolEvidence(current_user_message='1')
    assert picked_job_registry(ToolRegistry(), evidence=evidence, principal_id='web:person') is None
    registry = ToolRegistry()
    register_cron_tools(registry, cron_runner=lambda job: None)
    planned = picked_job_registry(registry, evidence=evidence, principal_id='web:person')
    decision = planned.turn_tool_scope_decision
    assert planned.can_invoke_tool('run_cron') and not planned.can_invoke_tool('delete_cron')
    assert (decision.scheduler_action, decision.scheduler_selection_policy) == ('run', 'user_selected')
    assert planned.get_spec('run_cron').requires_approval == registry.get_spec('run_cron').requires_approval


@pytest.mark.parametrize('blocker', ['_state_is_scheduled_task_run', '_agent_turn_was_cancelled', 'pending_source_selection', 'pending_source_resolution', 'question'])
def test_nothing_is_confirmed_while_something_is_open(monkeypatch, blocker):
    for name in ('_state_is_scheduled_task_run', '_agent_turn_was_cancelled', 'pending_source_selection', 'pending_source_resolution'):
        monkeypatch.setattr(native, name, lambda *_: False)
    assert native._open_for_confirmation({})
    state = {}
    if blocker == 'question':
        state = {'response_presentation': {'needs_input': True}}
    else:
        monkeypatch.setattr(native, blocker, lambda *_: True)
    assert not native._open_for_confirmation(state)


@pytest.mark.parametrize('answer', ['I started it. The other report is due on Friday.', 'La tarea ya está en marcha.'])
def test_a_started_job_does_not_replace_the_answer(answer):
    results = [ToolResult('run', 'run_cron', 'completed', {'message': 'Started Report.'})]
    assert chat_operator._completed_run_cron_receipt_reply(results) == 'Started Report.'
    assert chat_operator._own_words(answer, results) == answer


@pytest.mark.parametrize('surface', ['telegram', 'slack', 'discord'])
@pytest.mark.parametrize('later_page,own_file', [(False, False), (True, False), (True, True)])
def test_a_file_of_the_started_job_is_not_missed_in_the_answer(monkeypatch, surface, later_page, own_file):
    # The job delivers its own file. A page that was read after the start doesn't change that.
    # A file that this message tried to make itself is missed.
    from nullion import messaging_turn_graph

    prompt, answer = 'Informe 771 y el precio.', 'El informe ya está en marcha. El precio es 137.'
    rows = [
        {'invocation_id': 'scope', 'tool_name': 'request_tool_scope', 'status': 'completed', 'output': {'artifact_extensions': ['.pdf']}},
        {'invocation_id': 'run', 'tool_name': 'run_cron', 'status': 'completed',
         'output': {'id': 'job-1', 'message': 'Started Report.', 'delivery_status': 'sent'}},
        *([{'invocation_id': 'page', 'tool_name': 'browser_extract_text', 'status': 'completed',
            'output': {'text': 'Precio 137', 'url': 'https://example.com/'}}] if later_page else []),
        *([{'invocation_id': 'pdf', 'tool_name': 'pdf_create', 'status': 'failed', 'output': {}, 'error': 'No space left'}] if own_file else [])]
    event = {'user_message': prompt, 'assistant_reply': answer, 'artifact_paths': [], 'tool_results': rows}
    runtime = SimpleNamespace(list_recent_conversation_events=lambda *_, **__: [event])
    monkeypatch.setattr(chat_operator, 'handle_chat_operator_message', lambda *_, **__: answer)
    response = messaging_turn_graph.run_platform_chat_request(
        runtime, messaging_turn_graph.PlatformChatRequest(platform=surface, text=prompt, chat_id='1'))
    assert response.text.startswith(answer) and (response.text != answer) is own_file


@pytest.mark.parametrize('calculation,ends', [
    (None, True), (('pending', True), False), (('pending', False), False), (('verified', False), False)])
def test_no_receipt_ends_a_request_that_also_asks_for_a_calculation(monkeypatch, calculation, ends):
    # A short sum needs no program as proof, but its result still belongs in the answer.
    from nullion import workflow_recovery
    from nullion.agent_turn import tool_step

    outcomes = {'start': {'kind': 'action', 'status': 'verified', 'required': True}}
    if calculation:
        outcomes['suma'] = {'kind': 'computation', 'status': calculation[0], 'required': calculation[1]}
    workflow = SimpleNamespace(outcomes=outcomes, revision=1)
    for name in ('_complete_verified_tracker_setup', '_complete_verified_cron_edit', '_complete_native_read_presentation'):
        monkeypatch.setattr(tool_step, name, lambda *_: None)
    monkeypatch.setattr(tool_step, '_complete_verified_manual_cron_handoff', lambda *_: {'result': 'receipt'})
    monkeypatch.setattr(tool_step, '_execute_agent_turn_tool_uses', lambda *_: {'tool_results': []})
    for name in ('_prepare_fresh_batch', '_bind_deferred_setup_action', '_reconcile_artifacts', '_planned_linked_history_read',
                 '_planned_change_lookup', '_research_transition'):
        monkeypatch.setattr(tool_step, name, (lambda state: state) if name == '_prepare_fresh_batch' else lambda *_, **__: {})
    monkeypatch.setattr(tool_step, '_continue_after_batch', lambda *_: {'goes_on': True})
    monkeypatch.setattr(workflow_recovery, 'observe_state', lambda *_: workflow)
    update = tool_step._agent_turn_tools_node({'messages': [], 'content': []})
    assert ('result' in update) is ends and ('goes_on' in update) is not ends


@pytest.mark.parametrize('kind,status,required,owes', [
    ('computation', 'pending', True, True), ('computation', 'pending', False, True), ('computation', 'verified', False, False),
    ('fact', 'pending', False, False), ('fact', 'pending', True, True), ('artifact', 'verified', True, False)])
def test_a_batch_knows_that_the_model_still_owes_a_result(monkeypatch, kind, status, required, owes):
    from nullion import workflow_recovery
    from nullion.agent_turn.execution import _ToolBatch

    monkeypatch.setattr(workflow_recovery, 'observe_state', lambda *_: None)
    checkpoint = SimpleNamespace(outcomes={'a': {'kind': kind, 'status': status, 'required': required}}, revision=1)
    batch = SimpleNamespace(state={'workflow_checkpoint': checkpoint}, results=[], registry=None, _observed_receipts=None, _pending=None)
    assert _ToolBatch.outcomes_pending(batch) is owes


@pytest.mark.parametrize('kind,status,offered', [
    ('computation', 'pending', True), ('computation', 'verified', False), ('fact', 'pending', False), (None, None, False)])
def test_a_calculation_beside_a_job_start_can_be_done(monkeypatch, kind, status, offered):
    # Without a program the calculation could never be proven, and the model kept looking up the jobs.
    from nullion import code_mode
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    registry = ToolRegistry()
    for name, effect in (('list_crons', ToolSideEffectClass.READ), ('run_cron', ToolSideEffectClass.WRITE)):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 1), lambda call: None)
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {
        'scheduler_action': 'run', 'capabilities': ['scheduler_run'], 'selected_tool_names': ['list_crons', 'run_cron'],
        'required_tool_names': ['run_cron'], 'available_tools': ['list_crons', 'run_cron']})
    outcomes = {'rechnung': {'kind': kind, 'status': status, 'required': True}} if kind else {}
    offer = code_mode.offer_code_mode(registry.list_tool_definitions(), registry, state={
        'tool_results': [scope], 'workflow_checkpoint': SimpleNamespace(outcomes=outcomes)})
    names = {tool['name'] for tool in offer}
    assert {'list_crons', 'run_cron'} <= names and ('code_mode' in names) is offered


@pytest.mark.parametrize('answer,kinds,added', [
    ('17 × 3 = 51.', ('action', 'computation'), True), ('**weekly Report** läuft. 17 × 3 = 51.', ('action', 'computation'), False),
    ('', ('computation',), False), ('Läuft.', ('action', 'scheduled_delivery'), False), ('Läuft.', (), False)])
@pytest.mark.parametrize('required', [True, False])
def test_the_answer_names_the_job_that_was_started_beside_a_calculation(answer, kinds, added, required):
    from nullion.agent_turn.completion import _TurnCompletion
    from nullion.agent_turn.receipts import _mixed_manual_cron_receipt

    line = 'Manual scheduled task run started: Weekly report.'
    started = ToolResult('run', 'run_cron', 'completed', {
        'id': 'job', 'name': 'Weekly report', 'message': line, 'delivery_status': 'deferred',
        'deferred_execution': {'version': 1, 'phase': 'accepted', 'owner': 'cron_delivery', 'handle': 'job',
                               'configuration': {'run_stamp': '2026-01-01T00:00:00Z', 'enabled': True}},
        'action_receipt': {'type': 'action_receipt', 'action': 'started', 'object_type': 'cron', 'object_id': 'job'}})
    results = [ToolResult('scope', 'request_tool_scope', 'completed', {}), started,
               ToolResult('program', 'code_mode', 'completed', {'value': 51})]
    receipt = _mixed_manual_cron_receipt({'workflow_checkpoint': SimpleNamespace(outcomes={
        str(index): {'kind': kind, 'status': 'verified', 'required': required} for index, kind in enumerate(kinds)})}, results)
    assert (receipt is started) is ('computation' in kinds)
    step = SimpleNamespace(final_text=answer, completion_failure_reply=None)
    for _ in range(2 if receipt else 0):
        _TurnCompletion._name_the_started_job(step, receipt)
    assert step.final_text == (f'{answer}\n\n{line}' if added else answer) and step.completion_failure_reply is None
