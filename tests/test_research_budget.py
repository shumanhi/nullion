import time
from types import SimpleNamespace

import pytest

from nullion.research_budget import (ResearchBudget, research_context, current_budget,
    prepare_model, prepare_model_request, call_model, ensure_research_scope)
from nullion.tools import ToolRegistry, ToolSpec, ToolResult, ToolInvocation, ToolRiskLevel, ToolSideEffectClass
from nullion.turn_context_policy import TurnToolScopeDecision


def registry(*, cached=False, batch=False):
    tools = ToolRegistry(); calls = []
    def read(inv):
        calls.append(inv)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value':37, 'date':'2031-04-08', 'source':'https://source.test/a'})
    spec = ToolSpec('source_read', 'Read source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), same_request_read_cache=cached,
        independent_batch=('records','independent') if batch else ())
    tools.register(spec, read)
    tools.register(ToolSpec('local_write', 'Write requested local result', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5), lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'written':True}))
    return tools, calls


def invoke(tools, number, arguments=None, principal='member', name='source_read'):
    return tools.invoke(ToolInvocation(str(number), name, principal, arguments or {}))


def test_conditional_retained_source_requires_owned_read_only_child_proof():
    from nullion.tools import retained_observation_result

    budget = ResearchBudget()
    budget.register_source(ToolSpec('browser_run_task', 'Read a dynamic public source', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, research_observation=lambda arguments, result: True))
    origin = {'parent_turn_id': 'browser-parent', 'observed_at': '2026-12-03T00:00:00Z',
              'original_invocation_id': 'native'}
    source = ToolResult('native', 'browser_run_task', 'completed', {}, response_requirements={
        '_retained_observation': origin,
        '_native_completed_reads': {'version': 1, 'invocation_id': 'native', 'parent_tool': 'browser_run_task',
                                    'tool_names': ['browser_extract_items'], 'read_only': True},
    })
    retained = retained_observation_result(source, invocation_id='history-copy')
    assert budget.source_completed(retained)
    read_proof = retained.response_requirements['_native_completed_reads']
    read_proof['invocation_id'] = 'different-copy'
    assert not budget.source_completed(retained)
    read_proof.update(invocation_id='history-copy', read_only=False)
    assert not budget.source_completed(retained)


@pytest.mark.parametrize("setting,expected", [(None, 60.0), ("invalid", 60.0), ("45", 45.0)])
def test_agent_model_attempt_timeout_default_and_override(monkeypatch, setting, expected):
    from nullion.agent_orchestrator import _agent_model_timeout_seconds

    if setting is None:
        monkeypatch.delenv("NULLION_AGENT_MODEL_TIMEOUT_SECONDS", raising=False)
    else:
        monkeypatch.setenv("NULLION_AGENT_MODEL_TIMEOUT_SECONDS", setting)
    assert _agent_model_timeout_seconds() == expected


def test_native_limits_cannot_be_reset_by_multiple_programs_or_scope_upgrades(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '3')
    tools, calls = registry()
    with research_context() as budget:
        assert invoke(tools, 1).status == 'completed'
        with research_context() as nested:
            assert nested is budget
            assert invoke(tools, 2).status == 'completed'
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=('source_read',), research_effort='exhaustive'))
        assert invoke(tools, 3).status == 'completed'
        denied = invoke(tools, 4)
        assert denied.output['executed'] is False and denied.output['next_phase'] == 'writing'
        assert denied.output['reason'] == 'research_budget_exhausted'
        assert budget.effort == 'standard' and len(calls) == 3
        assert invoke(tools, 5, name='local_write').status == 'completed'


def test_mixed_write_meters_only_source_invocations_and_keeps_ordinary_actions(monkeypatch):
    from nullion.research_budget import research_pause
    from nullion.tools import tool_execution_remaining_seconds

    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '15')
    tools, _ = registry()
    deadlines = []
    name = 'native_control'

    def handle(invocation):
        deadlines.append(tool_execution_remaining_seconds())
        status = invocation.arguments.get('capture_status')
        return ToolResult(invocation.invocation_id, name, 'completed', {'observation_status': status},
                          response_requirements={'_native_research_observation': True})

    spec = ToolSpec(name, 'External control', ToolRiskLevel.MEDIUM, ToolSideEffectClass.WRITE, True, 100,
        research_observation=lambda arguments, result: arguments.get('observe') is True and (
            result is None or result.output['observation_status'] == 'completed'))
    tools.register(spec, handle)
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=(name,),
            research_questions=('窓口の空き状況',)))
        unobserved = invoke(tools, 1, name=name)
        missed = invoke(tools, 2, {'observe': True, 'capture_status': 'failed'}, name=name)
        captured = invoke(tools, 3, {'observe': True, 'capture_status': 'completed'}, name=name)
        denied = invoke(tools, 4, {'observe': True}, name=name)
        assert denied.output['reason'] == 'research_budget_exhausted'
        assert invoke(tools, 5, name=name).status == 'completed'
        assert budget.native_calls == 2 and spec.requires_approval
        assert spec.side_effect_class is ToolSideEffectClass.WRITE
        assert all(99 < value <= 100 for value in deadlines)
        assert not unobserved.response_requirements and not missed.response_requirements

        row = {'description': '窓口の空き状況', 'kind': 'fact', 'required': True, 'status': 'pending'}
        assert research_pause(budget, outcomes={'fact': row}, results=[unobserved, missed], registry=tools) is None
        assert research_pause(budget, outcomes={'fact': row}, results=[captured], registry=tools)['reason'] == 'native_call_limit'
        options = {'tools': [{'name': name}], 'system': ''}
        prepare_model_request(options, budget)
        assert options['tools'] == [{'name': name}]


def test_independent_batch_is_counted_before_any_of_its_items_execute(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '3')
    tools, calls = registry(batch=True)
    with research_context() as budget:
        assert invoke(tools, 1, {'records':[1,2], 'independent':True}).status == 'completed'
        denied = invoke(tools, 2, {'records':[3,4], 'independent':True})
        assert denied.status == 'failed' and len(calls) == 1
        assert budget.native_calls == 2


@pytest.mark.parametrize('effort,limit', [('standard',2), ('extended',4), ('exhaustive',8)])
def test_effort_comes_from_validated_structured_scope(monkeypatch, effort, limit):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    tools, calls = registry()
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=('source_read',),
            research_effort=effort, research_questions=('必要な日付', 'Fuente oficial')))
        for n in range(limit): assert invoke(tools, n).status == 'completed'
        assert invoke(tools, 99).status == 'failed'
        assert len(calls) == limit and budget.questions == ('必要な日付', 'Fuente oficial')


def test_visibility_alone_does_not_activate_a_budget_or_scan_tools():
    class Registry:
        turn_tool_scope_decision = TurnToolScopeDecision(valid=True)
        def all_specs(self): raise AssertionError('Plain chat must not scan installed tools')
    with research_context():
        assert prepare_model({'tool_registry':Registry()}) is None
        options = {'system':'plain', 'tools':[], 'timeout':20}
        prepare_model_request(options)
        assert options == {'system':'plain', 'tools':[], 'timeout':20}


def test_fixed_workflow_scope_preserves_tools_permissions_and_accepts_structured_effort(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    tools, calls = registry()
    with research_context() as budget:
        scoped = ensure_research_scope(tools)
        assert ensure_research_scope(scoped) is scoped
        assert getattr(scoped, 'turn_tool_scope_decision', None) is None
        assert {item['name'] for item in scoped.list_tool_definitions()} == {
            'request_tool_scope', 'source_read', 'local_write'}
        assert scoped.get_spec('source_read') is tools.get_spec('source_read')
        assert scoped.get_spec('local_write').side_effect_class == ToolSideEffectClass.WRITE
        unchanged, _ = scoped.apply_scope_request(ToolInvocation('recover', 'request_tool_scope', 'member', {
            'capabilities':['web']}))
        assert unchanged.status == 'failed' and not budget.active
        result, scoped = scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'member', {
            'capabilities':['web'], 'tool_names':['source_read'], 'research_effort':'exhaustive',
            'research_questions':['必要な日付']}))
        assert result.status == 'completed' and budget.limits()['native_calls'] == 8
        assert getattr(scoped, 'turn_tool_scope_decision', None) is None
        assert budget.questions == ('必要な日付',)
        denied, _ = scoped.apply_scope_request(ToolInvocation('widen', 'request_tool_scope', 'member', {
            'capabilities':['web'], 'tool_names':['unavailable_source'], 'research_effort':'standard'}))
        assert denied.status == 'failed' and not calls
        with pytest.raises(KeyError):
            scoped.get_spec('unavailable_source')


@pytest.mark.parametrize(('effort', 'scope_delta', 'bookkeeping_only'), [
    ('standard', {}, True),
    ('extended', {}, False),
    ('standard', {'required_tool_names': ['source_read', 'local_write']}, False),
])
def test_fixed_scope_citation_update_keeps_prior_reads_only_without_scope_change(effort, scope_delta, bookkeeping_only):
    tools, _ = registry()
    scoped = ensure_research_scope(tools)
    _, scoped = scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'member', {
        'capabilities': ['web'], 'tool_names': ['source_read'], 'required_tool_names': ['source_read'],
        'research_effort': 'standard',
    }))
    update, next_scoped = scoped.apply_scope_request(ToolInvocation('update', 'request_tool_scope', 'member', {
        'capabilities': [], 'research_effort': effort,
        'outcome_updates': [{'id': 'fecha', 'status': 'pending'}], **scope_delta,
    }))

    assert update.status == 'completed'
    if bookkeeping_only:
        assert next_scoped is scoped and next_scoped.research_scope_decision.required_tool_names == ('source_read',)
        assert update.output['scope_changed'] is False and 'required_tool_names' not in update.output
    else:
        assert next_scoped is not scoped and next_scoped.research_scope_decision.research_effort == effort
        assert update.output['required_tool_names'] == scope_delta.get('required_tool_names', [])


@pytest.mark.parametrize('selected', ['local_write', 'source_read'])
def test_production_preserves_its_attempt_timeout_and_actual_research_elapsed(monkeypatch, selected):
    clock = [100.0]
    monkeypatch.setattr('nullion.research_budget.time.monotonic', lambda: clock[0])
    tools, _ = registry()
    with research_context() as budget:
        invoke(tools, 1)
        started = budget.started
        options = {'tools':[], 'system':'', 'timeout':120}
        prepare_model_request(options, production=True)
        assert options['timeout'] == 120
        def provider(**kwargs):
            clock[0] += 10
            return {'content':[{'type':'tool_use', 'name':selected, 'input':{}}]}
        call_model(provider, options, production=True)
        assert budget.started == started
        assert budget.usage()['research_elapsed_ms'] == 10_000


def test_model_attempts_transition_to_writing_with_a_reserved_timeout(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_MODEL_CALLS', '3')
    tools, _ = registry()
    with research_context() as budget:
        invoke(tools, 0)
        for _ in range(2): prepare_model_request({'tools':[], 'system':''})
        options = {'tools':[{'name':'source_read'}, {'name':'local_write'}], 'timeout':100, 'system':''}
        prepare_model_request(options)
        assert [t['name'] for t in options['tools']] == ['local_write']
        assert budget.writing() and budget.writing_calls == 1
        assert 0 < options['timeout'] <= 60
        assert 'unresolved' in options['system']
        assert invoke(tools, 2).status == 'failed'


def test_answer_reserve_retains_slower_model_latency_and_preserves_production_tools(monkeypatch):
    from nullion import research_budget

    clock = [100.]
    monkeypatch.setattr(research_budget, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '60')
    with research_context() as budget:
        budget.activate()
        assert budget.answer_seconds() == 30.
        budget.model_returned(24.)
        for _ in range(6):
            budget.model_returned(1.)
        budget.finish_research('native_call_limit')
        clock[0] += 20.

        def options():
            return {'tools': [{'name': 'local_write'}], 'system': '', 'timeout': 45.}

        working = options()
        attempt = prepare_model_request(working, protect_answer=True)
        assert attempt.phase == 'final_answer' and attempt.time_limit == 38.
        assert working['timeout'] == 38.
        clock[0] += 2.
        answer = options()
        assert prepare_model_request(answer, protect_answer=True).phase == 'final_answer'
        assert answer['tools'] == [] and answer['timeout'] == 36.
        assert 'Final answer pass.' in answer['system']
        artifact = options()
        attempt = prepare_model_request(artifact, protect_answer=True, production=True)
        assert attempt.phase == 'writing' and attempt.time_limit is None
        assert artifact['tools'] == [{'name': 'local_write'}] and artifact['timeout'] == 45.


def test_uncooperative_client_without_timeout_cannot_spend_answer_reserve(monkeypatch):
    from threading import Event

    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '4')
    release = Event()

    def provider(*, tools, system):
        release.wait(6.)

    with research_context() as budget:
        budget.activate()
        budget.finish_research('native_call_limit')
        budget.model_returned(.1)
        budget.writing_started -= .6
        working = {'tools': [], 'system': ''}
        attempt = prepare_model_request(working, protect_answer=True)
        assert attempt.phase == 'writing' and 'timeout' not in working
        try:
            with pytest.raises(TimeoutError):
                call_model(provider, working, time_limit=attempt.time_limit)
            answer = {'tools': [], 'system': ''}
            assert prepare_model_request(answer, protect_answer=True).phase == 'final_answer'
            assert budget.writing_remaining() > 2.
        finally:
            release.set()


def test_doctor_extension_retains_research_usage_and_renews_the_writing_attempt_window(monkeypatch):
    from nullion.research_budget import approved_research_usage, suspended_research_usage

    monkeypatch.setenv('NULLION_RESEARCH_WRITING_CALLS', '2')
    with research_context() as budget:
        budget.activate()
        budget.model_calls = 5
        budget.native_calls = 3
        budget.model_returned(24.)
        budget.finish_research('native_call_limit')
        budget.writing_calls = 2
        assert budget.exhausted_writer()
        approved = approved_research_usage(budget.usage(), budget.limits(), 2)

    with research_context() as resumed:
        resumed.restore(suspended_research_usage(approved))
        assert resumed.native_calls == 3 and resumed.model_calls == 5
        assert resumed.writing_calls == 0 and resumed.answer_seconds() == 36.
        resumed.finish_research('native_call_limit')
        answer = {'tools': [], 'system': '', 'timeout': 60.}
        attempt = prepare_model_request(answer, protect_answer=True)
        assert attempt.phase == 'final_answer' and 57 < answer['timeout'] <= 58
        assert resumed.writing_calls == 1


@pytest.mark.parametrize('replacement', ['connection', 'credential', 'endpoint'])
def test_late_mail_attachment_does_not_call_a_replaced_connection(monkeypatch, replacement):
    from nullion import tools

    old = SimpleNamespace(connection_id='original')
    current = SimpleNamespace(connection_id='replacement') if replacement == 'connection' else old
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *_: current)
    old_headers = {'Authorization': 'fixture-old'}
    current_headers = {'Authorization': 'fixture-new'} if replacement == 'credential' else old_headers
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *_: current_headers)
    old_base = 'https://connector.test/'
    current_base = 'https://replacement.test/' if replacement == 'endpoint' else old_base
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *_: (current_base,))
    monkeypatch.setattr(tools, '_connector_request_target', lambda *args, **kwargs: (current_base+'resource', None))
    requested = []
    monkeypatch.setattr(tools, '_build_web_fetch_opener', lambda: requested.append(True))
    invocation = ToolInvocation('attachment', 'email_attachment_read', 'member',
        {'message_id': 'fixture-message', 'attachment_id': 'fixture-file', 'provider_id': 'gmail'},
        research_followup_metadata={'connection_binding': tools._mail_connection_binding(
            tools._connector_connection_identity(old), old_headers, old_base+'resource', (old_base,))})
    result = tools._build_connector_email_attachment_read_handler()(invocation)
    assert result.status == 'failed' and result.output['reason'] == 'source_connection_changed'
    assert result.output['message_id'] == 'fixture-message'
    assert result.output['attachment_id'] == 'fixture-file'
    assert not requested


def test_request_snapshots_preserve_values_and_invalidate_after_write_and_between_requests():
    tools, calls = registry(cached=True)
    with research_context() as budget:
        original = invoke(tools, 1)
        repeated = invoke(tools, 2)
        assert repeated.output == original.output and repeated.output['date'] == '2031-04-08'
        assert repeated.response_requirements['_native_reused_observation']['origin_invocation_id'] == '1'
        assert budget.cache_hits == 1 and len(calls) == 1
        invoke(tools, 3, principal='another-member')
        assert len(calls) == 2
        invoke(tools, 4, name='local_write')
        invoke(tools, 5)
        assert len(calls) == 3
    with research_context(): invoke(tools, 6)
    assert len(calls) == 4


def test_read_cache_declared_context_and_read_navigation_invalidation():
    tools, calls = registry(cached=True)
    spec = tools.get_spec('source_read'); spec.read_cache_context_keys = ('document_version',)
    with research_context():
        for n, version in enumerate(['a','a','b']):
            tools.invoke(ToolInvocation(str(n),'source_read','member',{},flow_context={'document_version':version}))
        assert len(calls) == 2
        spec.invalidates_read_cache = True
        invoke(tools, 8); invoke(tools, 9)
        assert len(calls) == 4


def test_failed_read_is_not_cached():
    tools, calls = registry(cached=True)
    tools._handlers['source_read'] = lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'failed', {'reason':'source_unavailable'})
    with research_context() as budget:
        invoke(tools, 1); invoke(tools, 2)
        assert budget.native_calls == 2 and not budget.reads


def test_old_countdown_cannot_shorten_the_registered_tool_timeout(monkeypatch):
    from threading import Event

    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '1')
    release = Event()
    tools, _ = registry()
    tools.get_spec('source_read').timeout_seconds = .04

    def stalled(invocation):
        release.wait(1)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {})

    tools._handlers['source_read'] = stalled
    with research_context() as budget:
        budget.activate()
        budget.started -= 301
        try:
            result = invoke(tools, 1)
            assert result.output['reason'] == 'handler_timeout'
            assert result.output['timeout_seconds'] == .04
            assert not budget.writing()
        finally:
            release.set()


@pytest.mark.parametrize('production', [False, True])
def test_provider_attempt_timeout_preserves_remaining_research(production):
    import threading
    release = threading.Event()
    with research_context() as budget:
        budget.activate()
        try:
            started = time.monotonic()
            with pytest.raises(TimeoutError):
                call_model(lambda **kw: release.wait(1), {'timeout':.02}, production=production)
            assert time.monotonic()-started < .2 and not budget.writing()
            assert budget.reason is None
            assert call_model(lambda **kw: {'content':[]}, {'timeout':.02}, production=production) == {'content':[]}
        finally: release.set()


@pytest.mark.parametrize("ids, requested_count, authored, accepted", [
    ([1, 2], None, False, True),
    ([1, 2], 2, False, True),
    ([1, 2], 3, False, False),
    ([1, 2], 1, False, False),
    ([1, 2], 2, True, False),
    ([1, 1], 2, False, False),
    ([1, 99], 2, False, False),
    ([], None, False, False),
])
def test_optional_listing_selection_requires_a_complete_standalone_choice(ids, requested_count, authored, accepted):
    from nullion.agent_orchestrator import _ListingSelection, _selected_listing_rows

    selection = _ListingSelection((), (), 6, [(0, 'First title', 1), (1, 'Second title', 2)], {}, True)
    response = {'content': [{'type': 'tool_use', 'name': 'select_listing_rows',
                            'input': {'ids': ids, 'requested_count': requested_count}}]}
    if authored:
        response['content'].insert(0, {'type': 'text', 'text': 'Some other finding.'})
    assert (_selected_listing_rows(selection, response) is not None) is accepted


def test_explicit_model_deadline_applies_without_active_research():
    import threading

    release = threading.Event()
    try:
        with research_context():
            with pytest.raises(TimeoutError):
                call_model(lambda **kwargs: release.wait(1), {}, time_limit=.02)
    finally:
        release.set()


def test_model_attempt_keeps_its_timeout_after_the_former_deadline(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '1')
    with research_context() as budget:
        budget.activate()
        budget.started -= 301
        options = {'tools': [], 'timeout': .1}
        attempt = prepare_model_request(options)
        assert attempt.phase == 'research' and attempt.time_limit is None
        assert options['timeout'] == .1
        assert call_model(lambda **kw: {'content': []}, options) == {'content': []}
        assert budget.model_calls == 1 and not budget.writing()


def test_resume_restores_spent_work_without_counting_human_wait(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    tools, _ = registry()
    with research_context() as budget:
        invoke(tools, 1); invoke(tools, 2); usage = budget.usage()
    with research_context() as restored:
        prepare_model({'tool_registry':tools, 'work_usage':usage, 'research_resume':True})
        assert restored.native_calls == 2 and restored.writing()
        assert invoke(tools, 3).status == 'failed'
    with research_context() as fresh:
        prepare_model({'tool_registry':tools, 'work_usage':usage})
        assert fresh.native_calls == 0
        assert invoke(tools, 4).status == 'completed'


def test_scope_serialization_retains_effort_and_questions():
    from nullion.turn_context_policy import _tool_scope_decision_to_payload, _tool_scope_decision_from_payload
    decision = TurnToolScopeDecision(valid=True, research_effort='exhaustive', research_questions=('全件',))
    restored = _tool_scope_decision_from_payload(_tool_scope_decision_to_payload(decision))
    assert restored.research_effort == 'exhaustive' and restored.research_questions == ('全件',)


def test_code_mode_result_projection_is_exact_and_leaves_original_values_intact():
    from nullion.code_mode import project_program_value
    value = {'facts':[{'date':'2031-04-08','source':'https://source.test/a?opaque=123456789'}], 'a/b':{'~key':37}, 'unused':'x'*20000}
    projected = project_program_value(value, ['/facts', '/a~1b/~0key'])
    assert projected['/facts'] == value['facts'] and projected['/a~1b/~0key'] == 37
    assert 'unused' not in projected and len(value['unused']) == 20000
    with pytest.raises((ValueError, KeyError)): project_program_value(value, ['/facts/-1'])
    with pytest.raises(ValueError): project_program_value(value, ['/a~2b'])


def test_productive_artifact_steps_renew_only_composition(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '1')
    tools, calls = registry()
    with research_context() as budget:
        invoke(tools, 1)
        assert budget.writing()
        budget.writing_calls = 7
        before = budget.native_calls
        assert invoke(tools, 2, name='local_write').status == 'completed'
        assert budget.writing_calls == 0 and budget.writing()
        assert budget.native_calls == before
        assert invoke(tools, 3).status == 'failed' and len(calls) == 1


def test_native_artifact_wait_does_not_spend_composition_allowance():
    tools, _ = registry()
    def write(inv):
        budget = current_budget()
        assert budget.paused_at is not None
        before = budget.writing_remaining()
        time.sleep(.02)
        assert abs(budget.writing_remaining()-before) < .005
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {})
    tools._handlers['local_write'] = write
    with research_context() as budget:
        budget.activate(); budget.finish_research('test')
        invoke(tools, 1, name='local_write')
        assert budget.writing_remaining() > 59.9


def test_cancelled_model_call_returns_without_waiting_for_provider():
    import threading
    from concurrent.futures import CancelledError
    release = threading.Event()
    with research_context() as budget:
        budget.activate()
        try:
            started = time.monotonic()
            with pytest.raises(CancelledError):
                call_model(lambda **kw: release.wait(1), {'timeout':1}, cancellation_checker=lambda:True)
            assert time.monotonic()-started < .2
        finally: release.set()


def test_wait_notice_does_not_interrupt_an_active_model_call(monkeypatch):
    import threading
    from nullion import research_budget

    monkeypatch.setattr(research_budget, '_MODEL_SLOW_WAIT_NOTICE_SECONDS', 0)
    release = threading.Event()
    notices = []

    def publish_notice():
        notices.append('waiting')
        release.set()

    with research_context() as budget:
        budget.activate()
        assert call_model(lambda **kw: release.wait(2), {'timeout': 1}, on_slow_wait=publish_notice)
    assert notices == ['waiting']


@pytest.mark.asyncio
@pytest.mark.parametrize('stalled', [False, True])
async def test_delegated_model_research_keeps_its_individual_timeout(monkeypatch, stalled):
    import asyncio

    from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
    from nullion.langchain_adapters import _call_nullion_model

    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '1')
    monkeypatch.setenv('NULLION_LANGCHAIN_MODEL_RETRIES', '1')
    monkeypatch.setenv('NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS', '.1')
    visited = []

    async def create(**options):
        visited.append(options['system'])
        if stalled:
            await asyncio.Event().wait()
        return {'content': [{'type': 'text', 'text': '確認済み'}]}

    with research_context() as budget:
        budget.activate()
        budget.started -= 301
        attempt = _call_nullion_model(SimpleNamespace(create=create), messages=[HumanMessage(content='確認')],
            tools=(), default_max_tokens=None, message_types=(AIMessage, HumanMessage, SystemMessage, ToolMessage))
        if stalled:
            with pytest.raises(TimeoutError):
                await attempt
        else:
            assert (await attempt)['content'][0]['text'] == '確認済み'
        assert len(visited) == 1 and '"phase": "research"' in visited[0]
        assert budget.model_calls == 1 and not budget.writing()


@pytest.mark.asyncio
async def test_delegated_writer_limit_cannot_be_reported_as_success(monkeypatch):
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner
    from nullion.task_queue import TaskResult
    tools, _ = registry()
    runner = DeepAgentMiniAgentRunner()
    async def run(*args, **kwargs):
        budget = current_budget(); budget.activate(); budget.writer_forced_stop = True
        return TaskResult('task', 'success', output='The allowance was reached.')
    monkeypatch.setattr(runner, '_run', run)
    config = SimpleNamespace(task=SimpleNamespace(task_id='task', principal_id='member'))
    result = await runner.run(config, tool_registry=tools)
    assert result.status == 'failure'
    assert result.report_presentation['fulfillment_satisfied'] is False


def test_optional_repeated_read_leaves_call_slots_for_required_sources(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '3')
    tools, _ = registry()
    with research_context() as budget:
        budget.activate()
        budget.required_sources = {'source_read', 'message_detail', 'calendar_source'}
        result = invoke(tools, 1)
        assert result.status == 'completed'
        repeated = invoke(tools, 2)
        assert repeated.output['reason'] == 'research_reserved_for_required_sources'
        assert repeated.output['unattempted_required_source_tools'] == ['calendar_source', 'message_detail']


def test_resumed_budget_does_not_reserve_a_call_for_a_retained_completed_source():
    from nullion.research_budget import approved_research_usage

    tools, _ = registry()
    tools.register(ToolSpec('second_read', 'Read another source', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                            False, 5, capability_tags=('web',)), lambda invocation: None)
    decision = TurnToolScopeDecision(valid=True, research_questions=('料金',),
                                    required_tool_names=('source_read', 'second_read'))
    tools.turn_tool_scope_decision = decision
    with research_context() as first:
        first.configure(tools, decision)
        assert first.source_reservation('second_read') == ['source_read']
        receipt = invoke(tools, 1)
        usage = approved_research_usage(first.usage(), first.limits(), 2)
    with research_context() as resumed:
        resumed.restore(usage)
        resumed.restore_sources(tools, [receipt])
        assert resumed.source_reservation('second_read') == []
        assert resumed.questions == ('料金',)
        assert resumed.native_calls == 1


def test_standard_research_defaults_and_operator_overrides(monkeypatch):
    monkeypatch.delenv("NULLION_RESEARCH_TOOL_CALLS", raising=False)
    monkeypatch.delenv("NULLION_RESEARCH_MODEL_CALLS", raising=False)
    monkeypatch.delenv("NULLION_RESEARCH_SECONDS", raising=False)
    assert ResearchBudget().limits() == {"native_calls": 48, "model_calls": 16}
    assert ResearchBudget(effort="extended").limits() == {"native_calls": 96, "model_calls": 32}
    monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "12")
    monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", "7")
    assert ResearchBudget().limits() == {"native_calls": 12, "model_calls": 7}


@pytest.mark.parametrize("reason", ["model_call_limit", "native_call_limit"])
def test_budget_pause_requires_pending_facts_and_a_viable_source(reason):
    from nullion.research_budget import research_pause

    registry = ToolRegistry()
    name = "source_read"
    registry.register(ToolSpec(name, "Read", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",)), lambda invocation: None)
    budget = ResearchBudget()
    budget.activate()
    budget.source_names.add(name)
    budget.finish_research(reason)
    receipt = ToolResult("prior-read", name, "completed", {"value": 37})
    row = {"description": "Résultat du deuxième lot", "kind": "fact", "required": True, "status": "pending"}

    summary = research_pause(budget, outcomes={"fact": row}, results=[receipt], registry=registry)
    assert summary["reason"] == reason and summary["remaining"] == [row["description"]]
    assert research_pause(budget, outcomes={"fact": row}, results=[receipt],
        registry=registry, unavailable=[name]) is None
    for status in ("verified", "blocked"):
        assert research_pause(budget, outcomes={"fact": {**row, "status": status}},
            results=[receipt], registry=registry) is None


@pytest.mark.parametrize('legacy_deadline', [1, 2])
def test_resuming_legacy_deadline_reopens_research_and_keeps_call_counts(legacy_deadline):
    from nullion.research_budget import suspended_research_usage

    tools, _ = registry()
    usage = suspended_research_usage({
        'research_effort_scale': 2, 'research_elapsed_ms': 310_000,
        'research_followup_deadline': legacy_deadline, 'research_writing_phase': 1, 'research_writing_calls': 2,
        'research_native_calls': 5, 'research_model_calls': 7,
        'research_approved_native_calls': 192, 'research_approved_model_calls': 64,
        'research_approved_seconds': 300,
    })
    assert 'research_followup_deadline' not in usage and 'research_approved_seconds' not in usage
    with research_context() as budget:
        budget.restore(usage)
        assert not budget.writing() and budget.writing_calls == 0
        assert budget.limits() == {'native_calls': 192, 'model_calls': 64}
        assert invoke(tools, 6).status == 'completed'
        assert (budget.native_calls, budget.model_calls) == (6, 7)
        budget.finish_research('native_call_limit')
        prepare_model_request({'tools': []})
        usage.update(budget.usage())
    with research_context() as resumed:
        resumed.restore(usage)
        assert resumed.writing() and resumed.writing_calls == 1
        assert (resumed.native_calls, resumed.model_calls) == (6, 7)


def test_next_writing_attempt_uses_the_same_reserve_and_call_limit(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '60')
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_CALLS', '8')
    budget = ResearchBudget(writing_calls=2)
    assert budget.discretionary_writing_seconds(60, 45, next_attempt=True) == 28
    assert budget.discretionary_writing_seconds(21, 45, next_attempt=True) is None
    budget.writing_calls = 7
    assert budget.discretionary_writing_seconds(60, 45) == 28
    assert budget.discretionary_writing_seconds(60, 45, next_attempt=True) is None


def test_short_writing_attempt_goes_directly_to_answer(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '60')
    budget = ResearchBudget(model_latency_high_water=11.)
    budget.activate()
    budget.finish_research('model_call_limit')
    budget.writing_started -= 21.
    options = {'tools': [{'name': 'inspect_retained_evidence'}], 'system': '', 'timeout': 60.}
    attempt = prepare_model_request(options, budget, protect_answer=True)
    assert attempt.phase == 'final_answer'
    assert 36 < options['timeout'] <= 37
    assert options['tools'] == []
    action = {'tools': [{'name': 'local_action'}], 'system': '', 'timeout': 60.}
    attempt = prepare_model_request(action, budget, protect_answer=True, required_action=True)
    assert attempt.phase == 'writing' and 6 < action['timeout'] <= 7
    assert action['tools'] == [{'name': 'local_action'}]


def test_focused_research_charges_each_page_and_resumes_with_the_same_scope(monkeypatch):
    from nullion.research_budget import research_pause, suspended_research_usage
    from nullion.turn_context_policy import _research_scope_values

    monkeypatch.delenv('NULLION_RESEARCH_TOOL_CALLS', raising=False)
    monkeypatch.delenv('NULLION_RESEARCH_MODEL_CALLS', raising=False)
    tools, calls = registry(batch=True)
    values = _research_scope_values({'research_effort': 'focused', 'research_questions': ['独立した証拠']})
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=('source_read',), **values))
        assert budget.limits() == {'native_calls': 12, 'model_calls': 8}
        read = invoke(tools, 1, {'records': list(range(4)), 'independent': True})
        assert read.status == 'completed' and budget.native_calls == 4
        stopped = invoke(tools, 2, {'records': list(range(9)), 'independent': True})
        assert stopped.output['reason'] == 'research_budget_exhausted'
        assert len(calls) == 1 and budget.reason == 'focused_limit'
        assert research_pause(budget, outcomes={}, results=[read], registry=tools) is None
        options = {'tools': [{'name': 'source_read'}, {'name': 'request_tool_scope'}], 'timeout': 60}
        attempt = prepare_model_request(options, budget, protect_answer=True)
        assert attempt.phase == 'final_answer' and not options['tools']
        usage = suspended_research_usage(budget.usage())
    with research_context() as restored:
        prepare_model({'tool_registry': tools, 'work_usage': usage, 'research_resume': True})
        assert restored.effort == 'focused' and restored.native_calls == 4 and restored.writing()


@pytest.mark.parametrize('executed,recovered', [(False, True), (True, False)])
def test_focused_browser_control_recovery_keeps_allowance_and_spent_calls_on_resume(executed, recovered):
    from nullion.research_budget import after_tool, suspended_research_usage

    tools, _ = registry()
    decision = TurnToolScopeDecision(valid=True, research_effort='focused', requested_tool_names=('source_read',))
    spec = ToolSpec('browser_select_combobox', 'Choose control', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5)
    invocation = ToolInvocation('control', spec.name, 'member', {})
    failure = ToolResult('control', spec.name, 'failed', {
        'session_id': 'form', 'executed': executed, 'validation': {'code': 'combobox_not_found'},
    })
    with research_context() as budget:
        budget.configure(tools, decision)
        budget.model_calls = 3
        usage = budget.usage()
        after_tool(spec, invocation, failure)
        budget.configure(tools, decision)
        usage.update(budget.usage())
    restored = ResearchBudget()
    restored.restore(suspended_research_usage(usage))
    restored.configure(tools, decision)
    assert restored.effort == ('standard' if recovered else 'focused')
    assert restored.model_calls == 3 and restored.native_calls == 0


@pytest.mark.parametrize('available', [True, False])
def test_scope_widening_to_native_form_keeps_spent_focused_calls(available):
    tools, _ = registry()
    if available:
        for name in ('browser_navigate', 'browser_select_combobox'):
            tools.register(ToolSpec(name, 'Browser control', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                                    False, 5), lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {}))
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, research_effort='focused',
                                                       requested_tool_names=('source_read',)))
        budget.model_calls = 5
        budget.native_calls = 2
        budget.configure(tools, TurnToolScopeDecision(valid=True, research_effort='focused',
            required_tool_names=('browser_navigate',), requested_tool_names=('browser_snapshot',)))
        assert budget.effort == 'focused'
        budget.configure(tools, TurnToolScopeDecision(valid=True, research_effort='focused',
            required_tool_names=('browser_navigate',), requested_tool_names=('browser_select_combobox',)))
        assert budget.effort == ('standard' if available else 'focused')
        assert (budget.model_calls, budget.native_calls) == (5, 2)


@pytest.mark.parametrize('blocker', [None, 'unavailable_required_tool_names', 'source_resolution_required',
                                     'missing_connector_app_scope', 'token', 'signed_link', 'unverified_outcome'])
def test_native_listing_finalization_requires_public_links_and_no_pending_work(blocker):
    from types import SimpleNamespace

    from nullion.agent_orchestrator import _native_listing_reply
    from nullion.tools import ToolResult

    url = 'https://news.example.test/'
    destination = url + 'releases/v37'
    if blocker == 'token':
        destination += '?token=abcdefghijklmnopqrstuvwxyz0123456789'
    if blocker == 'signed_link':
        destination += '?X-Amz-Signature=0123456789abcdef'
    scope = {'capabilities': ['web'], 'required_tool_names': ['browser_read_pages']}
    if blocker in {'unavailable_required_tool_names', 'source_resolution_required', 'missing_connector_app_scope'}:
        scope[blocker] = ['calendar_read']
    state = {
        'user_message': url,
        'tool_results': [
            ToolResult('scope', 'request_tool_scope', 'completed', scope),
            ToolResult('page', 'browser_read_pages', 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'status': 'completed', 'read_kind': 'listing', 'requested_url': url, 'page_url': url,
                           'atomic_listing_capture': True}],
                'documents': [{'url': url, 'listing_snapshot': {'count': 1, 'requested_count': 1},
                               'links': [{'text': 'Versión 37', 'url': destination, 'heading_link': True}]}],
            }),
        ],
    }
    if blocker == 'unverified_outcome':
        state['workflow_checkpoint'] = SimpleNamespace(outcomes={
            'check': {'required': True, 'status': 'pending'}})
    listing = _native_listing_reply(state)
    assert (listing is None) is bool(blocker)
    if listing is not None:
        assert f'[Versión 37]({destination})' in listing[0]


@pytest.mark.parametrize(('request_text', 'runs'), [
    ('実際の掲載項目を表示してください。', True),
    ('https://source.test/', True),
    ('https://unrelated.test/', False),
    ('https://source.test/ https://unrelated.test/', False),
])
def test_early_listing_plan_stays_on_the_explicit_source(request_text, runs):
    from nullion.agent_orchestrator import _planned_native_listing
    from nullion.tools import ToolResult

    scope = ToolResult('scope', 'request_tool_scope', 'completed', {
        'capabilities': ['web'], 'required_tool_names': ['browser_read_pages'],
        'listing_snapshot': {'url': 'https://source.test/'},
    })
    call = _planned_native_listing({'user_message': request_text, 'tool_results': [scope]}, [scope], None)
    assert (call is not None) == runs


@pytest.mark.parametrize(('scheduled', 'html_slot', 'expected_html'), [
    (False, ('file', True), True),
    (True, None, True),
    (True, ('file', True), False),
    (True, ('embedded_html', False), False),
    (True, ('embedded_html', True), True),
])
def test_fixed_scope_media_receipt_respects_saved_html_slot(scheduled, html_slot, expected_html):
    from nullion.response_fulfillment_contract import artifact_media_required_extensions

    tools, _ = registry()
    flow = {'scheduled_task_run': scheduled}
    if html_slot is not None:
        role, required = html_slot
        flow['saved_scheduled_artifact_deliverables'] = [{'role': role, 'extension': '.html', 'required': required}]
    result, _ = ensure_research_scope(tools).apply_scope_request(ToolInvocation(
        'scope', 'request_tool_scope', 'member', {
            'capabilities': ['web'], 'tool_names': ['source_read'], 'research_effort': 'standard',
            'artifact_extensions': ['.html', '.pdf'], 'embedded_media_artifact_extensions': ['.html', '.pdf'],
        }, flow_context=flow))
    assert result.status == 'completed'
    media = artifact_media_required_extensions([result])
    assert ('.html' in media) is expected_html
    assert '.pdf' in media


def test_fixed_scope_allows_media_after_legacy_run_proposed_plain_html():
    tools, _ = registry()
    scope = ensure_research_scope(tools)
    arguments = {'capabilities': ['web'], 'tool_names': ['source_read'], 'research_effort': 'standard',
                 'artifact_extensions': ['.html']}
    _, scope = scope.apply_scope_request(ToolInvocation('initial', 'request_tool_scope', 'member', arguments))
    result, _ = scope.apply_scope_request(ToolInvocation(
        'revision', 'request_tool_scope', 'member',
        {**arguments, 'embedded_media_artifact_extensions': ['.html']},
        flow_context={'scheduled_task_run': True, 'scheduled_artifact_deliverables': [
            {'role': 'file', 'extension': '.html', 'required': True}]}))
    assert result.status == 'completed'
    assert result.output['embedded_media_artifact_extensions'] == ['.html']
