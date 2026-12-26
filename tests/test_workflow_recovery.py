"""Shared recovery consumes typed evidence, never user language or tool prose."""
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
from nullion.workflow_recovery import (
    WorkflowCheckpoint, WorkflowCheckpointStore, observe_state, persist_state,
    recovered_failure_ids,
)
from nullion.execution_outcome import build_execution_outcome, ExecutionStatus


def registry():
    value = ToolRegistry()
    for name in ('read', 'inspect', 'other'):
        value.register(ToolSpec(name, 'Read state', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 2), lambda invocation: None)
    return value


def failure(ident='f', *, status='failed'):
    return ToolResult(ident, 'read', status, {'reason': 'tool_precondition_unmet',
        'recovery': {'kind': 'repair_precondition', 'retry_tool_name': 'read',
            'required_tool_names': ['inspect']}}, 'Unavailable source')


def test_only_same_call_success_or_verified_outcome_closes_failure():
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    failed = failure()
    unrelated = ToolResult('other', 'other', 'completed', {})
    checkpoint.observe([failed, unrelated], {'f': {'arguments': {'id': 3}}}, registry())
    assert not failed.recovered_by and checkpoint.open_issues
    success = ToolResult('s', 'read', 'completed', {'value': 9})
    checkpoint.observe([failed, unrelated, success], {'s': {'arguments': {'id': 4}}}, registry())
    assert not failed.recovered_by
    checkpoint.finish([failed, success], verified=True)
    assert failed.recovered_by == ('s',)
    outcome = build_execution_outcome(tool_results=[failed, success], user_visible_message='9', delivery_status='sent')
    assert outcome.status == ExecutionStatus.SUCCEEDED and outcome.delivery_succeeded
    assert 'tool_recovered:read' in outcome.evidence


@settings(deadline=None)
@given(st.sampled_from(['東京', 'Հայ', 'запись']), st.booleans(),
       st.sampled_from(['exact', 'unknown', 'denied', 'reused', 'uncertain', 'stale', 'wrong_status',
                       'wrong_name', 'write', 'not_executed', 'ambiguous', 'missing_operation', 'other_failure',
                       'early', 'blocked', 'duplicate', 'cached', 'changed_input']))
def test_stopped_program_only_inherits_exact_native_resolution(label, resume, mode):
    from nullion.tool_repair_contract import latest_native_repair

    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    failed = failure(label, status='denied' if mode == 'denied' else 'failed')
    if mode == 'not_executed':
        failed.output['executed'] = False
    child = {'invocation_id': label, 'tool_name': 'other' if mode == 'wrong_name' else 'read',
             'reused': mode == 'reused', 'status': 'completed' if mode == 'wrong_status' else failed.status,
             'operation_kind': 'write' if mode in {'write', 'not_executed'} else 'read'}
    program = ToolResult('program', 'code_mode', 'failed', {
        'reason': 'code_mode_operation_stopped', 'stopped_native_operation_id': '?' if mode == 'unknown' else label,
        'operations': [] if mode == 'missing_operation' else [child, child] if mode == 'ambiguous' else [child],
        **({'uncertain_write': {'tool_name': 'other'}} if mode == 'uncertain' else {})})
    corrected = ToolResult('done', 'read', 'completed', {'value': label})
    rows = [failed, program]
    if mode == 'other_failure':
        rows.insert(0, failure('other'))
    if mode in {'exact', 'not_executed'}:
        assert latest_native_repair(rows)[0] is failed
    if mode == 'stale':
        failed.recovered_by = ('omitted',)
    elif mode != 'denied':
        failed.recovered_by = ('done',)
    if mode == 'early':
        rows.insert(0, corrected)
    else:
        rows.append(corrected)
    if mode == 'duplicate':
        rows.append(ToolResult('done', 'other', 'completed', {}))
    if mode == 'cached':
        corrected.response_requirements = {'_retained_observation': True}
    if mode == 'blocked':
        corrected.output['goal_status'] = 'blocked'
    metadata = {}
    if mode == 'changed_input':
        failed.recovered_by = ()
        rows.append(ToolResult('new', 'code_mode', 'completed', {}))
        metadata = {k: {'arguments': {'code': 'lookup(変数)'}} for k in ('program', 'new')}
    checkpoint.observe(rows, metadata, registry())
    if resume:
        checkpoint = WorkflowCheckpoint.restore(checkpoint.to_dict(), workflow_id='w', conversation_id='c', goal_digest='g')
        failed.recovered_by = program.recovered_by = ()
        checkpoint.observe(rows, {}, registry())
    expected = ('done',) if mode in {'exact', 'not_executed', 'other_failure'} else ()
    assert program.recovered_by == expected
    assert ('program' in checkpoint.open_issues) == (not expected)
    if mode == 'other_failure':
        assert 'other' in checkpoint.open_issues and not rows[0].recovered_by


@settings(deadline=None)
@given(st.integers(0, 55), st.booleans(), st.sampled_from(['selected', 'missing', 'unverified', 'other',
                                                         'reused', 'early', 'blocked', 'uncertain']))
def test_only_selected_later_read_can_supersede_rejected_arguments(noise, reverse, mode):
    failed = ToolResult('f', 'read', 'failed', {'reason': 'invalid_tool_arguments', 'executed': False,
        'recovery': {'kind': 'correct_arguments', 'retry_tool_name': 'read', 'argument_constraints': {'required': ['id']}}})
    if mode == 'uncertain':
        failed.output['uncertain_write'] = {'tool_name': 'read'}
    corrected = ToolResult('ok', 'read', 'completed', {'value': '資料', 'terminal_user_action_required': mode == 'blocked'},
                           response_requirements={'_native_reused_observation': mode == 'reused'})
    sibling = ToolResult('s', 'other', 'completed', {'value': '資料'})
    extras = [ToolResult(f'n{i}', 'read' if i % 2 else 'other', 'completed', {'value': '資料'}) for i in range(noise)]
    if reverse:
        extras.reverse()
    rows = [corrected, failed, sibling] if mode == 'early' else [failed, sibling, corrected]
    rows += extras
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    checkpoint.observe(rows, {}, registry())
    selected = 's' if mode == 'other' else 'gone' if mode == 'missing' else 'ok'
    checkpoint.outcomes = {'x': {'kind': 'fact', 'required': True, 'status': 'verified',
                                  'evidence': [{'invocation_id': selected}]}}
    checkpoint.finish(rows, verified=mode != 'unverified')
    assert failed.recovered_by == (('ok',) if mode == 'selected' else ())


@settings(deadline=None, max_examples=50)
@example("calendar_id", "same", True, False, None)
@example("forecast_days", "same", False, True, "")
@example("provider_id", "changed", False, True, " ")
@given(st.sampled_from(["calendar_id", "forecast_days", "provider_id", "connection", "対象"]),
       st.sampled_from(["same", "changed", "unselected", "missing", "ambiguous", "no_proof", "stale"]),
       st.booleans(), st.booleans(), st.sampled_from([None, "", " "]))
def test_correcting_missing_arguments_retains_the_original_target(field, mode, resume, reverse, blank):
    from nullion.tools import ToolInvocation

    tools = registry()
    spec = tools.get_spec("read")
    spec.input_schema = {"type": "object", "required": [field, "開始", "終了"]}
    original = {field: 3 if field == "forecast_days" else "甲"}
    if blank is not None:
        original["開始"] = blank
    first = tools._preflight_schema_result(spec, ToolInvocation("bad", "read", "owner", original))
    assert set(first.output["missing_required"]) == {"開始", "終了"}
    operation = {"status": "failed", "operation_kind": "read", "tool_name": "read",
                 "invocation_id": "bad", "reused": False}
    program = ToolResult("program", "code_mode", "failed", {"reason": "code_mode_operation_stopped",
        "stopped_native_operation_id": "bad", "operations": [operation]})
    cp = WorkflowCheckpoint("w", "c", "g")
    rows = [first, program]
    corrected = {**original, "開始": "12:30", "終了": "16:30"}
    if mode == "changed":
        corrected[field] = "乙"
    if mode == "missing":
        corrected.pop("終了")
    metadata = {"bad": {"arguments": original}, "ok": {"arguments": corrected},
                "other": {"arguments": {**corrected, field: "丙"} if mode != "ambiguous" else corrected}}
    ok = ToolResult("ok", "read", "completed", {"value": "同"})
    other = ToolResult("other", "read", "completed", {"value": "同"})
    if mode == "stale":
        rows.insert(0, ok)
    cp.observe(rows, metadata, tools)
    if resume:
        cp = WorkflowCheckpoint.restore(cp.to_dict(), workflow_id="w", conversation_id="c", goal_digest="g")
    rows.extend([other] if mode == "stale" else [other, ok] if reverse else [ok, other])
    cp.observe(rows, metadata, tools)
    selected = ["other"] if mode == "unselected" else ["ok", "other"] if mode == "ambiguous" else ["ok"]
    cp.outcomes = {"x": {"kind": "fact", "required": True, "status": "verified",
                         "evidence": [{"invocation_id": key} for key in selected]}}
    cp.finish(rows, verified=mode != "no_proof")
    assert first.recovered_by == program.recovered_by == (("ok",) if mode == "same" else ())


@given(st.booleans(), st.sampled_from(['id', 'connection', 'path']), st.booleans(), st.booleans())
def test_argument_correction_does_not_close_another_read(reverse, field, verified, precondition):
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')

    def reject(key):
        if precondition:
            return failure(key)
        return ToolResult(key, 'read', 'failed', {'reason': 'invalid_tool_arguments', 'executed': False,
            'recovery': {'kind': 'correct_arguments', 'retry_tool_name': 'read', 'argument_constraints': {'required': ['key']}}})
    first, second = reject('甲'), reject('乙')
    rows = [second, first] if reverse else [first, second]
    rows.append(ToolResult('ok', 'read', 'completed', {'value': '同'}))
    checkpoint.observe(rows, {key: {'arguments': {field: value}}
                              for key, value in [('甲', 'α'), ('乙', 'β'), ('ok', 'β')]}, registry())
    checkpoint.finish(rows, verified=verified)
    assert first.recovered_by == () and second.recovered_by == ('ok',)
    assert set(checkpoint.open_issues) == {'甲'}


@settings(deadline=None)
@given(st.sampled_from(['session_id', 'follow_link_text', 'selector', 'research_query', 'url', 'same']),
       st.sampled_from(['資料', 'Mañana', 'דו"ח']), st.booleans())
def test_rejected_batch_keeps_page_context_and_target_constraints(field, label, reverse):
    from nullion.plugins.browser_plugin import register_browser_tools

    tools = ToolRegistry()
    register_browser_tools(tools)
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    name = 'browser_read_pages'
    failed = ToolResult('a', name, 'failed', {'reason': 'invalid_tool_arguments', 'executed': False,
        'recovery': {'kind': 'correct_arguments', 'retry_tool_name': name, 'argument_constraints': {'type': 'object'}}})
    fixed = ToolResult('b', name, 'completed', {'documents': [{'id': 'record'}]})
    page = {'url': 'https://example.test/', 'follow_link_text': label, 'selector': '#a', 'research_query': label}
    corrected = {**page, 'read_kind': 'text'}
    if field not in {'same', 'session_id'}:
        corrected[field] += '2'
    other = {'url': page['url'], 'follow_link_text': label + '3', 'read_kind': 'text'}
    original = [{**page, 'read_kind': 'invalid'}, other, other]
    replacement = [other, corrected] if reverse else [corrected, other]
    args = {'a': {'arguments': {'pages': original, 'independent_pages': True, 'session_id': '1'}},
            'b': {'arguments': {'pages': replacement, 'independent_pages': True,
                                'session_id': '2' if field == 'session_id' else '1'}}}
    checkpoint.observe([failed, fixed], args, tools)
    checkpoint.finish([failed, fixed], verified=True)
    assert failed.recovered_by == (('b',) if field == 'same' else ())


@given(st.integers(1, 4), st.booleans())
def test_missing_repair_identity_never_combines_ambiguous_failures(count, reverse):
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    rejected = [failure(f'失敗{i}') for i in range(count)]
    success = ToolResult('ok', 'read', 'completed', {'value': '値'})
    rows = [*(reversed(rejected) if reverse else rejected), success]
    checkpoint.observe(rows, {}, registry())
    checkpoint.outcomes = {'x': {'kind': 'fact', 'required': True, 'status': 'verified',
                                  'evidence': [{'invocation_id': 'ok'}]}}
    checkpoint.finish(rows, verified=True)
    assert all(row.recovered_by == (('ok',) if count == 1 else ()) for row in rejected)


def test_identical_retry_resolves_without_another_reviewer():
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    failed, success = failure(), ToolResult('s', 'read', 'completed', {'value': 9})
    checkpoint.observe([failed, success], {key: {'arguments': {'id': 3}} for key in ('f', 's')}, registry())
    assert recovered_failure_ids([failed, success]) == {'f'}
    assert not checkpoint.open_issues


def test_approved_invocation_transition_reconciles_persisted_denial():
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    denied = failure(status='denied')
    checkpoint.observe([denied], {'f': {'arguments': {'id': 3}}}, registry())
    completed = ToolResult('f', 'read', 'completed', {'value': 9})
    checkpoint.observe([completed], {'f': {'arguments': {'id': 3}}}, registry())
    assert checkpoint.observations['f']['status'] == 'completed'
    assert not checkpoint.open_issues


def test_verified_outcome_does_not_erase_denial_or_missing_delivery():
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    denied = failure(status='denied')
    denied.output.update(reason='source_consent_required', terminal_user_action_required=True)
    success = ToolResult('s', 'other', 'completed', {})
    checkpoint.observe([denied, success], {}, registry())
    checkpoint.finish([denied, success], verified=True)
    assert not denied.recovered_by and checkpoint.open_issues
    assert build_execution_outcome(tool_results=[denied, success], user_visible_message='Some data').status != ExecutionStatus.SUCCEEDED
    assert not build_execution_outcome(tool_results=[success]).delivery_succeeded


def test_receipts_require_runtime_top_level_and_present_success():
    failed = failure()
    failed.output['recovered_by'] = ['s']
    success = ToolResult('s', 'read', 'completed', {})
    assert not recovered_failure_ids([failed, success])
    failed.recovered_by = ('missing',)
    assert not recovered_failure_ids([failed, success])


def test_budget_no_progress_and_identity_survive_restore(tmp_path):
    reg = registry()
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    checkpoint.observe([failure()], {}, reg)
    assert checkpoint.recovery_context(reg)
    assert checkpoint.recovery_context(reg) is None
    store = WorkflowCheckpointStore(tmp_path / 'runtime.db')
    store.save(checkpoint)
    saved = store.load('w', 'c', 'g')
    resumed = WorkflowCheckpoint.restore(saved, workflow_id='w', conversation_id='c', goal_digest='g')
    resumed.observe([failure('f2')], {}, reg)
    assert resumed.recovery_context(reg)
    resumed.observe([failure('f3')], {}, reg)
    assert resumed.recovery_context(reg) is None
    store.save(resumed)
    store.save(checkpoint)  # stale writer cannot replenish the budget
    assert store.load('w', 'c', 'g')['recovery_rounds'] == 2
    assert store.load('w', 'another-chat', 'g') is None
    assert not WorkflowCheckpoint.restore(saved, workflow_id='w', conversation_id='another-chat', goal_digest='g').observations
    assert not WorkflowCheckpoint.restore({**saved, 'issues': []}, workflow_id='w', conversation_id='c', goal_digest='g').observations


def test_plain_turn_has_no_checkpoint_io_and_lock_does_not_restart_actions(tmp_path, monkeypatch):
    state = {'principal_id': 'p', 'conversation_id': 'c', 'user_message': 'こんにちは',
        'cleanup_scope': 'w', 'tool_results': [], 'tool_registry': registry(),
        'runtime_store': SimpleNamespace(_memory_checkpoint_path=tmp_path / 'runtime.db')}
    assert observe_state(state) is None
    persist_state(state)
    assert not (tmp_path / 'runtime.db').exists()
    state['tool_results'] = [failure()]
    assert observe_state(state) is not None
    import nullion.workflow_recovery as module
    import sqlite3
    monkeypatch.setattr(module, '_checkpoint_store', lambda path: (_ for _ in ()).throw(sqlite3.OperationalError('database is locked')))
    persist_state(state)
    assert state['workflow_checkpoint'].open_issues


def test_replay_rejects_new_write_tools_and_invalid_arguments():
    from nullion.observation_replay import validated_observation_setup
    reg = registry()
    reg.get_spec('read').observation_setup_tools = ('inspect',)
    reg.get_spec('inspect').input_schema = {'type': 'object', 'required': ['url']}
    output = {'observation_setup': [{'tool_name': 'inspect', 'arguments': {'url': 'https://example.org'}}]}
    assert validated_observation_setup(reg, 'read', output) == output['observation_setup']
    reg.get_spec('inspect').side_effect_class = ToolSideEffectClass.WRITE
    with pytest.raises(ValueError): validated_observation_setup(reg, 'read', output)
    reg.get_spec('inspect').side_effect_class = ToolSideEffectClass.READ
    output['observation_setup'][0]['arguments'] = {}
    with pytest.raises(ValueError): validated_observation_setup(reg, 'read', output)


def test_inline_read_preconditions_are_not_replayed_before_the_source_can_repair_them(tmp_path):
    from nullion.observation_replay import replay_observation_setup
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolInvocation
    reg=registry();spec=reg.get_spec('read')
    spec.observation_setup_tools=('inspect',)
    spec.observation_inline_setup_tools=('inspect',)
    runtime=bootstrap_persistent_runtime(tmp_path/'inline.db')
    result=replay_observation_setup(reg,ToolInvocation('read','read','p',{}),
        [{'tool_name':'inspect','arguments':{}}],runtime.store)
    assert result is None
    reg.get_spec('inspect').side_effect_class=ToolSideEffectClass.WRITE
    denied=replay_observation_setup(reg,ToolInvocation('read','read','p',{}),
        [{'tool_name':'inspect','arguments':{}}],runtime.store)
    assert denied.status=='failed' and denied.output['reason']=='observation_setup_contract'


def test_approval_receipt_serialization_keeps_budget_and_terminal_failures():
    from nullion.agent_turn.state import _serialize_pending_tool_calls
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    checkpoint.observe([failure()], {}, registry())
    checkpoint.recovery_context(registry())
    rows = _serialize_pending_tool_calls([failure()], workflow_checkpoint=checkpoint.to_dict())
    assert rows[0]['status'] == 'failed'
    restored = WorkflowCheckpoint.restore(rows[0]['workflow_checkpoint'], workflow_id='w', conversation_id='c', goal_digest='g')
    assert restored.recovery_rounds == 1 and restored.recovery_context(registry()) is None


def test_unregistered_source_payload_cannot_add_replay_actions():
    from nullion.observation_replay import validated_observation_setup
    reg = registry()
    assert validated_observation_setup(reg, 'read', {
        'observation_setup': [{'tool_name': 'send_email', 'arguments': {}}]}) == []


def test_cancelled_observation_repair_does_not_inspect_or_call_model():
    from nullion.observation_recovery import repair_observation
    from nullion.tools import ToolInvocation
    class Provider:
        calls = 0
        def create(self, **kw):
            self.calls += 1
            raise AssertionError('Cancelled work reached the provider')
    provider = Provider()
    failed = failure()
    result, proposal = repair_observation(registry(), ToolInvocation('f', 'read', 'p', {}), failed,
        runtime_store=None, model_client=provider, condition={}, cancellation_checker=lambda: True)
    assert result is failed and proposal is None and provider.calls == 0


def test_oversized_repair_evidence_never_enters_model_context():
    from nullion.observation_recovery import repair_observation
    from nullion.tools import ToolInvocation
    reg = registry()
    spec = reg.get_spec('read')
    spec.observation_repair_parameters = ('selector',)
    spec.input_schema = {'type': 'object', 'properties': {'selector': {'type': 'string'}}}
    from nullion.runtime_store import RuntimeStore
    inspections = []
    def inspect(inv):
        inspections.append(inv)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'scope': 'current'})
    reg.unregister('inspect')
    reg.register(ToolSpec('inspect', 'Read source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2), inspect)
    failed = failure()
    failed.output['unbounded_evidence'] = 'x' * 25000
    class Provider:
        calls = 0
        def create(self, **kw):
            self.calls += 1
            raise AssertionError('Oversized evidence reached the provider')
    provider = Provider()
    result, proposal = repair_observation(reg, ToolInvocation('f', 'read', 'p', {'selector': '#old'}), failed,
        runtime_store=RuntimeStore(), model_client=provider, condition={})
    assert result is failed and proposal is None
    assert len(inspections) == 1 and provider.calls == 0


def test_context_bound_alias_does_not_repeat_an_already_completed_prerequisite():
    from nullion.observation_replay import replay_observation_setup
    from nullion.tools import ToolInvocation
    reg = registry()
    reg.get_spec('read').observation_setup_tools = ('inspect',)
    reg.get_spec('inspect').context_argument_bindings = (('handle', 'worker_handle'),)
    setup = [{'tool_name': 'inspect', 'arguments': {'url': 'https://example.org'}}]
    completed = [{'tool_name': 'inspect', 'arguments': {'url': 'https://example.org', 'handle': 'creator'},
                  'flow_context': {'worker_handle': 'worker'}}]
    # The handler returns no result and would fail if accidentally invoked.
    result = replay_observation_setup(reg, ToolInvocation('r', 'read', 'p', {}, flow_context={'worker_handle': 'worker'}),
        setup, None, completed_steps=completed)
    assert result is None


def test_completed_prerequisite_on_another_target_is_replayed():
    from nullion.observation_replay import replay_observation_setup
    from nullion.tools import ToolInvocation
    from nullion.runtime_store import RuntimeStore
    reg = registry()
    reg.get_spec('read').observation_setup_tools = ('inspect',)
    reg.unregister('inspect')
    calls = []
    def inspect(inv):
        calls.append(inv.flow_context['browser_session_id'])
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {})
    reg.register(ToolSpec('inspect', 'Read state', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
                         context_argument_bindings=(('handle', 'browser_session_id'),)), inspect)
    setup = [{'tool_name': 'inspect', 'arguments': {'url': 'https://example.org'}}]
    completed = [{**setup[0], 'flow_context': {'browser_session_id': 'page-a'}}]
    invocation = ToolInvocation('r', 'read', 'p', {}, flow_context={'browser_session_id': 'page-b'})
    store = RuntimeStore()
    assert replay_observation_setup(reg, invocation, setup, store, completed_steps=completed) is None
    assert calls == ['page-b']
    assert replay_observation_setup(reg, invocation, setup, store, completed_steps=completed) is None
    assert calls == ['page-b'], 'The same target must reuse its verified setup within one check'


def test_source_session_keys_group_equivalent_recipes_and_preserve_source_arguments():
    from nullion.observation_replay import observation_source_session_key
    reg = registry()
    reg.get_spec('inspect').context_argument_bindings = (('handle', 'worker_handle'),)
    setup = [{'tool_name': 'inspect', 'arguments': {'source': '資料α'}}]
    explicit = {'tool_name': 'inspect', 'arguments': {'source': '資料α', 'handle': 'creator'}}
    probe = [explicit, {'tool_name': 'read', 'arguments': {'field': 'one'}},
             {'tool_name': 'read', 'arguments': {'field': 'two'}},
             {'tool_name': 'read', 'arguments': {'field': 'three'}}]
    contexts = [{}, {'observation_setup': setup}, {'observation_setup': setup},
                {'observation_setup': [{'tool_name': 'inspect', 'arguments': {'source': '資料β'}}]}]
    keys = [observation_source_session_key(reg, probe, contexts, i) for i in range(len(probe))]
    assert keys[0] == keys[1] == keys[2] and keys[3] != keys[0]
    assert observation_source_session_key(reg, probe, [{}] * 4, 1) is None


def test_normalization_preserves_runtime_recovery_receipts():
    from nullion.tools import normalize_tool_result
    failed = failure()
    failed.recovered_by = ('s',)
    normalized = normalize_tool_result(failed)
    assert normalized.recovered_by == ('s',)
    assert recovered_failure_ids([normalized, ToolResult('s', 'read', 'completed', {})]) == {'f'}


def test_browser_handoff_keeps_completed_native_read_from_this_request():
    from nullion.source_observation_contract import retained_browser_handoff_documents

    def read(identity, tool, url, text):
        return ToolResult(identity, tool, "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"page_url": url, "status": "completed"}],
            "documents": [{"url": url, "text": text}],
        })

    url = "https://fixture.example/overview"
    results = [
        read("old-turn", "browser_read_pages", url, "An old cart subtotal."),
        read("preflight", "browser_run_task", url, "Yesterday's order section and this cart subtotal."),
        ToolResult("handoff", "browser_run_task", "completed", {"report_status": "blocked"}),
    ]
    documents = retained_browser_handoff_documents(results, 2, request_invocation_ids={"preflight", "handoff"})
    assert documents == {"1.0": {"url": url, "host": "fixture.example",
        "text": "Yesterday's order section and this cart subtotal."}}


@pytest.mark.parametrize("scheduled_producer", [False, True])
def test_only_dispatch_owner_tracks_schedule_and_delivery_receipts(scheduled_producer):
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {})
    metadata = {scope.invocation_id: {'arguments': {'required_outcomes': [
        {'id': 'report', 'kind': 'artifact', 'description': 'レポート'},
        {'id': 'delivery', 'kind': 'scheduled_delivery', 'description': '配信'},
        {'id': 'paused', 'kind': 'schedule_disabled', 'description': '無効のまま'},
    ]}}}
    workflow = WorkflowCheckpoint('workflow', 'chat', 'goal')
    workflow.observe([scope], metadata, registry())
    assert set(workflow.outcomes) == {'report', 'delivery', 'paused'}

    # Include the restored state that was persisted before the ownership fix.
    revision = workflow.revision
    workflow.observe([scope], metadata, registry(), scheduled_producer=scheduled_producer)
    if scheduled_producer:
        assert set(workflow.outcomes) == {'report'}
        assert workflow.revision > revision
    else:
        assert set(workflow.outcomes) == {'report', 'delivery', 'paused'}


@pytest.mark.parametrize("case", ["standalone", "missing_slot", "same_file", "other_file", "second_output", "rejected_scope", "reworded_scope"])
def test_revision_aliases_keep_one_saved_report_outcome(tmp_path, case):
    tools = registry()
    tools.register(ToolSpec('file_write', 'Write report', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, produced_artifact_extensions=('.html',)), lambda _: None)
    report = tmp_path / 'report.html'
    report.write_text('<html><body>記録 47</body></html>')
    original = ToolResult('scope-1', 'request_tool_scope', 'completed', {})
    revised = ToolResult('scope-2', 'request_tool_scope', 'completed', {
        'artifact_deliverables': [{'role': 'file', 'extension': '.html', 'required': True}],
    } if case != 'missing_slot' else {})
    selected = ToolResult('scope-3', 'request_tool_scope', 'completed', {})
    produced = ToolResult('write', 'file_write', 'completed', {
        'artifact_path': str(report), 'artifact_paths': [str(report)],
    })
    metadata = {
        original.invocation_id: {'arguments': {'required_outcomes': [
            {'id': 'report', 'kind': 'artifact', 'description': 'レポート'},
            {'id': 'count', 'kind': 'fact', 'description': '件数'}]}},
        revised.invocation_id: {'arguments': {'required_outcomes': [
            {'id': 'revision', 'kind': 'artifact', 'description': '更新後のレポート'}]}},
        selected.invocation_id: {'arguments': {'outcome_updates': [{
            'id': 'revision', 'status': 'verified', 'evidence': [
                {'invocation_id': produced.invocation_id, 'json_pointer': '/artifact_path', 'value': str(report)}]}]}},
    }
    receipts = [original, produced, revised]
    if case in {'other_file', 'second_output'}:
        other = tmp_path / 'independent.html'
        other.write_text('<html><body>その他</body></html>')
        written = ToolResult('other', 'file_write', 'completed', {
            'artifact_path': str(other), 'artifact_paths': [str(other)]})
        if case == 'second_output':
            bound = ToolResult('bound', 'request_tool_scope', 'completed', {})
            metadata[bound.invocation_id] = {'arguments': {'outcome_updates': [{
                'id': 'report', 'status': 'verified', 'evidence': [{'invocation_id': produced.invocation_id,
                    'json_pointer': '/artifact_path', 'value': str(report)}]}]}}
            receipts = [original, produced, bound, written, revised]
        else:
            receipts.append(written)
        metadata[selected.invocation_id]['arguments']['outcome_updates'][0]['evidence'][0].update(
            invocation_id='other', value=str(other))
    if case in {'rejected_scope', 'reworded_scope'}:
        # A paraphrase preserves the original pending fact. Only a change
        # to the contract (here, weakening a requirement) invalidates scope.
        metadata[revised.invocation_id]['arguments']['required_outcomes'].append(
            {'id': 'count', 'kind': 'fact', 'description': '異なる件数', 'required': case != 'rejected_scope'})
    checkpoint = WorkflowCheckpoint('workflow', 'chat', 'goal')
    checkpoint.observe([*receipts, selected], metadata, tools,
                       single_report_role=None if case == 'standalone' else 'file')
    if case in {'same_file', 'other_file', 'rejected_scope', 'reworded_scope'}:
        assert checkpoint.outcomes['count']['description'] == '件数'
        assert checkpoint.outcomes['count']['required']
        assert set(checkpoint.outcomes) == {'report', 'count'}
        if case != 'rejected_scope':
            assert revised.output['report_outcome_aliases'] == {'revision': 'report'}
        else:
            assert not revised.output.get('report_outcome_aliases')
        if case in {'same_file', 'reworded_scope'}:
            assert checkpoint.outcomes['report']['status'] == 'verified'
            assert not selected.output.get('outcome_validation_errors')
        else:
            assert checkpoint.outcomes['report']['status'] == 'pending'
            assert selected.output.get('outcome_validation_errors')
    else:
        assert set(checkpoint.outcomes) == {'report', 'revision', 'count'}
        assert checkpoint.outcomes['revision']['status'] == 'verified'
        if case == 'second_output':
            assert checkpoint.outcomes['report']['status'] == 'verified'
            assert not revised.output.get('report_outcome_aliases')
        assert not selected.output.get('outcome_validation_errors')


@given(st.sampled_from(["read", "browser_select_combobox", "browser_type_id"]),
       st.sampled_from(["open", "terminal", "uncertain", "invalid", "denied"]), st.booleans(), st.booleans())
def test_inspection_is_a_recovery_opportunity_not_replay(tool, mode, wrapped, later):
    from nullion.research_presentation import research_read_limits

    old = ToolResult("old", "browser_read_pages", "failed", {"pages": [{"status": "failed", "status_code": 404}]})
    output = {"session_id": "s", "executed": True, "terminal_user_action_required": mode == "terminal", "uncertain_write": mode == "uncertain",
              "recovery": {"kind": "inspect_current_state", "tool_names": ["inspect"] if mode != "invalid" else None}}
    current = ToolResult("現", tool, "denied" if mode == "denied" else "failed", output)
    rows = [old, current]
    if wrapped:
        rows.append(ToolResult("p", "code_mode", "failed", {"reason": "code_mode_operation_stopped",
            "stopped_native_operation_id": "現", "operations": [
                {"invocation_id": "現", "tool_name": tool, "status": current.status, "reused": False}]}))
    if later:
        rows.append(ToolResult("next", "other", "completed", {}))
    cp = WorkflowCheckpoint("w", "c", "g")
    cp.observe(rows, {}, registry())
    saved = WorkflowCheckpoint.restore(cp.to_dict(), workflow_id="w", conversation_id="c", goal_digest="g")
    issue = saved.open_issues["現"]
    assert issue["recovery_tools"] == (["inspect"] if mode == "open" else [])
    assert "old" in saved.open_issues
    assert ("current value" in research_read_limits(saved, rows)) == (mode == "open" and tool != "read")
    if mode == "open":
        if tool != "read":
            for session, moved in (("s", False), ("s", True), ("another", False), (None, False)):
                after = [*rows, ToolResult("snap", "browser_snapshot", "completed",
                                           {"session_id": session, "navigated": moved})]
                assert ("current value" in research_read_limits(saved, after)) == (session == "s" and not moved)
        action_only = SimpleNamespace(list_specs=lambda: [SimpleNamespace(name=tool)])
        assert not saved.recovery_context(action_only)
        assert saved.recovery_rounds == 0
        assert "現" in saved.recovery_context(registry())["open_issues"]
