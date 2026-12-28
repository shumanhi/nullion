"""Independent lookups wait together; actions never do. Real runner, SQLite and sandbox."""
import json
import os
import threading
import time
from dataclasses import replace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')
WAIT = 0.4


class Tools:
    """Record what overlaps at the real handler boundary."""

    def __init__(self, paused_until_approved=()):
        from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
        self.lock, self.active, self.log, self.overlaps = threading.Lock(), [], [], []
        self.waiting = set(paused_until_approved)
        self.failing = set()
        self.registry = ToolRegistry()

        def handler(invocation):
            key = (invocation.tool_name, invocation.arguments.get('q'))
            with self.lock:
                self.active.append(key)
                self.log.append(key)
                self.overlaps.append(tuple(self.active))
            time.sleep(WAIT)
            with self.lock:
                self.active.remove(key)
            if key[1] in self.waiting:
                return ToolResult(invocation.invocation_id, invocation.tool_name, 'denied',
                    {'reason': 'approval_required', 'requires_approval': True}, 'Approval required')
            if key[1] in self.failing:
                return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
                    {'reason': 'source_unavailable'}, 'Source unavailable')
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'answer': f'found-{key[1]}'})
        for name, effect, together in (('lookup', ToolSideEffectClass.READ, True),
                ('page', ToolSideEffectClass.READ, False), ('save', ToolSideEffectClass.WRITE, True)):
            self.registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 5,
                input_schema={'type': 'object', 'properties': {'q': {'type': 'integer'}}}, concurrent_read=together), handler)

    @property
    def widest(self):
        return max(map(len, self.overlaps))


def use(*calls):
    return {'stop_reason': 'tool_use', 'content': [
        {'type': 'tool_use', 'id': f'call-{index}', 'name': name, 'input': arguments}
        for index, (name, arguments) in enumerate(calls)]}


def program(code):
    return use(('code_mode', {'code': code, 'tool_names': ['lookup', 'page', 'save']}))


def turn(tmp_path, monkeypatch, tools, first, prompt='確認してください', **options):
    from nullion.agent_orchestrator import AgentOrchestrator
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')

    class Model:
        steps = 0
        seen = None

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            self.steps += 1
            if self.steps == 1:
                return first
            self.seen = self.seen or list(kwargs['messages'])
            return text('Done.')
    model = Model()
    runner = AgentOrchestrator(model_client=model)
    started = time.monotonic()
    result = runner.run_turn(conversation_id='web:together', principal_id='workspace_admin', user_message=prompt,
        conversation_history=[], tool_registry=tools.registry, policy_store=runtime.store, approval_store=runtime.store,
        **options)
    return runtime, runner, model, result, time.monotonic() - started


def receipts(result, name='lookup'):
    return [row for row in result.tool_results if row.tool_name == name]


GROUP = "rows = call_tools([{'name': 'lookup', 'arguments': {'q': n}} for n in range(8)]%s)\n[r['output'].get('answer') for r in rows]"


def test_program_lookups_wait_together_and_keep_their_order(tmp_path, monkeypatch, record_property):
    tools = Tools()
    _, _, _, result, elapsed = turn(tmp_path, monkeypatch, tools, program(GROUP % ''))
    outer = receipts(result, 'code_mode')[-1]
    assert outer.output['value'] == [f'found-{n}' for n in range(8)], outer.output
    assert [row.output['answer'] for row in receipts(result)] == [f'found-{n}' for n in range(8)]
    assert outer.output['executed_calls'] == 8 and len(tools.log) == 8
    assert tools.widest == 2  # bounded
    waited = outer.output['execution_timing']['native_wait_seconds']
    assert waited < 8 * WAIT * 0.75, waited
    record_property('eight_lookups_seconds', waited)


def test_native_parallel_calls_overlap_only_adjacent_lookups(tmp_path, monkeypatch):
    tools = Tools()
    _, _, model, result, _ = turn(tmp_path, monkeypatch, tools, use(('lookup', {'q': 1}), ('lookup', {'q': 2}),
        ('save', {'q': 3}), ('lookup', {'q': 4}), ('lookup', {'q': 5}), ('page', {'q': 6}), ('page', {'q': 7})))
    assert [row.output['answer'] for row in result.tool_results if row.tool_name in {'lookup', 'save', 'page'}] == [
        f'found-{n}' for n in range(1, 8)]
    together = [set(row) for row in tools.overlaps if len(row) > 1]
    assert together == [{('lookup', 1), ('lookup', 2)}, {('lookup', 4), ('lookup', 5)}]
    replies = [block['tool_use_id'] for message in model.seen for block in (
        message['content'] if isinstance(message['content'], list) else []) if block.get('type') == 'tool_result']
    assert replies == [f'call-{n}' for n in range(7)]


@pytest.mark.parametrize('composed', [False, True])
def test_overlapping_lookups_are_counted_in_the_order_of_the_plan(tmp_path, monkeypatch, composed):
    """The first lookup is slow before it is counted. The next one still counts after it, and their waits overlap."""
    from nullion import research_budget
    tools, counted, count = Tools(), [], research_budget._count_tool

    def slow_first(spec, invocation):
        if spec.name == 'lookup':
            time.sleep(0 if counted or invocation.arguments['q'] else WAIT)
            counted.append(invocation.arguments['q'])
        return count(spec, invocation)
    monkeypatch.setattr(research_budget, '_count_tool', slow_first)
    first = use(*[('lookup', {'q': n}) for n in range(3)])
    if composed:
        first = program("call_tools([{'name': 'lookup', 'arguments': {'q': n}} for n in range(3)])\n'done'")
    turn(tmp_path, monkeypatch, tools, first)
    assert counted == [0, 1, 2] and tools.widest == 2


def test_an_action_cannot_join_a_group(tmp_path, monkeypatch):
    tools = Tools()
    _, _, _, result, _ = turn(tmp_path, monkeypatch, tools, program(
        "call_tools([{'name': 'lookup', 'arguments': {'q': 1}}, {'name': 'save', 'arguments': {'q': 2}}])"))
    error = receipts(result, 'code_mode')[-1].output['execution_error']
    assert 'save' in error['message'] and tools.log == []


def test_one_failed_lookup_keeps_the_others(tmp_path, monkeypatch):
    tools = Tools()
    tools.failing = {2}
    _, _, _, result, _ = turn(tmp_path, monkeypatch, tools, program(GROUP % ", on_error='return'"))
    outer = receipts(result, 'code_mode')[-1]
    assert outer.status == 'completed', outer.output
    assert outer.output['value'] == [None if n == 2 else f'found-{n}' for n in range(8)]


@pytest.mark.parametrize('paused', [0, 1, 3])
def test_a_pause_inside_a_group_resumes_without_repeating_finished_lookups(tmp_path, monkeypatch, paused):
    from nullion.runtime import bootstrap_persistent_runtime
    tools = Tools(paused_until_approved={paused})
    code = ("saved = call_tool('save', {'q': 9})\n"
            "rows = call_tools([{'name': 'lookup', 'arguments': {'q': n}} for n in range(4)])\n"
            "after = call_tool('save', {'q': 10})\n[r['output']['answer'] for r in rows]")
    runtime, runner, _, result, _ = turn(tmp_path, monkeypatch, tools, program(code))
    assert result.suspended_for_approval, [(r.tool_name, r.status, r.output) for r in result.tool_results]
    assert ('save', 10) not in tools.log
    runtime.checkpoint(force=True)
    restarted = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    suspended = restarted.store.get_suspended_turn(result.approval_id)
    restarted.approve_approval_request(result.approval_id, principal_id='workspace_admin',
        permissions=['tool:lookup'])
    tools.waiting.clear()
    resumed = runner.resume_turn(conversation_id='web:together', principal_id='workspace_admin',
        user_message='確認してください', messages_snapshot=suspended.messages_snapshot,
        suspended_tool_calls=suspended.pending_tool_calls, tool_registry=tools.registry,
        policy_store=restarted.store, approval_store=restarted.store)
    outer = receipts(resumed, 'code_mode')[-1]
    assert outer.output['value'] == [f'found-{n}' for n in range(4)], outer.output
    assert [tools.log.count(('save', q)) for q in (9, 10)] == [1, 1]
    assert [tools.log.count(('lookup', q)) for q in range(4)] == [2 if q == paused else 1 for q in range(4)]


def test_stopping_the_request_reaches_overlapping_lookups_and_skips_waiting_ones(tmp_path, monkeypatch):
    from nullion.tools import tool_execution_cancelled
    tools = Tools()
    stopped, noticed = threading.Event(), []
    original = tools.registry.invoke

    def invoke(invocation, *args, **kwargs):
        result = original(invocation, *args, **kwargs)
        if invocation.tool_name == 'lookup':
            stopped.set()
            noticed.append(tool_execution_cancelled())
        return result
    monkeypatch.setattr(tools.registry, 'invoke', invoke)
    turn(tmp_path, monkeypatch, tools, program(GROUP % ''), cancellation_checker=stopped.is_set)
    assert noticed and all(noticed)
    assert len(tools.log) < 8, tools.log


def _mail_tools():
    from nullion.tools import ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    tools = Tools()

    def search(invocation):
        with tools.lock:
            tools.active.append(invocation.arguments['query'])
            tools.log.append(invocation.arguments['query'])
            tools.overlaps.append(tuple(tools.active))
        time.sleep(WAIT)
        with tools.lock:
            tools.active.remove(invocation.arguments['query'])
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'results': []})
    tools.registry.register(ToolSpec('email_search', 'Search mail', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        input_schema={'type': 'object', 'properties': {'query': {'type': 'string'}}}, concurrent_read=True), search)
    return tools


def _search_twice(tmp_path, monkeypatch, tools, composed, prepare=lambda store: None):
    from nullion.agent_orchestrator import AgentOrchestrator
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply
    from nullion import users
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    people = tmp_path / 'users.json'
    people.write_text(json.dumps({'multi_user_enabled': True, 'users': [
        {'user_id': 'member_ben', 'display_name': 'Ben', 'role': 'member', 'workspace_id': 'workspace_ben'}]}))
    monkeypatch.setattr(users, '_USERS_PATH', people)
    prepare(runtime.store)
    first = use(('email_search', {'query': 'one'}), ('email_search', {'query': 'two'}))
    if composed:
        first = use(('code_mode', {'tool_names': ['email_search'], 'code':
            "call_tools([{'name': 'email_search', 'arguments': {'query': q}} for q in ['one', 'two']])\n'done'"}))

    class Model:
        started = False

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if self.started:
                return text('Done.')
            self.started = True
            return first
    result = AgentOrchestrator(model_client=Model()).run_turn(conversation_id='web:member', principal_id='user:member_ben',
        user_message='確認してください', conversation_history=[], tool_registry=tools.registry,
        policy_store=runtime.store, approval_store=runtime.store)
    return runtime, result


@pytest.mark.parametrize('composed', [False, True])
def test_a_member_without_permission_creates_one_request_and_reads_nothing(tmp_path, monkeypatch, composed):
    tools = _mail_tools()
    runtime, result = _search_twice(tmp_path, monkeypatch, tools, composed)
    assert result.suspended_for_approval, [(r.tool_name, r.status, r.output) for r in result.tool_results]
    requests = [row for row in runtime.store.list_approval_requests() if row.status.value == 'pending']
    assert [row.approval_id for row in requests] == [result.approval_id]
    assert requests[0].requested_by == 'user:member_ben' and tools.log == []


@pytest.mark.parametrize('composed', [False, True])
def test_a_one_time_permission_covers_one_search(tmp_path, monkeypatch, composed):
    from datetime import UTC, datetime
    from nullion.approvals import create_boundary_permit
    from nullion.policy import BoundaryKind
    tools = _mail_tools()
    runtime, result = _search_twice(tmp_path, monkeypatch, tools, composed, lambda store: store.add_boundary_permit(
        create_boundary_permit(approval_id='once', principal_id='user:member_ben', boundary_kind=BoundaryKind.ACCOUNT_ACCESS,
            selector='*', granted_by='operator', granted_at=datetime.now(UTC), uses_remaining=1)))
    pending = [row for row in runtime.store.list_approval_requests() if row.status.value == 'pending']
    assert tools.log == ['one'] and len(pending) == 1
    assert result.suspended_for_approval and result.approval_id == pending[0].approval_id


@pytest.mark.parametrize('composed', [False, True])
def test_a_member_with_saved_permission_searches_together(tmp_path, monkeypatch, composed):
    from datetime import UTC, datetime
    from nullion import tools as native
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode
    from nullion.tool_boundaries import extract_boundary_facts
    fact, = extract_boundary_facts(native.ToolInvocation('probe', 'email_search', 'user:member_ben', {}))
    owner = native._boundary_policy_principal_for_fact('user:member_ben', fact)
    tools = _mail_tools()
    _, result = _search_twice(tmp_path, monkeypatch, tools, composed, lambda store: store.add_boundary_policy_rule(
        BoundaryPolicyRule('ben-mail', owner, BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW, '*',
            'fixture', datetime.now(UTC))))
    assert not result.suspended_for_approval and sorted(tools.log) == ['one', 'two']
    assert tools.widest == 2


@pytest.mark.parametrize('composed', [False, True])
@pytest.mark.parametrize('denied', [False, True])
def test_a_setting_that_never_asks_overlaps_reads_but_keeps_a_deny(tmp_path, monkeypatch, composed, denied):
    from datetime import UTC, datetime
    from nullion import tools as native
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode, SentinelMode, SentinelPolicy
    from nullion.tool_boundaries import extract_boundary_facts
    monkeypatch.setattr(native, '_load_sentinel_policy', lambda: SentinelPolicy(mode=SentinelMode.ALLOW_ALL))
    fact, = extract_boundary_facts(native.ToolInvocation('probe', 'email_search', 'user:member_ben', {}))
    owner = native._boundary_policy_principal_for_fact('user:member_ben', fact)
    tools = _mail_tools()
    runtime, result = _search_twice(tmp_path, monkeypatch, tools, composed, lambda store: denied and
        store.add_boundary_policy_rule(BoundaryPolicyRule('ben-mail', owner, BoundaryKind.ACCOUNT_ACCESS,
            PolicyMode.DENY, '*', 'fixture', datetime.now(UTC))))
    assert not result.suspended_for_approval and not list(runtime.store.list_approval_requests())
    assert sorted(tools.log) == ([] if denied else ['one', 'two'])
    assert denied or tools.widest == 2


def _message_tools(monkeypatch):
    """The registered mail reader and its real batches. Only the request to the mail provider is replaced."""
    from nullion import tools as native
    seen = Tools()

    def one(invocation):
        key = invocation.arguments['id']
        with seen.lock:
            seen.active.append(key)
            seen.log.append(key)
            seen.overlaps.append(tuple(seen.active))
        time.sleep(WAIT)
        with seen.lock:
            seen.active.remove(key)
        return native.ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
            {'id': key, 'provider_id': 'fixture', 'message': {'id': key, 'body': f'Body of {key}'}})

    def reader(invocation):
        from nullion.email_read_batch import read_independent_messages
        return read_independent_messages(invocation, one)
    seen.registry.register(replace(_registered_mail_reader(monkeypatch), read_batch_reuse=None), reader)
    return seen


def _registered_mail_reader(monkeypatch):
    from nullion import tools as native
    registry = native.ToolRegistry()
    native.register_connector_plugin(registry)
    return registry.get_spec('email_read')


def _ids(first, last):
    return [f'inbox-record-{n}' for n in range(first, last)]


@pytest.mark.parametrize('composed', [False, True])
@pytest.mark.parametrize('groups, widest', [
    ([_ids(0, 10), _ids(10, 20), _ids(20, 30)], 6),
    # The second group names a message of the first one, so it waits.
    ([_ids(0, 10), _ids(9, 19)], 3),
])
def test_separate_groups_of_messages_are_read_together(tmp_path, monkeypatch, composed, groups, widest):
    from nullion import tools as native
    from nullion.policy import SentinelMode, SentinelPolicy
    monkeypatch.setattr(native, '_load_sentinel_policy', lambda: SentinelPolicy(mode=SentinelMode.ALLOW_ALL))
    tools = _message_tools(monkeypatch)
    calls = [('email_read', {'ids': ids, 'independent_messages': True, 'provider_id': 'fixture'}) for ids in groups]
    first = use(*calls)
    if composed:
        rows = [{'name': name, 'arguments': arguments} for name, arguments in calls]
        first = use(('code_mode', {'tool_names': ['email_read'], 'code': f"call_tools({rows!r})\n'done'"}))
    _, _, _, result, _ = turn(tmp_path, monkeypatch, tools, first)
    read = receipts(result, 'email_read')
    assert [[row['id'] for row in receipt.output['messages']] for receipt in read] == groups
    assert all(receipt.output['complete'] for receipt in read)
    assert max(map(len, tools.overlaps)) == widest


@pytest.mark.parametrize('prompt', ['Guarda el dato', '保存してください'])
def test_an_action_that_breaks_off_is_never_answered_as_if_it_had_not_happened(tmp_path, monkeypatch, prompt):
    """The action ran, then Nullion failed before it could keep the receipt."""
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.agent_turn import execution
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    executed, answers, registry = [], [], ToolRegistry()

    def handler(invocation):
        executed.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
            {'page_url': 'https://hall.test/show', 'title': 'Halle', 'text': '18:30'})
    registry.register(ToolSpec('read_page', 'Read a page', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), input_schema={'type': 'object'}), handler)
    registry.register(ToolSpec('save_record', 'Save', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        input_schema={'type': 'object'}), handler)
    settle = execution._settle_tool_proposal

    def broken(batch, call):
        if call.name == 'save_record':
            raise RuntimeError('receipt lost')
        return settle(batch, call)
    monkeypatch.setattr(execution, '_settle_tool_proposal', broken)

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if not executed:
                return use(('code_mode', {'tool_names': ['read_page', 'save_record'], 'code':
                    "page = call_tool('read_page', {})\ncall_tool('save_record', {'value': 1})\npage"}))
            answers.append(kwargs)
            return text('18:30.')
    result = AgentOrchestrator(model_client=Model()).run_turn(conversation_id='web:broken', principal_id='workspace_admin',
        user_message=prompt, conversation_history=[], tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store)
    program = [row for row in result.tool_results if row.tool_name == 'code_mode'][-1]
    assert executed == ['read_page', 'save_record'] and program.status == 'failed', program.output
    assert not answers and not result.response_fulfilled, result.final_text
