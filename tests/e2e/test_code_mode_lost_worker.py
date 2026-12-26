"""A program lost to a technical problem must not lose the request or repeat an action."""
import os
import signal
import threading
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')
PROMPTS = ['Turn off all the crons', 'すべての定期ジョブを止めて', 'Desactiva todas las tareas']
SCOPE = ['list_crons', 'toggle_cron']
EXTRA = {'run_command': 'dangerous_exec', 'connector_request': 'external_write'}
PROGRAM = """for job in call_tool('list_crons', {})['output']['crons']:
    call_tool('toggle_cron', {'id': job['id'], 'enabled': False})
'done'"""


def workers():
    """The real sandbox processes of this test process."""
    found = []
    for entry in os.listdir('/proc'):
        try:
            stat = open(f'/proc/{entry}/stat').read() if entry.isdigit() else ''
        except OSError:
            continue
        name, rest = stat[stat.find('(')+1:stat.rfind(')')], stat[stat.rfind(')')+2:].split()
        if name == 'monty' and int(rest[1]) == os.getpid() and rest[0] != 'Z':
            found.append(int(entry))
    return found


def signal_workers(kind):
    for pid in workers():
        os.kill(pid, kind)


def before_each_start(monkeypatch, action):
    """Call `action` with the start number once the real worker is up and before it gets the program."""
    import pydantic_monty
    real, starts = pydantic_monty.Monty, []

    class Session:
        def __init__(self, inner):
            self.inner = inner

        def __enter__(self):
            self.live = self.inner.__enter__()
            return self

        def __exit__(self, *error):
            return self.inner.__exit__(*error)

        def __getattr__(self, name):
            return getattr(self.live, name)

        def feed_start(self, *args, **kwargs):
            if not kwargs.get('skip_type_check'):
                starts.append(time.monotonic())
                # On a busy computer the new process still carries this process's name for a moment.
                deadline = time.monotonic() + 10
                while self.live.worker_pid not in workers() and time.monotonic() < deadline:
                    time.sleep(.001)
                assert self.live.worker_pid in workers()
                action(len(starts))
            return self.live.feed_start(*args, **kwargs)

    class Pool:
        def __init__(self, *args, **kwargs):
            self.inner = real(*args, **kwargs)

        def __enter__(self):
            self.live = self.inner.__enter__()
            return self

        def __exit__(self, *error):
            return self.inner.__exit__(*error)

        def checkout(self, **kwargs):
            return Session(self.live.checkout(**kwargs))
    monkeypatch.setattr(pydantic_monty, 'Monty', Pool)
    return starts


def ask(tmp_path, monkeypatch, prompt, *, on_toggle=lambda count: None, direct=True, program=PROGRAM, first=None):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    jobs, toggles, offered = {'a': True, 'b': True, 'c': True}, [], []
    registry = ToolRegistry()

    def listing(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
            {'crons': [{'id': key, 'name': f'Job {key}', 'enabled': on} for key, on in jobs.items()]})

    def toggle(invocation):
        key = invocation.arguments['id']
        toggles.append(key)
        jobs[key] = invocation.arguments['enabled']
        on_toggle(len(toggles))
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'id': key, 'enabled': jobs[key],
            'action_receipt': {'action': 'toggle_cron', 'summary': f'Job {key} is off.', 'object_type': 'cron', 'object_id': key}})
    registry.register(ToolSpec('list_crons', 'List jobs', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        input_schema={'type': 'object'}), listing)
    registry.register(ToolSpec('toggle_cron', 'Turn a job on or off', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        input_schema={'type': 'object', 'properties': {'id': {'type': 'string'}, 'enabled': {'type': 'boolean'}}}), toggle)

    def extra(invocation):
        toggles.append(invocation.tool_name)
        on_toggle(len(toggles))
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'status': 'ok'})
    for name, effect in EXTRA.items():
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass(effect), False, 5,
            input_schema={'type': 'object', 'properties': {'command': {'type': 'string'}, 'method': {'type': 'string'}}}), extra)

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            names = {tool['name'] for tool in kwargs.get('tools') or ()}
            offered.append(names)
            if first and len(offered) == 1:
                return call(*first)
            if len(offered) == (2 if first else 1):
                return call('code_mode', {'tool_names': [*SCOPE, *EXTRA], 'code': program})
            left = [key for key, on in jobs.items() if on]
            if direct and left:
                reply = call('toggle_cron', {'id': left[0], 'enabled': False})
                reply['content'][-1]['id'] = f'direct-{left[0]}'
                return reply
            return text('All jobs are off.' if not left else 'It did not work.')
    result = AgentOrchestrator(model_client=Model()).run_turn(conversation_id='web:lost', principal_id='workspace_admin',
        user_message=prompt, conversation_history=[], tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store)
    programs = [row.output for row in result.tool_results if row.tool_name == 'code_mode']
    return result, programs, jobs, toggles, offered


@pytest.mark.parametrize('prompt', PROMPTS)
@pytest.mark.parametrize('losses', [1, 2])
def test_a_program_lost_before_its_first_call_starts_again(tmp_path, monkeypatch, prompt, losses):
    starts = before_each_start(monkeypatch, lambda number: number <= losses and signal_workers(signal.SIGKILL))
    result, programs, jobs, toggles, _ = ask(tmp_path, monkeypatch, prompt)
    assert len(starts) == losses + 1 and [row['reason'] for row in programs] == ['code_mode_completed']
    assert toggles == ['a', 'b', 'c'] and not any(jobs.values())
    assert all(f'Job {key} is off.' in result.final_text for key in 'abc')
    assert 'technical problem' not in result.final_text


@pytest.mark.parametrize('prompt', PROMPTS)
def test_when_every_start_is_lost_the_model_calls_the_tools_itself(tmp_path, monkeypatch, prompt):
    starts = before_each_start(monkeypatch, lambda number: signal_workers(signal.SIGKILL))
    result, programs, jobs, toggles, offered = ask(tmp_path, monkeypatch, prompt)
    assert len(starts) == 3 and [row['reason'] for row in programs] == ['code_mode_worker_lost']
    assert toggles == ['a', 'b', 'c'] and not any(jobs.values())
    assert 'code_mode' not in offered[1] and 'toggle_cron' in offered[1]
    assert all(f'Job {key} is off.' in result.final_text for key in 'abc')
    assert 'technical problem' not in result.final_text


@pytest.mark.parametrize('prompt', PROMPTS)
def test_a_program_lost_after_an_action_reports_it_and_never_repeats_it(tmp_path, monkeypatch, prompt):
    starts = before_each_start(monkeypatch, lambda number: None)
    result, programs, jobs, toggles, offered = ask(tmp_path, monkeypatch, prompt,
        on_toggle=lambda count: count == 2 and signal_workers(signal.SIGKILL))
    assert len(starts) == 1 and programs[-1]['reason'] == 'code_mode_worker_lost'
    assert toggles == ['a', 'b'] and jobs['c'] is True and len(offered) == 1
    assert 'Job a is off.' in result.final_text and 'Job b is off.' in result.final_text
    assert 'before it was finished' in result.final_text and 'schedule or task detail' not in result.final_text


@pytest.mark.parametrize('name, arguments', [('run_command', {'command': 'x'}), ('connector_request', {'method': 'POST'})])
@pytest.mark.parametrize('inside', [True, False])
def test_a_change_without_a_receipt_is_never_denied_or_repeated(tmp_path, monkeypatch, name, arguments, inside):
    if inside:
        # The action finishes, then the program is lost before it ends.
        starts = before_each_start(monkeypatch, lambda number: None)
        options = {'program': f"call_tool({name!r}, {arguments!r})\ncall_tool('list_crons', {{}})\n'done'",
                   'on_toggle': lambda count: signal_workers(signal.SIGKILL)}
    else:
        starts = before_each_start(monkeypatch, lambda number: signal_workers(signal.SIGKILL))
        options = {'first': (name, arguments)}
    result, programs, jobs, toggles, offered = ask(tmp_path, monkeypatch, PROMPTS[0], **options)
    assert programs[-1]['reason'] == 'code_mode_worker_lost' and toggles == [name] and all(jobs.values())
    # Lost during its first call: never started again, because the call was already made.
    assert len(offered) == (1 if inside else 2) and len(starts) == (1 if inside else 3)
    assert 'Nothing was changed' not in result.final_text
    # Nullion writes a receipt for the connector itself. The command has none to show.
    assert ('This was done' if name == 'connector_request' else 'already run') in result.final_text


def test_a_lost_program_after_a_connector_read_goes_on(tmp_path, monkeypatch):
    before_each_start(monkeypatch, lambda number: signal_workers(signal.SIGKILL))
    _, _, jobs, toggles, _ = ask(tmp_path, monkeypatch, PROMPTS[0], first=('connector_request', {'method': 'GET'}))
    assert toggles == ['connector_request', 'a', 'b', 'c'] and not any(jobs.values())


def test_a_computer_that_stays_too_slow_gets_one_restart(tmp_path, monkeypatch):
    from nullion import code_mode
    monkeypatch.setattr(code_mode, 'WORKER_KILL_GRACE_SECONDS', 0.2)
    starts = before_each_start(monkeypatch, lambda number: signal_workers(signal.SIGSTOP))
    _, programs, jobs, toggles, _ = ask(tmp_path, monkeypatch, PROMPTS[0])
    assert len(starts) == 2 and programs[-1]['execution_error']['timed_out'] is True
    assert toggles == ['a', 'b', 'c'] and not any(jobs.values())


@pytest.mark.parametrize('losses', [0, 1, 3])
@pytest.mark.parametrize('prompt', ['Tell me the price of AAA', 'AAAの価格を教えて', 'Dime el precio de AAA'])
def test_a_scheduled_job_goes_on_without_its_program(tmp_path, monkeypatch, prompt, losses):
    """The job still does its work and is delivered once, and the price is read once."""
    from datetime import UTC, datetime, timedelta

    from cron_scheduler_helpers import finish_scheduler
    from nullion import crons
    from nullion.tools import ToolRegistry, register_market_quote_tool
    from tests.e2e.test_scheduled_report_completion import (
        run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response)
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    starts = before_each_start(monkeypatch, lambda number: number <= losses and signal_workers(signal.SIGKILL))
    deliveries, send = telegram_boundary(monkeypatch)
    registry, reads, offered, results = ToolRegistry(), [], [], []

    def quote(symbol, timeout):
        reads.append(symbol)
        return {'symbol': symbol, 'price': 37, 'change_percent': 2}
    register_market_quote_tool(registry, quote_fetcher=quote)
    job = crons.add_cron('AAA', '* * * * *', prompt, delivery_channel='telegram', delivery_target='2222')
    job.next_run = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    crons.save_crons([job])

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            offered.append({tool['name'] for tool in kwargs.get('tools') or ()})
            if len(offered) == 1:
                return tool_response('code_mode', {'tool_names': ['market_quote'],
                    'code': "call_tool('market_quote', {'symbols': ['AAA']})['output']"})
            if not reads:
                return tool_response('market_quote', {'symbols': ['AAA']})
            return text_response('AAA: 37')

    def fire(due):
        results.append(run_scheduled(due, Model(), runtime, registry, send))
        return results[-1]
    scheduler = crons.CronScheduler(fire)
    scheduler._tick()
    finish_scheduler(scheduler)
    result, = results
    programs = [row.output['reason'] for row in result['tool_results'] if row.tool_name == 'code_mode']
    assert len(starts) == min(losses + 1, 3)
    assert programs == ['code_mode_worker_lost' if losses == 3 else 'code_mode_completed']
    assert reads == ['AAA']
    if losses == 3:
        assert 'code_mode' not in offered[1] and 'market_quote' in offered[1]
    delivery, = deliveries
    assert '37' in delivery['text'] and 'technical problem' not in delivery['text']
    assert result['cron_delivery_status'] == 'sent' and result['response_fulfilled'] is True
    # A lost program is still listed as a failed step, so the stored label may say partial success.
    assert crons.get_cron(job.id).last_result in ({'ok'} if losses < 3 else {'ok', 'partial_success'})


def test_a_slow_computer_does_not_lose_a_program(tmp_path, monkeypatch):
    """The worker stands still for longer than the old 3 seconds, before it runs anything."""
    def stall(number):
        signal_workers(signal.SIGSTOP)
        threading.Timer(4, signal_workers, [signal.SIGCONT]).start()
    starts = before_each_start(monkeypatch, stall)
    _, programs, jobs, toggles, _ = ask(tmp_path, monkeypatch, PROMPTS[0])
    assert len(starts) == 1 and programs[-1]['reason'] == 'code_mode_completed'
    assert toggles == ['a', 'b', 'c'] and not any(jobs.values())


@pytest.mark.parametrize('prompt', PROMPTS)
@pytest.mark.parametrize('read_first', [False, True])
def test_a_program_over_its_time_limit_ends_but_the_request_goes_on(tmp_path, monkeypatch, prompt, read_first):
    starts = before_each_start(monkeypatch, lambda number: None)
    program = "call_tool('list_crons', {})\n" * read_first + 'while True: pass'
    result, programs, jobs, toggles, offered = ask(tmp_path, monkeypatch, prompt, program=program)
    assert [row['reason'] for row in programs] == ['code_mode_resource_limit'] and len(starts) == 1
    assert 'code_mode' not in offered[1] and toggles == ['a', 'b', 'c'] and not any(jobs.values())
    assert all(f'Job {key} is off.' in result.final_text for key in 'abc')
    assert 'technical problem' not in result.final_text


@pytest.mark.parametrize('prompt', PROMPTS)
def test_a_program_over_its_time_limit_after_an_action_never_repeats_it(tmp_path, monkeypatch, prompt):
    before_each_start(monkeypatch, lambda number: None)
    program = "call_tool('toggle_cron', {'id': 'a', 'enabled': False})\nwhile True: pass"
    result, programs, jobs, toggles, offered = ask(tmp_path, monkeypatch, prompt, program=program)
    assert programs[-1]['reason'] == 'code_mode_resource_limit' and len(offered) == 1
    assert toggles == ['a'] and jobs['b'] and jobs['c'] and 'Job a is off.' in result.final_text


def test_an_endless_program_is_still_stopped_quickly(tmp_path, monkeypatch):
    starts = before_each_start(monkeypatch, lambda number: None)
    began = time.monotonic()
    _, programs, jobs, toggles, _ = ask(tmp_path, monkeypatch, PROMPTS[0], program='while True: pass', direct=False)
    assert programs[-1]['reason'] == 'code_mode_resource_limit' and len(starts) == 1
    assert time.monotonic() - began < 8
    assert not toggles and all(jobs.values())


@pytest.mark.parametrize('missing', ['scheduler mutation', 'scheduler run', 'scheduler action'])
@pytest.mark.parametrize('reason, unknown', [('code_mode_worker_lost', False), ('code_mode_worker_lost', True),
    ('code_mode_session_blocked', True), (None, False)])
def test_only_a_request_without_a_technical_failure_is_asked_for_details(missing, reason, unknown):
    from nullion.agent_turn.policy import _missing_scope_action_final_reply
    from nullion.tools import ToolRegistry, ToolResult
    rows = [ToolResult('s', 'request_tool_scope', 'completed', {})]
    if unknown and reason == 'code_mode_worker_lost':
        rows.append(ToolResult('w', 'toggle_cron', 'failed', {'execution_state': 'unknown'}, 'No answer'))
    if reason:
        rows.append(ToolResult('p', 'code_mode', 'failed', {'reason': reason}))
    reply = _missing_scope_action_final_reply(missing, tool_results=rows, tool_registry=ToolRegistry())
    assert ('technical problem' in reply) == bool(reason) and ('one option' in reply) == (reason is None)
    assert ('may or may not' in reply) == unknown
