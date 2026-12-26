"""A busy database must not end a question whose pages were already read."""
import os
import sqlite3
import threading
from contextlib import closing

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')
PAGE = 'https://hall.test/show'
FACT = 'Öffnung 18:30, Halle Nord'


class Writer:
    """Another part of the app that holds the write lock, as a long save does."""

    def __init__(self, path):
        self.path, self.held, self.release = path, threading.Event(), threading.Event()
        self.thread = threading.Thread(target=self._hold, daemon=True)

    def _hold(self):
        with closing(sqlite3.connect(self.path, timeout=5)) as conn:
            conn.execute('BEGIN IMMEDIATE')
            self.held.set()
            self.release.wait(20)
            conn.rollback()

    def start(self):
        self.thread.start()
        assert self.held.wait(6)

    def stop(self):
        self.release.set()
        self.thread.join(5)


def _ask(tmp_path, monkeypatch, prompt, *, after_read, on_answer=lambda: None, opened_only=False, write_first=False):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    executed, offered = [], []
    registry = ToolRegistry()

    def read(invocation):
        executed.append(invocation.tool_name)
        after_read(tmp_path / 'runtime.db')
        if opened_only:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'page_url': PAGE, 'result_kind': 'browser_navigation'})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                          {'page_url': PAGE, 'title': 'Halle', 'text': FACT})

    def unknown_write(invocation):
        executed.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
                          {'reason': 'timeout', 'execution_state': 'unknown'}, 'No answer')

    registry.register(ToolSpec('read_page', 'Read a page', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=('web',), input_schema={'type': 'object'}), read)
    registry.register(ToolSpec('save_record', 'Save', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
                               input_schema={'type': 'object'}), unknown_write)
    programs_to_run = ["page = call_tool('read_page', {})\npage"]
    if write_first:
        programs_to_run.insert(0, "call_tool('save_record', {'value': 1}, on_error='return')")

    class Model:
        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            names = {tool['name'] for tool in kwargs.get('tools') or ()}
            if programs_to_run and 'code_mode' in names:
                reply = call('code_mode', {'tool_names': ['read_page', 'save_record'], 'code': programs_to_run.pop(0)})
                reply['content'][-1]['id'] = f'program-{len(programs_to_run)}'
                return reply
            on_answer()
            offered.append(names)
            return text(FACT + '.')

    result = AgentOrchestrator(model_client=Model()).run_turn(
        conversation_id='web:busy', principal_id='workspace_admin', user_message=prompt, conversation_history=[],
        tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store)
    programs = [row for row in result.tool_results if row.tool_name == 'code_mode']
    return result, programs, executed, offered


@pytest.mark.parametrize('prompt', ['Wann öffnet die Halle?', '開場は何時ですか'])
def test_a_program_waits_for_a_busy_database_and_finishes(tmp_path, monkeypatch, prompt):
    writers = []

    def busy(path):
        writer = Writer(path)
        writer.start()
        writers.append(writer)
        threading.Timer(3, writer.release.set).start()

    result, programs, executed, _ = _ask(tmp_path, monkeypatch, prompt, after_read=busy)
    assert [row.status for row in programs] == ['completed'], programs[0].output
    assert executed == ['read_page'] and FACT in result.final_text


@pytest.mark.parametrize('prompt', ['Wann öffnet die Halle?', '開場は何時ですか'])
def test_a_program_that_cannot_continue_still_answers_from_the_page(tmp_path, monkeypatch, prompt):
    from nullion import code_mode_sessions

    monkeypatch.setattr(code_mode_sessions, 'STORAGE_WAIT_SECONDS', .5)
    writers = []

    def busy(path):
        writers.append(Writer(path))
        writers[-1].start()

    result, programs, executed, offered = _ask(
        tmp_path, monkeypatch, prompt, after_read=busy, on_answer=lambda: writers[0].stop())
    assert programs[0].output['reason'] == 'code_mode_host_failure'
    assert executed == ['read_page'] and FACT in result.final_text
    assert 'technical problem' not in result.final_text
    # The stopped program is not offered again and no page is opened twice.
    assert offered and all(not {'code_mode', 'read_page'} & names for names in offered)


@pytest.mark.parametrize('case', ['only_opened', 'earlier_unknown_write'])
def test_the_stop_is_reported_when_an_answer_would_mislead(tmp_path, monkeypatch, case):
    from nullion import code_mode_sessions

    monkeypatch.setattr(code_mode_sessions, 'STORAGE_WAIT_SECONDS', .5)
    writers = []

    def busy(path):
        writers.append(Writer(path))
        writers[-1].start()
        threading.Timer(4, writers[-1].release.set).start()

    result, programs, executed, offered = _ask(
        tmp_path, monkeypatch, '確認', after_read=busy,
        opened_only=case == 'only_opened', write_first=case == 'earlier_unknown_write')
    assert programs[-1].output['reason'] == 'code_mode_host_failure', [row.output for row in programs]
    assert executed == (['read_page'] if case == 'only_opened' else ['save_record', 'read_page'])
    assert not offered and not result.response_fulfilled and FACT not in result.final_text


def _reads(monkeypatch, *rows, write_without_receipt=False):
    """Ask the stop rule directly, for receipts that no ordinary program can leave behind."""
    from nullion import code_mode, research_budget
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec('read_page', 'Read a page', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=('web',), input_schema={'type': 'object'}), lambda _: None)
    budget = research_budget.ResearchBudget()
    budget.register_sources(registry)
    budget.activate()
    token = research_budget._current.set(budget)
    try:
        return code_mode._answer_from_reads(
            {'tool_results': list(rows), 'tool_registry': registry, 'messages': []}, (),
            unconfirmed_write=write_without_receipt, render_model_message=False)
    finally:
        research_budget._current.reset(token)


def _row(name='read_page', status='completed', output=None, **metadata):
    from nullion.tools import ToolResult

    return ToolResult(name + status + str(sorted(metadata)), name, status,
                      output or {'page_url': PAGE, 'title': 'Halle', 'text': FACT}, response_requirements=metadata or None)


def test_only_text_read_for_this_question_counts(monkeypatch):
    assert _reads(monkeypatch, _row())
    assert not _reads(monkeypatch, _row(_retained_observation={'invocation_id': 'earlier'}))
    assert not _reads(monkeypatch, _row(output={'page_url': PAGE, 'result_kind': 'browser_navigation'}))
    assert not _reads(monkeypatch, _row(), write_without_receipt=True)
    assert not _reads(monkeypatch, _row('save_record', 'failed', {'reason': 'timeout'}, _unconfirmed_write='x'), _row())
    assert not _reads(monkeypatch, _row('save_record', 'failed', {'execution_state': 'unknown', 'operation_kind': 'write'}), _row())


def test_one_program_waits_only_once_in_total(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import time

    from nullion import code_mode_sessions

    monkeypatch.setattr(code_mode_sessions, 'STORAGE_WAIT_SECONDS', 1)
    state = {'principal_id': 'p', 'conversation_id': 'c', 'user_message': 'm',
             'runtime_store': SimpleNamespace(_memory_checkpoint_path=tmp_path / 'runtime.db')}
    journal = code_mode_sessions.SessionJournal(state)
    record = journal.create()
    writer = Writer(tmp_path / 'runtime.db')
    writer.start()
    started = time.monotonic()
    for _ in range(3):
        with pytest.raises(sqlite3.OperationalError):
            journal.save(record, phase='running')
    writer.stop()
    assert time.monotonic() - started < 2.5
    assert journal.waited >= 1


def test_waiting_ends_when_the_person_stops_the_run(tmp_path):
    from types import SimpleNamespace
    import time

    from nullion.code_mode_sessions import SessionJournal

    path, stopped = tmp_path / 'runtime.db', []
    state = {'principal_id': 'p', 'conversation_id': 'c', 'user_message': 'm',
             'runtime_store': SimpleNamespace(_memory_checkpoint_path=path), 'cancellation_checker': lambda: bool(stopped)}
    journal = SessionJournal(state)
    record = journal.create()
    writer = Writer(path)
    writer.start()
    stopped.append(True)
    started = time.monotonic()
    with pytest.raises(sqlite3.OperationalError):
        journal.save(record, phase='running')
    assert time.monotonic() - started < 4
    writer.stop()
    assert journal.read(record['id'])['revision'] == 0
