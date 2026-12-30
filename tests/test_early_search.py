"""The first searches start while the plan is still being written. Only the finished plan decides what counts."""
import json
import threading
import time
from types import SimpleNamespace as Row

import pytest

from nullion.agent_turn import early_search
from nullion.agent_turn.early_search import PLAN_START, EarlyRead, PlanReader, plan_reader
from nullion.plugins.browser_plugin import browser_config
from nullion.research_budget import current_budget, research_context
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

PLAN = {'capabilities': ['web'], 'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
        'initial_public_search': ['Öffnungszeiten Kunsthalle', '博物館 開館時間'], 'named_site_search_pages': [],
        'required_outcomes': [{'id': 'a', 'description': '見る'}]}


@pytest.fixture(autouse=True)
def engine(monkeypatch):
    monkeypatch.setattr(browser_config, 'browser_search_page', lambda query, **_: 'https://search.example.com/?q=' + query.replace(' ', '+'))
    monkeypatch.setattr(browser_config, 'search_engines_refusing', lambda: False)


class Reads:
    """A page reader that notes its calls and can be held."""

    def __init__(self, status='completed', pages=({'status': 'failed'},)):
        self.calls, self.go, self.status, self.pages = [], threading.Event(), status, list(pages)
        self.go.set()
        self.registry = ToolRegistry()
        spec = ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 10,
                        independent_batch=('pages', 'independent_pages'), capability_tags=('web',))
        self.registry.register(spec, self.read)

    def read(self, call):
        self.calls.append(call)
        assert self.go.wait(5)
        return ToolResult(call.invocation_id, call.tool_name, self.status, {'pages': self.pages, 'from': call.invocation_id})


def turn_for(reads, **state):
    return Row(state={'principal_id': 'member', 'cleanup_scope': 'one', 'conversation_id': 'web:one', 'user_message': 'こんにちは', **state},
               results=[], registry=reads.registry)


ATTEMPT = Row(options={'tools': [{'name': 'request_tool_scope'}]})


def write(reader, plan, size=7):
    text = json.dumps(plan, ensure_ascii=False)
    for start in range(0, len(text), size):
        reader.feed('request_tool_scope', text[start:start + size])


def later_call(reads, pages=None, **context):
    early = reads.calls[0]
    return ToolInvocation('later', 'browser_read_pages', 'member', pages or dict(early.arguments), 'one',
                          flow_context={'_public_research_page_read': True, '_listing_candidate_capture': True, **context})


def until(condition):
    end = time.monotonic() + 5
    while not condition():
        assert time.monotonic() < end
        time.sleep(.005)


@pytest.mark.parametrize('size', [1, 7, 10_000])
def test_the_words_start_once_and_only_when_they_are_complete(size):
    begun = []
    reader = PlanReader('request_tool_scope', begun.append)
    text = json.dumps(PLAN, ensure_ascii=False)
    cut = text.index('"named_site_search_pages"')
    for start in range(0, cut, size):
        reader.feed('request_tool_scope', text[start:min(start + size, cut)])
    assert not begun  # More search words could still follow.
    reader.feed('request_tool_scope', text[cut:])
    reader.feed('request_tool_scope', ' ')
    assert len(begun) == 1 and begun[0]['initial_public_search'] == PLAN['initial_public_search']


def test_another_tool_a_restart_and_a_closed_reader():
    begun = []
    reader = PlanReader('request_tool_scope', begun.append)
    reader.feed('other', json.dumps(PLAN))
    reader.feed('request_tool_scope', '{"capabilities": ["web"')
    reader.start()  # The connection begins its answer again.
    write(reader, PLAN)
    assert len(begun) == 1
    closed = PlanReader('request_tool_scope', begun.append)
    closed.close()
    write(closed, PLAN)
    assert len(begun) == 1


def test_the_planned_call_takes_the_running_read_and_is_counted_once():
    reads = Reads()
    reads.go.clear()
    with research_context():
        budget = current_budget()
        write(plan_reader(turn_for(reads), ATTEMPT), PLAN)
        until(lambda: reads.calls)
        assert budget.native_calls == 0
        assert [page['url'] for page in reads.calls[0].arguments['pages']] == [
            browser_config.browser_search_page(query) for query in PLAN['initial_public_search']]
        threading.Timer(.1, reads.go.set).start()
        result = reads.registry.invoke(later_call(reads))
        assert result.invocation_id == 'later' and result.output['from'].startswith('early-search-')
        assert len(reads.calls) == 1
        counted = budget.native_calls
        # The same pages again are a new read.
        assert reads.registry.invoke(later_call(reads)).output['from'] == 'later' and len(reads.calls) == 2
    with research_context():
        reads.registry.invoke(later_call(reads))
        assert current_budget().native_calls == counted


@pytest.mark.parametrize('change', ['pages', 'context', 'member'])
def test_a_call_that_differs_reads_for_itself_and_ends_the_early_one(change):
    from dataclasses import replace

    reads = Reads()
    with research_context():
        write(plan_reader(turn_for(reads), ATTEMPT), PLAN)
        until(lambda: reads.calls)
        call = later_call(reads)
        call = {'pages': replace(call, arguments={'pages': [{'url': 'https://other.example.com/', 'read_kind': 'text'}]}),
                'context': later_call(reads, _supplied_page_content=True),
                'member': replace(call, principal_id='somebody')}[change]
        early = current_budget().early_read
        assert reads.registry.invoke(call).output['from'] == 'later'
        assert early.stopped.is_set() and early.taken is False


@pytest.mark.parametrize(('status', 'pages', 'calls'), [
    ('failed', [{'status': 'failed'}], 1), ('failed', [], 2), ('denied', [{'status': 'failed'}], 2)])
def test_a_refused_page_counts_and_a_read_that_never_ran_is_done_by_the_call(status, pages, calls):
    reads = Reads(status, pages)
    with research_context():
        write(plan_reader(turn_for(reads), ATTEMPT), PLAN)
        until(lambda: reads.calls)
        assert reads.registry.invoke(later_call(reads)).status == status
        assert len(reads.calls) == calls


def test_a_stopped_request_does_not_wait():
    reads = Reads()
    reads.go.clear()
    with research_context():
        write(plan_reader(turn_for(reads), ATTEMPT), PLAN)
        until(lambda: reads.calls)
        started = time.monotonic()
        assert current_budget().early_read.take(later_call(reads), cancelled=lambda: True) is None
        assert time.monotonic() - started < 1 and current_budget().early_read.stopped.is_set()
    reads.go.set()


def test_a_closed_reader_says_that_nobody_waits():
    reader = PlanReader('request_tool_scope', print)
    assert not reader.closed
    reader.close()
    assert reader.closed


def test_a_step_that_follows_without_a_page_read_ends_the_early_one(caplog):
    reads = Reads()
    reads.go.clear()
    with research_context(), caplog.at_level('INFO'):
        turn = turn_for(reads)
        write(plan_reader(turn, ATTEMPT), PLAN)
        until(lambda: reads.calls)
        turn.results.append(1)
        assert plan_reader(turn, ATTEMPT) is None and current_budget().early_read.stopped.is_set()
        reads.go.set()
        assert reads.registry.invoke(later_call(reads)).output['from'] == 'later'
    assert caplog.text.count('not used') == 1


def test_the_end_of_the_request_ends_the_read():
    reads = Reads()
    with research_context():
        write(plan_reader(turn_for(reads), ATTEMPT), PLAN)
        early = current_budget().early_read
        assert not early.stopped.is_set()
    assert early.stopped.is_set()


@pytest.mark.parametrize('change', [
    {'capabilities': ['web', 'connector']}, {'tool_names': ['web_search', 'browser_read_pages']}, {'required_tool_names': []},
    {'initial_public_search': []}, {'initial_public_search': [{'query': 'a'}]}, {'initial_public_search': ['x' * 501]},
    {'initial_public_search': ['  ']}])
def test_only_a_plain_public_browser_search_starts(change):
    reads = Reads()
    with research_context():
        write(plan_reader(turn_for(reads), ATTEMPT), {**PLAN, **change})
        assert current_budget().early_read is None and not reads.calls


def test_refusing_engines_and_missing_permission_start_nothing(monkeypatch):
    from nullion import runtime

    reads = Reads()
    with research_context():
        monkeypatch.setattr(runtime, 'tool_runs_without_asking', lambda *_, **__: False)
        write(plan_reader(turn_for(reads, runtime_store=object()), ATTEMPT), PLAN)
        monkeypatch.setattr(browser_config, 'search_engines_refusing', lambda: True)
        write(plan_reader(turn_for(reads), ATTEMPT), PLAN)
        assert current_budget().early_read is None and not reads.calls


def test_who_follows_a_plan():
    reads = Reads()
    assert plan_reader(turn_for(reads), ATTEMPT) is None  # No limits to count in.
    with research_context():
        assert plan_reader(turn_for(reads), ATTEMPT)
        assert plan_reader(turn_for(reads), Row(options={'tools': [{'name': 'other'}]})) is None
        for state in (dict(tool_flow_context={'scheduled_task_run': True}), dict(is_request_recovery=True),
                      dict(tool_flow_context={'browser_session_id': 'open'}), dict(user_message='https://example.com/a')):
            assert plan_reader(turn_for(reads, **state), ATTEMPT) is None
        turn = turn_for(reads)
        turn.results.append(1)
        assert plan_reader(turn, ATTEMPT) is None


def test_the_call_shows_the_progress_of_the_read_it_took():
    seen, shown = threading.Event(), []

    def run(invocation, stopped):
        invocation.progress_callback({'completed': 0})
        seen.set()
        until(lambda: shown)
        invocation.progress_callback({'completed': 1})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'pages': [1]})

    early = EarlyRead(ToolInvocation('early', 'browser_read_pages', 'member', {'pages': []}), run)
    assert seen.wait(5) and not shown
    call = ToolInvocation('later', 'browser_read_pages', 'member', {'pages': []}, progress_callback=shown.append)
    assert early.take(call, cancelled=lambda: False).invocation_id == 'later'
    assert shown == [{'completed': 0}, {'completed': 1}]


def test_the_plan_form_begins_with_the_search():
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

    assert set(PLAN_START) <= set(_SCOPE_REQUEST_TOOL_SPEC.input_schema['properties'])
    assert early_search.PLAN_START.index('initial_public_search') == len(PLAN_START) - 2
