"""A tracker watches the view that the person saw, not just the address of its page."""
import json
import os
import threading
import time
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker browser/SQLite runner')

OWNER = 'web:saved-view'
PAGE = '''<!doctype html><title>Board</title><h1>Halle</h1><input aria-label="Filter">
<main id="board"></main>
<button type="button" id="ost">Ost</button><button type="button" id="west">West</button>
<button type="button" id="merken">Merken</button><button type="button" id="fenster">Fenster</button><a href="/hinzu">Hinzu</a>
<script>
  const show = async side => {
    const rows = await (await fetch('/rows?side=' + side)).json();
    document.querySelector('#board').innerHTML = '<h2>Gleis</h2>' + rows.map(row => `<p>${row}</p>`).join('');
  };
  show('ost');
  ost.onclick = () => show('ost');
  west.onclick = () => show('west');
  const save = () => fetch('/save', {method: 'POST'}).catch(() => setTimeout(save, 11000));
  merken.onclick = () => { setTimeout(save, 50); show('west'); };
  fenster.onclick = () => { window.open('/hinzu'); show('west'); };
</script>'''


@pytest.fixture
def board(tmp_path, monkeypatch):
    from nullion.live_tracking import LiveTrackerStore
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.tools import ToolInvocation, ToolRegistry
    from tests.e2e.test_scheduled_report_completion import setup_runtime

    class Board:
        rows = {'ost': ['Alba 10:10'], 'west': ['Brisa 10:20']}
        saved = 0

    class Source(BaseHTTPRequestHandler):
        def answer(self, body, kind):
            body = body.encode()
            self.send_response(200)
            self.send_header('Content-Type', kind + '; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == '/hinzu':
                Board.saved += 1
                self.send_response(303)
                self.send_header('Location', '/')
                self.end_headers()
            elif self.path.startswith('/rows'):
                self.answer(json.dumps(Board.rows[self.path.split('=')[1]]), 'application/json')
            else:
                self.answer(PAGE, 'text/html')

        def do_POST(self):
            Board.saved += 1
            self.answer('{}', 'application/json')

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')
    runtime = setup_runtime(tmp_path, monkeypatch)
    store = LiveTrackerStore(tmp_path / 'runtime.db')
    registry = ToolRegistry()
    register_browser_tools(registry)
    register_live_tracker_tools(registry, runtime_store_getter=lambda: runtime.store)
    registry.live_tracker_store_path = store.path
    context = {'conversation_id': OWNER, 'browser_session_scope': 'creator'}

    def run(name, /, **arguments):
        extra = arguments.pop('context', {})
        return registry.invoke(ToolInvocation(name + str(len(calls)), name, OWNER, arguments, flow_context={**context, **extra}))

    calls = []

    def create(expected, *, landmark='Gleis', one_shot=True, before=lambda read: read):
        step = {'tool_name': 'browser_extract_text', 'arguments': {
            'session_id': 'mine', 'selector': '#board p:last-of-type', 'ready_text': landmark}}
        read = run('browser_extract_text', **step['arguments'])
        assert read.status == 'completed', read
        calls.append(before(read))
        return read, run('create_live_tracker', name='Brisa', duration_seconds=180, interval_seconds=5, probe=[step],
            stop_after_match=one_shot, matcher={'kind': 'structured', 'summary': 'Gleis',
                'conditions': [{'step': 0, 'pointer': '/text', 'op': 'equals', 'value': expected}]},
            context={'prepared_observations': {json.dumps(step, sort_keys=True): read.output}})

    def check(ident, stay=0):
        """One check in another process: a fresh registry and a fresh tab."""
        from nullion.live_tracking import LiveTrackerEngine, utcnow

        worker = ToolRegistry()
        register_browser_tools(worker)
        try:
            LiveTrackerEngine(store, registry=worker, runtime_store=runtime.store, deliver=lambda *_: True).check_once(
                *store.claim(1, now=utcnow() + timedelta(seconds=10)))
            time.sleep(stay)
        finally:
            worker.run_cleanup_hooks()
        return store.get(ident)

    Board.url = f'http://127.0.0.1:{server.server_port}/'
    Board.run, Board.create, Board.check, Board.store = run, create, check, store
    Board.open = lambda: run('browser_navigate', url=Board.url, session_id='mine')
    try:
        yield Board
    finally:
        registry.run_cleanup_hooks()
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize('by_id', [False, True])
def test_checks_show_the_same_view_again(board, by_id):
    board.open()
    if by_id:
        seen = board.run('browser_snapshot', session_id='mine')
        ident = next(row['element_id'] for row in seen.output['snapshot']['elements'] if 'West' in json.dumps(row))
        assert board.run('browser_click_id', session_id='mine', element_id=ident).status == 'completed'
    else:
        assert board.run('browser_click_element', session_id='mine', text='West').status == 'completed'
    read, created = board.create('Gleis 7', landmark='Brisa 10:20')
    assert read.output['observation_setup'][0] == {
        'tool_name': 'browser_navigate', 'arguments': {'url': board.url, 'then_press': [{'text': 'West'}]}}
    assert created.status == 'completed' and created.output['state'] == 'active', created
    board.store.confirm_start_receipt(created.output['id'], created.output['expires_at'])
    assert board.check(created.output['id'])['last_outcome'] == 'no_match'
    board.rows['west'].append('Gleis 7')
    assert board.check(created.output['id'])['state'] == 'matched'


def test_an_address_needs_no_press_and_loading_again_forgets_the_presses(board):
    board.open()
    board.run('browser_click_element', session_id='mine', text='West')
    board.open()
    read, created = board.create('Gleis 7')
    assert read.output['observation_setup'][0]['arguments'] == {'url': board.url}
    assert created.output['state'] == 'active'


def test_a_repeated_press_never_sends_anything(board):
    board.open()
    assert board.run('browser_click_element', session_id='mine', text='Merken').status == 'completed'
    _, created = board.create('Gleis 7', landmark='Brisa 10:20')
    assert created.status == 'completed' and created.output['state'] == 'active', created
    # The first check waits until the chat has shown the tracker.
    board.store.confirm_start_receipt(created.output['id'], created.output['expires_at'])
    sent = board.saved
    assert sent == 1, 'Only the press in the chat was sent'
    # The page tries again eleven seconds after its request was refused.
    assert board.check(created.output['id'], stay=13)['last_outcome'] == 'no_match'
    assert board.saved == sent


def test_a_button_that_opens_a_window_is_not_repeated(board):
    board.open()
    assert board.run('browser_click_element', session_id='mine', text='Fenster').status == 'completed'
    for _ in range(50):
        if board.saved:
            break
        time.sleep(.1)
    sent = board.saved
    _, created = board.create('Gleis 7', landmark='Brisa 10:20')
    assert created.status == 'failed', created
    assert created.output['validation']['code'] == 'source_not_repeatable'
    assert board.saved == sent == 1 and board.store.list('workspace_admin') == []


@pytest.mark.parametrize('script,kept', [("document.querySelector('#west').click()", False), ('document.title', True)])
def test_a_view_that_a_script_switched_has_no_recipe(board, script, kept):
    board.open()
    ran = board.run('browser_run_js', session_id='mine', script=script)
    assert ran.status == 'completed', ran
    read, created = board.create('Gleis 7', landmark='Alba 10:10' if kept else 'Brisa 10:20')
    assert bool(read.output['observation_setup']) is kept
    assert created.status == ('completed' if kept else 'failed'), created


@pytest.mark.parametrize('outcome', ['failed', 'raised', 'not_pressed'])
def test_a_press_without_a_clear_result_leaves_no_recipe(board, monkeypatch, outcome):
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.tools import ToolResult

    board.open()
    press = BrowserTools._click_element

    def unclear(self, invocation, *arguments):
        if outcome != 'not_pressed':
            assert press(self, invocation, *arguments).status == 'completed'
        if outcome == 'raised':
            raise TimeoutError('late')
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
                          {'executed': False} if outcome == 'not_pressed' else {'failure_reason': 'source_timeout'}, 'late')

    monkeypatch.setattr(BrowserTools, '_click_element', unclear)
    unclear.__name__ = '_click_element'
    try:
        assert board.run('browser_click_element', session_id='mine', text='West').status == 'failed'
    except TimeoutError:
        assert outcome == 'raised'
    monkeypatch.setattr(BrowserTools, '_click_element', press)
    read, created = board.create('Gleis 7', landmark='Alba 10:10' if outcome == 'not_pressed' else 'Brisa 10:20')
    assert bool(read.output['observation_setup']) is (outcome == 'not_pressed')
    assert created.status == ('completed' if outcome == 'not_pressed' else 'failed'), created


def test_the_model_cannot_press_by_opening_a_page(board):
    opened = board.run('browser_navigate', url=board.url, session_id='mine', then_press=[{'text': 'West'}])
    assert opened.status == 'completed', opened
    read = board.run('browser_extract_text', session_id='mine', selector='#board p:last-of-type', ready_text='Alba 10:10')
    assert read.status == 'completed' and read.output['observation_setup'][0]['arguments'] == {'url': board.url}


def test_a_link_that_leads_back_to_the_page_is_not_repeated(board):
    board.open()
    assert board.run('browser_click_element', session_id='mine', text='Hinzu').status == 'completed'
    _, created = board.create('Gleis 7')
    assert created.status == 'failed', created
    assert board.saved == 1 and board.store.list('workspace_admin') == []


def test_a_view_behind_typed_text_is_refused(board):
    board.open()
    typed = board.run('browser_type_field', session_id='mine', label='Filter', text='Brisa')
    assert typed.status == 'completed', typed
    read, created = board.create('Gleis 7')
    assert read.output['observation_setup'] == []
    assert created.status == 'failed' and board.store.list('workspace_admin') == []


def test_a_page_that_looks_different_when_opened_again_gets_no_tracker(board):
    board.open()
    board.run('browser_click_element', session_id='mine', text='West')
    step = {'tool_name': 'browser_extract_text', 'arguments': {
        'session_id': 'mine', 'selector': '#board p:last-of-type', 'ready_text': 'Brisa 10:20'}}
    read = board.run('browser_extract_text', **step['arguments'])
    read.output['observation_setup'][0]['arguments'].pop('then_press')
    created = board.run('create_live_tracker', name='Brisa', duration_seconds=180, probe=[step],
        matcher={'kind': 'structured', 'summary': 'Gleis',
                 'conditions': [{'step': 0, 'pointer': '/text', 'op': 'equals', 'value': 'Gleis 7'}]},
        context={'prepared_observations': {json.dumps(step, sort_keys=True): read.output}})
    assert created.status == 'failed', created
    assert created.output['validation']['code'] == 'source_not_repeatable'
    assert created.output['validation']['problem']['code'] in {'source_not_ready', 'source_error'}
    assert board.store.list('workspace_admin') == []


@pytest.mark.parametrize('met', [False, True])
def test_a_request_that_used_up_its_reads_can_still_start_a_tracker(board, met):
    from nullion.research_budget import current_budget, research_context

    with research_context():
        board.open()
        board.run('browser_click_element', session_id='mine', text='West')

        def close(read):
            current_budget().finish_research('native_call_limit')
            assert board.open().output['reason'] == 'research_budget_exhausted'
            return read

        _, created = board.create('Brisa 10:20' if met else 'Gleis 7', landmark='Brisa 10:20', before=close)
        assert created.status == 'completed' and created.output['state'] == ('already_met' if met else 'active'), created
        assert bool(created.output.get('current_result')) is met
        assert current_budget().writing(), 'The trial read does not reopen the research'


def test_a_condition_that_is_already_met_starts_no_one_shot_tracker(board):
    board.open()
    _, created = board.create('Alba 10:10')
    assert created.status == 'completed' and created.output['state'] == 'already_met'
    assert 'already met' in created.output['action_receipt']['summary']
    assert created.output['action_receipt']['action'] == 'unchanged'
    assert board.store.list('workspace_admin') == []
    _, watching = board.create('Alba 10:10', one_shot=False)
    assert watching.output['state'] == 'active', 'A tracker that goes on after a match still starts'
