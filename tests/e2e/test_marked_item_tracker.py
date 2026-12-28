"""A tracker can tell a closed entry from an open one when only the markup says so."""
import json
import os
import threading
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker browser/SQLite runner')


class Judge:
    """Decides from marked_items alone, and says so when they are missing."""

    def __init__(self):
        self.packets = []

    def create(self, *, messages, **_kwargs):
        packet = json.loads(messages[0]['content'][0]['text'])
        self.packets.append(packet)
        rows = packet['observations'][0]['snapshot'].get('marked_items')
        if not rows:
            decision = {'status': 'unknown', 'reason': 'missing_data'}
        elif not (free := [i for i, row in enumerate(rows) if row['controls'] and not row.get('state_note')]):
            decision = {'status': 'no_match', 'checked_scopes': []}
        else:
            decision = {'status': 'matched', 'summary': rows[free[0]]['text'], 'evidence': [{
                'step': 0, 'pointer': f'/snapshot/marked_items/{free[0]}/controls/0', 'kind': 'value',
                'value': rows[free[0]]['controls'][0]}]}
        return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': json.dumps(decision)}]}


@pytest.mark.parametrize('names,note', [
    (('Early', 'Balcony'), 'Sales have ended'), (('早割', 'バルコニー'), '販売は終了しました')])
def test_tracker_reads_an_entry_state_that_only_the_markup_carries(tmp_path, monkeypatch, names, note):
    from nullion.live_tracking import LiveTrackerEngine, LiveTrackerStore, utcnow
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.tools import ToolInvocation, ToolRegistry
    from tests.e2e.test_scheduled_report_completion import setup_runtime

    state = {'open': False}

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            closed = f'<li class="closed" data-info="{note}"><b>{{}}</b> $40</li>'
            last = '<li class="onsale"><b>{}</b> $40 <button>+</button></li>' if state['open'] else closed
            body = (f'<!doctype html><meta charset="utf-8"><title>T</title><main><h2>T</h2><ul>{closed.format(names[0])}'
                    f'{last.format(names[1])}</ul></main>').encode()
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')
    runtime = setup_runtime(tmp_path, monkeypatch)
    store = LiveTrackerStore(tmp_path / 'runtime.db')
    creator = ToolRegistry()
    register_browser_tools(creator)
    register_live_tracker_tools(creator)
    creator.live_tracker_store_path = store.path
    owner = 'web:marked'
    context = {'conversation_id': owner, 'browser_session_scope': 'creator-request'}
    step = {'tool_name': 'browser_snapshot', 'arguments': {'session_id': 'creator-only', 'ready_selector': 'h2'}}
    try:
        url = f'http://127.0.0.1:{server.server_port}/widget'
        creator.invoke(ToolInvocation('nav', 'browser_navigate', owner,
            {'url': url, 'session_id': 'creator-only'}, flow_context=context))
        seen = creator.invoke(ToolInvocation('read', 'browser_snapshot', owner, step['arguments'], flow_context=context))
        rows = seen.output['snapshot']['marked_items']
        assert [row['state_note'] for row in rows] == [note, note] and not any(row['controls'] for row in rows)
        judge = Judge()
        creator.live_tracker_model_client = judge
        tracker = store.create(name='T', workspace_id='workspace_admin', principal_id=owner, conversation_id=owner,
            probe=[step], probe_contexts=[{'observation_setup': seen.output['observation_setup']}],
            matcher={'kind': 'semantic', 'instruction': 'Match when an entry can be bought.', 'history_mode': 'current'},
            interval_seconds=900, expires_at=utcnow() + timedelta(hours=9),
            request_key='marked', stop_after_match=True)
        outcomes = []
        for index in range(4):
            state['open'] = index == 3
            worker = ToolRegistry()
            register_browser_tools(worker)
            engine = LiveTrackerEngine(store, registry=worker, runtime_store=runtime.store, model_client=judge,
                                       deliver=lambda *args: True)
            try:
                engine.check_once(*store.claim(1, now=utcnow() + timedelta(hours=index + 1)))
            finally:
                worker.run_cleanup_hooks()
            outcomes.append(store.get(tracker['id'])['last_outcome'])
        assert outcomes == ['no_match', 'no_match', 'no_match', 'matched'], store.get(tracker['id'])
        notice = store.claim_notice()
        assert notice['kind'] == 'matched' and names[1] in notice['text']
    finally:
        creator.run_cleanup_hooks()
        server.shutdown()


@pytest.mark.asyncio
async def test_ordinary_lists_add_nothing_to_a_snapshot():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_tools import _browser_snapshot_script

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        try:
            page = await browser.new_page()
            await page.set_content('''<nav><ul><li data-tip="Go back home">Home</li></ul></nav><main><ul>
                <li class="first" data-id="42" data-url="/a b/c" data-config='{"a b": 1}'>One</li>
                <li class="odd" title="Two">Two</li><li hidden data-info="Not shown here">Three</li></ul></main>''')
            assert 'marked_items' not in await page.evaluate(_browser_snapshot_script())
            await page.set_content('<table><tr aria-disabled="true"><td>A</td></tr><tr><td>B</td></tr></table>')
            rows = (await page.evaluate(_browser_snapshot_script()))['marked_items']
            assert [(row['text'], row.get('disabled', False)) for row in rows] == [('B', False), ('A', True)]
            # The only open entry of a long list stays in, and what is left out is counted.
            for count in (25, 400):
                await page.set_content('<ul>' + '<li data-info="Sales have ended">Row</li>' * count
                                       + '<li>Last <button>Buy</button></li></ul>')
                snapshot = await page.evaluate(_browser_snapshot_script())
                rows = snapshot['marked_items']
                assert rows[0]['text'] == 'Last Buy' and rows[0]['controls'] == ['Buy'], rows[0]
                assert len(rows) + snapshot['marked_items_omitted'] == count + 1
                assert (snapshot['marked_items_omitted'] == 0) is (count == 25) and len(str(rows)) < 6000
        finally:
            await browser.close()
