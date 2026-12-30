"""A controller attach failure must retain the actual signed-in browser cookie."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from urllib.request import urlopen

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1', reason='Docker E2E')


def test_sdk_attaches_existing_cookie_session_with_many_iframe_targets(tmp_path,monkeypatch):
    """The adapter must allow a real SDK attach above 50 non-tab targets."""
    import subprocess
    import time
    from playwright.sync_api import sync_playwright
    from tests.e2e.test_web_surface_contracts import _free_port
    from tests.browser_sdk_comparison import _cdp_startup_exceeds_sdk_capacity
    worker=os.environ.get('NULLION_BROWSER_USE_TEST_PYTHON')
    if not worker:pytest.skip('installed isolated SDK runtime required')
    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            body=(('<h1>Existing session</h1>'+''.join(f'<iframe src="http://127.0.0.1:{self.server.server_port}/frame?i={i}"></iframe>' for i in range(55))).encode()
                  if self.path=='/' else b'<h1>Frame</h1>')
            self.send_response(200);self.send_header('Content-Type','text/html');self.end_headers();self.wfile.write(body)
        def log_message(self,*args):pass
    site=ThreadingHTTPServer(('127.0.0.1',0),Site)
    threading.Thread(target=site.serve_forever,daemon=True).start()
    port=_free_port();endpoint=f'http://127.0.0.1:{port}';url=f'http://localhost:{site.server_port}/'
    try:
        with sync_playwright() as pw:
            context=pw.chromium.launch_persistent_context(str(tmp_path/'profile'),headless=True,
                args=[f'--remote-debugging-port={port}','--site-per-process'])
            try:
                context.add_cookies([{'name':'session','value':'existing','url':url}])
                page=context.new_page();page.goto(url,wait_until='load')
                deadline=time.monotonic()+5
                while True:
                    with urlopen(endpoint+'/json/list',timeout=3) as wire:targets=json.load(wire)
                    if len(targets)>50 or time.monotonic()>deadline:break
                    page.wait_for_timeout(100)
                assert len(targets)>50,[(t['type'],t['url']) for t in targets]
                assert not _cdp_startup_exceeds_sdk_capacity(endpoint)
                script='''import asyncio,sys
from browser_use import Browser
async def main():
    browser=Browser(cdp_url=sys.argv[1],keep_alive=True,enable_default_extensions=False)
    try:
        await asyncio.wait_for(browser.start(),20)
        assert browser.session_manager.get_all_page_targets()
        print('ATTACHED_EXISTING_BROWSER')
    finally:
        await asyncio.wait_for(browser.stop(),5)
asyncio.run(main())
'''
                env={**os.environ,'ANONYMIZED_TELEMETRY':'false'}
                result=subprocess.run([worker,'-c',script,endpoint],capture_output=True,text=True,timeout=35,env=env)
                assert result.returncode==0 and 'ATTACHED_EXISTING_BROWSER' in result.stdout,(result.stdout,result.stderr)
                assert not page.is_closed()
                assert any(c['name']=='session' and c['value']=='existing' for c in context.cookies(url))
            finally:context.close()
    finally:site.shutdown();site.server_close()


@pytest.mark.parametrize('failure', ['capacity','root_stalled','captured_alternate','verified_alternate'])
def test_interrupted_controller_uses_the_same_signed_in_browser(tmp_path, monkeypatch, source_summary_model_reply, failure, work_states):
    from playwright.sync_api import sync_playwright
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.e2e.test_web_surface_contracts import _free_port
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path,monkeypatch)
    release_results = threading.Event()
    scoped_tools = []
    has_alternate = failure == 'captured_alternate'
    verify_alternate = failure == 'verified_alternate'
    raw_alternate = 'Opción verificada: 37 USD. Salida 17:10.'
    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            signed_in = 'session=existing' in self.headers.get('Cookie', '')
            if self.path == '/alternate':
                body = f'<main><p>{raw_alternate}</p></main>'.encode()
            elif self.path in {'/verified', '/mismatch'}:
                actual = "CUZ → NYC · 2027-02-11" if self.path == '/verified' else "CUZ → NYC · 2027-02-12"
                price = "$37" if self.path == '/verified' else "$999"
                rows = "".join(f'<article><h3>{name}</h3><p class="price">{price}</p><button>Ver oferta</button></article>'
                               for name in ("Opción directa", "Salida dos", "Salida tres", "Salida cuatro", "Salida cinco"))
                body = f'<div id="itinerary">{actual}</div><main id="options">{rows}</main>'.encode()
            elif not signed_in:
                body = b'<h1>LOGIN_REQUIRED</h1>'
            elif self.path == '/results':
                release_results.wait(20)
                time.sleep(.35)
                body = b'<article><h3>Protected option</h3><p>37 USD</p><a href="/detail">Option A</a></article>'
            else:
                body = b"""<h1>SIGNED_IN</h1><a href="#options">Show results</a>
                <section id="options"><h2>Available options</h2></section>
                <script>fetch('/results').then(r => r.text()).then(text => {
                  document.querySelector('#options').insertAdjacentHTML('beforeend', text);
                });</script>"""
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # A former worker page closed while the response was pending.
        def log_message(self,*args):pass
    site = ThreadingHTTPServer(('127.0.0.1',0),Site)
    threading.Thread(target=site.serve_forever,daemon=True).start()
    url = f'http://localhost:{site.server_port}/'
    port = _free_port()
    stalled_server = None
    if failure == 'root_stalled':
        from websockets.sync.server import serve
        def silent(connection):
            try:
                for _ in connection: pass
            except Exception: pass
        stalled_server = serve(silent, '127.0.0.1', 0)
        threading.Thread(target=stalled_server.serve_forever, daemon=True).start()
    class Proxy(BaseHTTPRequestHandler):
        def do_GET(self):
            with urlopen(f'http://127.0.0.1:{port}'+self.path,timeout=3) as response: raw=response.read()
            if self.path=='/json/list' and failure in {'capacity','captured_alternate','verified_alternate'}: raw=json.dumps(json.loads(raw)*55).encode()
            if self.path=='/json/version' and failure=='root_stalled':
                value=json.loads(raw);value['webSocketDebuggerUrl']=f'ws://127.0.0.1:{stalled_server.socket.getsockname()[1]}/devtools/browser/stalled'
                raw=json.dumps(value).encode()
            self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(raw)
        def do_PUT(self):
            from urllib.request import Request
            with urlopen(Request(f'http://127.0.0.1:{port}'+self.path,method='PUT'),timeout=3) as response:raw=response.read()
            self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(raw)
        def log_message(self,*args):pass
    proxy = ThreadingHTTPServer(('127.0.0.1',0),Proxy)
    threading.Thread(target=proxy.serve_forever,daemon=True).start()
    monkeypatch.setenv('NULLION_CODE_MODE','on')
    if has_alternate:
        monkeypatch.setenv('NULLION_RESEARCH_MODEL_CALLS','6')
    monkeypatch.setenv('NULLION_BROWSER_BACKEND','cdp')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL',f'http://127.0.0.1:{proxy.server_port}')
    monkeypatch.setenv('NULLION_BROWSER_USE_CDP_URL','http://127.0.0.1:1')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE','false')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS','true')
    registry = ToolRegistry()
    class Model:
        phase = 0
        blocked_synthesis = False
        worker_observations = []
        def create(self,**kwargs):
            if self.blocked_synthesis:
                raise TimeoutError('fixture model unavailable after the browser read')
            if any(t['name']=='record_browser_evidence' for t in kwargs.get('tools',[])):
                # A model outage interrupts the worker after first capture. An
                # unrelated profile would see LOGIN_REQUIRED on this page.
                self.worker_observations.append('SIGNED_IN' in json.dumps(kwargs['messages']))
                raise TimeoutError('fixture browser model interrupted')
            protocol=workflow_provider_reply(kwargs,completion=True)
            if protocol is not None:return protocol
            summary=source_summary_model_reply(kwargs)
            if summary is not None:return summary
            if not kwargs.get('tools'):return text('{}')
            self.phase+=1
            if self.phase==1:return call('request_tool_scope',{'capabilities':['web'],'tool_names':['browser_run_task'],'required_tool_names':['browser_run_task']})
            if self.phase==2:return call('browser_run_task',{'task':'Read the protected option from the existing browser session.','url':url})
            if self.phase==3:
                # The first call performs the registered native read preflight.
                # Exercise the active controller after inspecting the native preflight.
                assert 'native_read_preflight' in json.dumps(kwargs['messages'])
                return call('browser_run_task',{'task':'Read the protected option from the existing browser session.','url':url,
                    'execution_kind':'adaptive_interaction','interaction_reason':'Inspect the protected session after its native read.'})
            if self.phase==4:
                assert 'browser_interaction_stalled' in json.dumps(kwargs['messages'])
                return call('request_tool_scope', {'capabilities':['web'],
                    'tool_names':['browser_navigate','browser_extract_text','browser_extract_items','browser_read_pages'],
                    'required_tool_names':['browser_navigate']})
            if self.phase==5 and has_alternate:
                return call('browser_read_pages', {'pages':[{'url':f'http://127.0.0.1:{site.server_port}/alternate',
                    'read_kind':'text'}]})
            if self.phase==5 and verify_alternate:
                pages = []
                for path in ('verified', 'mismatch'):
                    pages.append({'url':f'http://127.0.0.1:{site.server_port}/{path}', 'read_kind':'items',
                        'selector':'#options','ready_selector':'#options article .price',
                        'verify_records': {'context':[{'selector':'#itinerary','text':'CUZ → NYC · 2027-02-11'}],
                                           'row_selector':'article','fields':{'title':'h3','price_text':'.price'}}})
                self.blocked_synthesis = True
                return call('browser_read_pages', {'pages':pages,'independent_pages':True})
            if self.phase==5:
                return call('code_mode', {'tool_names':['browser_navigate','browser_extract_text'], 'code':
                    f"call_tool('browser_navigate', {{'url': {url!r}}})\n"
                    "call_tool('browser_extract_text', {})['output']['text']"})
            if self.phase==6 and has_alternate:
                assert raw_alternate in json.dumps(kwargs['messages'], ensure_ascii=False)
                self.blocked_synthesis = True
                raise TimeoutError('fixture report model interrupted')
            if self.phase==6:
                assert 'SIGNED_IN' in json.dumps(kwargs['messages'])
                return text('I opened the search but there are no results.')
            if self.phase==7:
                assert 'A successful navigation' in json.dumps(kwargs['messages'])
                scoped_tools.extend(tool['name'] for tool in kwargs['tools'])
                release_results.set()
                return call('browser_extract_items', {'selector':'#options','ready_selector':'#options:has(a[href])'})
            assert self.phase==8 and '37 USD' in json.dumps(kwargs['messages'])
            return text('Signed-in session retained. Protected option: 37 USD.')
    model=Model()
    try:
        with sync_playwright() as pw:
            context = pw.chromium.launch_persistent_context(str(tmp_path/'user-profile'),headless=True,
                args=[f'--remote-debugging-port={port}'])
            try:
                context.add_cookies([{'name':'session','value':'existing','url':url}])
                user_page=context.new_page();user_page.goto(url)
                assert 'SIGNED_IN' in user_page.inner_text('body')
                register_browser_tools(registry,policy=BrowserPolicy(),model_client_getter=lambda:model)
                with TestClient(create_app(runtime,AgentOrchestrator(model_client=model),registry)) as client:
                    response=client.post('/api/chat',json={'text':'既存のログイン済みブラウザで選択肢を読んで','conversation_id':'web:shared-login'})
                turns=[e for e in runtime.store.list_conversation_events('web:shared-login') if e.get('event_type')=='conversation.chat_turn']
                results=turns[-1]['tool_results']
                assert response.status_code==200 and '37' in response.json()['text'], json.dumps({
                    "reply":response.json()['text'], "scope":scoped_tools,
                    "items": [(row['status'], row.get('error'), row.get('output'))
                              for row in results if row['tool_name']=='browser_extract_items'],
                })
                assert 'LOGIN_REQUIRED' not in response.json()['text'] and 'could not attach' not in response.json()['text']
                assert not user_page.is_closed()
                assert any(c['name']=='session' and c['value']=='existing' for c in context.cookies(url))
                handoff = next(r['output'] for r in results if r['tool_name']=='browser_run_task'
                    and r['output'].get('continuation', {}).get('preserve_session') is True)
                assert handoff['continuation']['source_readiness_required'] is True
                assert handoff['elapsed_seconds'] < 20
                assert handoff['backend'] == 'crawl4ai'
                assert 'browser_run_task' not in handoff['continuation']['tool_names']
                assert model.worker_observations == [True], model.worker_observations
                if verify_alternate:

                    visible = response.json()['text']
                    assert "Opción directa" in visible and "$37" in visible and "$999" not in visible
                    assert "localhost" in visible and "127.0.0.1" in visible
                    assert turns[-1].get("response_fulfilled") is False
                    # The preflight visit of the task's own page is an earlier batch.
                    records = next(r["output"] for r in results if r["tool_name"] == "browser_read_pages"
                                   and r["output"]["requested_pages"] == 2)
                    assert records["completed_pages"] == 1
                    assert {page["failure_reason"] for page in records["pages"] if page["status"] == "failed"} == {
                        "source_context_unverified"}
                    snapshots = work_states["web:shared-login"]["browser_provider_snapshots"]
                    assert len(snapshots) == 1 and snapshots[0]["context"] == ["CUZ → NYC · 2027-02-11"]
                    assert snapshots[0]["captured_at"] > 0
                    assert snapshots[0]["records"] == [{"title": name, "price_text": "$37"} for name in
                        ("Opción directa", "Salida dos", "Salida tres", "Salida cuatro", "Salida cinco")]
                    assert visible.count("Salida cinco") == 1
                    return
                if has_alternate:
                    assert response.json()["text"].count(raw_alternate) == 1
                    assert "localhost" in response.json()["text"] and "SIGNED_IN" not in response.json()["text"]
                    assert '999 USD' not in response.json()['text']
                    assert '127.0.0.1' in response.json()['text']
                    assert turns[-1].get('response_fulfilled') is False
                    return
                assert any(r['tool_name']=='browser_extract_text' and r['status']=='completed'
                    and not r['output']['observation_readiness']['verified'] for r in results)
                rows = next(r['output'] for r in results if r['tool_name']=='browser_extract_items'
                    and r['status']=='completed')
                assert rows['observation_readiness']['verified'] is True
                assert '37 USD' in json.dumps(rows['items'])
            finally:context.close()
    finally:
        release_results.set()
        site.shutdown();site.server_close();proxy.shutdown();proxy.server_close()
        if stalled_server is not None:stalled_server.shutdown()


LAST_PAGE = """<!doctype html><html lang="en"><title>Checkout</title><h1>Your order</h1>
    <ul><li>Night concert, standing</li><li>Quantity <input name="number" value="2" aria-label="Quantity"></li></ul>
    <p>Total <b>$104</b>.<b>50</b></p><p><s>$120.00</s></p><p>Card ending in 4242</p><p>Held for <span id="left">9:59</span></p>
    <form method="post" action="/orders"><input type="hidden" name="token">
    <label><input type="checkbox" name="terms" required> I accept the <a href="/terms">terms</a></label>
    <label><input type="checkbox" name="news"> Send me news</label>
    <button>Place order</button></form>
    <script>let left = 599; setInterval(() => { document.getElementById('left').textContent = '9:' + --left % 60; }, 300)</script>"""


class Shop(BaseHTTPRequestHandler):
    cookies, orders, last_page = [], [], LAST_PAGE

    def do_POST(self):
        if self.path == "/early":
            self.orders.append("early")
            self.send_response(204)
            return self.end_headers()
        self.orders.append(self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode())
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"<title>Thank you</title><h1>Order 7731 confirmed</h1>")

    def do_GET(self):
        if self.path.startswith("/checkout"):
            moved = self.last_page.startswith("/")
            self.send_response(302 if moved else 200)
            self.send_header(*(("Location", self.last_page) if moved else ("Content-Type", "text/html; charset=utf-8")))
            self.end_headers()
            return moved or self.wfile.write(self.last_page.encode())
        if self.path == "/api/session":
            return self.send_error(404)
        if self.path == "/basket":
            self.cookies.append(self.headers.get("Cookie"))
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Set-Cookie", "basket=7")
        self.end_headers()
        self.wfile.write("<title>かご</title><h1>かご</h1>".encode())

    def log_message(self, *_):
        pass


def _tabs(endpoint):
    with urlopen(endpoint + "/json/list", timeout=5) as answer:
        return [row["url"] for row in json.load(answer) if row["type"] == "page"]


@pytest.fixture
def shop(tmp_path, monkeypatch):
    from playwright.sync_api import sync_playwright

    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation, ToolRegistry
    from tests.e2e.test_web_surface_contracts import _free_port

    port = _free_port()
    endpoint = f"http://127.0.0.1:{port}"
    for key, value in {"NULLION_HOME": str(tmp_path / "home"), "NULLION_BROWSER_BACKEND": "cdp",
                       "NULLION_BROWSER_CDP_URL": endpoint}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("NULLION_BROWSER_HEADLESS", raising=False)
    monkeypatch.setattr(Shop, "cookies", [])
    monkeypatch.setattr(Shop, "orders", [])
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE)
    policy = BrowserPolicy()
    policy.block_private = False
    registry = ToolRegistry()
    register_browser_tools(registry, policy=policy)
    tools = registry.get_resumable_resource("browser_plugin")
    call = ToolInvocation("open", "browser_run_task", "fixture", {}, flow_context={"browser_session_scope": "s"})
    with ThreadingHTTPServer(("127.0.0.1", 0), Shop) as server, sync_playwright() as playwright:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        context = playwright.chromium.launch_persistent_context(
            tmp_path / "browser", headless=True, channel="chromium", args=[f"--remote-debugging-port={port}"])
        yield tools, registry, call, endpoint, f"http://127.0.0.1:{server.server_port}"
        context.close()
        server.shutdown()


def _looks_visible(monkeypatch):
    """The container has no screen. Only what the browser says about that differs from a person's computer."""
    from nullion.plugins.browser_plugin import person_tab

    read = person_tab._read_json_url
    monkeypatch.setattr(person_tab, "_read_json_url", lambda url: {**read(url), "User-Agent": "Chrome"})


def test_the_page_opens_with_the_same_cookies_and_no_cleanup_closes_it(shop, monkeypatch):
    from nullion.tools import ToolInvocation

    tools, registry, call, endpoint, site = shop
    _looks_visible(monkeypatch)
    before = registry.invoke(ToolInvocation("go", "browser_navigate", "fixture", {"url": site + "/item"}, flow_context=call.flow_context))
    assert before.status == "completed", before
    opened = tools.open_for_person(call, site + "/basket")
    assert opened.status == "completed" and opened.output == {"opened_for_person": True, "page_url": site + "/basket"}, opened
    after = registry.invoke(ToolInvocation("on", "browser_navigate", "fixture", {"url": site + "/next"}, flow_context=call.flow_context))
    assert after.status == "completed", after
    # The shared default session takes one of the person's tabs, usually the newest. Not this one.
    shared = registry.invoke(ToolInvocation(
        "shared", "browser_navigate", "fixture", {"url": site + "/shared", "session_id": "agent-browser-default"}))
    assert shared.status == "completed" and site + "/shared" in _tabs(endpoint), shared
    tools.close_tracked_sessions()
    tabs = _tabs(endpoint)
    assert site + "/basket" in tabs and site + "/next" not in tabs, tabs
    assert Shop.cookies == ["basket=7"]


def test_a_hidden_browser_says_so_and_opens_nothing(shop, monkeypatch):
    tools, _, call, endpoint, site = shop
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.person_tab import open_tab_for_person
    from nullion.tools import ToolRegistry

    before = _tabs(endpoint)
    # Tasks can run hidden although a browser also answers at the usual address. That one has another cart.
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "auto")
    monkeypatch.setenv("NULLION_BROWSER_HEADLESS", "true")
    hidden = ToolRegistry()
    register_browser_tools(hidden, policy=tools._policy)
    for used in (tools, hidden.get_resumable_resource("browser_plugin")):
        answer = used.open_for_person(call, site + "/basket")
        assert answer.status == "failed" and answer.output == {"opened_for_person": False, "reason": "no_visible_browser"}, answer
    assert open_tab_for_person(site + "/basket", "https://browser.example") == "no_visible_browser"
    hidden.run_cleanup_hooks()
    assert _tabs(endpoint) == before and not Shop.cookies


def test_the_usual_address_rules_hold(shop, monkeypatch):
    from nullion.plugins.browser_plugin import person_tab

    tools, _, call, endpoint, site = shop
    _looks_visible(monkeypatch)
    before = _tabs(endpoint)
    assert tools.open_for_person(call, "file:///etc/hosts").output["reason"] == "address_refused"

    async def own_page(_url):
        return "refused"

    monkeypatch.setattr(person_tab, "find_own_page_refusal", own_page)
    assert tools.open_for_person(call, site + "/settings").output["reason"] == "own_page"
    # A link whose press waits for the person's yes is not opened this way either.
    tools._held_links[tools._link_key(call, site + "/pay")] = {"url": site, "control": {}, "why": "pays"}
    held = dict(tools._held_links)
    assert tools.open_for_person(call, site + "/pay").output["reason"] == "needs_the_persons_press"
    assert tools._held_links == held and not tools._held_presses
    assert _tabs(endpoint) == before


@pytest.fixture
def order(shop, monkeypatch):
    """The last page of an order, read for the card. `press` is what follows the person's yes."""
    from nullion.plugins.browser_plugin import browser_tools, order_page
    from nullion.tools import ToolInvocation

    tools, _, _, endpoint, site = shop
    monkeypatch.setattr(browser_tools, "_principal_allows_private_host_navigation", lambda who: who == "fixture")

    def prepare():
        got = tools.prepare_order(ToolInvocation("a", "browser_run_task", "fixture", {}), site + "/checkout/last", "Place order")
        assert got.status == "completed", got
        return got.output

    def press(card, *, mark=True, who="fixture", ticks=True, whole=False):
        shown = [{"place": row["place"], "text": row["text"]} for row in card["places"]
                 if any(part in row["text"] for part in ("Night concert", "Total", "4242")) or row.get("label") == "Quantity"]
        assert len(shown) == 4, card["places"]
        box = next((row["place"] for row in card["boxes"] if row["required"]), None) if ticks else None
        return tools.place_order(ToolInvocation("b", "browser_run_task", who, {}, flow_context={
            "_order_press": {"tab": card["order_tab"]}} if mark else {}), card["order_tab"], shown, box, whole=whole)

    yield prepare, press, tools, endpoint
    for tab in [*order_page._kept, *order_page._used]:
        order_page.close(tab)


def test_the_last_page_is_read_without_a_press_and_then_ordered_once(order):
    prepare, press, tools, endpoint = order
    card = prepare()
    assert not Shop.orders and not card["truncated"] and card["payment_field_empty"] is False
    assert card["button"]["why"] == "says_so" and card["button"]["control"] == "Place order"
    texts = {row["text"]: row for row in card["places"]}
    assert "Total $104.50" in texts and texts["$120.00"]["struck"] and texts["2"]["label"] == "Quantity"
    assert [(row["text"], row["required"], row["checked"], len(row["links"])) for row in card["boxes"]] == [
        ("I accept the terms", True, False, 1), ("Send me news", False, False, 0)]
    done = press(card)
    assert done.status == "completed" and done.output["certain"] and not done.output["other_tab"], done
    assert "Order 7731 confirmed" in done.output["page"]["text"]
    assert Shop.orders == ["token=&terms=on"]
    assert press(card).output["reason"] == "already_used" and len(Shop.orders) == 1
    assert any(url.endswith("/orders") for url in _tabs(endpoint))  # The person may still have to do something there.
    tools.close_order(card["order_tab"])
    assert not any(url.endswith("/orders") for url in _tabs(endpoint))


@pytest.mark.parametrize("was,now,reason", [
    ("<b>50</b>", "<b>75</b>", "shown_changed"),
    ("<b>$104</b>.<b>50</b>", "<b>$120.00</b>", "shown_changed"),  # A price that stood on the page before.
    ("Night concert, standing", "Night concert, balcony", "shown_changed"),
    ('value="2"', 'value="3"', "shown_changed"),
    ("4242", "1881", "shown_changed"),
    ("Send me news", "Add insurance", "boxes_changed"),
    ('name="news"', 'name="news" checked', "boxes_changed"),
    ("<button>", '<label><input type="checkbox" required> Withdrawal ends</label><button>', "boxes_changed"),
    # The shop changes something in the moment the box is ticked.
    ("<button>", """<script>document.forms[0].terms.onchange = () => { document.querySelector('b').textContent = '$109'; }</script><button>""",
     "shown_changed"),
    ("<button>", "<script>document.forms[0].terms.onchange = () => { document.forms[0].news.checked = true; }</script><button>", "boxes_changed"),
    ("Place order", "Pay later", "button_not_clear"),
    ("<button>", "<button disabled>", "button_covered"),
    (LAST_PAGE, "/basket", "another_page"),
])
def test_a_change_after_the_card_orders_nothing(order, monkeypatch, was, now, reason):
    prepare, press, _, _ = order
    card = prepare()
    monkeypatch.setattr(Shop, "last_page", Shop.last_page.replace(was, now))
    done = press(card)
    assert done.status == "failed" and done.output["pressed"] is False and done.output["reason"] == reason, done
    assert press(card).output["reason"] == "already_used"
    assert Shop.orders == []


@pytest.mark.parametrize("was,now", [
    ("<button>", "<p>Booking fee $10.00, to pay $114.50</p><button>"), ("<button>", "<p>To pay 114.50</p><button>"),
    # The fee comes in the moment the box is ticked.
    ("<button>", """<p></p><script>document.forms[0].terms.onchange = () => { document.querySelector('form p').textContent = 'Fee $10.00'; }</script><button>"""),
])
def test_without_a_card_a_new_amount_on_the_page_orders_nothing(order, monkeypatch, was, now):
    prepare, press, _, _ = order
    card = prepare()
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE.replace(was, now))
    done = press(card, whole=True)
    assert done.output["pressed"] is False and done.output["reason"] == "amounts_changed" and Shop.orders == [], done


def test_without_a_card_an_unchanged_page_is_ordered_once(order):
    prepare, press, _, _ = order
    assert press(prepare(), whole=True).output["pressed"] and Shop.orders == ["token=&terms=on"]


@pytest.mark.parametrize("layout", ["inline", "block"])
def test_a_box_says_everything_that_stands_beside_it_and_a_chosen_extra_is_seen(order, monkeypatch, layout):
    prepare, _, _, _ = order
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE.replace("<button>", """
        <label><input type="checkbox" required aria-label="I accept the terms"> I accept the terms and the newsletter</label>
        <label><input type="checkbox" checked aria-label="Same address"> Protect my order</label>
        <label><input type="checkbox"> """ + "long " * 500 + """</label>
        <label style="display: LAYOUT"><input type="radio" name="cover" checked> With ticket insurance</label>
        <label style="display: LAYOUT"><input type="radio" name="cover"> Without</label><button>""".replace("LAYOUT", layout)))
    card = prepare()
    boxes = {row["text"]: row["cut"] for row in card["boxes"]}
    assert boxes.get("I accept the terms and the newsletter") is False and boxes.get("Same address / Protect my order") is False, boxes
    assert [text[:4] for text, cut in boxes.items() if cut] == ["long"]
    # Only the chosen one of the two counts as text of the order. A page with a text too long to show in full gets no order.
    counts = {row["text"] for row in card["places"] if row.get("chosen") is not False}
    assert "With ticket insurance" in counts and "Without" not in counts and card["truncated"], card["places"]


def test_a_line_loses_only_what_is_crossed_out_in_it(order, monkeypatch):
    prepare, press, _, _ = order
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE.replace("<button>", """<p>Ticket insurance <s>$25</s>$20</p>
        <div>To pay<div><del>$120</del></div><div><b>$104</b>.<b>50</b></div></div><p><span style="display: none">$7</span><s>$9</s> free</p>
        <p>Service <s><span style="display: inline-block">$3</span></s></p><button>"""))
    card = prepare()
    texts = {row["text"]: row.get("struck", False) for row in card["places"]}
    assert texts["Ticket insurance $20"] is texts["free"] is False and texts["$120.00"] is True, texts
    assert not any("$7" in text or "$9" in text or "$25" in text for text in texts), texts
    assert "$104.50" in texts and texts["$120"] is True and texts["Service $3"] is False, texts  # That line isn't drawn through $3.
    # The last look before the click reads these lines in the same way.
    assert press(card, whole=True).output["pressed"] and Shop.orders == ["token=&terms=on"]


def test_every_choice_of_the_page_is_named_with_its_state(order, monkeypatch):
    prepare, press, _, _ = order
    page = LAST_PAGE.replace("<button>", """
        <fieldset><legend>Ticket insurance</legend><label><input type="radio" name="cover" value="1" checked> Yes</label>
        <label><input type="radio" name="cover" value="0"> No</label></fieldset>
        <label for="care">Care plan</label><select id="care" style="display: none"><option>None<option selected>Two years, $9</select>
        <div role="radiogroup" aria-label="Wrapping"><span role="radio">Gift box</span><span role="radio" aria-checked="false">Plain</span></div>
        <input type="radio" id="own" name="more" value="a" checked hidden><label for="own">Phone cover</label>
        <input type="checkbox" name="gift" value="card" checked hidden><span role="checkbox">Priority service</span><span role="button" aria-pressed="true">Donate $1</span><button>""")
    monkeypatch.setattr(Shop, "last_page", page)
    card = prepare()
    states = {(row["group"], row["text"]): row["selected"] for row in card["choices"]}
    assert states == {("Ticket insurance", "Yes"): True, ("Ticket insurance", "No"): False, ("Care plan", "Two years, $9"): True,
                      ("Wrapping", "Gift box"): None, ("Wrapping", "Plain"): False, ("", "Priority service"): None, ("", "Donate $1"): True,
                      ("", "Phone cover"): True, ("", "gift card"): True}, card["choices"]
    # Another state after the check orders nothing.
    monkeypatch.setattr(Shop, "last_page", page.replace('aria-pressed="true"', 'aria-pressed="false"'))
    assert press(card).output["reason"] == "choice_changed" and Shop.orders == []


def test_the_only_order_button_is_found_without_its_name(order, shop, monkeypatch):
    from nullion.tools import ToolInvocation

    _, press, tools, endpoint = order
    call = ToolInvocation("a", "browser_run_task", "fixture", {})
    extra = '<button type="button">Show details</button>'
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE + extra)
    found = tools.prepare_order(call, shop[4] + "/checkout/last")
    assert found.status == "completed" and found.output["button"]["control"] == "Place order", found
    before = sorted(_tabs(endpoint))
    for page in (LAST_PAGE + "<button>Pay now</button>", LAST_PAGE.replace("Place order", "Show details")):
        monkeypatch.setattr(Shop, "last_page", page)
        unclear = tools.prepare_order(call, shop[4] + "/checkout/last")
        assert unclear.output == {"reason": "button_not_clear"} and sorted(_tabs(endpoint)) == before, unclear
    assert Shop.orders == []
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE + extra)
    assert press(found.output).output["pressed"] and Shop.orders == ["token=&terms=on"]


def test_an_order_needs_the_runtimes_mark_and_the_required_box(order):
    prepare, press, _, _ = order
    card = prepare()
    assert press(card, mark=False).output["reason"] == press(card, who="member").output["reason"] == "not_allowed"
    assert press(card, ticks=False).output["reason"] == "boxes_changed"
    assert Shop.orders == []


def test_only_one_press_and_a_form_that_sends_itself_later(order, monkeypatch):
    """Shops often fetch something first and then send the form themselves. A second button is another press."""
    prepare, press, _, _ = order
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE + """<button id="more" onclick="fetch('/orders', {method: 'POST', body: 'more'})">Buy insurance</button>
        <script>document.forms[0].onsubmit = event => { if (event.submitter) { event.preventDefault();
            setTimeout(() => { more.click(); setTimeout(() => document.forms[0].requestSubmit(), 100); }, 200); } }</script>""")
    done = press(prepare())
    assert done.output["pressed"] and Shop.orders == ["token=&terms=on"], (done, Shop.orders)


FORM = "document.forms[0]"
ADDRESSES = """<div role="radiogroup"><div role="radio" aria-checked="true">12 Elm Street</div>
    <div role="radio" aria-checked="false">9 Oak Road</div></div>"""


@pytest.mark.parametrize("script,orders,pressed,certain", [
    # The shop orders when the button goes down and renames it. That is never "not pressed".
    (FORM + """.elements[3].onpointerdown = event => { fetch('/early', {method: 'POST', keepalive: true});
        event.target.textContent = 'Processing'; }""", ["early"], True, False),
    # The total changes and changes back during the press.
    ("""const total = document.querySelector('b'); addEventListener('mousedown', () => { total.textContent = '$109'; });
        addEventListener('mouseup', () => setTimeout(() => { total.textContent = '$104'; }));
        addEventListener('pointerup', () => { total.textContent = '$104'; })""", [], True, False),
    ("addEventListener('pointerdown', () => { document.querySelector('b').textContent = '$109'; })", [], True, False),
    # The focus jumps to the order button before the key for the box.
    (FORM + """.terms.addEventListener('focus', () => setTimeout(() => """ + FORM + """.elements[3].focus()))""", [], False, False),
    # The form sends itself when the box is ticked, once as an event that can be held and once without one.
    (FORM + ".terms.onchange = () => " + FORM + ".requestSubmit()", [], False, False),
    (FORM + ".terms.onchange = () => " + FORM + ".submit()", ["token=&terms=on"], True, False),
    # The shop asks once more.
    (FORM + ".onsubmit = () => confirm('Really order?')", [], True, True),
])
def test_what_a_shop_does_during_the_press_is_told_as_it_is(order, monkeypatch, script, orders, pressed, certain):
    prepare, press, _, _ = order
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE + f"<script>{script}</script>")
    done = press(prepare()).output
    assert (Shop.orders, done["pressed"], done.get("certain", False)) == (orders, pressed, certain), done
    if "confirm" in script:
        assert done["asked"] == ["Really order?"]


def test_an_order_that_goes_on_in_another_tab_is_told_and_sent_once(order, monkeypatch):
    prepare, press, _, _ = order
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE.replace('action="/orders"', 'action="/orders" target="_blank"'))
    card = prepare()
    done = press(card)
    assert done.output["pressed"] and done.output["other_tab"] and Shop.orders == ["token=&terms=on"], (done, Shop.orders)
    assert press(card).output["reason"] == "already_used" and len(Shop.orders) == 1


def test_a_click_without_a_receipt_is_never_certain_and_never_repeated(order, monkeypatch):
    from playwright.async_api import ElementHandle

    prepare, press, _, _ = order
    card, click, clicks = prepare(), ElementHandle.click, []

    async def lost(self, **kw):
        await click(self, **kw)
        if not kw.get("trial"):
            clicks.append(kw)
            raise TimeoutError("no receipt")

    monkeypatch.setattr(ElementHandle, "click", lost)
    done = press(card)
    assert done.output["pressed"] and done.output["certain"] is False, done
    assert press(card).output["reason"] == "already_used"
    assert Shop.orders == ["token=&terms=on"] and len(clicks) == 1


def test_another_address_stops_the_order_although_every_text_is_the_same(order, monkeypatch):
    prepare, press, _, _ = order
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE + ADDRESSES)
    card = prepare()
    chosen = {row["text"]: row.get("chosen") for row in card["places"]}
    assert (chosen["12 Elm Street"], chosen["9 Oak Road"], chosen["Your order"]) == (True, False, None)
    other = ADDRESSES.replace('"true"', '"x"').replace('"false"', '"true"').replace('"x"', '"false"')
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE + other)
    assert press(card).output["reason"] == "choice_changed" and Shop.orders == []


def test_the_time_limit_never_closes_a_tab_whose_order_has_begun(order):
    from nullion.plugins.browser_plugin import order_page

    prepare, press, _, endpoint = order
    card = prepare()
    assert press(card).output["pressed"]
    order_page._expire(card["order_tab"])
    assert any(url.endswith("/orders") for url in _tabs(endpoint))
    late = prepare()
    order_page._expire(late["order_tab"])
    assert press(late).output["reason"] == "already_used" and len(Shop.orders) == 1


def test_a_second_real_click_is_held_while_the_page_is_busy(shop):
    import subprocess
    import sys

    from nullion.plugins.browser_plugin.press_guard import arm_script, order_page_script, verdict_script

    _, _, _, endpoint, site = shop
    script = "const free = Date.now() + 700; while (Date.now() < free);"
    done = """<script>document.forms[0].onsubmit = event => { event.preventDefault(); window.sent = (window.sent || 0) + 1; """ + script + "}</script>"
    Shop.last_page = LAST_PAGE + done
    code = """import sys, json
from playwright.sync_api import sync_playwright
endpoint, site, read, arm, verdict = json.loads(sys.stdin.read())
with sync_playwright() as playwright:
    page = playwright.chromium.connect_over_cdp(endpoint).contexts[0].new_page()
    page.goto(site + "/checkout/last")
    page.evaluate("document.forms[0].terms.checked = true")
    button = page.evaluate(read)["buttons"][0]
    page.evaluate(arm.replace('"AMOUNTS"', json.dumps(button["amounts"])))
    page.get_by_role("button").dblclick()
    print(json.dumps([page.evaluate("window.sent"), page.evaluate(verdict)]))
    page.close()
"""
    arm = arm_script(allowed=True, single=True, confirmed={"control": "Place order", "amounts": "AMOUNTS", "url": site})
    ran = subprocess.run([sys.executable, "-c", code], text=True, capture_output=True, timeout=60, input=json.dumps(
        [endpoint, site, order_page_script("Place order"), arm, verdict_script()]))
    sent, seen = json.loads(ran.stdout or f'["{ran.returncode}", {{}}]')
    assert sent == 1 and seen["passed"] and seen["held"]["why"] == "already_pressed", ran.stderr


@pytest.mark.parametrize("page,control,reason", [
    ("Place order", "Pay now", "button_not_clear"), ("<button>Place order</button>", "Place order", "button_not_clear"),
    ("Show details", "Show details", "button_not_an_order")])
def test_an_unclear_button_gives_no_card(order, shop, monkeypatch, page, control, reason):
    from nullion.tools import ToolInvocation

    _, _, tools, endpoint = order
    monkeypatch.setattr(Shop, "last_page", LAST_PAGE + page if page.startswith("<") else LAST_PAGE.replace("Place order", page))
    before = _tabs(endpoint)
    got = tools.prepare_order(ToolInvocation("a", "browser_run_task", "fixture", {}), shop[4] + "/checkout/last", control)
    assert got.output["reason"] == reason and _tabs(endpoint) == before and not Shop.orders, got
    acting = tools.prepare_order(ToolInvocation("a", "browser_run_task", "fixture", {}), shop[4] + "/order/submit", "Place order")
    assert acting.output["reason"] == "address_refused"
