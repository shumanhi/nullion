"""What a press sends leaves only after a clear answer that it looks something up."""
import asyncio
import json
from types import SimpleNamespace

import pytest

from nullion.plugins.browser_plugin import sent_requests
from nullion.plugins.browser_plugin.sent_requests import SentRequests, describe_request
from tests.e2e.sent_request_answers import asked_requests, judged

MAIN = object()
PAGE = SimpleNamespace(main_frame=MAIN, url="https://shop.example/")


def _request(url="https://shop.example/api/a", body="", method="POST", page=PAGE, opens=False, kind="fetch", headers=None):
    return SimpleNamespace(url=url, method=method, post_data_buffer=body.encode(), resource_type=kind, headers=headers or {},
                           frame=SimpleNamespace(page=page), is_navigation_request=lambda: opens)


def _sent(answer, asked=None, **options):
    async def ask(messages, tools, system):
        if asked is not None:
            asked.append(asked_requests(messages))
        return answer(messages) if callable(answer) else answer

    return SentRequests(ask, **options)


def test_the_question_holds_names_and_never_a_value():
    form = describe_request(_request("https://shop.example/x?q=geheim-1", "name=geheim-2&menge=3",
                                     headers={"content-type": "application/x-www-form-urlencoded"}))
    data = describe_request(_request(body=json.dumps({"kunde": {"name": "geheim-3"}, "liste": [{"nr": 4}]})))
    assert form["address_fields"] == ["q"] and form["fields"] == ["menge", "name"]
    assert data["fields"] == ["kunde", "liste", "name", "nr"]
    assert "geheim" not in json.dumps([form, data])


@pytest.mark.parametrize("query,reads", [("query A { x }", True), ("{ x }", True), ("mutation A { x }", False),
                                         ("fragment F on X { y } mutation A { x }", False), ("query A { x } mutation B { x }", False)])
def test_only_what_graphql_calls_a_query_is_a_read(query, reads):
    asked = []
    sent = _sent(lambda messages: judged(messages, "commits"), asked)
    sent.pressed(PAGE, {})
    assert asyncio.run(sent.may_leave(_request(body=json.dumps({"query": query})))) is reads
    assert bool(asked) is not reads


@pytest.mark.parametrize("effect,may_fill_cart,leaves", [
    ("looks_up", False, True), ("cart", False, False), ("cart", True, True), ("commits", True, False), ("cannot_tell", True, False)])
def test_what_leaves(effect, may_fill_cart, leaves):
    sent = _sent(lambda messages: judged(messages, effect), may_fill_cart=may_fill_cart)
    press = sent.pressed(PAGE, {"name": "受け取る"})
    assert asyncio.run(sent.may_leave(_request())) is leaves
    assert press.stopped == ([] if leaves else [effect])


def _raise(_messages):
    raise OSError("no provider")


@pytest.mark.parametrize("answer", [
    _raise, {"content": []}, {"content": [{"type": "text", "text": "looks_up"}]},
    {"content": [{"type": "tool_use", "name": "judge_sent_requests", "input": {"requests": []}}]},
    {"content": [{"type": "tool_use", "name": "judge_sent_requests", "input": {"requests": [{"request": 0, "effect": "other", "known_from": "request"}]}}]},
    {"content": [{"type": "tool_use", "name": "judge_sent_requests", "input": {"requests": [
        {"request": 0, "effect": "looks_up", "known_from": "request"}, {"request": 0, "effect": "cart", "known_from": "request"}]}}]}])
def test_without_a_clear_answer_nothing_leaves_and_it_is_asked_again(answer):
    asked = []
    sent = _sent(answer, asked)
    press = sent.pressed(PAGE, {})
    for _ in range(2):
        assert asyncio.run(sent.may_leave(_request())) is False
    assert len(asked) == 2 and press.stopped == ["no_answer"] * 2


def test_a_slow_answer_does_not_hold_the_page_for_ever(monkeypatch):
    monkeypatch.setattr(sent_requests, "ANSWER_SECONDS", 0.05)

    async def ask(*_):
        await asyncio.sleep(5)

    sent = SentRequests(ask)
    press = sent.pressed(PAGE, {})
    assert asyncio.run(sent.may_leave(_request())) is False and press.stopped == ["no_answer"]


def test_requests_of_one_moment_share_a_question_and_the_same_kind_is_asked_once():
    asked = []
    sent = _sent(lambda messages: judged(messages, lambda row: "cart" if row["address"].endswith("/b") else "looks_up"), asked)

    async def run():
        press = sent.pressed(PAGE, {})
        first = await asyncio.gather(*(sent.may_leave(_request(f"https://shop.example/{name}", '{"n": 1}')) for name in "aba"))
        again = await sent.may_leave(_request("https://shop.example/a", '{"n": 2}'))
        assert await sent.judged() is False
        return press, first, again

    press, first, again = asyncio.run(run())
    assert first == [True, False, True] and again is True and press.stopped == ["cart"]
    assert [len(question["requests"]) for question in asked] == [2]


def test_what_no_press_sent_is_not_judged():
    sent = _sent(_raise)

    async def leaves(**options):
        return await sent.may_leave(_request(**options))

    assert asyncio.run(leaves())  # Before any press.
    sent.pressed(PAGE, {})
    assert asyncio.run(leaves(method="GET")) and asyncio.run(leaves(kind="ping"))
    assert asyncio.run(leaves(page=SimpleNamespace(main_frame=object())))  # Another tab, which loads.
    sent.ended()
    assert asyncio.run(leaves())  # The next step is no press.


def test_a_press_ends_with_the_next_document_and_not_with_a_new_address_of_this_one():
    sent = _sent(_raise)
    sent.pressed(PAGE, {})
    sent.opened_document(MAIN)  # The page changed its address by itself.
    assert asyncio.run(sent.may_leave(_request())) is False
    opening = _request(method="GET", opens=True)
    opening.frame = SimpleNamespace(page=PAGE)
    PAGE.main_frame = opening.frame
    try:
        assert asyncio.run(sent.may_leave(opening))
        assert asyncio.run(sent.may_leave(_request())) is False  # The old document can still send.
        sent.opened_document(opening.frame)
        assert asyncio.run(sent.may_leave(_request()))
    finally:
        PAGE.main_frame = MAIN


def test_a_late_answer_belongs_to_its_own_press():
    async def run():
        go = asyncio.Event()

        async def ask(messages, tools, system):
            await go.wait()
            return judged(messages, "cart")

        sent = SentRequests(ask)
        first = sent.pressed(PAGE, {})
        late = asyncio.create_task(sent.may_leave(_request()))
        await asyncio.sleep(0)
        second = sent.pressed(PAGE, {})
        go.set()
        assert await late is False
        return first, second

    first, second = asyncio.run(run())
    assert first.stopped == ["cart"] and second.stopped == []


@pytest.mark.parametrize("known_from,questions,second", [("request", 1, True), ("control", 2, False)])
def test_an_answer_that_needs_the_control_holds_only_for_that_control(known_from, questions, second):
    """Many sites send one form for every button."""
    asked = []

    async def ask(messages, tools, system):
        asked.append(asked_requests(messages))
        return judged(messages, "looks_up" if asked[-1]["control"]["name"] == "日付" else "commits", known_from)

    async def run():
        sent = SentRequests(ask)
        found = []
        for name in ("日付", "予約", "日付"):
            sent.pressed(PAGE, {"name": name})
            found.append(await sent.may_leave(_request(body=json.dumps({"action": "a", "data": 1}))))
        return found

    assert asyncio.run(run()) == [True, second, True] and len(asked) == questions


def test_a_page_that_goes_on_sending_new_kinds_neither_holds_the_step_nor_asks_for_ever():
    async def run():
        async def ask(messages, tools, system):
            await asyncio.sleep(0.05)
            return judged(messages, "looks_up")

        sent = SentRequests(ask)
        press = sent.pressed(PAGE, {})

        async def page():
            found = []
            for number in range(20):
                found.append(asyncio.create_task(sent.may_leave(_request(f"https://shop.example/{number}"))))
                await asyncio.sleep(0.1)
            return await asyncio.gather(*found)

        sending = asyncio.create_task(page())
        await asyncio.sleep(0.01)
        started = asyncio.get_running_loop().time()
        assert await sent.judged() is True
        waited = asyncio.get_running_loop().time() - started
        return waited, await sending, press

    waited, found, press = asyncio.run(run())
    assert waited < 1 and press.questions == sent_requests.MOST_QUESTIONS
    assert found[0] is True and found[-1] is False and press.stopped[-1] == "no_answer"


def test_the_end_of_the_visit_stops_open_questions():
    async def run():
        async def ask(*_):
            await asyncio.sleep(30)

        sent = SentRequests(ask)
        sent.pressed(PAGE, {})
        held = asyncio.create_task(sent.may_leave(_request()))
        await asyncio.sleep(0.3)
        sent.close()
        return await asyncio.wait_for(held, 2)

    assert asyncio.run(run()) is False


def test_the_same_kind_waits_for_the_question_that_is_open():
    asked = []

    async def run():
        async def ask(messages, tools, system):
            asked.append(asked_requests(messages))
            await asyncio.sleep(0.6)
            return judged(messages, "looks_up")

        sent = SentRequests(ask)
        sent.pressed(PAGE, {})
        held = []
        for _ in range(5):
            held.append(asyncio.create_task(sent.may_leave(_request())))
            await asyncio.sleep(0.1)
        return await asyncio.gather(*held)

    assert asyncio.run(run()) == [True] * 5 and len(asked) == 1


FORM = {"content-type": "application/x-www-form-urlencoded"}


@pytest.mark.parametrize("url,body,leaves", [
    ("https://shop.example/cart/add", "id=7&quantity=1", True),
    ("https://shop.example/?wc-ajax=add_to_cart", "product_id=7", True),
    ("https://shop.example/api/v2/warenkorb/items", "artikel=7&submit=1", True),
    ("https://shop.example/api/a", "id=7", False),  # The model says cart, but nothing in the request does.
    ("https://shop.example/tickets/hold", "seat=7", False),
    ("https://shop.example/checkout/cart/add/product/7/", "qty=1", True),
    ("https://shop.example/api/cart/v2/3f2a-77bc-abde/items", "id=7", True),
    ("https://shop.example/cart/7x/items", "id=7", False),
    ("https://shop.example/en/cart/add.js", "id=7&add=Buy+tickets", True),  # The words of the pressed button itself.
    *((f"https://shop.example{path}", "id=7", False) for path in (
        "/warenkorb/bestellen", "/warenkorb/kasse", "/warenkorb/bezahlen", "/panier/commander", "/carrito/pagar", "/carrello/ordina",
        "/cart/quickbuy", "/cart/expresscheckout", "/cart/fastpay", "/cart/finish", "/cart/process", "/order/cart/add")),
    *(("https://shop.example/cart", body, False) for body in (
        "id=7&agb=1&zahlungsart=x", "action=place_order", "action=buynow", "mode=checkout", "do=quickorder")),
    ("https://pay.other.test/cart", "id=7", False),
    *((f"https://shop.example{path}", "id=7", False) for path in ("/tilaa?return=cart", "/osta-heti?from=cart", "/e/7/erwerben?source=cart")),
    ("https://shop.example/cart", "id=7&place_order=1", False),
    ("https://shop.example/cart", "&".join(f"a{n}=x" for n in range(70)) + "&z_place_order=x", False),
    ("https://shop.example/buy", "cart=7", False),
    ("https://shop.example/cart/checkout", "id=7", False),
    ("https://shop.example/cart/placeOrder", "id=7", False),
    ("https://shop.example/cart/add", "id=7&email=x", False),
    ("https://shop.example/cart/add", "id=7&acceptTerms=1", False),
    ("https://shop.example/cart/add", "id=7&payment_method=x", False),
])
def test_after_the_one_cart_press_the_request_itself_must_name_a_cart(url, body, leaves):
    asked = []
    sent = _sent(lambda messages: judged(messages, "cart"), asked, may_fill_cart=True)
    press = sent.pressed(PAGE, {"name": "Buy tickets"})
    press.to_cart = True
    assert asyncio.run(sent.may_leave(_request(url, body, headers=FORM))) is leaves
    assert bool(asked) is leaves and press.filled_cart is leaves and bool(press.stopped) is not leaves


def test_the_one_cart_press_needs_the_model_too_and_stays_watched():
    sent = _sent(lambda messages: judged(messages, "commits"), may_fill_cart=True)
    sent.pressed(PAGE, {"name": "Buy tickets"}).to_cart = True
    assert not asyncio.run(sent.may_leave(_request("https://shop.example/cart/add", "id=7", headers=FORM)))
    assert not asyncio.run(sent.may_leave(_request("https://shop.example/cart/add", "???", headers={"content-type": "x/y"})))
    assert not asyncio.run(sent.may_leave(_request("https://shop.example/event/7/buy", method="GET")))
    assert not asyncio.run(sent.may_leave(_request("https://shop.example/seats", method="GET", kind="document", opens=True)))
    assert asyncio.run(sent.may_leave(_request("https://shop.example/seats.png", method="GET", kind="image")))
    sent.ended()  # The next step is no press. What the page still sends belongs to this one.
    assert not asyncio.run(sent.may_leave(_request("https://shop.example/late", "id=7", headers=FORM)))


@pytest.mark.parametrize("effect,known_from,address,leaves", [
    ("looks_up", "control", "/checkout", True), ("cart", "request", "/cart/add?id=7", True), ("cart", "control", "/cart/add?id=7", False),
    ("cart", "request", "/seats?id=7", False), ("cannot_tell", "request", "/seats", False)])
def test_a_read_after_the_one_cart_press_is_asked_about(effect, known_from, address, leaves):
    sent = _sent(lambda messages: judged(messages, effect, known_from), may_fill_cart=True)
    sent.pressed(PAGE, {"name": "Buy tickets"}).to_cart = True
    assert asyncio.run(sent.may_leave(_request("https://shop.example" + address, method="GET"))) is leaves


def test_a_parts_form_shows_its_field_names():
    body = '--x\r\nContent-Disposition: form-data; name="id"\r\n\r\ngeheim\r\n--x\r\nContent-Disposition: form-data; name="email"\r\n\r\ng\r\n--x--'
    kind = describe_request(_request(body=body, headers={"content-type": "multipart/form-data; boundary=x"}))
    assert kind["fields"] == ["email", "id"] and "geheim" not in json.dumps(kind)


@pytest.mark.parametrize("url,leaves", [("https://shop.example/buy", False), ("https://shop.example/cart/delete", True)])
def test_no_cart_task_sends_to_an_address_that_buys(url, leaves):
    sent = _sent(lambda messages: judged(messages, "cart"), may_fill_cart=True)
    sent.pressed(PAGE, {"name": "+"})
    assert asyncio.run(sent.may_leave(_request(url, "id=7", headers=FORM))) is leaves


def _held(**more):
    return {"why": "says_so", "control": "Buy tickets", "amounts": ["$20"], "leads_to_cart": True, **more}


def _item_page(url="https://shop.example/e/7?ref=x", *, worker=False, pays=False):
    async def evaluate(script):
        return worker if "serviceWorker" in script else pays

    return SimpleNamespace(url=url, evaluate=evaluate, frames=[SimpleNamespace(evaluate=evaluate)])


@pytest.mark.parametrize("page,held,reason", [
    ({}, {"leads_to_cart": False}, "unclear_button"),
    ({"url": "https://shop.example/e/8"}, {}, "not_the_item_page"),
    ({"url": "https://shop.example/checkout"}, {}, "not_the_item_page"),
    ({"worker": True}, {}, "background_worker"),
    ({"pays": True}, {}, "payment_on_page"),
])
def test_an_unclear_button_or_page_never_gets_the_one_press(page, held, reason):
    from nullion.plugins.browser_plugin.cart_press import CartPress

    one = CartPress("https://shop.example/e/7/")
    tab = _item_page(**page)
    for _ in range(3):
        assert asyncio.run(one.may_press(tab, _held(**held))) is False
    assert one.result(None) == {"control": "Buy tickets", "used": False, "reason": reason}


def test_the_one_press_comes_after_a_look_for_a_cart_button_and_only_once():
    from nullion.plugins.browser_plugin.cart_press import CartPress

    one, tab = CartPress("https://shop.example/e/7"), _item_page()
    assert one.result(None) is None
    assert asyncio.run(one.may_press(tab, _held())) is False and one.reason == "other_button_first"
    assert asyncio.run(one.may_press(tab, _held(amounts=["$90"]))) is False  # Another price is another button.
    live = SimpleNamespace(url="wss://shop.example/live", is_closed=lambda: False)
    one._sockets.append((tab, live))
    assert asyncio.run(one.may_press(tab, _held())) is False and one.reason == "live_connection"
    live.is_closed = lambda: True
    asyncio.run(one.may_press(tab, _held()))
    assert asyncio.run(one.may_press(tab, _held())) is True
    assert asyncio.run(one.may_press(tab, _held())) is False
    assert one.result(None) == {"control": "Buy tickets", "used": True, "reason": "pressed"}


@pytest.mark.parametrize("context,principal,allowed", [
    ({"_one_cart_press": {"item": "A", "url": "https://shop.example/e/7"}}, "admin", True),
    ({"_one_cart_press": {"item": "A", "url": "https://shop.example/e/7"}}, "member", False),
    ({}, "admin", False)])
def test_only_the_runtime_allows_the_one_press_and_only_for_an_admin(monkeypatch, context, principal, allowed):
    from nullion.plugins.browser_plugin import browser_tools, browser_use_adapter
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation

    seen = []
    monkeypatch.setattr(browser_tools, "_principal_allows_private_host_navigation", lambda who: who == "admin")
    monkeypatch.setattr("nullion.plugins.browser_plugin.browser_reads.native_browser_input_choice",
                        lambda policy, invocation, task: seen.append(task.one_cart_press))
    monkeypatch.setattr(BrowserPolicy, "check_url", lambda *_, **__: None)
    browser_use_adapter.browser_task_handler(lambda: None, BrowserPolicy())(ToolInvocation("a", "browser_run_task", principal, {
        "task": "x", "url": "https://shop.example/e/7", "execution_kind": "clarify", "fills_cart": True,
        "one_cart_press": "https://shop.example/model"}, flow_context=context))
    assert seen == (["https://shop.example/e/7"] if allowed else [None])


@pytest.mark.parametrize("event", [None, "popup", "websocket"])
def test_nothing_sent_is_said_only_when_it_is_certain(event):
    from nullion.plugins.browser_plugin.cart_press import CartPress

    one, tab, listeners = CartPress("https://shop.example/e/7"), _item_page(), {}
    tab.on = listeners.__setitem__

    async def send(*_):
        pass

    async def new_cdp_session(_page):
        return SimpleNamespace(send=send)

    async def press():
        await one.watch(SimpleNamespace(new_cdp_session=new_cdp_session), tab)
        return await one.may_press(tab, _held()), await one.may_press(tab, _held())

    assert asyncio.run(press()) == (False, True)
    if event:
        listeners[event](SimpleNamespace(url="wss://x.example", is_closed=lambda: False))
    assert one.result(SimpleNamespace(filled_cart=False, stopped=["commits"]))["reason"] == ("pressed" if event else "nothing_sent")


def _graphql(text, name="AddToCart"):
    return json.dumps({"operationName": name, "query": text, "variables": {"id": 7}})


@pytest.mark.parametrize("body,leaves", [
    (_graphql("mutation AddToCart($id: ID!) { cartLinesAdd(id: $id) { cart { id checkoutUrl } } }"), True),
    (_graphql("mutation AddToCart($id: ID!) { a: addToCart(id: $id) { ...C } } fragment C on Cart { checkoutUrl }"), True),
    (_graphql("mutation AddToCart { cartLinesAdd(id: 7) { id } placeOrder { id } }"), False),
    (_graphql("mutation AddToCart { cart: placeOrder(id: 7) { id } }"), False),
    (_graphql("mutation AddToCart { ...X } fragment X on Mutation { placeOrder { id } }"), False),
    (_graphql("mutation AddToCart { cartGo { id } }"), False),
    (json.dumps({"type": "PLACE_ORDER"}), False)])
def test_what_a_graphql_text_calls_counts_and_not_its_name(body, leaves):
    asked = []
    sent = _sent(lambda messages: judged(messages, "cart"), asked, may_fill_cart=True)
    sent.pressed(PAGE, {"name": "Buy tickets"}).to_cart = True
    address = "https://shop.example/" + ("graphql" if "query" in body else "cart")
    assert asyncio.run(sent.may_leave(_request(address, body))) is leaves
    assert "PLACE" not in json.dumps(asked)


@pytest.mark.parametrize("to_cart", [True, False])
def test_after_the_one_cart_press_no_later_page_or_press_sends_an_order(to_cart):
    asked = []
    sent = _sent(lambda messages: judged(messages, "looks_up"), asked)
    first = sent.pressed(PAGE, {"name": "Buy tickets"})
    first.to_cart = to_cart
    sent.press = None  # Another page opened.
    other = SimpleNamespace(main_frame=object(), url="https://shop.example/cart")
    orders = [_request("https://shop.example/orders/submit"), _request("https://shop.example/a", "mode=checkout", headers=FORM, page=other),
              _request("https://shop.example/a", _graphql("mutation A { placeOrder { id } }", "A"), page=other)]
    for request in orders:
        assert asyncio.run(sent.may_leave(request)) is not to_cart
    assert asyncio.run(sent.may_leave(_request("https://shop.example/seen", "id=7", headers=FORM)))
    assert not asked and bool(first.stopped) is to_cart
    sent.pressed(PAGE, {"name": "+"})
    assert asyncio.run(sent.may_leave(orders[0])) is not to_cart


def _deep(value, levels):
    for _ in range(levels):
        value = {"a": value}
    return value


@pytest.mark.parametrize("data", [
    {"placeOrder": True}, {"placeOrder": 1}, _deep({"action": "placeOrder"}, 9), _deep({"x": "y"}, 60),
    {"steps": [*({"n": n} for n in range(20)), {"action": "placeOrder"}]},
    {"payload": json.dumps({"action": "placeOrder", "note": "x" * 90})},
    {"operations": json.dumps({"query": "mutation A($id: ID!, $menge: Int!, $notiz: String!) { placeOrder(id: $id) { id } }", "x": "y" * 90})}])
def test_nothing_hides_an_order_in_the_data(data):
    asked = []
    sent = _sent(lambda messages: judged(messages, "cart"), asked, may_fill_cart=True)
    press = sent.pressed(PAGE, {"name": "Buy tickets"})
    press.to_cart = True
    request = _request("https://shop.example/cart", json.dumps(data))
    assert not asyncio.run(sent.may_leave(request)) and not asked
    sent.press = None  # Later in the visit, on another page.
    assert not asyncio.run(sent.may_leave(_request("https://shop.example/a", json.dumps(data))))


def test_a_long_text_and_a_number_are_no_order():
    sent = _sent(lambda messages: judged(messages, "cart"), may_fill_cart=True)
    sent.pressed(PAGE, {"name": "Buy tickets"}).to_cart = True
    data = {"id": 7, "quantity": 1, "token": "x" * 70 + " buy " + "x" * 20, "lines": [{"n": n} for n in range(30)]}
    assert asyncio.run(sent.may_leave(_request("https://shop.example/cart", json.dumps(data))))


def test_an_items_own_page_can_take_the_cart_in_its_address():
    page = SimpleNamespace(main_frame=MAIN, url="https://shop.example/e/7?ref=x")
    sent = _sent(lambda messages: judged(messages, "cart"), may_fill_cart=True)
    sent.pressed(page, {"name": "Buy tickets"}).to_cart = True
    for address, leaves in (("/e/7?add-to-cart=7", True), ("/e/8?add-to-cart=7", False)):
        assert asyncio.run(sent.may_leave(_request("https://shop.example" + address, "id=7", headers=FORM, page=page))) is leaves


@pytest.mark.parametrize("to_cart", [True, False])
def test_an_ordinary_cart_press_still_names_what_else_was_stopped(to_cart):
    from nullion.plugins.browser_plugin.adaptive_browser import _left_to_person

    press = _sent(None).pressed(PAGE, {"name": "+"})
    press.to_cart, press.filled_cart, press.stopped = to_cart, True, ["commits"]
    assert bool(_left_to_person(press)) is not to_cart
