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
