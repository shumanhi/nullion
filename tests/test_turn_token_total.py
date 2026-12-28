"""The total under a reply is the sum of every model call made for it, wherever the call was made."""
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from nullion import chat_operator, messaging_turn_graph
from nullion.turn_performance import (
    TurnPerformance, current_turn_performance, estimated_input_tokens, measure_model_usage, measure_turn_performance)

ASK = {"messages": [{"role": "user", "content": [{"type": "text", "text": "Qué museos abren mañana? 明日"}]}], "tools": [],
       "system": "s" * 400}


class Provider:
    """Counts what it reports itself, so the shown total has something independent to be compared with."""
    model = "configured"

    def __init__(self, reply=None):
        self.reported, self.reply = 0, reply or {"content": []}

    @measure_model_usage
    def create(self, **_request):
        self.reported += 107
        return {**self.reply, "usage": {"input_tokens": 100, "output_tokens": 7, "cached_input_tokens": 60}}


def test_the_total_includes_the_browser_worker_and_calls_on_other_threads():
    from nullion.plugins.browser_plugin.browser_use_worker import BridgeModelClient, browser_model_bridge

    provider = Provider()
    with measure_turn_performance() as turn:
        provider.create(**ASK)
        with browser_model_bridge(provider) as job:
            worker = BridgeModelClient(job)
            with ThreadPoolExecutor(3) as pool:  # The worker is a process of its own. Only its requests come in here.
                list(pool.map(lambda _: worker.create(**ASK, max_tokens=9, timeout=20), range(5)))
        asyncio.run(asyncio.to_thread(provider.create, **ASK))
    assert turn.totals() == {"model_calls": 7, "total_tokens": provider.reported, "estimated_tokens": 0,
                             "cached_input_tokens": 420}
    assert f"Total tokens {provider.reported:,} ·" in turn.footer()


def test_a_call_that_is_still_running_or_failed_is_estimated_and_marked():
    release, started = threading.Event(), threading.Event()

    @measure_model_usage
    def slow(**_request):
        started.set()
        release.wait(10)
        return {"usage": {"input_tokens": 500, "output_tokens": 1}}

    @measure_model_usage
    def broken(**_request):
        raise TimeoutError

    guess = estimated_input_tokens(ASK)
    assert guess > 100
    with measure_turn_performance() as turn:
        context = __import__("contextvars").copy_context()
        thread = threading.Thread(target=lambda: context.run(slow, **ASK))
        thread.start()
        assert started.wait(10)
        assert f"Total tokens about {guess:,} ·" in turn.footer()
        release.set()
        thread.join()
        assert turn.totals()["total_tokens"] == 501 and "Total tokens 501 ·" in turn.footer()
        with pytest.raises(TimeoutError):
            broken(**ASK)
    assert f"Total tokens about {501 + guess:,} ·" in turn.footer()


def test_a_refused_call_costs_nothing_and_media_is_never_estimated_as_text():
    @measure_model_usage
    def refused(**_request):
        raise type("Refused", (Exception,), {"status_code": 429})

    with measure_turn_performance() as turn:
        with pytest.raises(Exception):
            refused(**ASK)
    assert turn.totals()["total_tokens"] == 0 and "Total tokens 0 ·" in turn.footer()
    image = {"messages": [{"content": [{"type": "image", "source": {"data": "A" * 90_000}},
                                       {"type": "image_url", "image_url": {"url": "data:image/png;base64," + "A" * 90_000}}]}]}
    assert estimated_input_tokens(image) < 100 and estimated_input_tokens({}) == 0


class Store:
    def __init__(self, shown):
        self.shown, self.events = shown, []

    def get_conversation_session_setting(self, *_):
        return self.shown

    def add_conversation_event(self, event):
        self.events.append(event)


@pytest.mark.parametrize("shown", [True, False])
def test_the_check_before_a_request_starts_counts_for_that_request(monkeypatch, shown):
    from nullion import latency_tracing
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker

    monkeypatch.setattr(latency_tracing, "keeps_detailed_records", lambda: True)
    provider = Provider({"content": [{"type": "text", "text": '{"relationship": "separate", "confidence": 0.9}'}]})

    async def second_message():
        tracker, running = AsyncTurnDispatchTracker(), asyncio.Event()

        async def first():
            await tracker.register("web:a", "Museos", turn_id="one", model_client=provider)
            running.set()
            await asyncio.sleep(30)

        task = asyncio.create_task(first())
        await running.wait()
        assert provider.reported == 0
        try:
            return (await tracker.register("web:a", "天気は?", turn_id="two", model_client=provider)).decision
        finally:
            task.cancel()

    decision = asyncio.run(second_message())
    before = provider.reported
    assert before > 0 and decision.performance.total_tokens == before

    def answer(_runtime, _request):
        provider.create(**ASK)
        return messaging_turn_graph.PlatformChatResponse(text="Listo")

    monkeypatch.setattr(messaging_turn_graph, "_finished_response", answer)
    store = Store(shown)
    reply = messaging_turn_graph.run_platform_chat_request(SimpleNamespace(store=store), messaging_turn_graph.PlatformChatRequest(
        platform="web", text="天気は?", conversation_id="web:a", turn_id="two", turn_dispatch_decision=decision))
    assert (f"Total tokens {provider.reported:,} ·" in reply.text) is shown and provider.reported == before + 107
    saved, = store.events
    assert saved["event_type"] == "conversation.turn_usage" and saved["turn_id"] == "two"
    assert saved["total_tokens"] == provider.reported and saved["estimated_tokens"] == 0


def test_the_total_is_on_disk_after_the_last_message_of_a_chat(monkeypatch, tmp_path):
    from nullion import latency_tracing, runtime_persistence
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.turn_performance import record_turn_usage

    monkeypatch.setattr(latency_tracing, "keeps_detailed_records", lambda: True)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.checkpoint()
    turn = TurnPerformance()
    turn.record({"input_tokens": 1200, "output_tokens": 30}, turn.begin(ASK))
    record_turn_usage(runtime, turn, conversation_id="web:a", turn_id="one")

    def saved():
        store = runtime_persistence.load_runtime_store(tmp_path / "runtime.db")
        return [(row["turn_id"], row["total_tokens"]) for row in store.list_conversation_events("web:a")]

    assert saved() == [("one", 1230)]
    # A busy database costs the reply nothing, and the next save of the chat makes up for it.
    with monkeypatch.context() as busy:
        def fail(*_args, **_options):
            raise runtime_persistence.RuntimeStoreBusy("busy")
        busy.setattr(runtime_persistence, "checkpoint_runtime_conversation_events", fail)
        record_turn_usage(runtime, turn, conversation_id="web:a", turn_id="two")
    assert saved() == [("one", 1230)]
    runtime.checkpoint_conversation_events(conversation_id="web:a")
    assert saved() == [("one", 1230), ("two", 1230)]


@pytest.mark.parametrize("reply, shown, counted", [
    ("Hecho", True, True), ("Hecho", False, False), (None, True, False), ("Tool approval requested: ap-1", True, False)])
def test_work_after_a_card_shows_its_own_total(reply, shown, counted):
    provider = Provider()

    @chat_operator._with_resumed_performance
    def resume(_runtime, **_options):
        assert current_turn_performance() is not None
        provider.create(**ASK)
        return reply

    runtime = SimpleNamespace(store=Store(shown))
    result = resume(runtime, approval_id="ap-1", chat_id="web:a")
    assert (isinstance(result, str) and "Total tokens 107 ·" in result) is counted
    if not counted:
        assert result == reply
    # Allowed by a typed message: that reply shows the total, so it must not appear twice.
    with measure_turn_performance() as turn:
        assert resume(runtime, approval_id="ap-1", chat_id="web:a") == reply
    assert turn.total_tokens == 107


def test_an_earlier_check_that_is_still_running_shows_up_and_then_counts_exactly():
    earlier, turn = TurnPerformance(), TurnPerformance()
    call = earlier.begin(ASK)
    turn.include(earlier)
    guess = estimated_input_tokens(ASK)
    assert turn.totals() == {"model_calls": 1, "total_tokens": guess, "estimated_tokens": guess, "cached_input_tokens": 0}
    assert f"Total tokens about {guess:,} ·" in turn.footer()
    earlier.record({"input_tokens": 1200, "output_tokens": 30}, call)
    assert turn.totals()["total_tokens"] == 1230 and "Total tokens 1,230 ·" in turn.footer()


def test_a_measurement_counts_an_earlier_one_once():
    provider = Provider()
    with measure_turn_performance() as earlier:
        provider.create(**ASK)
    turn = TurnPerformance()
    turn.include(None)
    turn.include(turn)
    turn.include(earlier)
    assert turn.totals() == earlier.totals()
