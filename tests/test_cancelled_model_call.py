"""A stopped or changed request does not wait until the model has written the old answer to its end."""
from concurrent.futures import CancelledError
import threading
import time

import pytest

from nullion import research_budget
from nullion.agent_orchestrator import AgentOrchestrator
from nullion.research_budget import call_model
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry


def _reply(text):
    return {"stop_reason": "end_turn", "content": [{"type": "text", "text": text}]}


@pytest.fixture
def slow():
    started, release = threading.Event(), threading.Event()

    def create(**_kwargs):
        started.set()
        release.wait(20)
        return _reply("The old story")

    yield create, started
    release.set()


def test_a_cancelled_call_ends_at_once(slow):
    create, started = slow
    began = time.monotonic()
    with pytest.raises(CancelledError):
        call_model(create, {}, cancellation_checker=started.is_set)
    assert time.monotonic() - began < 5


def test_a_call_that_can_be_cancelled_gets_no_new_deadline_or_notice(monkeypatch):
    monkeypatch.setattr(research_budget, "_MODEL_SLOW_WAIT_NOTICE_SECONDS", 0)
    notices = []

    def create(**kwargs):
        time.sleep(.3)
        return kwargs

    result = call_model(create, {"timeout": .1}, cancellation_checker=lambda: False,
                        on_slow_wait=lambda: notices.append(1))
    assert result == {"timeout": .1}
    assert notices == []


@pytest.mark.parametrize("options, error", [
    ({"cancellation_checker": True}, CancelledError), ({"time_limit": .3}, research_budget.ModelAttemptDeadlineExceeded)])
def test_text_written_after_the_wait_ended_stays_out_of_the_chat(options, error):
    shown, half, release, ended = [], threading.Event(), threading.Event(), threading.Event()

    def create(*, text_delta_callback):
        text_delta_callback("before ")
        half.set()
        release.wait(20)
        text_delta_callback("after")
        ended.set()
        return _reply("before after")

    if options.get("cancellation_checker"):
        options = {"cancellation_checker": half.is_set}
    with pytest.raises(error):
        call_model(create, {"text_delta_callback": shown.append}, **options)
    release.set()
    assert ended.wait(5)
    assert shown == ["before "]


def test_text_of_a_call_that_is_awaited_reaches_the_chat():
    shown = []

    def create(*, text_delta_callback):
        for part in ("one ", "two"):
            text_delta_callback(part)
        return _reply("one two")

    assert call_model(create, {"text_delta_callback": shown.append}, cancellation_checker=lambda: False) == _reply("one two")
    assert shown == ["one ", "two"]


def test_an_error_of_the_model_reaches_the_caller():
    def create(**_kwargs):
        raise ValueError("refused")

    with pytest.raises(ValueError, match="refused"):
        call_model(create, {}, cancellation_checker=lambda: False)


def test_a_running_chat_answer_stops_when_its_request_is_stopped(tmp_path, slow):
    create, started = slow
    store = bootstrap_persistent_runtime(tmp_path / "runtime.db").store
    client = type("Client", (), {"model": "test", "calls": 0})()

    def counted(**kwargs):
        client.calls += 1
        return create(**kwargs)

    client.create = counted
    began = time.monotonic()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="web:1", principal_id="web:1", user_message="Escribe un cuento.", conversation_history=[],
        tool_registry=ToolRegistry(), policy_store=store, approval_store=store,
        cancellation_checker=started.is_set)
    assert time.monotonic() - began < 5
    assert client.calls == 1
    assert "The old story" not in (result.final_text or "")
