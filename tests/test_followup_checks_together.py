"""A short answer to a numbered question needs two small checks. They run at the same time."""
import json
import threading
from dataclasses import dataclass, field
from types import SimpleNamespace

import pytest

QUESTION = "Which one do you mean?\n1. The blue one\n2. The green one"


class Model:
    """Each check waits for the other one. Run one after the other, the first would give up waiting."""

    def __init__(self, relationship, *, history=True, fails=False):
        self.relationship, self.history, self.fails = relationship, history, fails
        self.both = threading.Barrier(2, timeout=2)
        self.met = []
        self.asked = []

    def create(self, *, messages, system="", **_kwargs):
        history = "use_saved_history" in system
        self.asked.append("history" if history else "relationship")
        try:
            self.both.wait()
            self.met.append(True)
        except threading.BrokenBarrierError:
            self.met.append(False)
        if history:
            if self.fails:
                raise RuntimeError("provider failure")
            answer = {"answers_previous_clarification": self.history, "use_saved_history": self.history,
                      "target_summary": "the plan", "confidence": 0.9}
        else:
            linked = self.relationship == "follow_up"
            answer = {"relationship": self.relationship, "effect": "continue" if linked else None, "confidence": 0.95,
                      "target_index": 0 if linked else None, "target_is_explicit": linked}
        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": json.dumps(answer)}]}


class Orchestrator:
    def __init__(self, model):
        self.model_client, self.contexts = model, []

    def run_turn(self, **kwargs):
        self.contexts.append(json.dumps(kwargs["conversation_history"], default=str))
        return SimpleNamespace(tool_results=[], suspended_for_approval=False, approval_id=None,
                               final_text="Done.", artifacts=[])


def _ask(tmp_path, monkeypatch, model, *, previous=QUESTION, prompt="それは前に話した", orchestrator=None):
    from nullion import chat_operator
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "none.env"))
    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "t", "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
                                  "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    first = runtime.process_conversation_message(
        conversation_id="telegram:123", chat_id="123", user_message="Show me the plan", request_id="r1",
        message_id="m1", turn_id="t1")
    chat_operator._remember_chat_turn(runtime, chat_id="123", user_message="Show me the plan",
                                      assistant_reply=previous, conversation_turn_id=first.turn.turn_id)
    orchestrator = orchestrator or Orchestrator(model)
    reply = chat_operator._render_chat_turn(
        runtime, message=f"/chat {prompt}", chat_id="123", settings=settings, request_id="r2", message_id="m2",
        turn_id="t2", model_client=model, agent_orchestrator=orchestrator, append_activity_trace=False)
    orchestrator.marks = [
        mark["name"] for event in runtime.store.list_conversation_events("telegram:123")
        if event["event_type"] == "conversation.latency_timing" for mark in event["marks"]
        if mark["name"].startswith("early_history_check")]
    return reply, orchestrator


def _uses_saved_history(orchestrator):
    return "Clarification follow-up context" in orchestrator.contexts[0]


@pytest.mark.parametrize("prompt", ["それは前に話した", "das hatten wir schon", "lo hablamos antes"])
def test_both_checks_run_at_the_same_time(tmp_path, monkeypatch, prompt):
    model = Model("separate")
    reply, orchestrator = _ask(tmp_path, monkeypatch, model, prompt=prompt)

    assert reply == "Done."
    assert sorted(model.asked) == ["history", "relationship"]
    assert model.met == [True, True]
    assert _uses_saved_history(orchestrator)
    assert orchestrator.marks == ["early_history_check_started", "early_history_check_used"]


@pytest.mark.parametrize("relationship, history, fails", [
    ("separate", False, False),  # The second check says no.
    ("separate", True, True),  # The second check fails.
    ("follow_up", True, False),  # The first check makes the second one unnecessary.
])
def test_the_second_answer_counts_only_when_it_counted_before(tmp_path, monkeypatch, relationship, history, fails):
    model = Model(relationship, history=history, fails=fails)
    reply, orchestrator = _ask(tmp_path, monkeypatch, model)

    assert reply == "Done."
    assert not _uses_saved_history(orchestrator)


def test_a_dropped_early_answer_is_recorded_as_started_only(tmp_path, monkeypatch):
    _, orchestrator = _ask(tmp_path, monkeypatch, Model("follow_up"))

    assert orchestrator.marks == ["early_history_check_started"]


def test_an_answer_without_a_numbered_question_starts_no_extra_check(tmp_path, monkeypatch):
    model = Model("separate")
    reply, orchestrator = _ask(tmp_path, monkeypatch, model, previous="Here is the plan.")

    assert reply == "Done."
    assert "history" not in model.asked
    assert not _uses_saved_history(orchestrator)


@dataclass
class SettingsClient:
    """Like the real clients, it is copied with other settings for a plain turn."""

    checks: Model = field(repr=False)
    model: str = "made-up-model"
    reasoning_effort: str = "medium"
    max_tokens: int = 4096
    answered_with: list = field(default_factory=list, compare=False)

    def create(self, *, messages, system="", **kwargs):
        text = system if isinstance(system, str) else json.dumps(system)
        if "use_saved_history" in text or "SelectTurnRelationship" in text:
            return self.checks.create(messages=messages, system=text, **kwargs)
        self.answered_with.append(self.reasoning_effort)
        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Done."}]}


def test_the_early_answer_still_counts_when_the_turn_continues_with_a_lighter_client(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator

    monkeypatch.setenv("NULLION_MESSAGING_INTERACTIVE_FAST_REASONING_EFFORT", "low")
    monkeypatch.setenv("NULLION_MESSAGING_INTERACTIVE_FAST_MAX_TOKENS", "768")
    model = Model("separate")
    client = SettingsClient(model)
    _ask(tmp_path, monkeypatch, client, orchestrator=AgentOrchestrator(model_client=client))

    assert "low" in client.answered_with
    assert model.asked.count("history") == 1
    assert model.met == [True, True]


def test_the_turn_goes_on_when_no_extra_thread_can_start(tmp_path, monkeypatch):
    from nullion import chat_operator

    class NoThread:
        def __init__(self, **_kwargs):
            pass

        def submit(self, *_args, **_kwargs):
            raise RuntimeError("can't start new thread")

        def shutdown(self, **_kwargs):
            pass

    monkeypatch.setattr(chat_operator, "ThreadPoolExecutor", NoThread)
    model = Model("separate")
    reply, orchestrator = _ask(tmp_path, monkeypatch, model)

    assert reply == "Done."
    assert model.asked == ["relationship", "history"]
    assert _uses_saved_history(orchestrator)
