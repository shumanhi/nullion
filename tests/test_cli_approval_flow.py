"""Command line approvals through the real orchestrator, policy and SQLite runtime. Only the model is scripted."""
from __future__ import annotations

from contextlib import redirect_stdout
from decimal import Decimal
from io import StringIO
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unicodedata
from unittest.mock import patch

from hypothesis import example, given, settings, strategies as st
import pytest

from nullion import cli
from nullion.agent_orchestrator import AgentOrchestrator
from nullion.agent_turn_limits import (
    AGENT_TURN_LIMIT_EXTENSION_ACTION,
    AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
    build_agent_turn_limit_extension_context,
)
from nullion.approvals import TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND, create_approval_request
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from tests.workflow_provider_protocol import workflow_provider_reply

CONVERSATION = "cli:4321"


class Model:
    """Propose each scripted tool once, then answer."""

    def __init__(self, *tools):
        self.tools = list(tools)

    def create(self, **kwargs):
        reply = workflow_provider_reply(kwargs)
        if reply is not None:
            return reply
        if self.tools and kwargs.get("tools"):
            name = self.tools.pop(0)
            return {"stop_reason": "tool_use", "content": [
                {"type": "tool_use", "id": f"{name}-id", "name": name, "input": {"value": "メモ"}}]}
        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Finished."}]}


@pytest.fixture
def session(tmp_path, monkeypatch):
    from nullion import chat_store

    for key in ("NULLION_HOME", "NULLION_WORKSPACE_STORAGE_ROOT"):
        monkeypatch.setenv(key, str(tmp_path / key))
    for key in ("NULLION_MEMORY_ENABLED", "NULLION_ACTIVITY_TRACE_ENABLED"):
        monkeypatch.setenv(key, "false")
    monkeypatch.setattr(chat_store, "_store", None)
    monkeypatch.setattr("nullion.turn_context_policy.turn_tool_registry_for_evidence",
                        lambda registry, **kwargs: registry)
    ran = []
    registry = ToolRegistry()

    def handler(invocation):
        ran.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                          {"message": f"{invocation.tool_name} done"})

    for name, effect in (("opaque_read", ToolSideEffectClass.READ), ("opaque_write", ToolSideEffectClass.WRITE)):
        registry.register(ToolSpec(name, "Fixture action", ToolRiskLevel.HIGH, effect, True, 5), handler)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")

    def terminal(*answers, interactive=True):
        pending = iter(answers)

        def ask(prompt=""):
            answer = next(pending)
            if isinstance(answer, type):
                raise answer
            return answer

        monkeypatch.setattr("builtins.input", ask)
        monkeypatch.setattr(cli.sys, "stdin", SimpleNamespace(isatty=lambda: interactive))
        monkeypatch.setattr(cli.sys.stdout, "isatty", lambda: interactive, raising=False)

    def send(*tools):
        return cli._send_message("記録して", runtime=runtime, registry=registry, conversation_id=CONVERSATION,
                                 orchestrator=AgentOrchestrator(model_client=Model(*tools)))

    return SimpleNamespace(runtime=runtime, ran=ran, terminal=terminal, send=send,
                           approvals=lambda: runtime.store.list_approval_requests())


@pytest.mark.parametrize(("choice", "mode"), [("1", "once"), ("2", "always")])
def test_approving_runs_the_action_once_and_saves_the_decision(session, capsys, choice, mode):
    session.terminal(choice)
    reply = session.send("opaque_write")

    assert session.ran == ["opaque_write"]
    assert "opaque_write done" in reply
    [approval] = session.approvals()
    assert approval.status.value == "approved" and approval.context["decision_mode"] == mode
    assert "command line" in approval.decision_reason
    output = capsys.readouterr().out
    assert "1. Allow once" in output and "3. Deny" in output
    assert "also applies in web and messaging chats" in output
    saved = bootstrap_persistent_runtime(session.runtime.checkpoint_path).store.get_approval_request(approval.approval_id)
    assert saved.status.value == "approved"


def test_denying_stops_without_running_the_action(session):
    session.terminal("3")
    reply = session.send("opaque_write")

    assert session.ran == []
    assert "Denied" in reply and not isinstance(reply, cli._ApprovalUndecided)
    assert [row.status.value for row in session.approvals()] == ["denied"]


def test_empty_and_invalid_answers_ask_again_and_never_approve(session, capsys):
    session.terminal("", "yes", "0", "4", "²", KeyboardInterrupt)
    reply = session.send("opaque_write")

    assert isinstance(reply, cli._ApprovalUndecided)
    assert session.ran == []
    assert [row.status.value for row in session.approvals()] == ["pending"]
    assert capsys.readouterr().out.count("Enter a number from 1 to 3") == 5


def test_piped_input_never_answers_an_approval(session):
    session.terminal("1", interactive=False)
    reply = session.send("opaque_write")

    assert isinstance(reply, cli._ApprovalUndecided) and "not run" in reply
    assert session.ran == []
    assert [row.status.value for row in session.approvals()] == ["pending"]


def test_continuing_can_ask_for_a_second_approval(session):
    session.terminal("1", "1")
    reply = session.send("opaque_read", "opaque_write")

    assert session.ran == ["opaque_read", "opaque_write"]
    assert "opaque_write done" in reply
    assert [row.status.value for row in session.approvals()] == ["approved", "approved"]


def test_requests_from_other_surfaces_are_not_offered(session):
    foreign = create_approval_request(requested_by="telegram:123", action="use_tool", resource="opaque_write")
    session.runtime.store.add_approval_request(foreign)
    session.terminal("1")
    reply = cli._review_approval(foreign.approval_id, runtime=session.runtime, orchestrator=None,
                                 registry=ToolRegistry(), conversation_id=CONVERSATION)

    assert isinstance(reply, cli._ApprovalUndecided)
    assert session.approvals()[0].status.value == "pending"


def test_web_wide_approval_leaves_other_chats_requests_pending(session, monkeypatch):
    def web_request(principal, host):
        approval = create_approval_request(
            requested_by=principal, action="allow_boundary", resource=f"https://{host}/*",
            request_kind="boundary_policy",
            context={"boundary_kind": "outbound_network", "target": f"https://{host}/",
                     "selector_candidates": {"allow_once": f"https://{host}/*", "always_allow": f"https://{host}/*"}})
        session.runtime.store.add_approval_request(approval)
        return approval.approval_id

    own, other = web_request(CONVERSATION, "one.example"), web_request("telegram:123", "two.example")
    monkeypatch.setattr("nullion.chat_operator.resume_approved_telegram_request", lambda *args, **kwargs: "Continued.")
    session.terminal("1")
    reply = cli._review_approval(own, runtime=session.runtime, orchestrator=None,
                                 registry=ToolRegistry(), conversation_id=CONVERSATION)

    assert reply == "Continued."
    statuses = {row.approval_id: row for row in session.approvals()}
    assert statuses[own].status.value == "approved" and statuses[own].context["decision_mode"] == "run"
    assert statuses[other].status.value == "pending"


@pytest.mark.parametrize(("reply", "code"), [(cli._ApprovalUndecided("needs approval"), 1), ("Denied.", None)])
def test_one_shot_fails_only_when_an_approval_is_undecided(monkeypatch, capsys, reply, code):
    monkeypatch.setattr(cli.sys, "argv", ["nullion-cli", "--one-shot", "記録して"])
    monkeypatch.setattr(cli, "_load_env", lambda *args, **kwargs: None)
    monkeypatch.setattr(cli, "_build_runtime", lambda: (None, None, None))
    monkeypatch.setattr(cli, "_send_message", lambda *args, **kwargs: reply)
    if code is None:
        cli._cli_impl()
        assert capsys.readouterr().out.strip() == reply
    else:
        with pytest.raises(SystemExit) as stopped:
            cli._cli_impl()
        assert stopped.value.code == code
        assert str(reply) in capsys.readouterr().err


# Each kind of request, with the actions its numbered choices must stand for.
CHOICES = {
    "tool": ("allow_once", "always_allow", "deny"),
    "web": ("allow_session", "allow_once", "always_allow", "deny"),
    "delete": ("allow_once", "deny"),
    "budget": ("extend_limit_1x", "deny"),
}


def approval_of(kind):
    fields = {
        "tool": dict(action="use_tool", resource="opaque_write"),
        "web": dict(action="allow_boundary", resource="https://one.example/*", request_kind="boundary_policy",
                    context={"boundary_kind": "outbound_network", "target": "https://one.example/"}),
        "delete": dict(action="use_tool", resource="terminal_exec",
                       request_kind=TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND,
                       context={"tool_name": "terminal_exec", "destructive_targets": ["/fixture/メモ"],
                                "destructive_target_count": 1}),
        "budget": dict(action=AGENT_TURN_LIMIT_EXTENSION_ACTION, resource=CONVERSATION,
                       request_kind=AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
                       context=build_agent_turn_limit_extension_context(
                           current_max_iterations=8, tool_result_count=3, conversation_id=CONVERSATION)),
    }[kind]
    return create_approval_request(requested_by=CONVERSATION, **fields)


KINDS = st.sampled_from(sorted(CHOICES))
PADDING = st.text(" \t\u3000", max_size=2)
ANSWERS = st.one_of(
    st.text(max_size=12),
    st.sampled_from(["", "yes", "はい", "-1", "+1", "1.0", "1_0", "1 2", "²", "１", "٣"]),
    st.builds("{}{}{}{}".format, PADDING, st.sampled_from(["", "0", "00"]), st.integers(0, 12), PADDING),
)


@settings(deadline=None, max_examples=200)
@given(kind=KINDS, answers=st.lists(ANSWERS, max_size=8), leave=st.sampled_from([KeyboardInterrupt, EOFError]))
@example(kind="tool", answers=["9" * 5000, "0" * 5000, "3"], leave=EOFError)
def test_only_the_first_listed_number_chooses_an_action(kind, answers, leave):
    actions = CHOICES[kind]
    expected, asked = None, len(answers) + 1
    for position, answer in enumerate(answers, 1):
        text = answer.strip()
        if re.fullmatch("[0-9]+", text) and 1 <= Decimal(text) <= len(actions):
            expected, asked = actions[int(Decimal(text)) - 1], position
            break

    output = StringIO()
    with patch("builtins.input", side_effect=[*answers, leave]) as ask, redirect_stdout(output):
        chosen = cli._ask_approval_action(approval_of(kind))

    assert chosen == expected
    assert ask.call_count == asked
    # Every answer that did not choose or leave was refused and asked again.
    assert output.getvalue().count("Enter a number from 1 to ") == asked - 1


@pytest.mark.parametrize(("kind", "labels"), [
    ("tool", ["Allow once", "Always allow", "Deny"]),
    ("web", ["Allow all web domains", "Allow once", "Always allow", "Deny"]),
    ("delete", ["Delete", "Deny"]),
    ("budget", ["Continue", "Stop"]),
])
def test_displayed_numbers_match_the_actions_they_choose(kind, labels):
    from nullion.telegram_app import _approval_card_actions

    approval = approval_of(kind)
    listed = _approval_card_actions(approval)
    assert tuple(action for _label, action in listed) == CHOICES[kind]
    lines = cli._approval_review_text(approval, listed).splitlines()[-len(labels):]
    for index, (label, line) in enumerate(zip(labels, lines, strict=True), 1):
        assert line.strip().startswith(f"{index}. ") and label in line


@pytest.mark.parametrize("kind", ["tool", "web", "delete"])
def test_hidden_characters_are_shown_before_the_person_decides(kind):
    from dataclasses import replace
    from nullion.telegram_app import _approval_card_actions

    approval = approval_of(kind)
    hidden = "echo first\x1b[2K\rsecond\x08\x9b1A\u202etxt\u2028end"
    keys = ("command", "tool_input", "detail", "target", "url", "html_preview_path")
    approval = replace(approval, resource=hidden, context={**(approval.context or {}), **dict.fromkeys(keys, hidden)})
    text = cli._approval_review_text(approval, _approval_card_actions(approval))

    assert not [char for char in text if char != "\n" and unicodedata.category(char) in {"Cc", "Cf", "Zl", "Zp"}]
    assert r"\x1b[2K" in text and r"\u202e" in text


def test_ordinary_text_is_shown_unchanged():
    text = "⏸  echo café 光の庭 🩺\n  'a b' \\n $HOME"
    assert cli._visible_text(text) == text


def test_an_approval_already_running_elsewhere_is_not_called_unsent(session, monkeypatch):
    monkeypatch.setattr("nullion.chat_operator.resume_approved_telegram_request", lambda *args, **kwargs: None)
    session.terminal("1")
    reply = session.send("opaque_write")

    assert session.ran == [] and "may already be running elsewhere" in reply


class Stream(StringIO):
    def __init__(self, text="", *, terminal):
        super().__init__(text)
        self.terminal = terminal

    def isatty(self):
        return self.terminal


@settings(deadline=None, max_examples=32)
@given(kind=KINDS, answers=st.lists(ANSWERS, min_size=1, max_size=5),
       terminals=st.sampled_from([(False, False), (True, False), (False, True)]))
@example(kind="web", answers=["1"], terminals=(False, True))
@example(kind="budget", answers=["1"], terminals=(True, False))
def test_input_without_a_terminal_never_decides_a_request(kind, answers, terminals):
    with TemporaryDirectory() as folder:
        runtime = bootstrap_persistent_runtime(Path(folder) / "runtime.db")
        approval = approval_of(kind)
        runtime.store.add_approval_request(approval)
        source = Stream("\n".join(answers) + "\n", terminal=terminals[0])
        with patch.object(cli.sys, "stdin", source), patch.object(cli.sys, "stdout", Stream(terminal=terminals[1])):
            reply = cli._review_approval(approval.approval_id, runtime=runtime, orchestrator=None,
                                         registry=ToolRegistry(), conversation_id=CONVERSATION)

        assert isinstance(reply, cli._ApprovalUndecided)
        assert source.tell() == 0
        assert runtime.store.list_approval_requests() == [approval]
        assert approval.status.value == "pending"
