"""One module goes on after an approval. The web chat and the messaging chats only word its result."""
from datetime import UTC, datetime
from itertools import count
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from hypothesis import given, settings, strategies as st

from nullion import chat_operator, web_app
from nullion.agent_orchestrator import TurnResult
from nullion.approval_continuation import (
    ASK_AGAIN, NOT_RESTORED, NOT_SAVED, UNSURE, Continuation, _may_have_changed, continue_approved_request)
from nullion.approvals import create_approval_request
from nullion.runtime import bootstrap_persistent_runtime
from nullion.suspended_turns import SuspendedTurn
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

ARGUMENTS = {"item": "公园"}
_ids = count()


@pytest.fixture
def approved(tmp_path):
    def approved(chat, effect, *, saved, fails):
        """Approve one call in this chat and go on. Returns the runs of the call, the resumes and the text."""
        runtime = bootstrap_persistent_runtime(tmp_path / f"runtime-{next(_ids)}.db")
        ran, resumed = [], []
        registry = runtime.active_tool_registry = ToolRegistry()

        def run(call):
            ran.append(dict(call.arguments))
            return ToolResult(call.invocation_id, call.tool_name, "completed", {"message": "Erledigt."})

        registry.register(ToolSpec("opaque", "Do it", ToolRiskLevel.LOW, effect, False, 5), run)
        registry.register(ToolSpec("other", "Save", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5), run)
        conversation = f"{chat}:operator"
        approval = create_approval_request(conversation, "use_tool", "opaque", context={
            "tool_name": "opaque", "tool_arguments": ARGUMENTS, "approval_invocation_id": "call-1"})
        runtime.store.add_approval_request(approval)
        runtime.approve_approval_request(approval.approval_id, principal_id=conversation, permissions=())
        rows = [{"invocation_id": "call-1", "tool_name": "opaque", "status": "denied", "arguments": ARGUMENTS,
                 "output": {"reason": "approval_required", "tool_arguments": ARGUMENTS}}] if saved else []
        runtime.store.add_suspended_turn(SuspendedTurn(
            approval_id=approval.approval_id, conversation_id=conversation, chat_id="operator", message="/chat 资料",
            request_id=None, message_id=None, created_at=datetime.now(UTC), pending_tool_calls=rows,
            messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "资料"}]}]))

        class Orchestrator:
            model_client = None

            def run_turn(self, **kwargs):
                raise AssertionError("a request must never start over")

            def resume_turn(self, **kwargs):
                resumed.append(kwargs)
                if fails == "after a change":
                    kwargs["tool_result_callback"](ToolResult("call-2", "other", "completed", {}))
                if fails:
                    raise TimeoutError
                return TurnResult("turn", "营业到18点。", response_fulfilled=True)

        def go_on():
            if chat == "web":
                payload = web_app._resume_web_turn_from_snapshot(
                    runtime, approval_id=approval.approval_id, orchestrator=Orchestrator(), registry=registry)
                return payload and payload["text"]
            return chat_operator.resume_approved_telegram_request(
                runtime, approval_id=approval.approval_id, chat_id="operator", agent_orchestrator=Orchestrator())

        first, second = go_on(), go_on()
        assert not second  # A second tap finds the approval used.
        return ran, resumed, first

    return approved


def test_every_chat_goes_on_the_same_way_and_only_once(approved):
    @settings(deadline=None, max_examples=20)
    @given(st.sampled_from([ToolSideEffectClass.READ, ToolSideEffectClass.WRITE]), st.booleans(),
           st.sampled_from(["", "at once", "after a change"]))
    def check(effect, saved, fails):
        outcomes = []
        for chat in ("web", "telegram"):
            ran, resumed, text = approved(chat, effect, saved=saved, fails=fails)
            if effect is ToolSideEffectClass.WRITE:
                assert ran == [ARGUMENTS] and not resumed and "Erledigt." in text
            else:
                assert not ran and len(resumed) == 1
                # Only a request that changed something needs a look before it is asked for again.
                assert {"": "营业到18点。", "at once": ASK_AGAIN, "after a change": UNSURE}[fails] in text
            outcomes.append((len(ran), len(resumed)))
        assert outcomes[0] == outcomes[1]

    check()


@pytest.mark.parametrize("chat", ["web", "telegram"])
@pytest.mark.parametrize("tool,known,ending", [
    ("calendar_create", True, "limit"), ("calendar_create", True, "error"), ("calendar_create", False, "nothing ran"),
    ("email_send", True, "limit"), ("email_send", True, "error after the send"),
    ("email_send", False, "error"), ("email_send", False, "nothing ran")])
def test_a_stopped_job_never_stays_waiting(tmp_path, monkeypatch, chat, tool, known, ending):
    """The approval is used, so nobody could settle the run or its task later."""
    from nullion import agent_turn_limits, approval_resume, cron_scheduler_state

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    settled, frames, ran = [], [], []
    monkeypatch.setattr(cron_scheduler_state, "checkpoint_approved_run", lambda *args, **values: settled.append(values))
    monkeypatch.setattr(approval_resume, "update_resumed_task_frame",
                        lambda store, held, *, needs_input, complete: frames.append((needs_input, complete)))
    registry = runtime.active_tool_registry = ToolRegistry()
    sent = ToolResult("call-1", tool, "completed", {"message": "Erledigt."})
    registry.register(ToolSpec(tool, "Do it", ToolRiskLevel.HIGH, ToolSideEffectClass.ACCOUNT_WRITE, True, 5),
                      lambda call: ran.append(call) or sent)
    conversation = f"{chat}:operator"
    flow = {"scheduled_task_run": True, "cron_id": "job", "scheduled_job_binding": "binding", "conversation_id": conversation,
            "planned_action_tool_names": [tool], "scheduled_chat_delivery_mode": "report", "requires_artifact_delivery": False}
    approval = create_approval_request(conversation, "use_tool", tool, context={
        "tool_name": tool, "tool_arguments": ARGUMENTS, "approval_invocation_id": "call-1", "trigger_flow": flow})
    runtime.store.add_approval_request(approval)
    runtime.approve_approval_request(approval.approval_id, principal_id=conversation, permissions=())
    runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=approval.approval_id, conversation_id=conversation, chat_id="operator", message="/chat 资料",
        request_id=None, message_id=None, created_at=datetime.now(UTC), pending_tool_calls=[],
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "资料"}]}]))
    monkeypatch.setattr(chat_operator, "execute_approved_pending_tool_call", lambda *args, **values: None)
    monkeypatch.setattr(chat_operator, "execute_approved_tool_call_from_approval_context", lambda *args, **values: sent if known else None)
    # The saved email program sends in the loop. The calendar change runs before it.
    monkeypatch.setattr(chat_operator, "approved_continuation", lambda *args, **values: {"saved": 1} if tool == "email_send" and ending != "nothing ran" else {})
    monkeypatch.setattr(approval_resume, "scheduled_calendar_continuation", lambda *args, **values: {"saved": 1})
    monkeypatch.setattr(approval_resume, "resume_after_calendar_change", lambda resume, done: resume)

    def refuse(*args, **values):
        raise OSError

    monkeypatch.setattr(agent_turn_limits, "store_hard_limit_approval", refuse)
    if ending == "error after the send":
        monkeypatch.setattr(agent_turn_limits, "attach_research_budget_approval", refuse)

    class Orchestrator:
        model_client = None

        def resume_turn(self, **values):
            if ending == "error":
                raise TimeoutError
            return TurnResult("turn", "Zwischenstand", tool_results=[sent], reached_iteration_limit=True)

    if chat == "web":
        text = web_app._resume_web_turn_from_snapshot(
            runtime, approval_id=approval.approval_id, orchestrator=Orchestrator(), registry=registry)["text"]
    else:
        text = chat_operator.resume_approved_telegram_request(
            runtime, approval_id=approval.approval_id, chat_id="operator", agent_orchestrator=Orchestrator())
    assert {"limit": NOT_SAVED, "nothing ran": NOT_RESTORED}.get(ending, UNSURE) in text
    assert frames == [(False, False)] and runtime.store.get_suspended_turn(approval.approval_id) is None
    (outcome,) = settled
    assert outcome["succeeded"] is False
    if tool == "email_send":
        assert outcome["report_missing"] is known
    else:
        assert outcome["failure_reason"] == ("calendar changed, chat report unconfirmed" if known else "approved calendar change unconfirmed")


def test_a_callback_that_breaks_after_the_change_never_invites_a_second_run():
    """Whatever fails after the approved call, the reader is asked to check first."""
    held = SimpleNamespace(message="/chat 资料", mission_id=None, pending_tool_calls=[], messages_snapshot=[], conversation_id="web:x",
                           chat_id=None, approval_id="a", resume_token=None, group_id=None)
    approval = SimpleNamespace(action="use_tool", resource="opaque", context={}, requested_by="web:x", status=None)
    done = ToolResult("call-1", "opaque", "completed", {})

    def broken(result):
        raise RuntimeError

    with (patch("nullion.request_progress.approval_resume_progress", lambda *args: ({"tool_result_callback": broken}, lambda: None)),
          patch.object(chat_operator, "with_personal_tools_after_a_yes", lambda runtime, held, approval, registry, settings: registry),
          patch.object(chat_operator, "approved_continuation", lambda *args, **values: {}),
          patch.object(chat_operator, "execute_approved_pending_tool_call", lambda *args, **values: done)):
        out = continue_approved_request(SimpleNamespace(store=None), held, approval, orchestrator=None, registry=ToolRegistry(),
                                        conversation_id="web:x", principal_id="web:x", source_turn_id=None)
    assert out.stopped == UNSURE and out.known == (done,)


def _tools(ran=None):
    registry = ToolRegistry()
    for name, effect in (("read", ToolSideEffectClass.READ), ("write", ToolSideEffectClass.WRITE)):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 5, input_schema={"type": "object"}),
                          lambda call: (ran.append(call.tool_name), ToolResult(call.invocation_id, call.tool_name, "completed", {}))[1])
    return registry


NAMES = st.lists(st.sampled_from(["read", "write", "gone"]), max_size=3)


@given(st.sampled_from(["use_tool", "allow_boundary", "extend"]), st.sampled_from([None, "read", "write", "gone"]),
       NAMES, NAMES, NAMES, st.booleans(), st.sampled_from(["", "context", "group"]))
def test_only_known_reads_may_be_asked_for_again(action, tool, before, at_limit, after, history, delegated):
    def rows(names):
        return [ToolResult("call", name, "completed", {}) for name in names]

    context = {**({"tool_name": tool} if tool else {}), **({"delegated_resume": {"id": 1}} if delegated == "context" else {})}
    approval = SimpleNamespace(action=action, resource="https://haus.test/", context=context)
    held = SimpleNamespace(pending_tool_calls=[{"tool_name": name} for name in before],
                           group_id="g" if delegated == "group" else None, messages_snapshot=[{}] * (2 if history else 1))
    out = Continuation(known=tuple(rows(after)), from_checkpoint=SimpleNamespace(tool_results=rows(at_limit)) if at_limit else None)
    names = {*([tool] if tool else []), *before, *at_limit, *after}
    unknown = delegated or history and not before and not at_limit or action == "use_tool" and tool is None
    assert _may_have_changed(out, held, approval, _tools([])) is not (names == {"read"} and not unknown)


@pytest.mark.parametrize("change", [False, True])
@pytest.mark.parametrize("in_program", [False, True])
def test_a_change_of_the_real_step_loop_is_known_when_it_breaks_off(tmp_path, monkeypatch, change, in_program):
    from nullion.agent_orchestrator import AgentOrchestrator
    from tests.workflow_provider_protocol import workflow_provider_reply

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if in_program else "off")
    runtime, ran = bootstrap_persistent_runtime(tmp_path / "runtime.db"), []
    registry = _tools(ran)
    wanted = "write" if change else "read"
    call = ("code_mode", {"tool_names": [wanted], "code": f"call_tool('{wanted}', {{}})"}) if in_program else (wanted, {})

    class Model:
        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            if not ran:
                return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "c1", "name": call[0], "input": call[1]}]}
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "18:30."}]}

    class Breaks(AgentOrchestrator):
        def resume_turn(self, **kwargs):
            super().resume_turn(**kwargs)
            raise TimeoutError

    approval = create_approval_request("web:x", "allow_boundary", "https://haus.test/", context={"tool_name": "read"})
    runtime.store.add_approval_request(approval)
    held = SuspendedTurn(approval_id=approval.approval_id, conversation_id="web:x", chat_id=None, message="/chat 资料",
                         request_id=None, message_id=None, created_at=datetime.now(UTC),
                         messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "资料"}]}])
    out = continue_approved_request(runtime, held, approval, orchestrator=Breaks(model_client=Model()), registry=registry,
                                    conversation_id="web:x", principal_id="web:x", source_turn_id=None)
    assert ran == [wanted] and wanted in {row.tool_name for row in out.known}
    assert out.stopped == (UNSURE if change else ASK_AGAIN)
