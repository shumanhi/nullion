"""One run may mix calendar changes only when a saved permission covers each of them."""
import asyncio
from datetime import UTC, datetime, timedelta
import os
from types import SimpleNamespace

import pytest

from tests.e2e.test_calendar_approval_choices import ARGUMENTS, TOOLS, call, fixture, scheduled

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")

ADD, UPDATE, DELETE = "calendar_create", "calendar_update", "calendar_delete"
METHODS = {ADD: "POST", UPDATE: "PATCH", DELETE: "DELETE"}
MIXES = [(ADD, DELETE), (ADD, UPDATE), (UPDATE, DELETE)]


def allow(runtime, *tools, expires_at=None):
    from nullion.approvals import create_permission_grant

    for tool in tools:
        runtime.store.add_permission_grant(create_permission_grant(
            approval_id=f"saved-{tool}", principal_id="global:operator", permission=f"tool:{tool}",
            granted_by="operator", expires_at=expires_at))


def revoke(runtime, tool):
    from dataclasses import replace

    grant, = [row for row in runtime.store.list_permission_grants() if row.permission == f"tool:{tool}"]
    runtime.store.add_permission_grant(replace(grant, revoked_at=datetime.now(UTC), revoked_by="operator"))


def chat(tmp_path, monkeypatch, plan, *, setup, before_step=None):
    from nullion import messaging_turn_graph as graph, turn_context_policy
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.messaging_adapters import MessagingIngress
    from nullion.telegram_app import ChatOperatorService
    from tests.e2e.test_scheduled_report_completion import text_response, tool_response
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime, registry, calendar = fixture(tmp_path, monkeypatch)
    setup(runtime)
    monkeypatch.setenv("NULLION_SLACK_OPERATOR_USER_ID", "123")
    monkeypatch.setattr(turn_context_policy, "_active_connector_provider_context", lambda: ({
        "provider_id": "custom_connector_provider", "permission_mode": "write",
        "active_app_ids": ["google-calendar"], "structured_tools": ["calendar_list", *TOOLS]},))
    request = "予定を整理してください"
    wanted = list(dict.fromkeys(plan))

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            done = len(calendar.writes)
            if done == len(plan):
                return text_response("予定を整理しました。")
            if not set(wanted) <= {row.get("name") for row in kwargs.get("tools") or ()}:
                return tool_response("request_tool_scope", {"capabilities": ["connector"], "tool_names": wanted,
                    "required_tool_names": wanted, "source_user_requested": True, "source_evidence": request})
            if before_step:
                before_step(runtime, done)
            response = tool_response(plan[done], ARGUMENTS[plan[done]])
            response["content"][0]["id"] += f"-{done}"
            return response

    settings = load_settings()
    settings.slack.enabled = True
    service = ChatOperatorService(runtime, "", None, settings, chat_channels=("slack",),
                                  agent_orchestrator=AgentOrchestrator(model_client=Model()))
    result = asyncio.run(asyncio.to_thread(graph.run_messaging_turn_graph, service, MessagingIngress(
        channel="slack", user_id="123", delivery_target_id="ABC", text=request, request_id="slack-mix")))
    return SimpleNamespace(runtime=runtime, calendar=calendar, reply=result.reply or "")


def methods(run):
    return [row[0] for row in run.calendar.writes]


@pytest.mark.parametrize("mix", MIXES)
def test_always_allowed_mix_completes_in_one_scheduled_run(tmp_path, monkeypatch, mix):
    run = scheduled(tmp_path, monkeypatch, mix[0], setup=lambda runtime: allow(runtime, *mix),
                    steps=[(tool, ARGUMENTS[tool]) for tool in mix])
    assert methods(run) == [METHODS[tool] for tool in mix], run.outcome.get("text")
    assert not run.calendar.reads and not run.runtime.store.list_approval_requests()
    assert any("予定を整理しました" in str(row.get("text")) for row in run.deliveries)


@pytest.mark.parametrize("mix", MIXES)
def test_always_allowed_mix_completes_in_one_chat_run(tmp_path, monkeypatch, mix):
    run = chat(tmp_path, monkeypatch, mix, setup=lambda runtime: allow(runtime, *mix))
    assert methods(run) == [METHODS[tool] for tool in mix], run.reply
    assert "予定を整理しました" in run.reply and not run.runtime.store.list_approval_requests()


def test_unsaved_second_change_still_stops_the_run(tmp_path, monkeypatch):
    job = scheduled(tmp_path / "job", monkeypatch, ADD, setup=lambda runtime: allow(runtime, ADD),
                    steps=[(ADD, ARGUMENTS[ADD]), (DELETE, ARGUMENTS[DELETE])])
    assert methods(job) == ["POST"] and "I stopped before a separate calendar delete" in job.outcome["text"]
    talk = chat(tmp_path / "chat", monkeypatch, (ADD, DELETE), setup=lambda runtime: allow(runtime, ADD))
    assert methods(talk) == ["POST"] and "I stopped before a separate calendar delete" in talk.reply


@pytest.mark.parametrize("change", ["revoked", "expired"])
def test_permission_lost_during_the_run_stops_the_next_change(tmp_path, monkeypatch, change):
    def setup(runtime):
        allow(runtime, ADD, DELETE)

    def lose(runtime, done):
        if done == 1:
            if change == "revoked":
                revoke(runtime, DELETE)
            else:
                from dataclasses import replace
                grant, = [row for row in runtime.store.list_permission_grants() if row.permission == f"tool:{DELETE}"]
                runtime.store.add_permission_grant(replace(grant, expires_at=datetime.now(UTC) - timedelta(seconds=1)))

    run = chat(tmp_path, monkeypatch, (ADD, DELETE), setup=setup, before_step=lose)
    assert methods(run) == ["POST"], run.reply


def guard(runtime, registry, tool, *earlier):
    from nullion.agent_turn.approvals import _same_domain_mixed_account_write_guard_result
    from nullion.tools import ToolInvocation, ToolResult

    results = [row if isinstance(row, ToolResult) else ToolResult(f"earlier-{row}", row, "completed", {}) for row in earlier]
    return _same_domain_mixed_account_write_guard_result(
        ToolInvocation("next", tool, "web:calendar", ARGUMENTS.get(tool, {})),
        tool_registry=registry, tool_results=results, policy_store=runtime.store)


@pytest.mark.parametrize("once", [ADD, DELETE])
def test_allow_once_never_counts(tmp_path, monkeypatch, once):
    from nullion.approval_decisions import approve_request_with_mode

    runtime, registry, _ = fixture(tmp_path, monkeypatch)
    allow(runtime, DELETE if once == ADD else ADD)
    approval_id = call(runtime, registry, once).output["approval_id"]
    approve_request_with_mode(runtime, approval_id, mode="once", source="fixture")
    assert guard(runtime, registry, DELETE, ADD) is not None
    if once == ADD:
        # Always allowing the tool afterwards does not cover the earlier one-off change.
        from nullion.tools import ToolResult

        allow(runtime, ADD)
        bound = runtime.store.get_approval_request(approval_id).context["approval_invocation_id"]
        assert guard(runtime, registry, DELETE, ToolResult(bound, ADD, "completed", {})) is not None
        assert guard(runtime, registry, DELETE, ADD) is None


@pytest.mark.parametrize("lost", [ADD, DELETE])
def test_revoked_or_expired_permission_never_counts(tmp_path, monkeypatch, lost):
    runtime, registry, _ = fixture(tmp_path, monkeypatch)
    allow(runtime, ADD, DELETE)
    assert guard(runtime, registry, DELETE, ADD) is None
    revoke(runtime, lost)
    assert guard(runtime, registry, DELETE, ADD) is not None
    allow(runtime, lost, expires_at=datetime.now(UTC) - timedelta(seconds=1))
    assert guard(runtime, registry, DELETE, ADD) is not None


def test_other_account_writes_keep_the_guard(tmp_path, monkeypatch):
    from nullion.tools import ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime, registry, _ = fixture(tmp_path, monkeypatch)
    for name, tag in (("contacts_create", "contacts"), ("contacts_delete", "contacts"), ("calendar_share", "calendar")):
        registry.register(ToolSpec(name, name, ToolRiskLevel.HIGH, ToolSideEffectClass.ACCOUNT_WRITE, True, 5,
            capability_tags=(tag, "connector", "account_write")), lambda invocation: None)
    names = ("contacts_create", "contacts_delete", "calendar_share", "email_send", "connector_request")
    allow(runtime, *TOOLS, *names)
    # The same service still stops, and separate services were never affected.
    assert guard(runtime, registry, "contacts_delete", "contacts_create") is not None
    assert guard(runtime, registry, "calendar_share", ADD) is not None
    assert guard(runtime, registry, DELETE, "calendar_share", ADD) is not None
    for other in ("email_send", "connector_request"):
        assert registry.get_spec(other) is not None
        without_store = guard(SimpleNamespace(store=None), registry, DELETE, other)
        assert guard(runtime, registry, DELETE, other) == without_store
        assert guard(runtime, registry, other, ADD) == guard(SimpleNamespace(store=None), registry, other, ADD)


def test_repeated_change_still_runs_once(tmp_path, monkeypatch):
    run = scheduled(tmp_path, monkeypatch, ADD, setup=lambda runtime: allow(runtime, ADD, DELETE),
                    steps=[(ADD, ARGUMENTS[ADD]), (DELETE, ARGUMENTS[DELETE]), (ADD, ARGUMENTS[ADD])])
    assert methods(run) == ["POST", "DELETE"], run.outcome.get("text")
