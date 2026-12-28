import pytest

from hypothesis import given, strategies as st

from nullion.admin_settings import register_admin_settings_tools, settings_actor_scope
from nullion.approval_decisions import approve_request_with_mode
from nullion.chat_operator import execute_approved_tool_call_from_approval_context
from nullion.runtime import bootstrap_persistent_runtime, invoke_tool_with_boundary_policy
from nullion.tools import ToolInvocation, ToolRegistry


@pytest.fixture
def settings_runtime(tmp_path, monkeypatch):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    for name in ("NULLION_TASK_PLANNER_FEED_MODE", "NULLION_ACTIVITY_TRACE_ENABLED",
                 "NULLION_TELEGRAM_CHAT_STREAMING_ENABLED"):
        monkeypatch.delenv(name, raising=False)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = ToolRegistry()
    runtime.active_tool_registry = registry
    registry.live_tracker_store_path = tmp_path / "runtime.db"
    register_admin_settings_tools(registry)
    return runtime


def invoke(runtime, name, args, *, actor="web:local-operator", conversation="web:settings", ident="settings-1"):
    return invoke_tool_with_boundary_policy(runtime.store,
        ToolInvocation(ident, name, conversation, args, flow_context={
            "conversation_id": conversation, "settings_actor": actor}),
        registry=runtime.active_tool_registry)


def test_settings_read_and_write_require_verified_admin(settings_runtime):
    runtime = settings_runtime
    for name, arguments in [
        ("settings_read", {"settings": ["planner_feed"]}),
        ("settings_update", {"setting": "planner_feed", "value": False}),
    ]:
        assert invoke(runtime, name, arguments, actor=None).status == "denied"
        assert invoke(runtime, name, arguments, conversation="telegram:9").status == "denied"
    result = invoke(runtime, "settings_read", {"settings": ["planner_feed"]})
    assert result.output["settings"][0]["value"] is True
    assert runtime.store.list_approval_requests() == []


@pytest.mark.parametrize("name,value", [
    ("planner_feed", False), ("activity_display", True), ("chat_streaming", False), ("setup_tips", False),
    ("live_tracker_concurrency", 7),
])
def test_one_time_settings_review_and_applied_value(settings_runtime, name, value):
    runtime = settings_runtime
    args = {"setting": name, "value": value}
    proposal = invoke(runtime, "settings_update", args)
    approval_id = proposal.output["approval_id"]
    assert proposal.status == "denied"
    approval = runtime.store.get_approval_request(approval_id)
    assert approval.context["settings_review"]["new_value"] == value
    with pytest.raises(ValueError, match="Only the admin"):
        approve_request_with_mode(runtime, approval_id, source="other")
    with settings_actor_scope("web:local-operator"):
        with pytest.raises(ValueError):
            approve_request_with_mode(runtime, approval_id, source="web", mode="always")
        approve_request_with_mode(runtime, approval_id, source="web", mode="once")
    result = execute_approved_tool_call_from_approval_context(runtime, approval_id)
    assert result.status == "completed", result
    assert result.output["setting"]["value"] == value
    assert execute_approved_tool_call_from_approval_context(runtime, approval_id) is None
    assert invoke(runtime, "settings_update", args).status == "denied"
    events = [event for event in runtime.store.events if event.event_type == "settings.admin_updated"]
    assert len(events) == 1 and events[0].actor == "web:local-operator"


@pytest.mark.parametrize("setting,value", [("planner_feed", False), ("live_tracker_concurrency", 5)])
def test_stale_preview_cannot_overwrite_another_settings_save(settings_runtime, setting, value):
    from nullion.admin_settings import env_path, write_env_updates
    from nullion.live_tracking_tools import tracker_store_for_registry

    runtime = settings_runtime
    proposal = invoke(runtime, "settings_update", {"setting": setting, "value": value})
    approval_id = proposal.output["approval_id"]
    if setting == "planner_feed":
        write_env_updates(env_path(), {"NULLION_TASK_PLANNER_FEED_MODE": "task"})
    else:
        tracker_store_for_registry(runtime.active_tool_registry).set_capacity(8)
    with settings_actor_scope("web:local-operator"):
        approve_request_with_mode(runtime, approval_id, source="web")
    result = execute_approved_tool_call_from_approval_context(runtime, approval_id)
    assert result.status == "failed"
    assert "fresh preview" in result.output["message"]
    current = invoke(runtime, "settings_read", {"settings": [setting]})
    assert current.output["settings"][0]["value"] == (True if setting == "planner_feed" else 8)


def test_requester_losing_admin_access_cannot_apply_approved_change(settings_runtime, monkeypatch):
    from nullion.admin_settings import env_path, write_env_updates
    runtime = settings_runtime
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "202")
    args = {"setting": "planner_feed", "value": False}
    proposal = invoke(runtime, "settings_update", args, actor="telegram:202", conversation="telegram:202")
    approval_id = proposal.output["approval_id"]
    with settings_actor_scope("telegram:202"):
        approve_request_with_mode(runtime, approval_id, source="telegram")
    write_env_updates(env_path(), {"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "203"})
    result = execute_approved_tool_call_from_approval_context(runtime, approval_id)
    assert result.status == "denied"
    assert invoke(runtime, "settings_read", {"settings": ["planner_feed"]}).output["settings"][0]["value"] is True


def test_number_only_selects_the_last_typed_settings_preview(settings_runtime):
    from datetime import UTC, datetime
    from nullion.admin_settings import pending_settings_choice

    runtime = settings_runtime
    proposal = invoke(runtime, "settings_update", {"setting": "planner_feed", "value": False})
    row = {"conversation_id": "web:settings", "event_type": "conversation.chat_turn"}
    runtime.store.add_conversation_event({**row, "created_at": datetime.now(UTC).isoformat(),
        "turn_id": "preview", "tool_results": [{"tool_name": "settings_update", "output": proposal.output}]})
    with settings_actor_scope("web:local-operator"):
        approval, turn_id = pending_settings_choice(runtime.store, "web:settings")
        assert approval.approval_id == proposal.output["approval_id"] and turn_id == "preview"
        runtime.store.add_conversation_event({**row, "created_at": datetime.now(UTC).isoformat(),
            "tool_results": []})
        assert pending_settings_choice(runtime.store, "web:settings") is None


@given(selected=st.sets(st.sampled_from(['settings_read', 'settings_update'])),
       text=st.sampled_from(['設定', 'الإعدادات', '📊', '']))
def test_explicit_settings_scope_does_not_grant_scheduled_access(selected, text):
    from nullion.admin_settings import SETTINGS_TOOLS
    from nullion.cron_execution_tools import CronExecutionToolRegistry
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

    registry = ToolRegistry()
    register_admin_settings_tools(registry)
    scope = ScopedTurnToolRegistry(
        registry, evidence=TurnToolEvidence(current_user_message=text),
        tool_scope_decision=TurnToolScopeDecision(valid=True, requested_tool_names=tuple(sorted(selected))),
    )
    assert {name for name in SETTINGS_TOOLS if scope.can_invoke_tool(name)} == selected
    scheduled = CronExecutionToolRegistry(registry, allowed_tool_names=SETTINGS_TOOLS)
    assert SETTINGS_TOOLS.isdisjoint(scheduled.tool_definition_names())
    for name in SETTINGS_TOOLS:
        with pytest.raises(KeyError):
            scheduled.get_spec(name)
    assert registry.get_spec('settings_update').requires_approval
