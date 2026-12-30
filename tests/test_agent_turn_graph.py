from __future__ import annotations

from tests.workflow_provider_protocol import workflow_provider_reply
import base64
from datetime import UTC, datetime
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.artifacts import artifact_path_for_generated_file
from nullion.task_frames import (
    TaskFrame,
    TaskFrameExecutionContract,
    TaskFrameFinishCriteria,
    TaskFrameOperation,
    TaskFrameOutputContract,
    TaskFrameStatus,
    TaskFrameTarget,
)
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec


def _registry_with_tool(name: str, handler):
    registry = ToolRegistry()
    registry.register(
        ToolSpec(
            name=name,
            description=name,
            risk_level=ToolRiskLevel.LOW,
            side_effect_class=ToolSideEffectClass.READ,
            requires_approval=False,
            timeout_seconds=5,
        ),
        handler,
    )
    return registry


def test_agent_turn_graph_suspends_on_approval_required_tool(monkeypatch) -> None:
    class Client:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tool-1",
                        "name": "web_fetch",
                        "input": {"url": "https://example.com"},
                    }
                ],
            }

    class Store:
        def __init__(self) -> None:
            self.approvals = {}
            self.suspended = []

        def get_approval_request(self, approval_id):
            return self.approvals.get(approval_id)

        def add_approval_request(self, approval) -> None:
            self.approvals[approval.approval_id] = approval

        def add_suspended_turn(self, turn) -> None:
            self.suspended.append(turn)

    store = Store()
    registry = _registry_with_tool(
        "web_fetch",
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {}),
    )

    def deny_for_approval(store, invocation, registry):
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "denied",
            {"reason": "approval_required", "approval_id": "ap-graph"},
        )

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", deny_for_approval)

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="fetch this",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
    )

    assert result.suspended_for_approval
    assert result.approval_id == "ap-graph"
    assert len(store.suspended) == 1
    assert store.suspended[0].approval_id == "ap-graph"
    assert store.approvals["ap-graph"].status.value == "pending"


def test_agent_turn_graph_blocks_mixed_calendar_delete_after_completed_create() -> None:
    class Client:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tool-create-1",
                        "name": "calendar_create",
                        "input": {"summary": "PTO hold", "start": "2026-09-03", "end": "2026-09-04"},
                    },
                    {
                        "type": "tool_use",
                        "id": "tool-create-2",
                        "name": "calendar_create",
                        "input": {"summary": "PTO hold", "start": "2026-09-10", "end": "2026-09-11"},
                    },
                    {
                        "type": "tool_use",
                        "id": "tool-delete",
                        "name": "calendar_delete",
                        "input": {"event_id": "event-1", "calendar_id": "primary"},
                    },
                ],
            }

    registry = ToolRegistry()
    registry.register(
        ToolSpec(
            "calendar_create",
            "Create calendar event",
            ToolRiskLevel.HIGH,
            ToolSideEffectClass.ACCOUNT_WRITE,
            True,
            5,
            capability_tags=("calendar", "connector", "account_write"),
        ),
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"message": "Calendar event create completed.", "summary": "PTO hold"},
        ),
    )

    def fail_if_delete_invoked(invocation):
        raise AssertionError("calendar_delete should be blocked before invocation")

    registry.register(
        ToolSpec(
            "calendar_delete",
            "Delete calendar event",
            ToolRiskLevel.HIGH,
            ToolSideEffectClass.ACCOUNT_WRITE,
            True,
            5,
            capability_tags=("calendar", "connector", "account_write"),
        ),
        fail_if_delete_invoked,
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="3",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert result.suspended_for_approval is False
    assert result.approval_id is None
    assert [tool.tool_name for tool in result.tool_results] == [
        "calendar_create",
        "calendar_create",
        "calendar_delete",
    ]
    blocked = result.tool_results[-1]
    assert blocked.status == "blocked"
    assert blocked.output["reason"] == "same_domain_mixed_account_write_after_completed_write"
    assert blocked.output["completed_account_write_tools"] == {"calendar_create": 2}
    assert "calendar create x2" in (result.final_text or "")
    assert "calendar delete" in (result.final_text or "")


def test_agent_turn_graph_suspends_on_direct_approval_required_status(monkeypatch) -> None:
    class Client:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tool-1",
                        "name": "email_send",
                        "input": {"to": ["recipient@example.com"], "subject": "Stage approval", "body": "Test body"},
                    }
                ],
            }

    class Store:
        def __init__(self) -> None:
            self.approvals = {}
            self.suspended = []

        def get_approval_request(self, approval_id):
            return self.approvals.get(approval_id)

        def add_approval_request(self, approval) -> None:
            self.approvals[approval.approval_id] = approval

        def add_suspended_turn(self, turn) -> None:
            self.suspended.append(turn)

    store = Store()
    registry = _registry_with_tool(
        "email_send",
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {}),
    )

    def direct_approval_required(store, invocation, registry):
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "approval_required",
            {"reason": "approval_required", "requires_approval": True, "approval_id": "ap-direct"},
        )

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", direct_approval_required)

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="web:stage-approval",
        principal_id="web:stage-approval",
        user_message="send this",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
    )

    assert result.suspended_for_approval
    assert result.approval_id == "ap-direct"
    assert len(store.suspended) == 1
    assert store.suspended[0].approval_id == "ap-direct"
    assert store.approvals["ap-direct"].status.value == "pending"


def test_agent_turn_graph_materializes_orphan_approval_required_result(monkeypatch) -> None:
    class Client:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tool-1",
                        "name": "email_send",
                        "input": {
                            "to": ["recipient@example.com"],
                            "subject": "Stage approval",
                            "body": "Test body",
                        },
                    }
                ],
            }

    class Store:
        def __init__(self) -> None:
            self.approvals = {}
            self.suspended = []

        def get_approval_request(self, approval_id):
            return self.approvals.get(approval_id)

        def add_approval_request(self, approval) -> None:
            self.approvals[approval.approval_id] = approval

        def add_suspended_turn(self, turn) -> None:
            self.suspended.append(turn)

    store = Store()
    registry = _registry_with_tool(
        "email_send",
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {}),
    )

    def deny_for_approval(store, invocation, registry):
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "denied",
            {
                "reason": "approval_required",
                "requires_approval": True,
            },
            "Approval required for tool: email_send",
        )

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", deny_for_approval)

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="web:stage-live",
        principal_id="web:stage-live",
        user_message="send the email",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
    )

    assert result.suspended_for_approval
    assert result.approval_id
    assert len(store.suspended) == 1
    assert store.suspended[0].approval_id == result.approval_id
    approval = store.approvals[result.approval_id]
    assert approval.status.value == "pending"
    assert approval.action == "use_tool"
    assert approval.resource == "email_send"
    assert approval.context["tool_name"] == "email_send"
    assert approval.context["tool_arguments"] == {
        "to": ["recipient@example.com"],
        "subject": "Stage approval",
        "body": "Test body",
    }


def test_agent_turn_graph_uses_actionable_policy_store_when_stores_differ(monkeypatch) -> None:
    class Client:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tool-1",
                        "name": "email_send",
                        "input": {
                            "to": ["recipient@example.com"],
                            "subject": "Stage approval",
                            "body": "Test body",
                        },
                    }
                ],
            }

    class Store:
        def __init__(self) -> None:
            self.approvals = {}
            self.suspended = []

        def get_approval_request(self, approval_id):
            return self.approvals.get(approval_id)

        def add_approval_request(self, approval) -> None:
            self.approvals[approval.approval_id] = approval

        def add_suspended_turn(self, turn) -> None:
            self.suspended.append(turn)

    policy_store = Store()
    approval_store = object()
    registry = _registry_with_tool(
        "email_send",
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {}),
    )

    def deny_for_approval(store, invocation, registry):
        assert store is policy_store
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "denied",
            {
                "reason": "approval_required",
                "requires_approval": True,
                "approval_id": "ap-policy-store",
            },
            "Approval required for tool: email_send",
        )

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", deny_for_approval)

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="web:stage-live",
        principal_id="web:stage-live",
        user_message="send the email",
        conversation_history=[],
        tool_registry=registry,
        policy_store=policy_store,
        approval_store=approval_store,
    )

    assert result.suspended_for_approval
    assert result.approval_id == "ap-policy-store"
    assert len(policy_store.suspended) == 1
    assert policy_store.approvals["ap-policy-store"].status.value == "pending"


def test_agent_turn_graph_approval_required_beats_completed_artifact_reply(monkeypatch, tmp_path) -> None:
    artifact = tmp_path / "stage_qa_test.csv"
    artifact.write_text("name,value\nqa,1\n", encoding="utf-8")

    class Client:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tool-1",
                        "name": "email_send",
                        "input": {
                            "to": ["recipient@example.com"],
                            "subject": "Stage approval",
                            "body": "Test body",
                            "attachment_paths": [str(artifact)],
                        },
                    }
                ],
            }

    class Store:
        def __init__(self) -> None:
            self.approvals = {}
            self.suspended = []

        def get_approval_request(self, approval_id):
            return self.approvals.get(approval_id)

        def add_approval_request(self, approval) -> None:
            self.approvals[approval.approval_id] = approval

        def add_suspended_turn(self, turn) -> None:
            self.suspended.append(turn)

    store = Store()
    registry = _registry_with_tool(
        "email_send",
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {}),
    )

    def completed_artifacts_would_hide_approval(state, artifacts):
        return (str(artifact),)

    def deny_for_approval(store, invocation, registry):
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "denied",
            {
                "reason": "approval_required",
                "requires_approval": True,
                "approval_id": "ap-artifact-email",
                "attachment_paths": [str(artifact)],
            },
            "Approval required for tool: email_send",
        )

    monkeypatch.setattr(
        "nullion.agent_turn.artifacts._completed_required_artifact_paths_for_turn",
        completed_artifacts_would_hide_approval,
    )
    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", deny_for_approval)

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="web:stage-live",
        principal_id="web:stage-live",
        user_message="send the package",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
    )

    assert result.suspended_for_approval
    assert result.approval_id == "ap-artifact-email"
    assert result.final_text is None
    assert store.suspended[0].approval_id == "ap-artifact-email"
    assert store.approvals["ap-artifact-email"].status.value == "pending"


def test_agent_turn_graph_completed_artifacts_wait_for_scoped_email_send(tmp_path) -> None:
    import nullion.agent_turn.artifacts as turn_artifacts

    artifact = tmp_path / "stage_qa_test.csv"
    artifact.write_text("name,value\nqa,1\n", encoding="utf-8")
    state = {
        "user_message": "Deliver this package through the scoped account-write tool.",
        "tool_results": [
            ToolResult(
                "scope-1",
                "request_tool_scope",
                "completed",
                {
                    "artifact_extensions": [".csv"],
                    "available_tools": ["file_write", "email_send"],
                    "required_tool_names": ["file_write", "email_send"],
                },
            ),
            ToolResult(
                "file-1",
                "file_write",
                "completed",
                {
                    "artifact_path": str(artifact),
                    "artifact_paths": [str(artifact)],
                },
            ),
        ],
        "tool_registry": None,
    }

    assert turn_artifacts._completed_required_artifact_paths_for_turn(state, [str(artifact)]) == ()
    state["tool_results"].append(
        ToolResult(
            "email-1",
            "email_send",
            "completed",
            {"to": ["recipient@example.com"], "attachment_paths": [str(artifact)]},
        )
    )
    assert turn_artifacts._completed_required_artifact_paths_for_turn(state, [str(artifact)]) == (str(artifact),)


def test_agent_turn_graph_blocks_emailing_required_artifact_not_created_this_turn(tmp_path, monkeypatch) -> None:
    from nullion import turn_context_policy
    from nullion.turn_context_policy import build_turn_tool_evidence, scoped_turn_tool_registry

    monkeypatch.setattr(
        turn_context_policy,
        "_active_connector_provider_context",
        lambda: [
            {
                "provider_id": "custom_connector_provider",
                "active_app_ids": ["google-mail"],
                "structured_tools": ["connector_request", "email_send"],
            }
        ],
    )

    stale_artifact = tmp_path / "stale.csv"
    stale_artifact.write_text("old,data\n1,2\n", encoding="utf-8")
    generated_artifact = tmp_path / "generated.csv"

    class Store:
        checkpoint_path = tmp_path / "runtime.db"

        def __init__(self) -> None:
            self.approvals = {}
            self.suspended = []

        def get_active_task_frame_id(self, _conversation_id):
            return None

        def get_approval_request(self, approval_id):
            return self.approvals.get(approval_id)

        def add_approval_request(self, approval) -> None:
            self.approvals[approval.approval_id] = approval

        def add_suspended_turn(self, turn) -> None:
            self.suspended.append(turn)

    class Client:
        def __init__(self) -> None:
            self.calls = 0
            self.saw_missing_artifact_guard = False

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "scope-1",
                            "name": "request_tool_scope",
                            "input": {
                                "capabilities": ["local_files", "connector"],
                                "source_user_requested": True,
                                "source_evidence": "mi correo",
                                "connector_app_ids": ["google-mail"],
                                "tool_names": ["file_write", "email_send"],
                                "required_tool_names": ["file_write", "email_send"],
                                "artifact_extensions": [".csv"],
                            },
                        }
                    ],
                }
            message_text = repr(kwargs.get("messages") or ())
            if (
                not self.saw_missing_artifact_guard
                and "email_attachment_artifacts_missing_current_turn" in message_text
            ):
                self.saw_missing_artifact_guard = True
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "file-1",
                            "name": "file_write",
                            "input": {"path": str(generated_artifact), "content": "fresh,data\n3,4\n"},
                        }
                    ],
                }
            if self.saw_missing_artifact_guard:
                attachment = generated_artifact
            else:
                attachment = stale_artifact
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": f"email-{self.calls}",
                        "name": "email_send",
                        "input": {
                            "to": ["recipient@example.com"],
                            "subject": "Stage package",
                            "body": "STAGE QA TEST",
                            "attachment_paths": [str(attachment)],
                        },
                    }
                ],
            }

    email_invoked_attachments: list[str] = []

    def invoke_tool(store, invocation, registry):
        if invocation.tool_name == "email_send":
            attachment = str((invocation.arguments.get("attachment_paths") or [""])[0])
            email_invoked_attachments.append(attachment)
            approval_id = "ap-generated" if attachment == str(generated_artifact) else "ap-stale"
            return ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "denied",
                {
                    "reason": "approval_required",
                    "requires_approval": True,
                    "approval_id": approval_id,
                    "attachment_paths": [attachment],
                },
                "Approval required for tool: email_send",
            )
        return registry.invoke(invocation)

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", invoke_tool)

    registry = ToolRegistry()

    def write_file(invocation):
        path = tmp_path / Path(str(invocation.arguments["path"])).name
        path.write_text(str(invocation.arguments.get("content") or ""), encoding="utf-8")
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"artifact_path": str(path), "artifact_paths": [str(path)]},
        )

    registry.register(
        ToolSpec("file_write", "file_write", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5),
        write_file,
    )
    registry.register(
        ToolSpec("email_send", "email_send", ToolRiskLevel.HIGH, ToolSideEffectClass.ACCOUNT_WRITE, True, 5),
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {}),
    )
    scoped_registry = scoped_turn_tool_registry(
        registry,
        evidence=build_turn_tool_evidence(
            user_message="envia el paquete por mi correo",
            conversation_result=None,
            requested_extensions=(".csv",),
        ),
        model_client=None,
        user_message="envia el paquete por mi correo",
    )

    store = Store()
    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="web:stage-live",
        principal_id="web:stage-live",
        user_message="envia el paquete por mi correo",
        conversation_history=[],
        tool_registry=scoped_registry,
        policy_store=store,
        approval_store=store,
    )

    assert client.saw_missing_artifact_guard is True, [
        (tool.tool_name, tool.status, tool.output) for tool in result.tool_results
    ]
    assert result.suspended_for_approval is True
    assert result.approval_id == "ap-generated"
    assert "ap-stale" not in store.approvals
    assert "ap-generated" in store.approvals
    assert [tool.tool_name for tool in result.tool_results] == [
        "request_tool_scope",
        "email_send",
        "file_write",
        "email_send",
    ]
    assert result.tool_results[1].output["reason"] == "email_attachment_artifacts_missing_current_turn"
    assert email_invoked_attachments == [str(generated_artifact)]


def test_agent_turn_graph_emits_tool_activity_before_blocking_tool() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "email_search",
                            "input": {"query": "from:sender", "limit": 1},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "I checked your email. No matching messages found."}]}

    registry = _registry_with_tool(
        "email_search",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"resultSizeEstimate": 0, "results": [], "verified": True},
        ),
    )
    activity: list[ToolResult] = []

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="look up the shipment",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        tool_result_callback=activity.append,
    )

    assert result.final_text == "I checked your email. No matching messages found."
    assert [(item.tool_name, item.status) for item in activity] == [
        ("email_search", "running"),
        ("email_search", "completed"),
    ]
    assert activity[0].invocation_id == activity[1].invocation_id


def test_agent_turn_graph_returns_to_model_after_calendar_list_evidence() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "calendar_list",
                            "input": {"start": "2026-06-02T00:00:00-04:00", "end": "2026-06-09T00:00:00-04:00"},
                        }
                    ],
                }
            return {
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "You have one calendar event: Initial consultation."}],
            }

    client = Client()
    registry = _registry_with_tool(
        "calendar_list",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {
                "results": [
                    {
                        "summary": "Initial consultation",
                        "start": {"dateTime": "2026-06-04T10:00:00-04:00"},
                        "end": {"dateTime": "2026-06-04T10:30:00-04:00"},
                    }
                ]
            },
        ),
    )

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="web:calendar",
        principal_id="web:user",
        user_message="Check my calendar",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert client.calls == 2
    assert "I checked your calendar" not in (result.final_text or "")
    assert "Initial consultation" in (result.final_text or "")


def test_agent_turn_graph_does_not_finish_unrelated_turn_with_calendar_summary() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "calendar_list",
                            "input": {"start": "2026-06-03", "end": "2026-06-04"},
                        }
                    ],
                }
            return {
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "I need computer access before I can change local cache files."}],
            }

    client = Client()
    registry = _registry_with_tool(
        "calendar_list",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"results": [{"summary": "Manage Amazon Subscribe & Save delivery", "start": {"date": "2026-06-03"}}]},
        ),
    )

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:prod-cleanup-regression",
        principal_id="telegram:prod-cleanup-regression",
        user_message="Need local computer maintenance.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert client.calls == 2
    assert result.final_text == "I need computer access before I can change local cache files."
    assert "Manage Amazon Subscribe" not in result.final_text


def test_agent_turn_graph_does_not_directly_complete_email_search() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "email_search",
                            "input": {"query": "in:inbox", "limit": 5},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "I checked the inbox."}]}

    client = Client()
    registry = _registry_with_tool(
        "email_search",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"resultSizeEstimate": 1, "results": [{"subject": "Statement", "from": "Bank"}]},
        ),
    )

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="web:email",
        principal_id="web:user",
        user_message="Check my email",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert client.calls == 2
    assert "I checked the inbox" in (result.final_text or "")


def test_agent_turn_graph_dedupes_repeated_completed_email_search() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls <= 2:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": f"tool-{self.calls}",
                            "name": "email_search",
                            "input": {"query": "in:inbox is:unread newer_than:1d", "limit": 10},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "late model summary"}]}

    client = Client()
    invocations = 0

    def email_search(invocation):
        nonlocal invocations
        invocations += 1
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"resultSizeEstimate": 1, "results": [{"subject": "Statement", "from": "Bank"}]},
        )

    registry = _registry_with_tool("email_search", email_search)

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="web:email",
        principal_id="web:user",
        user_message="Check unread email",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert client.calls == 3
    assert invocations == 1
    assert result.final_text == "late model summary"


def test_agent_turn_graph_emits_foreground_ack_when_model_selects_tool() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "calendar_search",
                            "input": {"query": "today"},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}

    registry = _registry_with_tool(
        "calendar_search",
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"events": [], "count": 0, "verified": True}),
    )
    events: list[dict[str, object]] = []
    activity: list[ToolResult] = []

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="neutral request text",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        tool_result_callback=activity.append,
        foreground_event_callback=events.append,
    )

    assert result.final_text == "done"
    assert events[0] == {"id": "foreground-working-ack", "label": "Preparing work", "status": "running"}
    operations = [e['operation_progress'] for e in events if e.get('status_kind') == 'operation_progress']
    assert [e['status'] for e in operations] == ['running', 'completed']
    assert operations[0]['id'] == operations[1]['id']
    assert [(item.tool_name, item.status) for item in activity] == [
        ("calendar_search", "running"),
        ("calendar_search", "completed"),
    ]


@pytest.mark.parametrize("answers, expected, calls", [
    (["Done."], "Done.", 3),
    (["Done.", "You have no events today."], "You have no events today.", 3),
    (["You have no events today."], "You have no events today.", 2),
])
def test_short_answer_after_finished_work_is_asked_once_more_and_never_shown_as_blocked(answers, expected, calls) -> None:
    class Client:
        calls = 0

        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            self.calls += 1
            if self.calls == 1:
                return {"stop_reason": "tool_use", "content": [
                    {"type": "tool_use", "id": "tool-1", "name": "calendar_search", "input": {"query": "today"}}]}
            text = answers[min(self.calls - 2, len(answers) - 1)]
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": text}]}

    registry = _registry_with_tool("calendar_search", lambda invocation: ToolResult(
        invocation.invocation_id, invocation.tool_name, "completed", {"events": [], "count": 0, "verified": True}))
    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123", principal_id="telegram_chat", user_message="neutral request text",
        conversation_history=[], tool_registry=registry, policy_store=None, approval_store=None)

    assert result.final_text == expected
    assert result.raw_tool_payload_blocked is False
    assert client.calls == calls


@pytest.mark.parametrize("steps, stands", [
    ([("file_write", "completed")], True),
    ([("request_tool_scope", "completed"), ("file_write", "completed")], True),
    ([("browser_extract_text", "completed"), ("file_write", "completed")], True),
    ([("calendar_create", "failed"), ("calendar_search", "completed")], False),
    ([("calendar_search", "completed"), ("calendar_create", "denied")], False),
    ([("calendar_search", "completed"), ("calendar_create", "running")], False),
    ([("request_tool_scope", "completed")], False),
    ([("calendar_search", "completed"), ("browser_extract_text", "completed")], False),
    ([], False),
])
def test_short_answer_stands_only_when_all_of_the_work_is_done(steps, stands) -> None:
    from nullion.agent_turn.receipts import _short_answer_stands

    results = [ToolResult(str(index), name, status, {"count": 1}) for index, (name, status) in enumerate(steps)]
    assert _short_answer_stands(results) is stands


@pytest.mark.parametrize("steps", [
    [("calendar_create", "failed"), ("calendar_search", "completed")],
    [("calendar_search", "completed"), ("calendar_create", "denied")],
    [("calendar_search", "completed"), ("browser_extract_text", "completed")],
])
def test_short_answer_after_unfinished_work_is_never_the_final_answer(steps) -> None:
    outcomes = dict(steps)

    class Client:
        calls = 0

        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            self.calls += 1
            if self.calls <= len(steps):
                return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": f"tool-{self.calls}",
                    "name": steps[self.calls - 1][0], "input": {}}]}
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Done."}]}

    registry = ToolRegistry()
    for name in outcomes:
        registry.register(ToolSpec(name=name, description=name, risk_level=ToolRiskLevel.LOW,
            side_effect_class=ToolSideEffectClass.READ, requires_approval=False, timeout_seconds=5),
            lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name,
                outcomes[invocation.tool_name], {"count": 1},
                None if outcomes[invocation.tool_name] == "completed" else "not possible"))
    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123", principal_id="telegram_chat", user_message="neutral request text",
        conversation_history=[], tool_registry=registry, policy_store=None, approval_store=None)

    assert len(result.tool_results) == len(steps)
    assert (result.final_text or "").strip().rstrip(".").lower() != "done"


def test_agent_turn_graph_skips_foreground_ack_for_no_tool_turn() -> None:
    class Client:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "hello"}]}

    events: list[dict[str, object]] = []

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="short plain turn",
        conversation_history=[],
        tool_registry=ToolRegistry(),
        policy_store=None,
        approval_store=None,
        foreground_event_callback=events.append,
    )

    assert result.final_text == "hello"
    assert events == []


def test_agent_turn_graph_keeps_file_write_path_internal_without_artifact_scope(tmp_path) -> None:
    output_path = tmp_path / "hermes_model_update_note.txt"

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "file_write",
                            "input": {"path": str(output_path), "content": "state note"},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Done."}]}

    registry = _registry_with_tool(
        "file_write",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"path": str(output_path)},
        ),
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="structured config edit continuation",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert result.final_text == "Done."
    assert result.artifacts == []


def test_agent_turn_graph_records_file_write_path_with_typed_artifact_scope(tmp_path) -> None:
    from nullion.turn_context_policy import build_turn_tool_evidence, scoped_turn_tool_registry

    output_path = tmp_path / "requested_report.txt"

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "file_write",
                            "input": {"path": str(output_path), "content": "report"},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Done."}]}

    registry = _registry_with_tool(
        "file_write",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"path": str(output_path)},
        ),
    )
    scoped_registry = scoped_turn_tool_registry(
        registry,
        evidence=build_turn_tool_evidence(
            user_message="neutral",
            conversation_result=None,
            requested_extensions=(".txt",),
        ),
        model_client=None,
        user_message="neutral",
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="neutral",
        conversation_history=[],
        tool_registry=scoped_registry,
        policy_store=None,
        approval_store=None,
    )

    assert result.final_text == "Done."
    assert result.artifacts == [str(output_path)]


def test_agent_turn_graph_blocks_plain_spreadsheet_after_required_media_embed_failure() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "spreadsheet_create",
                            "input": {"rows": [{"name": "A", "image_path": "https://example.test/a.jpg"}]},
                        }
                    ],
                }
            if self.calls == 2:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-2",
                            "name": "spreadsheet_create",
                            "input": {"rows": [{"name": "A"}]},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Still needs embedded media."}]}

    spreadsheet_invocations = []
    registry = _registry_with_tool(
        "spreadsheet_create",
        lambda invocation: spreadsheet_invocations.append(invocation) or ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "failed",
            {
                "reason": "remote_image_paths_not_supported",
                "remote_image_urls": ["https://example.test/a.jpg"],
                "skipped_images": ["https://example.test/a.jpg"],
            },
            "spreadsheet_create image_paths and screenshot_paths must be local artifact file paths.",
        ),
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="表を作って",
        tool_flow_context={"required_embedded_media_extensions": [".xlsx"]},
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert len(spreadsheet_invocations) == 1
    assert [tool.output.get("reason") for tool in result.tool_results] == [
        "remote_image_paths_not_supported",
        "artifact_media_required_by_prior_failure",
    ]


def test_agent_turn_graph_blocks_first_plain_spreadsheet_from_embedded_media_scope() -> None:
    from nullion.turn_context_policy import build_turn_tool_evidence, scoped_turn_tool_registry

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "request_tool_scope",
                            "input": {
                                "capabilities": ["local_files"],
                                "artifact_extensions": [".xlsx"],
                                "embedded_media_artifact_extensions": [".xlsx"],
                            },
                        }
                    ],
                }
            if self.calls == 2:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-2",
                            "name": "spreadsheet_create",
                            "input": {"rows": [{"name": "A"}]},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Still needs embedded media."}]}

    spreadsheet_invocations = []
    registry = _registry_with_tool(
        "spreadsheet_create",
        lambda invocation: spreadsheet_invocations.append(invocation) or ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"artifact_path": "/tmp/plain.xlsx", "embedded_images": [], "embedded_screenshots": []},
        ),
    )
    scoped_registry = scoped_turn_tool_registry(
        registry,
        evidence=build_turn_tool_evidence(user_message="neutral", conversation_result=None),
        model_client=None,
        user_message="neutral",
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="중립 텍스트",
        conversation_history=[],
        tool_registry=scoped_registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert spreadsheet_invocations == []
    assert [tool.output.get("reason") for tool in result.tool_results] == [
        None,
        "artifact_media_required_by_turn_contract",
    ]
    assert result.tool_results[0].output["embedded_media_artifact_extensions"] == [".xlsx"]


def test_agent_turn_graph_blocks_plain_pdf_after_browser_image_collection() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "browser_image_collect",
                            "input": {"image_urls": ["https://example.test/product.png"]},
                        }
                    ],
                }
            if self.calls == 2:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-2",
                            "name": "pdf_create",
                            "input": {"text_pages": ["Product report"]},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Still needs embedded media."}]}

    pdf_invocations = []
    registry = ToolRegistry()
    registry.register(
        ToolSpec(
            name="browser_image_collect",
            description="browser_image_collect",
            risk_level=ToolRiskLevel.LOW,
            side_effect_class=ToolSideEffectClass.READ,
            requires_approval=False,
            timeout_seconds=5,
        ),
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {
                "image_paths": ["/tmp/product-1.png"],
                "artifact_paths": ["/tmp/product-1.png"],
            },
        ),
    )
    registry.register(
        ToolSpec(
            name="pdf_create",
            description="pdf_create",
            risk_level=ToolRiskLevel.LOW,
            side_effect_class=ToolSideEffectClass.READ,
            requires_approval=False,
            timeout_seconds=5,
        ),
        lambda invocation: pdf_invocations.append(invocation) or ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"artifact_path": "/tmp/plain.pdf", "source_image_paths": [], "source_screenshot_paths": []},
        ),
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="neutral artifact request",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert pdf_invocations == []
    assert [tool.output.get("reason") for tool in result.tool_results] == [
        None,
        "artifact_media_required_by_prior_collection",
    ]
    assert result.tool_results[1].output["embedded_media_artifact_extensions"] == [".pdf"]


def test_agent_turn_graph_recovers_browser_image_collection_from_rendered_dom() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0
            self.second_messages = None

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "browser_image_collect",
                            "input": {
                                "page_url": "https://example.test/page",
                                "max_images": 1,
                                "output_stem": "rendered-product",
                                "quality_profile": "any",
                            },
                        }
                    ],
                }
            self.second_messages = kwargs["messages"]
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "image saved"}]}

    invocations: list[tuple[str, dict[str, object]]] = []
    registry = ToolRegistry()

    def register(name, handler):
        registry.register(
            ToolSpec(
                name=name,
                description=name,
                risk_level=ToolRiskLevel.LOW,
                side_effect_class=ToolSideEffectClass.READ,
                requires_approval=False,
                timeout_seconds=5,
            ),
            handler,
        )

    def image_collect(invocation):
        invocations.append((invocation.tool_name, dict(invocation.arguments)))
        if invocation.arguments.get("page_url"):
            return ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "failed",
                {
                    "reason": "image_collection_failed",
                    "candidate_count": 2,
                    "image_paths": [],
                    "artifact_paths": [],
                    "images": [],
                },
                "browser_image_collect could not save any embeddable local image artifacts.",
            )
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {
                "image_paths": ["/tmp/rendered-product.png"],
                "artifact_paths": ["/tmp/rendered-product.png"],
                "saved_count": 1,
            },
        )

    register("browser_image_collect", image_collect)
    register(
        "browser_navigate",
        lambda invocation: invocations.append((invocation.tool_name, dict(invocation.arguments)))
        or ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"session_id": "s1"}),
    )
    register(
        "browser_run_js",
        lambda invocation: invocations.append((invocation.tool_name, dict(invocation.arguments)))
        or ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"result": [{"url": "https://cdn.example.test/rendered-product.png", "visible": True, "area": 40000}]},
        ),
    )

    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="web:rendered-image",
        principal_id="web:rendered-image",
        user_message="make an artifact with a page image",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=3,
    )

    assert result.final_text == "image saved"
    assert [tool.tool_name for tool in result.tool_results] == [
        "browser_image_collect",
        "browser_navigate",
        "browser_run_js",
        "browser_image_collect",
    ]
    assert invocations[-1] == (
        "browser_image_collect",
        {
            "image_urls": ["https://cdn.example.test/rendered-product.png"],
            "max_images": 1,
            "output_stem": "rendered-product",
            "quality_profile": "any",
        },
    )
    assert result.tool_results[-1].output["rendered_recovery"]["source"] == "browser_rendered_dom"
    tool_result_texts = [block["content"][0]["text"]
        for message in client.second_messages for block in message.get("content", [])
        if isinstance(block, dict) and block.get("type") == "tool_result"]
    assert any("rendered_recovery" in text for text in tool_result_texts)
    assert "/tmp/rendered-product.png" in result.artifacts


def test_agent_turn_graph_recovers_browser_image_collection_when_static_page_has_no_candidates() -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "browser_image_collect",
                            "input": {
                                "page_url": "https://example.test/rendered-only",
                                "max_images": 1,
                                "output_stem": "rendered-only",
                                "quality_profile": "any",
                            },
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "image saved"}]}

    invocations: list[tuple[str, dict[str, object]]] = []
    registry = ToolRegistry()

    def register(name, handler):
        registry.register(
            ToolSpec(
                name=name,
                description=name,
                risk_level=ToolRiskLevel.LOW,
                side_effect_class=ToolSideEffectClass.READ,
                requires_approval=False,
                timeout_seconds=5,
            ),
            handler,
        )

    def image_collect(invocation):
        invocations.append((invocation.tool_name, dict(invocation.arguments)))
        if invocation.arguments.get("page_url"):
            return ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "failed",
                {"reason": "no_image_candidates", "image_paths": [], "artifact_paths": []},
                "browser_image_collect requires page_url, html, or image_urls that contain image asset URLs.",
            )
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"image_paths": ["/tmp/rendered-only.png"], "artifact_paths": ["/tmp/rendered-only.png"]},
        )

    register("browser_image_collect", image_collect)
    register(
        "browser_navigate",
        lambda invocation: invocations.append((invocation.tool_name, dict(invocation.arguments)))
        or ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"session_id": "s1"}),
    )
    register(
        "browser_run_js",
        lambda invocation: invocations.append((invocation.tool_name, dict(invocation.arguments)))
        or ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"result": [{"url": "https://cdn.example.test/rendered-only.png", "visible": True, "area": 40000}]}),
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="web:no-static-images",
        principal_id="web:no-static-images",
        user_message="make an artifact with a rendered page image",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=3,
    )

    assert result.final_text == "image saved"
    assert [tool.tool_name for tool in result.tool_results] == [
        "browser_image_collect",
        "browser_navigate",
        "browser_run_js",
        "browser_image_collect",
    ]
    assert result.tool_results[-1].output["rendered_recovery"]["source"] == "browser_rendered_dom"
    assert "/tmp/rendered-only.png" in result.artifacts


def test_agent_turn_graph_crops_rendered_image_as_last_resort_when_asset_fetch_fails(tmp_path) -> None:
    Image = pytest.importorskip("PIL.Image")

    screenshot_path = tmp_path / "page.png"
    image = Image.new("RGB", (400, 300), "white")
    for x in range(50, 250):
        for y in range(40, 180):
            image.putpixel((x, y), (25, 120, 220))
    image.save(screenshot_path)

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "tool-1",
                            "name": "browser_image_collect",
                            "input": {
                                "page_url": "https://example.test/blocked-assets",
                                "max_images": 1,
                                "output_stem": "blocked-assets",
                                "quality_profile": "any",
                            },
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "image saved"}]}

    invocations: list[tuple[str, dict[str, object]]] = []
    registry = ToolRegistry()

    def register(name, handler):
        registry.register(
            ToolSpec(
                name=name,
                description=name,
                risk_level=ToolRiskLevel.LOW,
                side_effect_class=ToolSideEffectClass.READ,
                requires_approval=False,
                timeout_seconds=5,
            ),
            handler,
        )

    def image_collect(invocation):
        invocations.append((invocation.tool_name, dict(invocation.arguments)))
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "failed",
            {"reason": "image_collection_failed", "image_paths": [], "artifact_paths": []},
            "browser_image_collect could not save any embeddable local image artifacts.",
        )

    register("browser_image_collect", image_collect)
    register(
        "browser_navigate",
        lambda invocation: invocations.append((invocation.tool_name, dict(invocation.arguments)))
        or ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"session_id": "s1"}),
    )
    register(
        "browser_run_js",
        lambda invocation: invocations.append((invocation.tool_name, dict(invocation.arguments)))
        or ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"result": [{"url": "https://cdn.example.test/blocked.png", "visible": True, "area": 28000, "x": 50, "y": 40, "width": 200, "height": 140}]},
        ),
    )
    register(
        "browser_screenshot",
        lambda invocation: invocations.append((invocation.tool_name, dict(invocation.arguments)))
        or ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {
                "path": str(screenshot_path),
                "artifact_path": str(screenshot_path),
                "artifact_paths": [str(screenshot_path)],
                "viewport_width": 400,
                "viewport_height": 300,
                "image_width": 400,
                "image_height": 300,
                "page_url": "https://example.test/blocked-assets",
            },
        ),
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="web:crop-recovery",
        principal_id="web:crop-recovery",
        user_message="make an artifact with a rendered page image",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=3,
    )

    assert result.final_text == "image saved"
    assert [tool.tool_name for tool in result.tool_results] == [
        "browser_image_collect",
        "browser_navigate",
        "browser_run_js",
        "browser_image_collect",
        "browser_screenshot",
        "browser_image_collect",
    ]
    cropped = result.tool_results[-1]
    assert cropped.output["rendered_recovery"]["source"] == "rendered_screenshot_crop"
    assert cropped.output["images"][0]["source_screenshot_path"] == str(screenshot_path)
    cropped_path = cropped.output["image_paths"][0]
    with Image.open(cropped_path) as cropped_image:
        assert cropped_image.size == (200, 140)
    assert cropped.output["artifact_descriptors"][0]["role"] == "source"
    assert cropped_path not in result.artifacts
    from nullion.search_coverage import discovery_ledger
    assert discovery_ledger([cropped])['observed_sources'][0]['url'] == 'https://example.test/blocked-assets'


@pytest.mark.parametrize('captured_url', [None, 'https://actual.example/capture'])
def test_rendered_crop_provenance_uses_capture_receipt_not_requested_url(tmp_path, monkeypatch, captured_url):
    from PIL import Image
    from nullion.agent_turn.images import _materialize_rendered_image_crop
    from nullion.search_coverage import discovery_ledger
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path/'workspaces'))
    image = tmp_path/'capture.png'
    Image.new('RGB', (200, 200), 'green').save(image)
    output = {'path': str(image), **({'page_url': captured_url} if captured_url else {})}
    cropped = _materialize_rendered_image_crop(screenshot_result=ToolResult('cap','browser_screenshot','completed',output),
        crop_candidate={'x': 0,'y': 0,'width': 100,'height': 100,'url': 'https://unread.example/image'},
        principal_id='web:crop-source', output_stem='crop', page_url='https://requested.example/page')
    assert cropped is not None
    urls = {row['url'] for row in (discovery_ledger([cropped]) or {}).get('observed_sources', [])}
    assert urls == ({captured_url} if captured_url else set())


@given(st.sampled_from(["web", "telegram", "slack", "discord"]), st.sampled_from(["作業", "Résumé", "بيانات"]),
       st.booleans())
@settings(max_examples=12, deadline=None)
@example("web", "check workspace", False)
def test_agent_turn_graph_resume_executes_pending_tool_before_model(surface, message, cancelled):
    """The same provider request reaches one tool node. A persisted success spends no second call."""
    request = {"type": "tool_use", "id": "tool-1", "name": "workspace_summary", "input": {}}
    output = {"delivery_text": message, "text": message}
    snapshot = [{"role": "user", "content": [{"type": "text", "text": message}]},
                {"role": "assistant", "content": [request]}]
    traces = {}
    receipt = None
    for mode in ("fresh", "empty_resume", "resume", "replay"):
        trace = traces[mode] = []

        def execute(invocation):
            trace.append(("invoke", invocation.tool_name, invocation.arguments))
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", dict(output))

        class Client:
            def create(self, **kwargs):
                protocol = workflow_provider_reply(kwargs, completion=True)
                if protocol is not None:
                    return protocol
                if mode in ("fresh", "empty_resume") and not trace:
                    trace.append("plan")
                    return {"stop_reason": "tool_use", "content": [request]}
                ids = [part["tool_use_id"] for entry in kwargs["messages"]
                       if entry["role"] == "user" and isinstance(entry["content"], list)
                       for part in entry["content"] if part.get("type") == "tool_result"]
                trace.append(("answer", ids))
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": message}]}

        agent = AgentOrchestrator(model_client=Client())
        params = dict(conversation_id=f"{surface}:operator", principal_id="operator", user_message=message,
                      tool_registry=_registry_with_tool("workspace_summary", execute),
                      policy_store=None, approval_store=None, cancellation_checker=lambda: cancelled)
        if mode == "fresh":
            result = agent.run_turn(**params, conversation_history=[])
        else:
            from copy import deepcopy
            result = agent.resume_turn(**params, messages_snapshot=[] if mode == "empty_resume" else deepcopy(snapshot),
                                       suspended_tool_calls=[receipt] if receipt and mode == "replay" else None)
        if cancelled:
            assert not trace and not result.tool_results
            continue
        assert result.final_text == message, (result.final_text, trace)
        row, = result.tool_results
        assert (row.tool_name, row.status, row.output["text"]) == ("workspace_summary", "completed", message)
        if mode == "resume":
            receipt = dict(invocation_id=row.invocation_id, tool_name=row.tool_name, output=row.output,
                           status=row.status, tool_use_id=request["id"], arguments={})
        if mode == "replay":
            assert row.invocation_id == receipt["invocation_id"]
    if not cancelled:
        assert traces["replay"] == [("answer", ["tool-1"])]
        assert traces["resume"] == [("invoke", "workspace_summary", {}), *traces["replay"]]
        assert traces["fresh"] == traces["empty_resume"] == ["plan", *traces["resume"]]


def test_agent_turn_graph_run_turn_cleans_preallocated_scope_when_graph_invoke_raises(monkeypatch) -> None:
    cleanup_scopes: list[str | None] = []
    invoked_scopes: list[str] = []
    registry = ToolRegistry()
    registry.register_cleanup_hook(cleanup_scopes.append)

    class ExplodingGraph:
        def invoke(self, state, *, config):  # noqa: ANN001
            del config
            invoked_scopes.append(state["cleanup_scope"])
            raise RuntimeError("graph invoke failed")

    monkeypatch.setattr(
        "nullion.agent_orchestrator._compiled_agent_turn_graph",
        lambda: ExplodingGraph(),
    )

    with pytest.raises(RuntimeError, match="graph invoke failed"):
        AgentOrchestrator(model_client=SimpleNamespace()).run_turn(
            conversation_id="web:cleanup",
            principal_id="web:cleanup",
            user_message="neutral",
            conversation_history=[],
            tool_registry=registry,
            policy_store=None,
            approval_store=None,
        )

    assert len(invoked_scopes) == 1
    assert cleanup_scopes == invoked_scopes


def test_agent_turn_graph_resume_turn_cleans_preallocated_scope_when_graph_invoke_raises(monkeypatch) -> None:
    cleanup_scopes: list[str | None] = []
    invoked_scopes: list[str] = []
    registry = ToolRegistry()
    registry.register_cleanup_hook(cleanup_scopes.append)

    class ExplodingGraph:
        def invoke(self, state, *, config):  # noqa: ANN001
            del config
            invoked_scopes.append(state["cleanup_scope"])
            raise RuntimeError("resume graph invoke failed")

    monkeypatch.setattr(
        "nullion.agent_orchestrator._compiled_agent_turn_graph",
        lambda: ExplodingGraph(),
    )

    with pytest.raises(RuntimeError, match="resume graph invoke failed"):
        AgentOrchestrator(model_client=SimpleNamespace()).resume_turn(
            conversation_id="web:cleanup",
            principal_id="web:cleanup",
            user_message="neutral",
            messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "neutral"}]}],
            tool_registry=registry,
            policy_store=None,
            approval_store=None,
        )

    assert len(invoked_scopes) == 1
    assert cleanup_scopes == invoked_scopes


def test_agent_turn_graph_cleanup_runs_once_after_successful_graph_completion() -> None:
    cleanup_scopes: list[str | None] = []
    registry = ToolRegistry()
    registry.register_cleanup_hook(cleanup_scopes.append)

    class Client:
        def create(self, **kwargs):  # noqa: ANN003
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            del kwargs
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="web:cleanup",
        principal_id="web:cleanup",
        user_message="neutral",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert result.final_text
    assert len(cleanup_scopes) == 1
    assert str(cleanup_scopes[0] or "").startswith("turn-")


def test_agent_turn_graph_repairs_missing_required_attachment(tmp_path, monkeypatch) -> None:
    frame = TaskFrame(
        frame_id="frame-1",
        conversation_id="telegram:123",
        branch_id="branch-1",
        source_turn_id="turn-1",
        parent_frame_id=None,
        status=TaskFrameStatus.ACTIVE,
        operation=TaskFrameOperation.GENERATE_ARTIFACT,
        target=TaskFrameTarget(kind="file", value="brief"),
        execution=TaskFrameExecutionContract(),
        output=TaskFrameOutputContract(artifact_kind="pdf", delivery_mode="attachment"),
        finish=TaskFrameFinishCriteria(requires_artifact_delivery=True, required_artifact_kind="pdf"),
        summary="Create brief",
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        updated_at=datetime(2026, 1, 1, tzinfo=UTC),
    )

    class Store:
        checkpoint_path = tmp_path / "runtime.db"

        def get_active_task_frame_id(self, conversation_id):
            return "frame-1" if conversation_id == "telegram:123" else None

        def get_task_frame(self, frame_id):
            return frame if frame_id == "frame-1" else None

    store = Store()

    class Client:
        def __init__(self) -> None:
            self.calls = 0
            self.repair_requested = False

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [{"type": "tool_use", "id": "tool-1", "name": "inspect", "input": {}}],
                }
            last_content = kwargs["messages"][-1]["content"]
            last_text = last_content[0].get("text", "") if isinstance(last_content, list) and last_content else ""
            if "not deliverable yet" in last_text:
                self.repair_requested = True
                return {
                    "stop_reason": "tool_use",
                    "content": [{"type": "tool_use", "id": "tool-2", "name": "write_pdf", "input": {}}],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Done."}]}

    def invoke_tool(store, invocation, registry):
        return registry.invoke(invocation)

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", invoke_tool)

    registry = ToolRegistry()
    registry.register(
        ToolSpec("inspect", "inspect", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5),
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"summary": "missing"}),
    )

    def write_pdf(invocation):
        path = artifact_path_for_generated_file(store, suffix=".pdf")
        from pypdf import PdfWriter
        pdf = PdfWriter(); pdf.add_blank_page(width=200, height=200); pdf.write(path)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"artifact_path": str(path)})

    registry.register(
        ToolSpec("write_pdf", "write_pdf", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5),
        write_pdf,
    )

    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="create the PDF",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
    )

    assert client.repair_requested is True


def test_agent_turn_graph_enforces_request_scope_artifact_contract(tmp_path, monkeypatch) -> None:
    from nullion.turn_context_policy import build_turn_tool_evidence, scoped_turn_tool_registry

    class Store:
        checkpoint_path = tmp_path / "runtime.db"

        def get_active_task_frame_id(self, _conversation_id):
            return None

    store = Store()
    from nullion.artifacts import artifact_root_for_principal
    output_path = artifact_root_for_principal("telegram_chat") / "stage_scope_contract.xlsx"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    class Client:
        def __init__(self) -> None:
            self.calls = 0
            self.saw_missing_contract_nudge = False

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "scope-1",
                            "name": "request_tool_scope",
                            "input": {
                                "capabilities": ["local_files"],
                                "tool_names": ["spreadsheet_create"],
                                "required_tool_names": ["spreadsheet_create"],
                                "artifact_extensions": [".xlsx"],
                            },
                        }
                    ],
                }
            last_content = kwargs["messages"][-1]["content"]
            last_text = last_content[0].get("text", "") if isinstance(last_content, list) and last_content else ""
            if "not complete yet" in last_text or "not deliverable yet" in last_text:
                self.saw_missing_contract_nudge = True
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "sheet-1",
                            "name": "spreadsheet_create",
                            "input": {"rows": [{"name": "A", "value": 1}]},
                        }
                    ],
                }
            return {
                "stop_reason": "end_turn",
                "content": [
                    {
                        "type": "text",
                        "text": "Created the requested spreadsheet.\nMEDIA:" + str(output_path),
                    }
                ],
            }

    def invoke_tool(store, invocation, registry):
        return registry.invoke(invocation)

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", invoke_tool)

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    def create_spreadsheet(invocation):
        from openpyxl import Workbook
        workbook = Workbook()
        workbook.active.append(["Name", "Value"])
        workbook.active.append(["A", 1])
        workbook.save(output_path)
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"artifact_path": str(output_path)},
        )

    registry.register(
        ToolSpec("spreadsheet_create", "spreadsheet_create", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5),
        create_spreadsheet,
    )
    scoped_registry = scoped_turn_tool_registry(
        registry,
        evidence=build_turn_tool_evidence(user_message="neutral", conversation_result=None),
        model_client=None,
        user_message="neutral",
    )

    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="neutral",
        conversation_history=[],
        tool_registry=scoped_registry,
        policy_store=store,
        approval_store=store,
    )

    assert client.saw_missing_contract_nudge is True
    assert [tool.tool_name for tool in result.tool_results] == ["request_tool_scope", "spreadsheet_create"]
    assert result.artifacts == [str(output_path)]
    assert result.final_text == "Created the requested spreadsheet.\nMEDIA:" + str(output_path)
    assert result.response_fulfilled is not False


def test_agent_turn_graph_stops_after_completed_required_artifact(tmp_path, monkeypatch) -> None:
    class Store:
        checkpoint_path = tmp_path / "runtime.db"

    store = Store()

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [{"type": "tool_use", "id": "tool-1", "name": "pdf_create", "input": {}}],
                }
            return {
                "stop_reason": "tool_use",
                "content": [{"type": "tool_use", "id": "tool-2", "name": "document_create", "input": {}}],
            }

    def invoke_tool(store, invocation, registry):
        return registry.invoke(invocation)

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", invoke_tool)

    registry = ToolRegistry()

    def write_pdf(invocation):
        path = artifact_path_for_generated_file(store, suffix=".pdf")
        from pypdf import PdfWriter
        writer = PdfWriter()
        writer.add_blank_page(width=300, height=300)
        writer.write(path)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"artifact_path": str(path), "artifact_delivery_manifest": {"version": 1, "selected_paths": [str(path)], "candidate_paths": [str(path)]}})

    registry.register(
        ToolSpec("pdf_create", "pdf_create", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5),
        write_pdf,
    )
    registry.register(
        ToolSpec("document_create", "document_create", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5),
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {}, "must not run"),
    )

    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="Create report.pdf.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
        tool_flow_context={"requires_artifact_delivery": True, "artifact_extensions": [".pdf"]},
    )

    assert client.calls == 1
    assert [tool_result.tool_name for tool_result in result.tool_results] == ["pdf_create"]
    assert result.final_text and "MEDIA:" in result.final_text
    assert result.artifacts and result.artifacts[0].endswith(".pdf")


def test_agent_turn_graph_default_iteration_budget_is_bounded(monkeypatch) -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0
            self.plan_calls = 0
            self.review_calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=False)
            if protocol_reply is not None:
                return protocol_reply
            if str(kwargs.get("system") or "").startswith("You are a material-requirements planner"):
                self.plan_calls += 1
                return {
                    "stop_reason": "end_turn",
                    "content": [
                        {
                            "type": "text",
                            "text": (
                                '{"all_material_requirements_enumerated":true,'
                                '"material_requirements":[{"requirement":"the requested inspection outcome",'
                                '"requirement_kind":"other",'
                                '"evidence_subject_id":"inspection",'
                                '"eligible_evidence_tool_names":["inspect"]}]}'
                            ),
                        }
                    ],
                }
            if str(kwargs.get("system") or "").startswith("You are a semantic completion reviewer"):
                self.review_calls += 1
                return {
                    "stop_reason": "end_turn",
                    "content": [
                        {
                            "type": "text",
                            "text": (
                                '{"disposition":"retry","unresolved_requirements":'
                                '["inspection did not produce the requested outcome"],'
                                '"retry_tool_names":[]}'
                            ),
                        }
                    ],
                }
            self.calls += 1
            return {
                "stop_reason": "tool_use",
                "content": [{"type": "tool_use", "id": f"tool-{self.calls}", "name": "inspect", "input": {"n": self.calls}}],
            }

    class Store:
        pass

    def invoke_tool(store, invocation, registry):
        return registry.invoke(invocation)

    monkeypatch.setattr("nullion.runtime.invoke_tool_with_boundary_policy", invoke_tool)
    monkeypatch.setenv("NULLION_AGENT_TURN_MAX_ITERATIONS", "3")

    registry = _registry_with_tool(
        "inspect",
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"ok": True}),
    )
    client = Client()

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="keep inspecting",
        conversation_history=[],
        tool_registry=registry,
        policy_store=Store(),
        approval_store=Store(),
    )

    assert client.calls == 3
    assert client.plan_calls == 0
    assert client.review_calls == 0
    assert result.reached_iteration_limit is True
    assert len(result.tool_results) == 3


_TERMINAL_BROWSER_SESSION = "amazon-product-session"
_TERMINAL_BROWSER_URL = "https://www.amazon.com/dp/B06Y271G1K?th=1"
_TERMINAL_BROWSER_TITLE = "Kate Somerville EradiKate 3% Sulfur Daily Foaming Cleanser"
_TERMINAL_BROWSER_REQUIRED = [_TERMINAL_BROWSER_TITLE, "$39.10", "In Stock"]


def _terminal_browser_assertion_output(*, selector: str = "body") -> dict[str, object]:
    return {
        "schema_version": 1,
        "kind": "page_state_assertion",
        "session_id": _TERMINAL_BROWSER_SESSION,
        "verified": True,
        "contract": {
            "required": list(_TERMINAL_BROWSER_REQUIRED),
            "forbidden": [],
            "selector": selector,
        },
        "result": {
            "ok": True,
            "url": _TERMINAL_BROWSER_URL,
            "selector": selector,
            "required": [
                {"expected": label, "match": label}
                for label in _TERMINAL_BROWSER_REQUIRED
            ],
            "forbidden": [],
            "missing": [],
            "forbidden_found": [],
        },
    }


def _terminal_browser_detail_output(
    *,
    selector: str | None,
    include_assertion: bool = False,
) -> dict[str, object]:
    output: dict[str, object] = {
        "schema_version": 1,
        "kind": "browser_dom_detail",
        "origin": "runtime_owned_dom_extractor",
        "session_id": _TERMINAL_BROWSER_SESSION,
        "selector": selector,
        "record_scope": "selected_root",
        "page": {"url": _TERMINAL_BROWSER_URL, "title": _TERMINAL_BROWSER_TITLE},
        "record": {
            "title": _TERMINAL_BROWSER_TITLE,
            "url": _TERMINAL_BROWSER_URL,
            "price": "$39.10",
            "availability": "In Stock",
            "details": "ACTIVE INGREDIENT: Sulfur 3.0%; supplied as a foaming cleanser.",
        },
    }
    if include_assertion:
        output["page_state_assertion"] = _terminal_browser_assertion_output(
            selector=selector or "body"
        )
    return output


class _TerminalBrowserSequenceClient:
    def __init__(
        self,
        *,
        review_disposition: str = "complete",
        ground_complete_review: bool = True,
        planned_requirement_count: int = 1,
        covered_requirement_count: int | None = None,
    ) -> None:
        self.calls = 0
        self.plan_calls = 0
        self.review_calls = 0
        self.review_disposition = review_disposition
        self.ground_complete_review = ground_complete_review
        self.planned_requirement_count = planned_requirement_count
        self.covered_requirement_count = covered_requirement_count
        self.sequence = (
            ("browser_extract_detail", {}),
            (
                "browser_run_js",
                {"script": "return {important: document.body.innerText};"},
            ),
            (
                "browser_assert_page_state",
                {
                    "selector": "body",
                    "required": list(_TERMINAL_BROWSER_REQUIRED),
                    "forbidden": [],
                },
            ),
            (
                "browser_type_field",
                {"label": "Search Amazon", "text": "sulfur cleanser"},
            ),
        )

    def create(self, **kwargs):
        protocol_reply = workflow_provider_reply(kwargs, completion=False)
        if protocol_reply is not None:
            return protocol_reply
        if str(kwargs.get("system") or "").startswith("You are a material-requirements planner"):
            self.plan_calls += 1
            requirements = [
                {
                    "requirement": (
                        f"verified details for comparison side {index}"
                        if self.planned_requirement_count > 1
                        else "the requested matching product and its verified details"
                    ),
                    "requirement_kind": (
                        "comparison_side" if self.planned_requirement_count > 1 else "fact"
                    ),
                    "evidence_subject_id": f"subject-{index}",
                    "eligible_evidence_tool_names": ["browser_extract_detail"],
                }
                for index in range(1, self.planned_requirement_count + 1)
            ]
            return {
                "stop_reason": "end_turn",
                "content": [
                    {
                        "type": "text",
                        "text": __import__("json").dumps(
                            {
                                "all_material_requirements_enumerated": True,
                                "material_requirements": requirements,
                            }
                        ),
                    }
                ],
            }
        if str(kwargs.get("system") or "").startswith("You are a semantic completion reviewer"):
            self.review_calls += 1
            review_payload = __import__("json").loads(
                kwargs["messages"][0]["content"][0]["text"]
            )
            detail_evidence_ids = [
                str(record.get("invocation_id") or "")
                for record in review_payload.get("tool_evidence", [])
                if record.get("tool_name") == "browser_extract_detail"
                and record.get("status") == "completed"
                and str(record.get("invocation_id") or "")
            ]
            unresolved = (
                []
                if self.review_disposition == "complete"
                else ["one requested comparison record is not verified"]
            )
            decision = {
                "disposition": self.review_disposition,
                "unresolved_requirements": unresolved,
                "retry_tool_names": [],
            }
            if self.review_disposition == "complete" and self.ground_complete_review:
                requirement_contract = review_payload["material_requirement_contract"]
                coverage_count = (
                    len(requirement_contract)
                    if self.covered_requirement_count is None
                    else self.covered_requirement_count
                )
                decision.update(
                    {
                        "all_material_requirements_enumerated": True,
                        "material_requirements": [
                            {
                                "requirement_id": row["requirement_id"],
                                "requirement": row["requirement"],
                                "requirement_kind": row["requirement_kind"],
                                "satisfied": True,
                                "draft_covered": True,
                                "evidence_invocation_ids": detail_evidence_ids[-1:],
                            }
                            for row in requirement_contract[:coverage_count]
                        ],
                    }
                )
            return {
                "stop_reason": "end_turn",
                "content": [
                    {
                        "type": "text",
                        "text": __import__("json").dumps(decision),
                    }
                ],
            }
        tool_name, tool_input = self.sequence[self.calls]
        self.calls += 1
        return {
            "stop_reason": "tool_use",
            "content": [
                {
                    "type": "tool_use",
                    "id": f"tool-{self.calls}",
                    "name": tool_name,
                    "input": tool_input,
                }
            ],
        }


def _terminal_browser_registry(
    *,
    fail_revalidation: bool = False,
    unverified_revalidation: bool = False,
    empty_revalidation: bool = False,
    terminal_invocations: list | None = None,
):
    registry = ToolRegistry()
    revalidation_invocations = []

    def detail_handler(invocation):
        terminal_revalidation = bool(
            (invocation.flow_context or {}).get("browser_terminal_revalidation")
        )
        if terminal_revalidation:
            if terminal_invocations is not None:
                terminal_invocations.append(invocation)
            revalidation_invocations.append(invocation)
            if fail_revalidation:
                return ToolResult(
                    invocation.invocation_id,
                    invocation.tool_name,
                    "failed",
                    {
                        "session_id": _TERMINAL_BROWSER_SESSION,
                        "reason": "detail extraction unavailable",
                    },
                    "detail extraction unavailable",
                )
            if empty_revalidation:
                return ToolResult(
                    invocation.invocation_id,
                    invocation.tool_name,
                    "completed",
                    {},
                )
            output = _terminal_browser_detail_output(
                selector="body",
                include_assertion=True,
            )
            if unverified_revalidation:
                embedded_assertion = output["page_state_assertion"]
                embedded_assertion["verified"] = False
                embedded_assertion["result"]["ok"] = False
                embedded_assertion["result"]["required"][0]["match"] = ""
                embedded_assertion["result"]["missing"] = [
                    {"expected": _TERMINAL_BROWSER_REQUIRED[0], "match": ""}
                ]
            return ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "completed",
                output,
            )
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            _terminal_browser_detail_output(selector=None),
        )

    def assertion_handler(invocation):
        if (
            terminal_invocations is not None
            and (invocation.flow_context or {}).get("browser_terminal_revalidation")
        ):
            terminal_invocations.append(invocation)
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            _terminal_browser_assertion_output(),
        )

    handlers = {
        "browser_extract_detail": detail_handler,
        "browser_run_js": lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {
                "session_id": _TERMINAL_BROWSER_SESSION,
                "result": {"important": "ACTIVE INGREDIENT: Sulfur 3.0%"},
            },
        ),
        "browser_assert_page_state": assertion_handler,
        "browser_type_field": lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {
                "session_id": _TERMINAL_BROWSER_SESSION,
                "typed": len(str(invocation.arguments.get("text") or "")),
                "target": {"label": invocation.arguments.get("label")},
            },
        ),
    }
    for tool_name, handler in handlers.items():
        registry.register(
            ToolSpec(
                name=tool_name,
                description=tool_name,
                risk_level=ToolRiskLevel.LOW,
                side_effect_class=(
                    ToolSideEffectClass.READ
                    if tool_name in {"browser_extract_detail", "browser_assert_page_state"}
                    else ToolSideEffectClass.WRITE
                ),
                requires_approval=False,
                timeout_seconds=5,
            ),
            handler,
        )
    return registry, revalidation_invocations


def test_agent_turn_graph_revalidates_same_session_mutation_at_max_iteration() -> None:
    registry, revalidation_invocations = _terminal_browser_registry()
    client = _TerminalBrowserSequenceClient()

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:terminal-browser-success",
        principal_id="telegram_chat",
        user_message="Find the exact non-bar sulfur cleanser on Amazon.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert client.calls == 4
    assert result.reached_iteration_limit
    assert not revalidation_invocations
    assert len(result.tool_results) == 4
    assert result.final_text
    assert 'Live-search blocker' not in result.final_text


def test_agent_turn_graph_rejects_empty_terminal_detail_as_completion_evidence() -> None:
    registry, _revalidation_invocations = _terminal_browser_registry(
        empty_revalidation=True,
    )
    client = _TerminalBrowserSequenceClient()

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:terminal-browser-empty-evidence",
        principal_id="telegram_chat",
        user_message="Find the exact non-bar sulfur cleanser on Amazon.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert len(result.tool_results) == 4
    assert result.reached_iteration_limit
    assert result.final_text


def test_agent_turn_graph_keeps_hard_limit_turn_open_without_complete_review() -> None:
    registry, revalidation_invocations = _terminal_browser_registry()
    client = _TerminalBrowserSequenceClient(
        review_disposition="retry",
        planned_requirement_count=2,
    )

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:terminal-browser-incomplete-comparison",
        principal_id="telegram_chat",
        user_message="Compare product A with product B.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert client.calls == 4
    assert client.plan_calls == 0
    assert client.review_calls == 0
    assert len(revalidation_invocations) == 0
    assert result.reached_iteration_limit is True
    assert result.response_fulfilled is False
    assert "one requested comparison record is not verified" not in (result.final_text or "")
    assert result.final_text and "The final result is incomplete" not in result.final_text
    assert result.response_fulfilled is not True
    assert result.completion_failure_reply == result.final_text


def test_agent_turn_graph_rejects_bare_complete_review_for_partial_comparison() -> None:
    registry, revalidation_invocations = _terminal_browser_registry()
    client = _TerminalBrowserSequenceClient(
        review_disposition="complete",
        ground_complete_review=False,
        planned_requirement_count=2,
    )

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:terminal-browser-bare-complete",
        principal_id="telegram_chat",
        user_message="Compare product A with product B.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert client.calls == 4
    assert client.plan_calls == 0
    assert client.review_calls == 0
    assert len(revalidation_invocations) == 0
    assert result.reached_iteration_limit is True
    assert result.response_fulfilled is not True
    assert "not every requested part" not in (result.final_text or "")
    assert result.final_text and "The final result is incomplete" not in result.final_text
    assert result.response_fulfilled is not True
    assert result.completion_failure_reply == result.final_text


def test_agent_turn_graph_rejects_complete_review_that_omits_planned_comparison_side() -> None:
    registry, revalidation_invocations = _terminal_browser_registry()
    client = _TerminalBrowserSequenceClient(
        review_disposition="complete",
        planned_requirement_count=2,
        covered_requirement_count=1,
    )

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:terminal-browser-omitted-side",
        principal_id="telegram_chat",
        user_message="Compare product A with product B.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert client.calls == 4
    assert client.plan_calls == 0
    assert client.review_calls == 0
    assert len(revalidation_invocations) == 0
    assert result.response_fulfilled is not True
    assert "not every requested part" not in (result.final_text or "")
    assert result.final_text and "The final result is incomplete" not in result.final_text


def test_agent_turn_graph_does_not_revive_stale_detail_when_revalidation_fails() -> None:
    registry, revalidation_invocations = _terminal_browser_registry(
        fail_revalidation=True
    )
    client = _TerminalBrowserSequenceClient()

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:terminal-browser-failure",
        principal_id="telegram_chat",
        user_message="Find the exact non-bar sulfur cleanser on Amazon.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=4,
    )

    assert not revalidation_invocations
    assert len(result.tool_results) == 4
    assert result.final_text
    assert 'Live-search blocker' not in result.final_text




def test_terminal_browser_revalidation_reasserts_after_navigation_before_detail() -> None:
    terminal_invocations = []
    registry, _revalidation_invocations = _terminal_browser_registry(
        terminal_invocations=terminal_invocations
    )
    registry.register(
        ToolSpec(
            name="browser_navigate",
            description="browser_navigate",
            risk_level=ToolRiskLevel.LOW,
            side_effect_class=ToolSideEffectClass.WRITE,
            requires_approval=False,
            timeout_seconds=5,
        ),
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"session_id": _TERMINAL_BROWSER_SESSION, "url": _TERMINAL_BROWSER_URL},
        ),
    )

    class NavigateSequenceClient:
        def __init__(self) -> None:
            self.calls = 0
            self.sequence = (
                ("browser_extract_detail", {}),
                (
                    "browser_assert_page_state",
                    {
                        "selector": "body",
                        "required": list(_TERMINAL_BROWSER_REQUIRED),
                        "forbidden": [],
                    },
                ),
                ("browser_navigate", {"url": _TERMINAL_BROWSER_URL}),
            )

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=False)
            if protocol_reply is not None:
                return protocol_reply
            if str(kwargs.get("system") or "").startswith("You are a material-requirements planner"):
                return {
                    "stop_reason": "end_turn",
                    "content": [
                        {
                            "type": "text",
                            "text": (
                                '{"all_material_requirements_enumerated":true,'
                                '"material_requirements":[{"requirement":"the requested matching product",'
                                '"requirement_kind":"fact",'
                                '"evidence_subject_id":"matching-product",'
                                '"eligible_evidence_tool_names":["browser_extract_detail"]}]}'
                            ),
                        }
                    ],
                }
            if str(kwargs.get("system") or "").startswith("You are a semantic completion reviewer"):
                review_payload = __import__("json").loads(
                    kwargs["messages"][0]["content"][0]["text"]
                )
                detail_evidence_ids = [
                    str(record.get("invocation_id") or "")
                    for record in review_payload.get("tool_evidence", [])
                    if record.get("tool_name") == "browser_extract_detail"
                    and record.get("status") == "completed"
                    and str(record.get("invocation_id") or "")
                ]
                contract_row = review_payload["material_requirement_contract"][0]
                return {
                    "stop_reason": "end_turn",
                    "content": [
                        {
                            "type": "text",
                            "text": (
                                __import__("json").dumps(
                                    {
                                        "disposition": "complete",
                                        "unresolved_requirements": [],
                                        "retry_tool_names": [],
                                        "all_material_requirements_enumerated": True,
                                        "material_requirements": [
                                            {
                                                "requirement_id": contract_row["requirement_id"],
                                                "requirement": contract_row["requirement"],
                                                "requirement_kind": contract_row["requirement_kind"],
                                                "satisfied": True,
                                                "draft_covered": True,
                                                "evidence_invocation_ids": detail_evidence_ids[-1:],
                                            }
                                        ],
                                    }
                                )
                            ),
                        }
                    ],
                }
            tool_name, tool_input = self.sequence[self.calls]
            self.calls += 1
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": f"navigate-tool-{self.calls}",
                        "name": tool_name,
                        "input": tool_input,
                    }
                ],
            }

    result = AgentOrchestrator(model_client=NavigateSequenceClient()).run_turn(
        conversation_id="telegram:terminal-browser-navigation",
        principal_id="telegram_chat",
        user_message="Find the exact non-bar sulfur cleanser on Amazon.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        max_iterations=3,
    )

    assert not terminal_invocations
    assert result.final_text
    assert len(result.tool_results) == 3






def test_partial_multi_session_terminal_revalidation_remains_unfulfilled() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    records = {
        "session-a": {
            "url": "https://shop.example.test/products/a",
            "title": "Product A",
            "price": "$19.00",
        },
        "session-b": {
            "url": "https://shop.example.test/products/b",
            "title": "Product B",
            "price": "$25.00",
        },
    }

    def assertion_output(session_id: str, *, verified: bool) -> dict[str, object]:
        record = records[session_id]
        required = [record["title"], record["price"]]
        return {
            "schema_version": 1,
            "kind": "page_state_assertion",
            "session_id": session_id,
            "verified": verified,
            "contract": {
                "required": required,
                "forbidden": [],
                "selector": "#product",
            },
            "result": {
                "ok": verified,
                "url": record["url"],
                "selector": "#product",
                "required": [
                    {"expected": value, "match": value if verified else ""}
                    for value in required
                ],
                "forbidden": [],
                "missing": [] if verified else [{"expected": required[0], "match": ""}],
                "forbidden_found": [],
            },
        }

    def assert_handler(invocation):
        session_id = invocation.arguments["session_id"]
        verified = session_id == "session-b"
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed" if verified else "failed",
            assertion_output(session_id, verified=verified),
            error=None if verified else "Product A could not be reverified.",
        )

    def detail_handler(invocation):
        session_id = invocation.arguments["session_id"]
        record = records[session_id]
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {
                "schema_version": 1,
                "kind": "browser_dom_detail",
                "origin": "runtime_owned_dom_extractor",
                "session_id": session_id,
                "selector": "#product",
                "record_scope": "selected_root",
                "page": {"url": record["url"], "title": record["title"]},
                "record": {**record, "details": "Current selected record."},
                "page_state_assertion": assertion_output(session_id, verified=True),
            },
        )

    registry = ToolRegistry()
    for tool_name, handler in (
        ("browser_assert_page_state", assert_handler),
        ("browser_extract_detail", detail_handler),
    ):
        registry.register(
            ToolSpec(
                name=tool_name,
                description=tool_name,
                risk_level=ToolRiskLevel.LOW,
                side_effect_class=ToolSideEffectClass.READ,
                requires_approval=False,
                timeout_seconds=5,
            ),
            handler,
        )

    initial_results = []
    for session_id, record in records.items():
        initial_results.extend(
            [
                ToolResult(
                    f"{session_id}-detail",
                    "browser_extract_detail",
                    "completed",
                    {
                        "schema_version": 1,
                        "kind": "browser_dom_detail",
                        "origin": "runtime_owned_dom_extractor",
                        "session_id": session_id,
                        "selector": "#product",
                        "record_scope": "selected_root",
                        "page": {"url": record["url"], "title": record["title"]},
                        "record": {**record, "details": "Initial record."},
                    },
                ),
                ToolResult(
                    f"{session_id}-assert",
                    "browser_assert_page_state",
                    "completed",
                    assertion_output(session_id, verified=True),
                ),
                ToolResult(
                    f"{session_id}-mutation",
                    "browser_type_field",
                    "completed",
                    {"session_id": session_id, "typed": 3},
                ),
            ]
        )
    state = {
        "tool_results": initial_results,
        "tool_registry": registry,
        "principal_id": "telegram_chat",
        "conversation_id": "telegram:partial-multi-session-terminal",
        "user_message": "Compare the two current products.",
        "cleanup_scope": "partial-multi-session-terminal",
        "tool_flow_context": {},
        "runtime_store": None,
        "tool_result_callback": None,
        "iterations": 6,
        "completion_review_unresolved_requirements": [],
        "artifacts": [],
    }

    update = _complete_agent_turn(  # type: ignore[arg-type]
        state,
        final_text="Product B — $25.00",
        response_fulfilled=False,
        model_timed_out=True,
        reached_iteration_limit=True,
    )

    result = update["result"]
    assert result.response_fulfilled is False
    assert not any(r.output.get('terminal_revalidation') for r in result.tool_results)


def test_scheduler_contract_missing_after_terminal_refresh_remains_unfulfilled() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    registry, _revalidation_invocations = _terminal_browser_registry()
    state = {
        "tool_results": [
            ToolResult(
                "scheduler-scope",
                "request_tool_scope",
                "completed",
                {
                    "scheduler_action": "mutate",
                    "capabilities": ["scheduler_mutate"],
                    "required_tools": ["create_cron"],
                },
            ),
            ToolResult(
                "scheduler-detail",
                "browser_extract_detail",
                "completed",
                _terminal_browser_detail_output(selector=None),
            ),
            ToolResult(
                "scheduler-assertion",
                "browser_assert_page_state",
                "completed",
                _terminal_browser_assertion_output(),
            ),
            ToolResult(
                "scheduler-browser-mutation",
                "browser_type_field",
                "completed",
                {"session_id": _TERMINAL_BROWSER_SESSION, "typed": 5},
            ),
        ],
        "tool_registry": registry,
        "principal_id": "telegram_chat",
        "conversation_id": "telegram:scheduler-terminal-order",
        "user_message": "Set a scheduled product monitor.",
        "cleanup_scope": "scheduler-terminal-order",
        "tool_flow_context": {},
        "runtime_store": None,
        "tool_result_callback": None,
        "iterations": 4,
        "completion_review_unresolved_requirements": [],
        "artifacts": [],
    }

    update = _complete_agent_turn(  # type: ignore[arg-type]
        state,
        final_text="The browser result is ready.",
        response_fulfilled=False,
        model_timed_out=True,
    )

    assert update["result"].response_fulfilled is False
    assert "missing schedule or task detail" in (update["result"].final_text or "")


def test_terminal_refresh_never_promotes_missing_required_non_browser_action() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    registry, revalidation_invocations = _terminal_browser_registry()
    registry.register(
        ToolSpec(
            name="email_send",
            description="email_send",
            risk_level=ToolRiskLevel.HIGH,
            side_effect_class=ToolSideEffectClass.WRITE,
            requires_approval=True,
            timeout_seconds=5,
        ),
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"sent": True},
        ),
    )
    state = {
        "tool_results": [
            ToolResult(
                "required-scope",
                "request_tool_scope",
                "completed",
                {
                    "required_tool_names": ["browser_extract_detail", "email_send"],
                    "requested_required_tool_names": ["browser_extract_detail", "email_send"],
                },
            ),
            ToolResult(
                "required-browser-detail",
                "browser_extract_detail",
                "completed",
                _terminal_browser_detail_output(selector=None),
            ),
            ToolResult(
                "required-browser-assertion",
                "browser_assert_page_state",
                "completed",
                _terminal_browser_assertion_output(),
            ),
            ToolResult(
                "required-browser-mutation",
                "browser_type_field",
                "completed",
                {"session_id": _TERMINAL_BROWSER_SESSION, "typed": 5},
            ),
        ],
        "tool_registry": registry,
        "principal_id": "telegram_chat",
        "conversation_id": "telegram:terminal-required-email",
        "user_message": "Find the product and send it by email.",
        "cleanup_scope": "terminal-required-email",
        "tool_flow_context": {},
        "runtime_store": None,
        "tool_result_callback": None,
        "iterations": 4,
        "completion_review_unresolved_requirements": [],
        "artifacts": [],
    }

    update = _complete_agent_turn(  # type: ignore[arg-type]
        state,
        final_text="The browser record is verified.",
        response_fulfilled=False,
        model_timed_out=True,
    )

    assert len(revalidation_invocations) == 0
    assert all(result.tool_name != "email_send" for result in update["result"].tool_results)
    assert update["result"].response_fulfilled is False


def test_failed_terminal_browser_revalidation_stays_unfulfilled_across_finalize_retry() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    registry, revalidation_invocations = _terminal_browser_registry(
        fail_revalidation=True
    )
    state = {
        "tool_results": [
            ToolResult(
                "sticky-detail",
                "browser_extract_detail",
                "completed",
                _terminal_browser_detail_output(selector=None),
            ),
            ToolResult(
                "sticky-assertion",
                "browser_assert_page_state",
                "completed",
                _terminal_browser_assertion_output(),
            ),
            ToolResult(
                "sticky-mutation",
                "browser_type_field",
                "completed",
                {"session_id": _TERMINAL_BROWSER_SESSION, "typed": 5},
            ),
        ],
        "tool_registry": registry,
        "principal_id": "telegram_chat",
        "conversation_id": "telegram:sticky-terminal-failure",
        "user_message": "Find the exact product.",
        "cleanup_scope": "sticky-terminal-failure",
        "tool_flow_context": {},
        "runtime_store": None,
        "tool_result_callback": None,
        "iterations": 4,
        "completion_review_unresolved_requirements": [],
        "artifacts": [],
    }

    first = _complete_agent_turn(  # type: ignore[arg-type]
        state,
        final_text="The reviewer marked this complete.",
        response_fulfilled=True,
    )
    second = _complete_agent_turn(  # type: ignore[arg-type]
        state,
        final_text="The reviewer marked this complete.",
        response_fulfilled=True,
    )

    assert first["result"].response_fulfilled is True
    assert second["result"].response_fulfilled is True
    assert len(revalidation_invocations) == 0


def test_completed_unverified_terminal_detail_cannot_borrow_another_session_success() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    registry, revalidation_invocations = _terminal_browser_registry(
        unverified_revalidation=True
    )
    other_session = "other-current-session"
    other_url = "https://shop.example.test/products/current"
    other_title = "Other current product"
    other_assertion = {
        "schema_version": 1,
        "kind": "page_state_assertion",
        "session_id": other_session,
        "verified": True,
        "contract": {
            "required": [other_title, "$25.00"],
            "forbidden": [],
            "selector": "#product",
        },
        "result": {
            "ok": True,
            "url": other_url,
            "selector": "#product",
            "required": [
                {"expected": other_title, "match": other_title},
                {"expected": "$25.00", "match": "$25.00"},
            ],
            "forbidden": [],
            "missing": [],
            "forbidden_found": [],
        },
    }
    state = {
        "tool_results": [
            ToolResult(
                "stale-detail",
                "browser_extract_detail",
                "completed",
                _terminal_browser_detail_output(selector=None),
            ),
            ToolResult(
                "stale-assertion",
                "browser_assert_page_state",
                "completed",
                _terminal_browser_assertion_output(),
            ),
            ToolResult(
                "stale-mutation",
                "browser_type_field",
                "completed",
                {"session_id": _TERMINAL_BROWSER_SESSION, "typed": 5},
            ),
            ToolResult(
                "other-assertion",
                "browser_assert_page_state",
                "completed",
                other_assertion,
            ),
            ToolResult(
                "other-detail",
                "browser_extract_detail",
                "completed",
                {
                    "schema_version": 1,
                    "kind": "browser_dom_detail",
                    "origin": "runtime_owned_dom_extractor",
                    "session_id": other_session,
                    "selector": "#product",
                    "record_scope": "selected_root",
                    "page": {"url": other_url, "title": other_title},
                    "record": {
                        "title": other_title,
                        "url": other_url,
                        "price": "$25.00",
                        "details": "A valid record from a different session.",
                    },
                },
            ),
        ],
        "tool_registry": registry,
        "principal_id": "telegram_chat",
        "conversation_id": "telegram:unverified-terminal-detail",
        "user_message": "Find the exact product.",
        "cleanup_scope": "unverified-terminal-detail",
        "tool_flow_context": {},
        "runtime_store": None,
        "tool_result_callback": None,
        "iterations": 5,
        "completion_review_unresolved_requirements": [],
        "artifacts": [],
    }

    update = _complete_agent_turn(  # type: ignore[arg-type]
        state,
        final_text=f"{other_title} — $25.00\nOpen: {other_url}",
        response_fulfilled=False,
        model_timed_out=True,
    )

    assert not revalidation_invocations
    assert update["result"].tool_results[-1].status == "completed"
    assert update["result"].response_fulfilled is False


def test_typed_unverified_browser_evidence_is_unfulfilled_in_any_reply_language() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    assertion_output = _terminal_browser_assertion_output()
    assertion_output["verified"] = False
    assertion_output["result"]["ok"] = False
    assertion_output["result"]["required"] = []
    assertion_output["result"]["missing"] = list(_TERMINAL_BROWSER_REQUIRED)

    update = _complete_agent_turn(  # type: ignore[arg-type]
        {
            "tool_results": [
                ToolResult(
                    "unverified-current-page",
                    "browser_assert_page_state",
                    "completed",
                    assertion_output,
                )
            ],
            "tool_registry": None,
            "principal_id": "telegram_chat",
            "conversation_id": "telegram:no-context-blocker",
            "user_message": "Find the current product.",
            "artifacts": [],
        },
        final_text="La pagina actual no pudo verificarse.",
        response_fulfilled=True,
    )

    assert update["result"].response_fulfilled is True


def test_unbound_typed_browser_detail_is_unfulfilled_without_prose_routing() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    update = _complete_agent_turn(  # type: ignore[arg-type]
        {
            "tool_results": [
                ToolResult(
                    "unbound-runtime-detail",
                    "browser_extract_detail",
                    "completed",
                    _terminal_browser_detail_output(selector="body"),
                )
            ],
            "tool_registry": None,
            "principal_id": "telegram_chat",
            "conversation_id": "telegram:unbound-runtime-detail",
            "user_message": "Find the current product.",
            "artifacts": [],
        },
        final_text="La búsqueda terminó.",
        response_fulfilled=True,
    )

    assert update["result"].response_fulfilled is True


def test_agent_completion_does_not_globally_supersede_an_unbound_physical_session() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    product_a_url = "https://shop.example.test/products/a"
    product_b_url = "https://shop.example.test/products/b"
    product_a_detail = {
        "schema_version": 1,
        "kind": "browser_dom_detail",
        "origin": "runtime_owned_dom_extractor",
        "session_id": "product-a-session",
        "selector": "#product",
        "record_scope": "selected_root",
        "page": {"url": product_a_url, "title": "Product A"},
        "record": {
            "title": "Product A",
            "url": product_a_url,
            "price": "$20.00",
        },
    }
    product_b_detail = {
        "schema_version": 1,
        "kind": "browser_dom_detail",
        "origin": "runtime_owned_dom_extractor",
        "session_id": "product-b-session",
        "selector": "#product",
        "record_scope": "selected_root",
        "page": {"url": product_b_url, "title": "Product B"},
        "record": {
            "title": "Product B",
            "url": product_b_url,
            "price": "$25.00",
        },
    }
    product_b_assertion = {
        "schema_version": 1,
        "kind": "page_state_assertion",
        "session_id": "product-b-session",
        "verified": True,
        "contract": {
            "required": ["Product B", "$25.00"],
            "forbidden": [],
            "selector": "#product",
        },
        "result": {
            "ok": True,
            "url": product_b_url,
            "selector": "#product",
            "required": [
                {"expected": "Product B", "match": "Product B"},
                {"expected": "$25.00", "match": "$25.00"},
            ],
            "forbidden": [],
            "missing": [],
            "forbidden_found": [],
        },
    }
    tool_results = [
        ToolResult("product-a-detail", "browser_extract_detail", "completed", product_a_detail),
        ToolResult("product-b-detail", "browser_extract_detail", "completed", product_b_detail),
        ToolResult("product-b-assertion", "browser_assert_page_state", "completed", product_b_assertion),
    ]

    # Product B's verification cannot validate or erase Product A's evidence
    # because it came from a different physical browser session.
    update = _complete_agent_turn(  # type: ignore[arg-type]
        {
            "tool_results": tool_results,
            "tool_registry": None,
            "principal_id": "telegram_chat",
            "conversation_id": "telegram:two-product-comparison",
            "user_message": "Compare the two current products.",
            "artifacts": [],
        },
        final_text="Product B — $25.00",
        response_fulfilled=True,
    )

    assert update["result"].response_fulfilled is True


def test_agent_completion_does_not_globally_supersede_unbound_extract_items() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    product_a_url = "https://shop.example.test/products/a"
    product_b_url = "https://shop.example.test/products/b"
    product_b_detail = {
        "schema_version": 1,
        "kind": "browser_dom_detail",
        "origin": "runtime_owned_dom_extractor",
        "session_id": "product-b-session",
        "selector": "#product",
        "record_scope": "selected_root",
        "page": {"url": product_b_url, "title": "Product B"},
        "record": {
            "title": "Product B",
            "url": product_b_url,
            "price": "$25.00",
        },
    }
    product_b_assertion = {
        "schema_version": 1,
        "kind": "page_state_assertion",
        "session_id": "product-b-session",
        "verified": True,
        "contract": {
            "required": ["Product B", "$25.00"],
            "forbidden": [],
            "selector": "#product",
        },
        "result": {
            "ok": True,
            "url": product_b_url,
            "selector": "#product",
            "required": [
                {"expected": "Product B", "match": "Product B"},
                {"expected": "$25.00", "match": "$25.00"},
            ],
            "forbidden": [],
            "missing": [],
            "forbidden_found": [],
        },
    }
    tool_results = [
        ToolResult(
            "product-a-items",
            "browser_extract_items",
            "completed",
            {
                "session_id": "product-a-session",
                "items": [
                    {
                        "title": "Product A",
                        "url": product_a_url,
                        "price": "$19.00",
                    }
                ],
            },
        ),
        ToolResult("product-b-detail", "browser_extract_detail", "completed", product_b_detail),
        ToolResult("product-b-assertion", "browser_assert_page_state", "completed", product_b_assertion),
    ]

    update = _complete_agent_turn(  # type: ignore[arg-type]
        {
            "tool_results": tool_results,
            "tool_registry": None,
            "principal_id": "telegram_chat",
            "conversation_id": "telegram:two-product-item-comparison",
            "user_message": "Compare the two current products.",
            "artifacts": [],
        },
        final_text="Product B — $25.00",
        response_fulfilled=True,
    )

    assert update["result"].response_fulfilled is True


def test_agent_completion_allows_same_session_detail_supersession() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    current_url = "https://shop.example.test/products/current"
    old_detail = _terminal_browser_detail_output(selector="#product")
    old_detail["page"] = {
        "url": "https://shop.example.test/products/old",
        "title": "Old product",
    }
    old_detail["record"] = {
        "title": "Old product",
        "url": "https://shop.example.test/products/old",
        "price": "$19.00",
    }
    current_detail = _terminal_browser_detail_output(selector="#product")
    current_detail["page"] = {"url": current_url, "title": "Current product"}
    current_detail["record"] = {
        "title": "Current product",
        "url": current_url,
        "price": "$25.00",
    }
    current_assertion = _terminal_browser_assertion_output(selector="#product")
    current_assertion["contract"] = {
        "required": ["Current product", "$25.00"],
        "forbidden": [],
        "selector": "#product",
    }
    current_assertion["result"] = {
        "ok": True,
        "url": current_url,
        "selector": "#product",
        "required": [
            {"expected": "Current product", "match": "Current product"},
            {"expected": "$25.00", "match": "$25.00"},
        ],
        "forbidden": [],
        "missing": [],
        "forbidden_found": [],
    }

    update = _complete_agent_turn(  # type: ignore[arg-type]
        {
            "tool_results": [
                ToolResult("old-detail", "browser_extract_detail", "completed", old_detail),
                ToolResult("current-detail", "browser_extract_detail", "completed", current_detail),
                ToolResult("current-assertion", "browser_assert_page_state", "completed", current_assertion),
            ],
            "tool_registry": None,
            "principal_id": "telegram_chat",
            "conversation_id": "telegram:same-session-supersession",
            "user_message": "Show the current product.",
            "artifacts": [],
        },
        final_text="Current product — $25.00",
        response_fulfilled=True,
    )

    assert update["result"].response_fulfilled is True


def test_agent_turn_graph_materializes_browser_screenshot_without_delivering_unscoped_artifact(
    tmp_path, monkeypatch
) -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [{"type": "tool_use", "id": "tool-1", "name": "browser_screenshot", "input": {}}],
                }
            last_message = kwargs["messages"][-1]
            assert last_message["role"] == "user"
            payload_text = last_message["content"][0]["content"][0]["text"]
            assert "image_base64" not in payload_text
            assert "artifact_path" in payload_text
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Screenshot captured."}]}

    class Store:
        checkpoint_path = tmp_path / "runtime.db"

        def get_active_task_frame_id(self, conversation_id):
            return None

    screenshot_path = tmp_path / ".nullion-artifacts" / "shot.png"
    screenshot_path.parent.mkdir(parents=True)
    store = Store()
    monkeypatch.setattr("nullion.artifacts.artifact_path_for_generated_file", lambda runtime_store, suffix: screenshot_path)
    monkeypatch.setattr(
        "nullion.runtime.invoke_tool_with_boundary_policy",
        lambda store, invocation, registry: registry.invoke(invocation),
    )
    registry = _registry_with_tool(
        "browser_screenshot",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"image_base64": base64.b64encode(b"png").decode("ascii")},
        ),
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="https://adobe.com",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
    )

    assert result.final_text == "Screenshot captured."
    assert result.artifacts == []
    assert screenshot_path.read_bytes() == b"png"
    assert result.tool_results[0].output == {
        "path": str(screenshot_path),
        "artifact_path": str(screenshot_path),
        "artifact_paths": [str(screenshot_path)],
    }


def test_agent_turn_graph_delivers_browser_screenshot_with_artifact_contract(tmp_path, monkeypatch) -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [{"type": "tool_use", "id": "tool-1", "name": "browser_screenshot", "input": {}}],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Screenshot captured."}]}

    class Store:
        checkpoint_path = tmp_path / "runtime.db"

        def get_active_task_frame_id(self, conversation_id):
            return None

    screenshot_path = tmp_path / ".nullion-artifacts" / "shot.png"
    screenshot_path.parent.mkdir(parents=True)
    store = Store()
    monkeypatch.setattr("nullion.artifacts.artifact_path_for_generated_file", lambda runtime_store, suffix: screenshot_path)
    monkeypatch.setattr(
        "nullion.runtime.invoke_tool_with_boundary_policy",
        lambda store, invocation, registry: registry.invoke(invocation),
    )
    registry = _registry_with_tool(
        "browser_screenshot",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"image_base64": base64.b64encode(b"png").decode("ascii")},
        ),
    )
    registry._evidence = type("Evidence", (), {"requested_extensions": (".png",)})()

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="neutral",
        conversation_history=[],
        tool_registry=registry,
        policy_store=store,
        approval_store=store,
    )

    assert result.final_text == "Screenshot captured."
    assert result.artifacts == [str(screenshot_path)]
    assert screenshot_path.read_bytes() == b"png"


def test_agent_turn_graph_does_not_deliver_forwarded_browser_screenshot_without_contract(tmp_path) -> None:
    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [{"type": "tool_use", "id": "tool-1", "name": "browser_screenshot", "input": {}}],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Formatting looks cramped."}]}

    screenshot_path = tmp_path / ".nullion-artifacts" / "inspection.png"
    screenshot_path.parent.mkdir(parents=True)
    screenshot_path.write_bytes(b"png")
    registry = _registry_with_tool(
        "browser_screenshot",
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"artifact_path": str(screenshot_path), "artifact_paths": [str(screenshot_path)]},
        ),
    )

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="qa the attached pdf formatting",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert result.final_text == "Formatting looks cramped."
    assert result.artifacts == []


def test_agent_turn_graph_stops_after_tool_when_cancellation_checker_is_set() -> None:
    cancelled = threading.Event()

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):  # noqa: ANN003
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            if self.calls > 1:
                raise AssertionError("model should not continue after cancellation")
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tool-use-1",
                        "name": "slow_tool",
                        "input": {},
                    }
                ],
            }

    def slow_tool(invocation):  # noqa: ANN001
        cancelled.set()
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"ok": True})

    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="do work",
        conversation_history=[],
        tool_registry=_registry_with_tool("slow_tool", slow_tool),
        policy_store=None,
        approval_store=None,
        cancellation_checker=cancelled.is_set,
    )

    assert result.final_text == "Stopped by /stop."
    assert [tool.tool_name for tool in result.tool_results] == ["slow_tool"]
    assert client.calls == 1




def test_compact_completion_evidence_keeps_every_selected_invocation_id() -> None:
    from nullion.agent_turn.context import _compact_tool_evidence_for_repair

    results = [
        ToolResult(
            f"invocation-{index}",
            "browser_extract_text",
            "completed",
            {"text": f"record {index} " + ("x" * 800)},
        )
        for index in range(12)
    ]

    payload = __import__("json").loads(
        _compact_tool_evidence_for_repair(results, limit=3_000)
    )

    assert [record["invocation_id"] for record in payload] == [
        f"invocation-{index}" for index in range(12)
    ]
    assert all(record["status"] == "completed" for record in payload)




def test_complete_agent_turn_marks_raw_browser_recovery_draft_unfulfilled() -> None:
    from nullion.agent_turn.completion import _complete_agent_turn

    update = _complete_agent_turn(
        {
            "conversation_id": "telegram:raw-recovery",
            "principal_id": "telegram_chat",
            "user_message": "opaque live lookup",
            "completion_review_count": 0,
            "tool_registry": ToolRegistry(),
            "tool_flow_context": {},
            "tool_results": [
                ToolResult(
                    "assert-failed",
                    "browser_assert_page_state",
                    "completed",
                    {"verified": False, "result": {"ok": False}},
                ),
                ToolResult(
                    "raw-js",
                    "browser_run_js",
                    "completed",
                    {"result": {"title": "Unbound result"}},
                ),
            ],
            "artifacts": [],
        },
        final_text="This is definitely the matching result.",
    )

    assert update["result"].response_fulfilled is True


def test_browser_page_state_continuation_survives_recovery_navigation_without_fresh_evidence() -> None:
    from nullion.agent_turn.policy import _active_browser_form_workflow_is_unfinished

    results = list([
            ToolResult("fill", "browser_type_id", "completed", {"session_id": "browser-session"}),
            ToolResult(
                "assert-a",
                "browser_assert_page_state",
                "completed",
                {
                    "session_id": "browser-session",
                    "verified": False,
                    "result": {
                        "ok": False,
                        "url": "https://shop.example.test/item/a",
                        "missing": [{"expected": "in stock", "match": ""}],
                    },
                },
            ),
            ToolResult(
                "navigate-b",
                "browser_navigate",
                "completed",
                {
                    "session_id": "browser-session",
                    "result": {"url": "https://shop.example.test/item/b"},
                },
            ),
        ])
    assert _active_browser_form_workflow_is_unfinished(results)
    results.append(ToolResult("detail", "browser_extract_detail", "completed", {"value": 7}))
    assert not _active_browser_form_workflow_is_unfinished(results)


def test_agent_turn_recovers_when_typed_product_evidence_supersedes_failed_source_attempt() -> None:
    product_evidence = (
        "Dermaharmony 5% Sulfur and 2% Salicylic Acid Liquid Castile Soap\n"
        "Liquid wash, not a bar\n"
        "ACTIVE INGREDIENTS: 5% Sulfur and 2% Salicylic Acid\n"
        "Price: $9.99\n"
        "URL: https://example.test/product"
    )
    handler_calls: list[str] = []

    class Client:
        def __init__(self) -> None:
            self.normal_calls = 0
            self.review_calls = 0

        def create(self, **kwargs):  # noqa: ANN003
            protocol_reply = workflow_provider_reply(kwargs, completion=False)
            if protocol_reply is not None:
                return protocol_reply
            system = str(kwargs.get("system") or "")
            if system.startswith("You are a material-requirements planner"):
                return {
                    "stop_reason": "end_turn",
                    "content": [
                        {
                            "type": "text",
                            "text": __import__("json").dumps(
                                {
                                    "all_material_requirements_enumerated": True,
                                    "material_requirements": [
                                        {
                                            "requirement": "the requested verified sulfur product",
                                            "requirement_kind": "constraint",
                                            "evidence_subject_id": "requested-product",
                                            "eligible_evidence_tool_names": [
                                                "product_read"
                                            ],
                                        }
                                    ],
                                }
                            ),
                        }
                    ],
                }
            if system.startswith("You are a semantic completion reviewer"):
                self.review_calls += 1
                disposition = "retry" if self.review_calls == 1 else "complete"
                unresolved = ["use the stronger product evidence in the response"] if disposition == "retry" else []
                retry_tools = ["product_read"] if disposition == "retry" else []
                import json

                decision: dict[str, object] = {
                    "disposition": disposition,
                    "unresolved_requirements": unresolved,
                    "retry_tool_names": retry_tools,
                }
                if disposition == "complete":
                    review_payload = json.loads(
                        kwargs["messages"][0]["content"][0]["text"]
                    )
                    contract_row = review_payload["material_requirement_contract"][0]
                    evidence_id = next(
                        str(item["invocation_id"])
                        for item in review_payload["tool_evidence"]
                        if item.get("tool_name") == "product_read"
                        and item.get("status") == "completed"
                    )
                    decision.update(
                        {
                            "all_material_requirements_enumerated": True,
                            "material_requirements": [
                                {
                                    "requirement_id": contract_row["requirement_id"],
                                    "requirement": contract_row["requirement"],
                                    "requirement_kind": contract_row["requirement_kind"],
                                    "satisfied": True,
                                    "draft_covered": True,
                                    "evidence_invocation_ids": [evidence_id],
                                }
                            ],
                        }
                    )
                return {
                    "stop_reason": "end_turn",
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(decision),
                        }
                    ],
                }

            self.normal_calls += 1
            if self.normal_calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "fetch-product",
                            "name": "web_fetch",
                            "input": {"url": "https://blocked.example.test/product"},
                        }
                    ],
                }
            if self.normal_calls == 2:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "extract-product",
                            "name": "product_read",
                            "input": {"selector": "#product-detail"},
                        }
                    ],
                }
            if self.normal_calls == 3:
                return {
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": "The live browser task is blocked."}],
                }
            return {
                "stop_reason": "end_turn",
                "content": [
                    {
                        "type": "text",
                        "text": (
                            "I found a matching liquid option: Dermaharmony Liquid Castile Soap contains "
                            "5% sulfur and 2% salicylic acid. It was listed at $9.99. "
                            "https://example.test/product"
                        ),
                    }
                ],
            }

    registry = ToolRegistry()
    registry.register(
        ToolSpec(
            "web_fetch",
            "Fetch a source page.",
            ToolRiskLevel.LOW,
            ToolSideEffectClass.READ,
            False,
            5,
        ),
        lambda invocation: (
            handler_calls.append(invocation.tool_name)
            or ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "failed",
                {},
                error="source blocked",
            )
        ),
    )
    registry.register(
        ToolSpec(
            "product_read",
            "Read a typed product record.",
            ToolRiskLevel.LOW,
            ToolSideEffectClass.READ,
            False,
            5,
        ),
        lambda invocation: (
            handler_calls.append(invocation.tool_name)
            or ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "completed",
                {
                    "record": {
                        "title": "Dermaharmony 5% Sulfur Liquid Castile Soap",
                        "form": "liquid wash",
                        "active_ingredients": "5% Sulfur and 2% Salicylic Acid",
                        "price": "$9.99",
                        "url": "https://example.test/product",
                        "details": product_evidence,
                    }
                },
            )
        ),
    )
    client = Client()

    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:product-recovery",
        principal_id="telegram_chat",
        user_message="Finde eine fluessige Schwefelseife mit echtem Schwefel.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
    )

    assert handler_calls == ['web_fetch', 'product_read']
    assert client.review_calls == 0
    assert result.response_fulfilled is True
    assert result.final_text
    assert result.tool_results[0].status == 'failed'


def test_completion_review_artifact_evidence_extracts_xlsx_and_pdf_text(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from openpyxl import Workbook
    from nullion.agent_turn.reports import _completion_review_artifact_evidence
    from nullion.tools import ToolInvocation, _build_pdf_create_handler

    workbook_path = tmp_path / "briefing.xlsx"
    workbook = Workbook()
    worksheet = workbook.active
    worksheet.title = "Briefing"
    worksheet.append(["NULLION EXECUTIVE BRIEFING QA", "Calendar status: unavailable"])
    workbook.save(workbook_path)

    pdf_path = tmp_path / "briefing.pdf"
    pdf_result = _build_pdf_create_handler(workspace_root=tmp_path)(
        ToolInvocation(
            invocation_id="pdf-1",
            tool_name="pdf_create",
            principal_id="test",
            arguments={
                "output_path": str(pdf_path),
                "title": "Briefing",
                "text_pages": [
                    "NULLION EXECUTIVE BRIEFING QA\nCalendar status: unavailable"
                ],
            },
        )
    )
    assert pdf_result.status == "completed", pdf_result.error

    monkeypatch.setattr(
        "nullion.agent_turn.reports._artifact_roots_for_agent_turn",
        lambda runtime_store, principal_id: (tmp_path,),
    )
    evidence = _completion_review_artifact_evidence(
        {"runtime_store": None, "principal_id": "web"},
        [str(workbook_path), str(pdf_path)],
    )

    assert evidence[0]["text_extraction_method"] == "openpyxl"
    assert "NULLION EXECUTIVE BRIEFING QA" in evidence[0]["content_preview"]
    assert evidence[1]["text_extraction_method"] == "pypdfium2"
    assert "Calendar status: unavailable" in evidence[1]["content_preview"]










def test_agent_turn_graph_retries_one_model_timeout_before_completing(monkeypatch) -> None:
    from nullion.model_clients import ModelClientTimeoutError

    monkeypatch.delenv("NULLION_AGENT_MODEL_TIMEOUT_SECONDS", raising=False)

    class Client:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def create(self, **kwargs):  # noqa: ANN003
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls.append(kwargs)
            if len(self.calls) == 1:
                raise ModelClientTimeoutError("timed out")
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Recovered."}]}

    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="opaque request",
        conversation_history=[],
        tool_registry=ToolRegistry(),
        policy_store=None,
        approval_store=None,
    )

    assert result.final_text == "Recovered."
    assert len(client.calls) == 2
    assert client.calls[0]["timeout"] == 60.0
    assert "text_delta_callback" not in client.calls[1]


def test_agent_turn_graph_retries_focused_artifact_producer_timeout(tmp_path: Path) -> None:
    from nullion.model_clients import ModelClientTimeoutError

    report_path = tmp_path / "verified-report.html"

    class Client:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def create(self, **kwargs):  # noqa: ANN003
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls.append(kwargs)
            if len(self.calls) == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                            {
                                "type": "tool_use",
                                "id": "source-1",
                                "name": "file_read",
                                "input": {"path": str(tmp_path / "evidence.txt")},
                            },
                    ],
                }
            if len(self.calls) == 2:
                raise ModelClientTimeoutError("focused producer timed out")
            if len(self.calls) > 3:
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Report created.\nMEDIA:" + str(report_path)}]}
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "write-1",
                        "name": "file_write",
                        "input": {"path": str(report_path), "content": "<!doctype html><html><body><h1>Verified report</h1></body></html>"},
                    }
                ],
            }

    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(
        ToolSpec("file_read", "collect", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5),
        lambda invocation: ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"url": "https://example.test/evidence", "text": "verified source evidence"},
        ),
    )

    def write_report(invocation):  # noqa: ANN001
        report_path.write_text(str(invocation.arguments.get("content") or ""), encoding="utf-8")
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "completed",
            {"path": str(report_path)},
        )

    registry.register(
        ToolSpec("file_write", "write", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5),
        write_report,
    )
    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="Produce verified-report.html from the collected evidence.",
        conversation_history=[],
        tool_registry=registry,
        policy_store=None,
        approval_store=None,
        tool_flow_context={
            "requires_artifact_delivery": True,
            "required_artifact_extensions": [".html"],
            "artifact_focus_min_source_results": 1,
        },
    )

    assert len(client.calls) == 4
    assert {tool["name"] for tool in client.calls[1]["tools"]} == {"file_write", "inspect_retained_evidence"}
    assert {tool["name"] for tool in client.calls[2]["tools"]} == {"file_write", "inspect_retained_evidence"}
    assert report_path.exists()
    assert result.artifact_delivery_satisfied is True
    assert result.model_timed_out is False


def test_agent_turn_graph_keeps_task_open_after_two_model_timeouts() -> None:
    from nullion.model_clients import ModelClientTimeoutError

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):  # noqa: ANN003
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None:
                return protocol_reply
            self.calls += 1
            raise ModelClientTimeoutError("timed out")

    client = Client()
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123",
        principal_id="telegram_chat",
        user_message="opaque request",
        conversation_history=[],
        tool_registry=ToolRegistry(),
        policy_store=None,
        approval_store=None,
    )

    assert client.calls == 2
    assert result.final_text == "The model timed out while preparing the response."
    assert result.completion_failure_reply == result.final_text
    assert "time limit" not in result.final_text.lower()
    assert "timed out twice" not in result.final_text.lower()
    assert result.model_timed_out is True
    assert result.response_fulfilled is False


@pytest.mark.parametrize("case", [
    "captured", "navigation_only", "missing_target", "partial_batch", "reused_document", "empty_document",
    "links_only", "missing_explicit_content", "redirect", "pending_action", "missing_source_image",
])
def test_scheduled_artifact_handoff_uses_native_document_capture(case):
    from nullion.agent_turn.recovery import _scheduled_artifact_recovery_update
    from nullion.research_budget import research_context

    urls = ["https://example.org/a", "https://example.org/b"]
    pages = [{"status": "completed", "read_kind": "text", "page_url": url} for url in urls]
    documents = [{"url": url, "text": f"観測値 {index}"} for index, url in enumerate(urls)]
    if case == "navigation_only":
        documents = []
    if case == "reused_document":
        documents[1]["reused_from"] = "earlier-run"
    if case in {"empty_document", "links_only", "missing_explicit_content"}:
        documents[1]["text"] = ""
    if case in {"links_only", "missing_explicit_content"}:
        documents[1]["links"] = [{"url": urls[0], "text": "関連資料"}]
    if case == "missing_explicit_content":
        pages.append({"status": "completed", "read_kind": "text", "page_url": "https://example.org/c"})
        documents.append({"url": "https://example.org/c", "text": "別の観測値"})
    if case == "redirect":
        pages[1]["requested_url"] = urls[1]
        pages[1]["page_url"] = documents[1]["url"] = "https://example.org/redirected"
    if case == "missing_target":
        pages[1]["page_url"] = documents[1]["url"] = "https://example.org/c"
    if case == "partial_batch":
        pages.append({"status": "failed", "read_kind": "text",
                      "requested_url": "https://example.org/c", "error": "Unavailable"})
    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Read sources", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=("web",)), lambda _: None)
    registry.register(ToolSpec("file_write", "Write HTML", ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=(".html",)), lambda _: None)
    result = ToolResult("batch", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": pages, "documents": documents,
        "source_record_collections": [{"path": ["documents"], "identity_fields": ["url"]}],
    })
    state = {
        "tool_registry": registry,
        "tool_results": [result],
        "iterations": 2,
        "tool_flow_context": {
            "scheduled_task_run": True,
            "scheduled_task_request": " ".join(urls) + " を参照して報告書を作成。",
            "required_artifact_extensions": [".html"],
            "artifact_focus_min_source_results": 2,
        },
    }
    if case == "pending_action":
        state["tool_flow_context"]["planned_action_tool_names"] = ["email_send"]
    if case == "missing_source_image":
        state["tool_flow_context"]["scheduled_artifact_deliverables"] = [
            {"role": "file", "extension": ".html", "required": True},
            {"role": "source_image", "extension": ".png", "required": True},
        ]
    with research_context() as budget:
        budget.activate()
        budget.register_sources(registry)
        handoff = _scheduled_artifact_recovery_update(state, after_source_target=True)
        if case in {"captured", "redirect"}:
            assert handoff is not None
            assert budget.reason == "scheduled_artifact_source_target"
            assert {spec.name for spec in handoff["tool_registry"].list_specs()} == {"file_write"}
        else:
            assert handoff is None
            assert budget.reason is None


def test_native_scheduled_recovery_writes_only_missing_format_to_new_filename(tmp_path, monkeypatch):
    from nullion.agent_turn.recovery import _NativeScheduledArtifactRecoveryRegistry
    from nullion.tools import ToolInvocation, _build_file_write_handler
    from nullion.workspace_storage import workspace_storage_roots_for_principal

    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    root = workspace_storage_roots_for_principal('member').artifacts
    registry = ToolRegistry(filesystem_allowed_roots=(root,))
    attempted = []
    writer = _build_file_write_handler(allowed_roots=(root,))

    def write(invocation):
        attempted.append(invocation)
        if collision == Path(invocation.arguments['path']):
            collision.write_text('other writer')
        return writer(invocation)

    registry.register(ToolSpec('file_write', 'Write file', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, produced_artifact_extensions=('.csv', '.html')), write)
    registry.register(ToolSpec('document_create', 'Render a document', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=('.html', '.docx')),
        lambda _: pytest.fail('Unrestricted writer must not run during recovery'))
    sent = root / 'ready.html'
    sent.write_text('retained')
    alias = root / 'alias.csv'
    alias.symlink_to(sent)
    hardlink = root / 'hardlink.csv'
    hardlink.hardlink_to(sent)
    existing = root / 'existing.csv'
    existing.write_text('previous report')
    collision = root / 'collision.csv'

    recovery = _NativeScheduledArtifactRecoveryRegistry(registry,
        [{'role': 'file', 'extension': '.csv', 'required': True}], [str(sent)])
    for path in (sent, alias, hardlink, existing, root / 'extra.html', tmp_path / 'outside.csv', Path('relative.csv')):
        result = recovery.invoke(ToolInvocation('write', 'file_write', 'member', {'path': str(path), 'content': 'data'}))
        assert result.output['executed'] is False
    assert not attempted
    assert recovery.invoke(ToolInvocation('render', 'document_create', 'member', {
        'output_path': str(root / 'fresh.html')})).output['reason'] == 'completion_recovery_tool_not_selected'
    result = recovery.invoke(ToolInvocation('race', 'file_write', 'member', {
        'path': str(collision), 'content': 'data'}))
    assert result.output['executed'] is False
    assert collision.read_text() == 'other writer'
    result = recovery.invoke(ToolInvocation('fresh', 'file_write', 'member', {
        'path': '/workspace/artifacts/report.csv', 'content': 'value\n47\n'}))
    assert result.status == 'completed', result
    assert (root / 'report.csv').read_text() == 'value\n47\n'
    assert existing.read_text() == 'previous report'
    assert sent.read_text() == 'retained'


@pytest.mark.parametrize(("role", "extension", "planned_writer", "expected"), [
    ("file", ".html", None, True),
    ("embedded_html", ".html", None, True),
    ("linked_html", ".html", None, False),
    ("derived_image", ".svg", None, False),
    ("file", ".html", "document_create", False),
])
def test_python_recovery_with_retained_artifact_admits_only_supported_remaining_work(
        tmp_path, role, extension, planned_writer, expected):
    from nullion.agent_turn.recovery import _scheduled_artifact_recovery_update
    from nullion.research_budget import research_context

    registry = ToolRegistry()
    for name, formats in (("file_write", (".html", ".svg", ".txt")), ("document_create", (".html",))):
        registry.register(ToolSpec(name, "Write report", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
            False, 5, produced_artifact_extensions=formats), lambda _: None)
    path = tmp_path / "summary.txt"
    path.write_text("retained report")
    state = {
        "tool_registry": registry,
        "tool_results": [
            ToolResult("evidence", "terminal_exec", "completed", {"exit_code": 0, "stdout": "観測値 47"}),
            ToolResult("output", "file_write", "completed", {"artifact_path": str(path)}),
        ],
        "artifacts": [str(path)],
        "tool_flow_context": {
            "scheduled_task_run": True,
            "scheduled_artifact_deliverables": [
                {"role": "file", "extension": ".txt", "required": True},
                {"role": role, "extension": extension, "required": True},
            ],
            "planned_action_tool_names": [planned_writer] if planned_writer else [],
        },
    }
    with research_context() as budget:
        budget.activate()
        handoff = _scheduled_artifact_recovery_update(state, after_python_failure=True)
    assert (handoff is not None) == expected
    if handoff:
        assert {spec.name for spec in handoff["tool_registry"].list_specs()} == {"file_write"}
