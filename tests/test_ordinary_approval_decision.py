from dataclasses import replace
import sqlite3

import pytest

from nullion.approval_decisions import approve_request_with_mode
from nullion.approvals import ApprovalDecisionBusy, ApprovalDecisionConflict, ApprovalStatus, create_approval_request
from nullion.policy import BoundaryKind
from nullion.runtime import bootstrap_persistent_runtime


def test_ordinary_decision_commits_all_grants_and_preserves_winner(tmp_path):
    path = tmp_path / "runtime.db"
    first = bootstrap_persistent_runtime(path)
    approval = create_approval_request("web:approval", "use_tool", "fixture",
        context={"tool_arguments": {"options": ("map", False)}})
    first.store.add_approval_request(approval)
    first.checkpoint(force=True)
    stale = bootstrap_persistent_runtime(path)

    first.approve_approval_request(approval.approval_id, principal_id=approval.requested_by,
        permissions=("read", "write"), decision_mode="always")
    with pytest.raises(ApprovalDecisionConflict, match="already approved"):
        stale.deny_approval_request(approval.approval_id)
    decision = approve_request_with_mode(stale, approval.approval_id, mode="once", source="another surface")
    assert decision.mode == "always"
    stale.checkpoint(force=True)

    restored = bootstrap_persistent_runtime(path).store
    assert restored.get_approval_request(approval.approval_id).status is ApprovalStatus.APPROVED
    assert {grant.permission for grant in restored.list_permission_grants()} == {"read", "write"}
    assert [event.event_type for event in restored.list_events()
            if event.payload.get("approval_id") == approval.approval_id] == ["approval.request_approved"]


def test_stale_review_and_reconciliation_cannot_override_durable_denial(tmp_path):
    path = tmp_path / "runtime.db"
    first = bootstrap_persistent_runtime(path)
    seed = create_approval_request("web:approval", "use_tool", "fixture")
    approval = create_approval_request("web:approval", "use_tool", "fixture")
    for pending in (seed, approval):
        first.store.add_approval_request(pending)
    first.approve_approval_request(seed.approval_id, principal_id=seed.requested_by,
        permissions=("tool:fixture",), decision_mode="always")
    first.checkpoint(force=True)
    stale = bootstrap_persistent_runtime(path)
    first.deny_approval_request(approval.approval_id)

    assert stale.reconcile_effectively_approved_pending_approvals() == []
    assert stale.store.get_approval_request(approval.approval_id).status is ApprovalStatus.DENIED
    assert not any(event.event_type == "approval.request_reconciled" for event in stale.store.list_events())
    stale.checkpoint(force=True)
    restored = bootstrap_persistent_runtime(path)
    assert restored.store.get_approval_request(approval.approval_id).status is ApprovalStatus.DENIED
    assert not any(event.event_type == "approval.request_reconciled" for event in restored.store.list_events())

    # The separate dashboard action can reconsider the exact denial it reviewed.
    decide = approve_request_with_mode(restored, approval.approval_id, mode="always",
        source="dashboard", allow_redecide_denied=True)
    assert decide.approval.status is ApprovalStatus.APPROVED
    assert first.store.get_approval_request(approval.approval_id).status is ApprovalStatus.DENIED
    assert bootstrap_persistent_runtime(path).store.get_approval_request(approval.approval_id) == decide.approval


def test_other_decision_preserves_consumed_permit_and_revokes_legacy_grant_by_identity(tmp_path):
    path = tmp_path / "runtime.db"
    first = bootstrap_persistent_runtime(path)
    seed = create_approval_request("web:approval", "allow_boundary", "example.test", request_kind="boundary_policy")
    next_approval = create_approval_request("web:approval", "use_tool", "fixture")
    first.store.add_approval_request(seed)
    first.store.add_approval_request(next_approval)
    first.approve_approval_request(seed.approval_id, principal_id=seed.requested_by, permissions=("read",),
        boundary_allow_once_selector="example.test", boundary_kind=BoundaryKind.OUTBOUND_NETWORK)
    first.checkpoint(force=True)
    permit, = first.store.list_boundary_permits()
    grant, = first.store.list_permission_grants()
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE permission_grants SET item_key=? WHERE collection='permission_grants' AND item_key=?",
                     (seed.approval_id, grant.grant_id))
    stale = bootstrap_persistent_runtime(path)
    first.store.add_boundary_permit(replace(permit, uses_remaining=0))
    first.checkpoint(force=True)

    # Force this one touched grant back into the pre-migration key layout.
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE permission_grants SET item_key=? WHERE collection='permission_grants' AND item_key=?",
                     (seed.approval_id, grant.grant_id))
    stale.approve_approval_request(next_approval.approval_id, principal_id=next_approval.requested_by,
        permissions=("read",), decision_mode="always")
    restored = bootstrap_persistent_runtime(path).store
    assert restored.get_boundary_permit(permit.permit_id).uses_remaining == 0
    assert stale.store.get_boundary_permit(permit.permit_id).uses_remaining == 0
    assert restored.get_permission_grant(grant.grant_id).revoked_at is not None
    assert len(restored.list_permission_grants()) == 2
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT item_key FROM permission_grants WHERE item_key=?", (seed.approval_id,)).fetchone() is None


def test_slash_operator_keeps_a_locked_approval_pending(tmp_path, monkeypatch):
    from nullion import runtime_persistence
    from nullion.chat_operator import _classify_command_result
    from nullion.operator_commands import handle_operator_command
    from nullion.sqlite_connections import sqlite_connection

    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    approval = create_approval_request("web:approval", "use_tool", "fixture")
    runtime.store.add_approval_request(approval)
    runtime.checkpoint(force=True)
    monkeypatch.setattr(runtime_persistence, "_APPROVAL_DECISION_FIRST_WAIT", 0)
    monkeypatch.setattr(runtime_persistence, "_APPROVAL_DECISION_RETRY_WAIT", 0)
    command = f"/approve {approval.approval_id}"

    with sqlite_connection(path, timeout=0) as writer:
        writer.execute("BEGIN IMMEDIATE")
        reply = handle_operator_command(runtime, command)
    assert "Try the same decision again" in reply
    assert _classify_command_result(command, reply) == "approval_decision_failed"
    assert runtime.store.get_approval_request(approval.approval_id).status is ApprovalStatus.PENDING
    assert runtime.store.list_permission_grants() == []
    assert _classify_command_result(command, handle_operator_command(runtime, command)) == "ok"
    assert bootstrap_persistent_runtime(path).store.get_approval_request(approval.approval_id).status is ApprovalStatus.APPROVED


def test_primary_run_approval_survives_losing_secondary_decisions(tmp_path, monkeypatch):
    from nullion import runtime

    path = tmp_path / "runtime.db"
    first = bootstrap_persistent_runtime(path)
    primary, denied, locked = [create_approval_request("web:approval", "allow_boundary", host,
        request_kind="boundary_policy", context={"boundary_kind": "outbound_network"})
        for host in ("primary.test", "denied.test", "locked.test")]
    for approval in (primary, denied, locked):
        first.store.add_approval_request(approval)
    first.checkpoint(force=True)
    stale = bootstrap_persistent_runtime(path)
    first.deny_approval_request(denied.approval_id)
    commit = runtime.checkpoint_ordinary_approval_decision

    def reject_locked_secondary(store, path, expected, decide, **kwargs):
        if expected.approval_id == locked.approval_id:
            raise ApprovalDecisionBusy()
        return commit(store, path, expected, decide, **kwargs)

    monkeypatch.setattr(runtime, "checkpoint_ordinary_approval_decision", reject_locked_secondary)
    decision = approve_request_with_mode(stale, primary.approval_id, mode="run", source="web",
        auto_approve_run_boundaries=True)
    assert decision.approval.status is ApprovalStatus.APPROVED
    assert decision.auto_approved_ids == ()
    restored = bootstrap_persistent_runtime(path).store
    assert restored.get_approval_request(primary.approval_id).status is ApprovalStatus.APPROVED
    assert restored.get_approval_request(denied.approval_id).status is ApprovalStatus.DENIED
    assert restored.get_approval_request(locked.approval_id).status is ApprovalStatus.PENDING
    rules = restored.list_boundary_policy_rules()
    assert len(rules) == 1 and rules[0].selector == "*"


def test_run_wide_approval_does_not_claim_to_broaden_a_saved_once_decision(tmp_path):
    from types import SimpleNamespace

    from nullion.chat_operator import _classify_command_result
    from nullion.operator_commands import handle_operator_command
    from nullion.telegram_app import _execute_decision_action

    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    approval = create_approval_request(
        "telegram:123", "allow_boundary", "reviewed.test", request_kind="boundary_policy",
        context={"boundary_kind": "outbound_network"},
    )
    runtime.store.add_approval_request(approval)
    runtime.approve_approval_request(
        approval.approval_id, principal_id=approval.requested_by, permissions=(),
        boundary_allow_once_selector="reviewed.test", boundary_kind=BoundaryKind.OUTBOUND_NETWORK,
        decision_mode="once",
    )
    command = f"/approve {approval.approval_id}"
    reply = handle_operator_command(runtime, command)
    assert _classify_command_result(command, reply) == "approval_decision_failed"
    assert "different scope" in reply
    with pytest.raises(ApprovalDecisionConflict, match="different scope"):
        _execute_decision_action(
            SimpleNamespace(runtime=runtime), kind="approval", action="allow_session", record_id=approval.approval_id,
        )
    restored = bootstrap_persistent_runtime(path).store
    assert not restored.list_boundary_policy_rules()
    permit, = restored.list_boundary_permits()
    assert permit.selector == "reviewed.test"
