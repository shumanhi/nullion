"""Retry a denied decision from the Web permissions dashboard."""

import os
import sqlite3

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_approval_exact_action_boundaries import email_fixture


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


def test_dashboard_can_retry_a_locked_decision_without_executing_the_action(tmp_path, monkeypatch):
    from nullion import runtime_persistence
    from nullion.approvals import ApprovalStatus
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.web_app import create_app

    def unexpected_send(message, attachments):
        pytest.fail("Decisions history should record permission without executing the original action")

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, unexpected_send)
    approval_id = executor.invoke(invocation).output["approval_id"]
    runtime.checkpoint()
    url = f"/api/decisions/{approval_id}/allow"
    with TestClient(create_app(runtime, None, registry=registry)) as client:
        assert client.post(f"/api/reject/{approval_id}").json()["ok"]
        connection = sqlite3.connect(runtime.checkpoint_path, timeout=0)
        try:
            connection.execute("BEGIN IMMEDIATE")
            with monkeypatch.context() as patch:
                patch.setattr(runtime_persistence, "_APPROVAL_DECISION_FIRST_WAIT", 0)
                patch.setattr(runtime_persistence, "_APPROVAL_DECISION_RETRY_WAIT", 0)
                response = client.post(url, json={"mode": "once"})
            assert response.status_code == 503 and response.json()["retryable"] is True
            assert "try the same decision again" in response.json()["error"].lower()
            assert runtime.store.get_approval_request(approval_id).status is ApprovalStatus.DENIED
        finally:
            connection.close()

        response = client.post(url, json={"mode": "once"})
        assert response.status_code == 200 and response.json() == {"ok": True, "mode": "once"}, response.text

    reloaded = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert reloaded.store.get_approval_request(approval_id).status is ApprovalStatus.APPROVED
