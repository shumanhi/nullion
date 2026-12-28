"""The No button of a real web request removes the saved conversation of that request."""
from datetime import UTC, datetime
import os
import sqlite3

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Web UI")


def test_no_on_the_web_removes_the_saved_request(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.approvals import ApprovalStatus, create_approval_request
    from nullion.suspended_turns import SuspendedTurn
    from nullion.tools import ToolRegistry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    keys = []
    for _ in range(2):
        approval = create_approval_request(requested_by="web:a", action="use_tool", resource="email_send")
        runtime.store.add_approval_request(approval)
        runtime.store.add_suspended_turn(SuspendedTurn(
            approval.approval_id, "web:a", None, "/chat 送信してください。", None, None, datetime.now(UTC),
            messages_snapshot=[{"role": "user", "content": "極秘の本文"}], pending_tool_calls=[]))
        keys.append(approval.approval_id)
    runtime.checkpoint(force=True)
    with TestClient(web_app.create_app(runtime, None, ToolRegistry())) as client:
        assert client.post(f"/api/reject/{keys[0]}", json={}).status_code == 200
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        rows = dict(connection.execute("SELECT item_key,payload FROM runtime_suspended_turns"))
    assert set(rows) == {keys[1]}
    assert runtime.store.get_approval_request(keys[0]).status is ApprovalStatus.DENIED
