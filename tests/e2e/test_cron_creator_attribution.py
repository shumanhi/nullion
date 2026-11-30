"""Authenticated scheduler writes and creator lookup through the real chat API."""
import json
import os

from fastapi.testclient import TestClient
import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")


@pytest.mark.parametrize("recover_legacy", [False, True])
def test_cron_chat_uses_creator_instead_of_workspace(tmp_path, monkeypatch, recover_legacy):
    from nullion import chat_store, crons, users, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolExecutor, ToolInvocation, ToolRegistry, register_cron_tools

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    monkeypatch.setattr(users, "_USERS_PATH", tmp_path / "users.json")
    chat_store._store = None
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    users.save_user_registry(users.UserRegistry(True, [
        users.NullionUser("fixture-member", "月次担当", workspace_id="workspace_member"),
    ]))
    registry = ToolRegistry()
    register_cron_tools(registry)

    def tool_response(name, arguments):
        return {"stop_reason": "tool_use", "content": [
            {"type": "tool_use", "id": name, "name": name, "input": arguments},
        ]}

    class Provider:
        def __init__(self):
            self.replies = []
            self.calls = []

        def create(self, **kwargs):
            auxiliary = workflow_provider_reply(kwargs, completion=True)
            if auxiliary is not None:
                return auxiliary
            available = {item["name"] for item in kwargs.get("tools", [])}
            outputs = []
            for message in reversed(kwargs["messages"]):
                content = message.get("content", [])
                if not isinstance(content, list):
                    continue
                for block in content:
                    if not isinstance(block, dict) or block.get("type") != "tool_result":
                        continue
                    value = block.get("content", [])
                    raw = value if isinstance(value, str) else "".join(
                        row.get("text", "") for row in value if isinstance(row, dict)
                    )
                    try:
                        output = json.loads(raw).get("output", {})
                    except ValueError:
                        continue
                    if isinstance(output, dict):
                        outputs.append(tuple(output.keys()))
                    if isinstance(output, dict) and "creator_attribution" in output:
                        self.replies.append(output)
                        rows = output["crons"]
                        unknown = output["creator_attribution"]["unknown_creator_count"]
                        answer = f"{rows[0]['name']}。作成者不明は{unknown}件。"
                        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": answer}]}
            self.calls.append((sorted(available), outputs[:3]))
            assert len(self.calls) <= 5, self.calls
            if "list_crons" in available:
                return tool_response("list_crons", {"include_all_workspaces": True, "creator_filter": "other_users"})
            return tool_response("request_tool_scope", {"capabilities": ["scheduler_read"],
                "scheduler_action": "inspect", "tool_names": ["list_crons"], "required_tool_names": ["list_crons"]})

    member_name = "週次の棚卸し"
    executor = ToolExecutor(store=runtime.store, registry=registry)
    member = executor.invoke(ToolInvocation("create-member", "create_cron", "user:fixture-member", {
        "name": member_name, "schedule": "0 9 * * *", "task": "Fixture", "enabled": False,
    }))
    assert member.status == "completed", member
    legacy = crons.add_cron("旧ジョブ", "0 8 * * *", "Fixture", enabled=False, workspace_id="workspace_member")
    if recover_legacy:
        from dataclasses import asdict
        from datetime import UTC, datetime
        import sqlite3
        from nullion.cron_creator_recovery import recover_cron_creators

        runtime.store.add_conversation_event({
            "event_type": "conversation.chat_turn",
            "conversation_id": "telegram:historical-fixture",
            "created_at": datetime.now(UTC).isoformat(),
            "tool_results": [asdict(member)],
        })
        runtime.checkpoint(force=True)
        with sqlite3.connect(runtime.checkpoint_path) as conn:
            conn.execute("""UPDATE reminders_crons SET payload = json_remove(payload, '$.creator_user_id')
                         WHERE collection = 'cron_jobs' AND item_key = ?""", (member.output["id"],))
        report = recover_cron_creators(runtime.checkpoint_path, apply=True)
        assert report["applied"] == 1 and report["unresolved"] == 1

    model = Provider()
    runtime.model_client = model
    with TestClient(web_app.create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        admin = client.post("/api/crons", json={"name": "管理者の予定", "schedule": "0 7 * * *",
            "task": "Fixture", "enabled": False, "workspace_id": "workspace_member",
            "creator_user_id": "fixture-member"})
        assert admin.status_code == 200 and admin.json()["job"]["creator_user_id"] == "admin", admin.text
        result = client.post("/api/chat", json={
            "text": "ほかの利用者が作成した定期ジョブを教えて。",
            "conversation_id": "web:cron-creator-attribution",
        })
        assert result.status_code == 200, result.text
        assert result.json()["text"] == f"{member_name}。作成者不明は1件。", (result.text, model.calls)
        assert model.replies[-1]["creator_attribution"]["filter"] == "other_users"
        assert model.replies[-1]["matched_count"] == 1
        assert {row["id"]: row["creator_user_id"] for row in client.get("/api/crons").json()} == {
            member.output["id"]: "fixture-member", admin.json()["job"]["id"]: "admin", legacy.id: None,
        }
    turn = next(event for event in reversed(runtime.store.list_conversation_events("web:cron-creator-attribution"))
                if event.get("event_type") == "conversation.chat_turn")
    receipts = [row for row in turn["tool_results"] if row["tool_name"] == "list_crons"]
    assert len(receipts) == 1 and receipts[0]["output"]["creator_attribution"]["unknown_creator_count"] == 1


def test_web_reports_unreadable_cron_inventory_instead_of_empty(tmp_path, monkeypatch):
    from playwright.sync_api import expect, sync_playwright
    from nullion import crons
    from test_tracker_status_delivery import setup
    from test_web_surface_contracts import _UvicornThread, _free_port

    app, _, _ = setup(tmp_path, monkeypatch)
    unreadable = tmp_path / "damaged-scheduler.db"
    unreadable.write_bytes(b"malformed database fixture")
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", unreadable)
    with _UvicornThread(app, _free_port()) as server, sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page()
        page.goto(server.base_url)
        response = page.request.get(server.base_url + "/api/crons")
        assert response.status == 503
        expect(page.locator("#crons-tab-list")).to_have_text(response.json()["error"])
        expect(page.locator("#crons-dash-list")).to_have_text(response.json()["error"])
        expect(page.locator("#cron-workspace-filter")).to_be_disabled()
        browser.close()
