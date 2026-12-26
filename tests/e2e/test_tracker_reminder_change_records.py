"""Every change to a live tracker or reminder is recorded and shown when they are listed."""
from datetime import UTC, datetime, timedelta
import json
import os
import re
import sqlite3

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, text
from tests.e2e.test_tracker_status_delivery import setup
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


class Model:
    model = "saved"
    reasoning_effort = "medium"
    tool = "list_live_trackers"
    change = "stopped"

    def create(self, **options):
        if reply := workflow_provider_reply(options, completion=True):
            return reply
        if is_tool_scope_request(options):
            return text('{"capabilities":[],"confidence":1}')
        names = {tool["name"] for tool in options.get("tools") or ()}
        if not names:
            return text("[]")
        seen = json.dumps(options["messages"], ensure_ascii=False)
        if "recorded_since" not in seen:
            return (call(self.tool, {}) if self.tool in names and "request_tool_scope-id" in seen else
                    call("request_tool_scope", {"capabilities": ["scheduler_read", "live_tracking", "reminders"],
                         "tool_names": [self.tool], "required_tool_names": [self.tool], "tracking_mode": "live"}))
        found = re.search(r'\\*"change\\*": \\*"' + self.change + r'\\*"', seen) and "監視" in seen
        return text("見つかった" if found else "記録なし")


@pytest.fixture
def app(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.tools import ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_reminder_tools

    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    model = Model()
    application, runtime, _ = setup(tmp_path, monkeypatch, model)
    registry = application.state.live_tracker_engine.registry
    registry.register(ToolSpec("race_read", "Read typed race states", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2),
                      lambda call: ToolResult(call.invocation_id, call.tool_name, "completed", {"open": 1}))
    if "list_reminders" not in {spec.name for spec in registry.list_specs()}:
        register_reminder_tools(registry, runtime, default_chat_id="web:operator")
    with TestClient(application) as client:
        application.state.live_tracker_engine.stop()
        yield client, application.state.live_tracker_store, runtime, registry, model


def invoke(registry, name, principal="web:operator", **arguments):
    from nullion.reminders import reminder_chat_context
    from nullion.tools import ToolInvocation

    with reminder_chat_context(principal):
        return registry.invoke(ToolInvocation(name + str(arguments), name, principal, arguments,
                                              flow_context={"conversation_id": principal}))


def changes(registry, name="list_live_trackers", **arguments):
    result = invoke(registry, name, **arguments)
    assert result.status == "completed", result
    return [(row["change"], row["changed_from"], row.get("fields", [])) for row in result.output["recent_changes"]["changes"]]


def create(client, name="監視"):
    response = client.post("/api/live-trackers", json={
        "name": name, "conversation_id": "web:operator", "duration_seconds": 3600, "interval_seconds": 900,
        "probe": [{"tool_name": "race_read", "arguments": {}}],
        "matcher": {"kind": "structured", "summary": "開いた", "conditions": [
            {"step": 0, "pointer": "/open", "op": "equals", "value": 5, "label": "Open"}]}})
    assert response.status_code == 200, response.text
    return response.json()["id"]


def test_tracker_changes_name_what_changed_and_where(app):
    client, store, _, registry, _ = app
    ident = create(client)
    assert client.patch(f"/api/live-trackers/{ident}", json={"interval_seconds": 1800}).status_code == 200
    assert client.post(f"/api/live-trackers/{ident}/stop").status_code == 200
    assert client.post(f"/api/live-trackers/{ident}/stop").status_code == 200  # Nothing changes twice.
    assert invoke(registry, "resume_live_tracker", id=ident).status == "completed"
    assert invoke(registry, "update_live_tracker", id=ident, interval_seconds=1200).status == "completed"
    assert client.delete(f"/api/live-trackers/{ident}").status_code == 200
    assert changes(registry) == [
        ("deleted", "app", []), ("edited", "chat", ["interval_seconds"]), ("resumed", "chat", []),
        ("stopped", "app", []), ("edited", "app", ["interval_seconds"]), ("created", "app", [])]
    listed = invoke(registry, "list_live_trackers").output["recent_changes"]
    assert listed["changes"][0]["trackers"] == ["監視"]
    assert changes(registry, changes_since="2020-01-01", changes_until="2020-01-02") == []


def test_a_check_is_no_change_but_an_automatic_pause_or_end_is(app):
    from nullion.live_tracking import Observation, utcnow

    client, store, _, registry, _ = app
    ident = create(client)
    now = utcnow()
    for number, status in enumerate(("no_match", "unknown", "unknown", "unknown")):
        now += timedelta(minutes=30) if number == 0 else timedelta(minutes=1)
        with store.connection() as db:
            db.execute("UPDATE live_trackers SET next_check_at='', lease_until=''")
        job, token = store.claim(1, now)
        assert store.finish(ident, token, Observation(status), now)
        if number == 0:
            assert [row[0] for row in changes(registry)] == ["created"]
    assert changes(registry)[0] == ("paused", "nullion", [])
    store.expire(now + timedelta(days=1))
    assert changes(registry)[0] == ("ended", "nullion", [])
    offer = store.get(ident)["extension_offer_id"]
    from nullion.cron_changes import recorded_from
    recorded_from("chat", store.choose_extension)(offer, 1, "workspace_admin", "web:operator", now + timedelta(days=1))
    assert changes(registry)[0] == ("resumed", "chat", ["expires_at"])
    store.expire(now + timedelta(days=2))
    store.prune(now + timedelta(days=30))
    assert store.get(ident) is None and changes(registry)[0] == ("deleted", "nullion", [])


def test_a_change_that_is_rolled_back_leaves_no_record(app):
    client, store, _, registry, _ = app
    ident = create(client)
    with pytest.raises(RuntimeError), store.connection() as db:
        store._save(db, {**store.get(ident), "state": "stopped"})
        raise RuntimeError("crash before the commit")
    assert store.get(ident)["state"] == "active"
    assert [row[0] for row in changes(registry)] == ["created"]


def test_reminder_changes_are_recorded_but_delivery_is_not(app):
    from dataclasses import replace

    _, _, runtime, registry, _ = app
    first = invoke(registry, "set_reminder", text="監視 電話 " + "長" * 300, due_in_seconds=3600)
    assert first.status == "completed", first
    ident = first.output["task_id"]
    assert invoke(registry, "update_reminder", task_id=ident, due_in_seconds=7200).status == "completed"
    reminder, task = runtime.store.get_reminder(ident), runtime.store.get_scheduled_task(ident)
    delivered = replace(reminder, delivered_at=datetime.now(UTC))
    runtime.commit_reminder_change(ident, task=task, reminder=delivered, previous_reminder=reminder)
    assert changes(registry, "list_reminders") == [("edited", "chat", ["due_at"]), ("created", "chat", [])]
    assert runtime.cancel_reminder(ident)
    output = invoke(registry, "list_reminders").output
    assert output["reminders"] == [] and output["recent_changes"]["changes"][0]["change"] == "deleted"
    assert len(output["recent_changes"]["changes"][0]["reminders"][0]) == 120
    # A stale change is refused and leaves no record.
    with pytest.raises(ValueError):
        runtime.commit_reminder_change(ident, task=None, reminder=None, previous_reminder=reminder)
    assert len(changes(registry, "list_reminders")) == 3


def test_changes_stay_with_their_own_workspace(app, monkeypatch):
    client, _, _, registry, _ = app
    create(client)
    invoke(registry, "set_reminder", text="監視", due_in_seconds=3600)
    from nullion import connections, tools

    monkeypatch.setattr(connections, "workspace_id_for_principal",
                        lambda principal: "workspace_other" if "other" in str(principal) else "workspace_admin")
    monkeypatch.setattr(tools, "_cron_workspace_access_denial", lambda *_: None)
    for name in ("list_live_trackers", "list_reminders"):
        assert len(changes(registry, name)) == 1
        assert changes(registry, name, principal="web:other") == []


@pytest.mark.parametrize("kind", ["tracker", "reminder"])
def test_a_question_in_the_chat_finds_the_change(app, kind):
    client, _, runtime, registry, model = app
    if kind == "tracker":
        assert client.post(f"/api/live-trackers/{create(client)}/stop").status_code == 200
    else:
        model.tool, model.change = "list_reminders", "deleted"
        ident = invoke(registry, "set_reminder", text="監視", due_in_seconds=3600).output["task_id"]
        assert runtime.cancel_reminder(ident)
    reply = client.post("/api/chat", json={"conversation_id": "web:operator:today", "text": "今日、何を止めた?"}).json()["text"]
    assert "見つかった" in reply, reply


def test_records_survive_a_restored_store(app, tmp_path):
    from nullion.runtime_persistence import restore_sqlite_auxiliary_rows_from_candidates
    from nullion.tools import ToolRegistry  # noqa: F401

    client, store, _, registry, _ = app
    create(client)
    invoke(registry, "set_reminder", text="監視", due_in_seconds=3600)
    copy = tmp_path / "copy.db"
    with sqlite3.connect(store.path) as source, sqlite3.connect(copy) as target:
        source.backup(target)
        target.execute("INSERT INTO reminders_crons VALUES ('cron_jobs','a','{\"id\":\"a\"}','2026-01-01')")
    with sqlite3.connect(store.path) as db:
        db.execute("DELETE FROM reminders_crons WHERE collection IN ('tracker_changes','reminder_changes')")
    assert restore_sqlite_auxiliary_rows_from_candidates((copy,), store.path) == 1
    assert len(changes(registry)) == len(changes(registry, "list_reminders")) == 1
