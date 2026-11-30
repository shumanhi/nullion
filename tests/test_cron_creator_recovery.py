from dataclasses import asdict
from datetime import UTC, datetime, timedelta
import sqlite3

import pytest

from nullion import crons, users
from nullion.cron_creator_recovery import recover_cron_creators
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolExecutor, ToolInvocation, ToolRegistry, register_cron_tools


@pytest.mark.parametrize("evidence", ["exact", "conflict", "reused_invocation", "old_audit_time", "missing_receipt"])
def test_creator_recovery_requires_unambiguous_matching_creation(tmp_path, monkeypatch, evidence):
    from nullion.events import make_event

    database = tmp_path / "runtime.db"
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", database)
    monkeypatch.setattr(users, "_USERS_PATH", tmp_path / "users.json")
    users.save_user_registry(users.UserRegistry(True, [
        users.NullionUser("member", "Fixture", workspace_id="workspace_member"),
    ]))
    runtime = bootstrap_persistent_runtime(database)
    registry = ToolRegistry()
    register_cron_tools(registry)
    executor = ToolExecutor(store=runtime.store, registry=registry)
    result = executor.invoke(ToolInvocation("native-create", "create_cron", "user:member", {
        "name": "Trabajo histórico", "schedule": "0 9 * * *", "task": "Prueba", "enabled": False,
    }))
    assert result.status == "completed"
    job_id = result.output["id"]
    tool_results = [asdict(result)]
    legacy = crons.add_cron("Otra tarea", "0 9 * * *", "Prueba", enabled=False, creator_user_id="admin")
    if evidence == "conflict":
        runtime.store.add_event(make_event("tool.invocation.completed", "operator", {
            "tool_name": "create_cron", "status": "completed", "principal_id": "operator",
            "invocation_id": result.invocation_id,
        }))
    if evidence == "reused_invocation":
        clone = asdict(result)
        clone["output"]["id"] = legacy.id
        clone["output"]["action_receipt"]["object_id"] = legacy.id
        tool_results.append(clone)
    if evidence != "missing_receipt":
        runtime.store.add_conversation_event({
            "event_type": "conversation.chat_turn", "conversation_id": "telegram:fixture",
            "created_at": datetime.now(UTC).isoformat(), "tool_results": tool_results,
        })
    runtime.checkpoint(force=True)
    with sqlite3.connect(database) as conn:
        conn.execute("""UPDATE reminders_crons
                        SET payload = json_remove(payload, '$.creator_user_id')
                        WHERE collection = 'cron_jobs' AND item_key = ?""", (job_id,))
        if evidence == "old_audit_time":
            conn.execute("""UPDATE runtime_events
                            SET payload = json_set(payload, '$.created_at', ?)
                            WHERE json_extract(payload, '$.payload.invocation_id') = ?""",
                         ((datetime.now(UTC) - timedelta(days=1)).isoformat(), result.invocation_id))
    monkeypatch.setattr(users, "_USERS_PATH", tmp_path / "other-environment.json")
    byte_snapshot = database.read_bytes()
    expected = int(evidence == "exact")
    report = recover_cron_creators(database)
    assert report == {"jobs_in_scope": 2, "already_attributed": 1, "recoverable": expected,
                      "unresolved": 1 - expected, "applied": 0}
    assert database.read_bytes() == byte_snapshot
    prior = crons.get_cron(job_id).to_dict()
    applied = recover_cron_creators(database, apply=True)
    assert applied["applied"] == expected
    assert crons.get_cron(job_id).to_dict() == {**prior, "creator_user_id": "member" if expected else None}
    assert crons.get_cron(legacy.id).creator_user_id == "admin"
    assert recover_cron_creators(database, apply=True)["applied"] == 0


def test_scheduler_only_database_leaves_creators_unresolved(tmp_path, monkeypatch):
    database = tmp_path / "runtime.db"
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", database)
    job = crons.add_cron("Imported historical job", "0 9 * * *", "Fixture", enabled=False)
    assert recover_cron_creators(database, apply=True) == {
        "jobs_in_scope": 1, "already_attributed": 0, "recoverable": 0, "unresolved": 1, "applied": 0,
    }
    assert crons.get_cron(job.id).creator_user_id is None
