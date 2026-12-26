"""Nullion knows when a scheduled job was changed, also when the change was made in the app."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
import re
import sqlite3
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.fixture
def app(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_cron_tools
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setattr(crons, "_cron_timezone", lambda: ZoneInfo("America/New_York"))
    runtime = isolate(tmp_path, monkeypatch)
    registry = ToolRegistry()
    register_cron_tools(registry)

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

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
                return (call("list_crons", {}) if "list_crons" in names and "request_tool_scope-id" in seen else
                        call("request_tool_scope", {"capabilities": ["scheduler_read"], "tool_names": ["list_crons"],
                             "scheduler_action": "inspect", "required_tool_names": ["list_crons"], "required_outcomes": [
                                 {"id": "today", "kind": "fact", "description": "今日の変更", "required": True}]}))
            answer = "turned_off" if "turned_off" in seen else "記録なし"
            refs = list(dict.fromkeys(re.findall(r"\bE[0-9a-f]{16}\b", seen)))[:2]
            if "present_research_answer" in names and refs:
                return call("present_research_answer", {"answer": f"{answer} 天気 ニュース [[{refs[0]}]]",
                                                        "proofs": [{"outcomes": ["today"], "refs": refs}]})
            return text(f"{answer} 天気 ニュース")

    return runtime, registry, create_app(runtime, AgentOrchestrator(model_client=Model()), registry)


def add(name, **kwargs):
    from nullion.crons import add_cron

    return add_cron(name, "0 9 * * *", "秘密の内容", schedule_timezone="America/New_York", **kwargs)


def listed(registry, principal="web:operator", **arguments):
    from nullion.tools import ToolInvocation

    return registry.invoke(ToolInvocation("list", "list_crons", principal, arguments))


def changes(registry, **arguments):
    return listed(registry, **arguments).output["recent_changes"]["changes"]


def test_a_switch_in_the_app_is_found_by_a_question_in_the_chat(app):
    from fastapi.testclient import TestClient

    runtime, registry, web = app
    jobs = [add("天気"), add("ニュース")]
    with TestClient(web) as client:
        for job in jobs:
            assert client.patch(f"/api/crons/{job.id}", json={"enabled": False}).json()["ok"]
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:jobs",
                                               "text": "今日、止めた定期タスクは?"}).json()["text"]
    assert "turned_off" in reply and "天気" in reply, reply
    newest = changes(registry)[0]
    assert (newest["change"], newest["changed_from"], newest["jobs"]) == ("turned_off", "app", ["天気", "ニュース"])


def test_every_kind_of_change_is_recorded_with_its_origin(app):
    from fastapi.testclient import TestClient
    from nullion.crons import update_cron
    from nullion.tools import ToolInvocation

    _, registry, web = app
    with TestClient(web) as client:
        made = client.post("/api/crons", json={"name": "朝", "schedule": "0 7 * * *", "task": "秘密の内容"}).json()["job"]["id"]
        client.patch(f"/api/crons/{made}", json={"schedule": "0 8 * * *", "task": "別の秘密"})
        done = registry.invoke(ToolInvocation("off", "toggle_cron", "web:operator", {"id": made, "enabled": False}))
        assert done.status == "completed", done.error
        update_cron(made, enabled=True)
        client.patch(f"/api/crons/{made}", json={"enabled": True})  # Already on, so nothing changed.
        assert client.delete(f"/api/crons/{made}").json()["ok"]
    result = listed(registry)
    rows = result.output["recent_changes"]["changes"]
    assert result.output["crons"] == []
    assert [(row["change"], row["changed_from"], row.get("fields")) for row in rows] == [
        ("deleted", "app", None), ("turned_on", "nullion", None), ("turned_off", "chat", None),
        ("edited", "app", ["schedule", "task"]), ("created", "app", None)]
    assert all(row["jobs"] == ["朝"] for row in rows) and "秘密" not in json.dumps(rows, ensure_ascii=False)


def test_running_a_job_is_not_a_change(app):
    from nullion.cron_scheduler_state import update_schedule_fields
    from nullion.crons import _runtime_db_path, get_cron, save_crons

    _, registry, _ = app
    job = add("天気")
    job.last_run, job.last_result = datetime.now(timezone.utc).isoformat(), "running"
    save_crons([job])
    update_schedule_fields(_runtime_db_path(), get_cron(job.id), next_run="2030-01-01T00:00:00+00:00")
    assert [row["change"] for row in changes(registry)] == ["created"]


def test_a_change_that_is_not_saved_leaves_no_record(app):
    from nullion.crons import get_cron, save_crons, update_cron

    _, registry, _ = app
    stale = get_cron(add("天気").id)
    update_cron(stale.id, enabled=False)
    stale.enabled = True
    stale.name = "別名"
    with pytest.raises(RuntimeError):
        save_crons([stale])
    assert [row["change"] for row in changes(registry)] == ["turned_off", "created"]


def test_a_job_that_nullion_stops_itself_is_recorded(app):
    from nullion.cron_scheduler_state import _browser_action_key, _finish_saved_browser_action, connection
    from nullion.crons import _runtime_db_path, get_cron
    from nullion.scheduled_browser_action import OPTION

    _, registry, _ = app
    job = add("予約")
    job.artifact_delivery_options = {OPTION: {"fixture": True}}
    path = _runtime_db_path()
    with connection(path) as conn:
        stored = json.loads(conn.execute("SELECT payload FROM reminders_crons WHERE item_key=?", (job.id,)).fetchone()[0])
        stored["artifact_delivery_options"] = job.artifact_delivery_options
        conn.execute("UPDATE reminders_crons SET payload=? WHERE item_key=?", (json.dumps(stored), job.id))
        job = type(job).from_dict(stored)
        key, revision = _browser_action_key(job)
        conn.execute("INSERT OR REPLACE INTO cron_scheduler_settings VALUES (?,?)",
                     (key, json.dumps({"revision": revision, "attempt_id": "a"})))
    _finish_saved_browser_action(path, job, "a", confirmed=True, stop_after_success=True, timeout_seconds=5)
    assert get_cron(job.id).enabled is False
    newest = changes(registry)[0]
    assert (newest["change"], newest["changed_from"], newest["jobs"]) == ("turned_off", "nullion", ["予約"])


def shift(job_id, at):
    """Give a job's newest record another time."""
    from nullion.crons import _runtime_db_path

    with sqlite3.connect(_runtime_db_path()) as conn:
        key, payload = conn.execute("SELECT item_key, payload FROM reminders_crons WHERE collection='cron_changes' "
                                    "AND json_extract(payload,'$.job_id')=? ORDER BY rowid DESC", (job_id,)).fetchone()
        stamp = at.astimezone(timezone.utc).isoformat()
        conn.execute("UPDATE reminders_crons SET payload=?, updated_at=? WHERE collection='cron_changes' AND item_key=?",
                     (json.dumps({**json.loads(payload), "at": stamp}), stamp, key))


def test_a_day_starts_at_local_midnight(app):
    _, registry, _ = app
    zone = ZoneInfo("America/New_York")
    before, evening = add("前日"), add("夜")
    shift(before.id, datetime(2026, 12, 24, 23, 59, tzinfo=zone))
    shift(evening.id, datetime(2026, 12, 25, 22, 12, tzinfo=zone))  # Already December 26 in UTC.
    rows = changes(registry, changes_since="2026-12-25")
    assert [(row["jobs"], row["at"][:16]) for row in rows] == [(["夜"], "2026-12-25T22:12")]
    rows = changes(registry, changes_since="2026-12-24", changes_until="2026-12-24")
    assert [row["jobs"] for row in rows] == [["前日"]]
    assert listed(registry, changes_since="gestern").status == "failed"


def test_older_changes_are_named_as_missing_and_can_be_asked_for(app):
    _, registry, _ = app
    start = datetime.now(timezone.utc) - timedelta(days=2)
    for index in range(15):
        shift(add(f"仕事{index}").id, start + timedelta(minutes=5 * index))
    first = listed(registry).output["recent_changes"]
    assert len(first["changes"]) == 12 and first["older_changes_not_shown"] is True
    assert first["changes"][0]["jobs"] == ["仕事14"]
    every = listed(registry, changes_since=(start - timedelta(days=1)).date().isoformat()).output["recent_changes"]
    assert len(every["changes"]) == 15 and every["older_changes_not_shown"] is False


def test_a_very_long_record_does_not_crowd_out_the_job_list(app):
    from nullion.agent_turn.context import _list_crons_preview

    _, registry, _ = app
    for index in range(80):
        add(f"{index} " + "長い名前" * 40)
    output = listed(registry, changes_since="2020-01-01").output
    assert output["recent_changes"]["older_changes_not_shown"] is True
    preview = _list_crons_preview(output)
    assert preview["recent_changes"] == output["recent_changes"] and len(preview["crons"]) > 1


def test_records_stay_in_their_workspace(app):
    _, registry, _ = app
    add("管理者"), add("会員", workspace_id="workspace_other")
    assert [row["jobs"] for row in changes(registry)] == [["管理者"]]
    both = changes(registry, include_all_workspaces=True)
    assert sorted(name for row in both for name in row["jobs"]) == ["会員", "管理者"]


def test_the_context_copy_of_the_list_keeps_the_changes(app):
    from nullion.scheduler_context_compaction import compact_list_crons_output_for_context

    _, registry, _ = app
    for index in range(14):
        add(f"仕事{index}")
    output = listed(registry).output
    assert compact_list_crons_output_for_context(output)["recent_changes"] == output["recent_changes"]


def test_a_restored_store_picks_the_jobs_and_keeps_the_records(app, tmp_path):
    from nullion.crons import _runtime_db_path, update_cron
    from nullion.runtime_persistence import restore_sqlite_auxiliary_rows_from_candidates

    _, registry, _ = app
    path = _runtime_db_path()

    def copy(name):
        with sqlite3.connect(path) as source, sqlite3.connect(tmp_path / name) as target:
            source.backup(target)
        return tmp_path / name

    job = add("天気")
    for enabled in (False, True, False):
        update_cron(job.id, enabled=enabled)
    busy = copy("busy.db")  # One job with many records.
    add("ニュース")
    with sqlite3.connect(path) as conn:
        conn.execute("DELETE FROM reminders_crons WHERE collection='cron_changes'")
    fuller = copy("fuller.db")  # Two jobs without records.
    with sqlite3.connect(path) as conn:
        conn.execute("DELETE FROM reminders_crons")
    assert restore_sqlite_auxiliary_rows_from_candidates((busy, fuller), path) == 2
    assert listed(registry).output["count"] == 2
    assert restore_sqlite_auxiliary_rows_from_candidates((busy,), path) == 1
    assert len(changes(registry)) >= 1


def test_a_damaged_row_does_not_block_a_job_change():
    from nullion.cron_changes import record_cron_change

    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE reminders_crons (collection, item_key, payload, updated_at)")
        for damaged in ("[1]", "null", "7", "{"):
            record_cron_change(conn, before=damaged, after=None, at="2026-12-25T00:00:00+00:00")
        assert conn.execute("SELECT count(*) FROM reminders_crons").fetchone()[0] == 0
