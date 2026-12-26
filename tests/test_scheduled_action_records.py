"""A scheduled task's actions stay on record, also when Nullion stops while it runs."""
import json
import sqlite3
import time
from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.approvals import create_approval_request
from nullion.cron_delivery import run_single_agent_cron_turn
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec


class ScriptedModel:
    """Asks for the given tool calls in its first tool round, then answers."""
    provider = model = "fixture"

    def __init__(self, calls):
        self.calls = list(calls)

    def create(self, *, tools=(), **_kwargs):
        offered = {tool["name"] for tool in tools or ()}
        if self.calls and self.calls[0][0] in offered:
            calls, self.calls = self.calls, []
            return {"stop_reason": "tool_use", "content": [
                {"type": "tool_use", "id": f"call-{index}", "name": name, "input": arguments}
                for index, (name, arguments) in enumerate(calls)]}
        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Klaar."}]}


def saved_steps(path, table="runtime_audit_records", field="action"):
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
        rows = [json.loads(raw) for raw, in db.execute(f"SELECT payload FROM {table}")]
    details = "details" if field == "action" else "payload"
    return [(row[field].rpartition(".")[2], row[details]["name"] if "name" in row[details] else row[details]["tool_name"])
            for row in rows if row[field].startswith("tool.invocation.")]


@pytest.fixture
def job_run(tmp_path, monkeypatch):
    for key in ("NULLION_HOME", "NULLION_DATA_DIR", "NULLION_WORKSPACE_STORAGE_ROOT"):
        monkeypatch.setenv(key, str(tmp_path / key))
    monkeypatch.setattr("nullion.crons._RUNTIME_DB_PATH", tmp_path / "runtime.db")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setattr("nullion.cron_execution_tools.build_cron_connector_scope_decision",
        lambda **_kwargs: SimpleNamespace(allow_connector_tools=False, provider_ids=(), valid=True,
            write_tool_names=(), confidence=1.0, delivery_mode="report_each_run", chat_delivery_mode=""))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.checkpoint()
    registry = ToolRegistry()

    def add_tool(name, handler, effect=ToolSideEffectClass.WRITE):
        def run(invocation):
            return ToolResult(invocation.invocation_id, name, "completed", handler(invocation) or {})
        registry.register(ToolSpec(name=name, description=name, risk_level=ToolRiskLevel.LOW,
            side_effect_class=effect, requires_approval=False, timeout_seconds=5), run)

    def run(calls, turn_guard=nullcontext):
        model = ScriptedModel(calls)
        return run_single_agent_cron_turn(
            SimpleNamespace(id="job", name="Notitie", task="Bewaar de notitie", schedule="0 8 * * *", enabled=True,
                workspace_id="workspace_admin", artifact_delivery_options={}, last_run=None),
            "telegram:42", label="Scheduled task", orchestrator=AgentOrchestrator(model_client=model),
            runtime=runtime, tool_registry=registry, settings=SimpleNamespace(enabled_skill_packs=()),
            model_client=model, turn_guard=turn_guard)

    return SimpleNamespace(runtime=runtime, registry=registry, add_tool=add_tool, run=run, home=tmp_path)


def another_process_saves(path):
    other = bootstrap_persistent_runtime(path)
    other.store.add_approval_request(create_approval_request("web:other", "use_tool", "opaque"))
    other.checkpoint()


def refresh_web(job_run, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_WEB_STATUS_CACHE_TTL_S", "0")
    app = create_app(job_run.runtime, orchestrator=None, registry=job_run.registry)
    client = TestClient(app)
    return app.state.nullion_runtime_turn_guard, lambda: client.get("/api/status?full=1").raise_for_status()


def refresh_telegram(job_run, _monkeypatch):
    from nullion.telegram_app import _refresh_runtime_from_checkpoint

    return nullcontext, lambda: _refresh_runtime_from_checkpoint(job_run.runtime, force=True)


@pytest.mark.parametrize("surface", [refresh_web, refresh_telegram])
def test_action_is_on_record_before_it_runs_and_when_it_ends(job_run, monkeypatch, surface):
    # Only what is saved during the run counts here, as if Nullion stopped right after it.
    monkeypatch.setattr("nullion.runtime_checkpoints.schedule_runtime_checkpoint", lambda *_a, **_k: None)
    path, note, before = job_run.runtime.checkpoint_path, job_run.home / "notitie.txt", []
    guard, refresh = surface(job_run, monkeypatch)
    store = job_run.runtime.store

    def write(_invocation):
        before.append(saved_steps(path))
        another_process_saves(path)
        refresh()
        note.write_text("gedaan")

    job_run.add_tool("save_note", write)
    job_run.run([("save_note", {})], turn_guard=guard)
    assert note.read_text() == "gedaan"
    assert before == [[("started", "save_note")]]
    assert saved_steps(path) == [("started", "save_note"), ("completed", "save_note")]
    assert [step for step in saved_steps(path, "runtime_events", "event_type")] == saved_steps(path)
    assert job_run.runtime.store is store


def test_steps_that_run_side_by_side_are_all_on_record(job_run, monkeypatch):
    monkeypatch.setattr("nullion.runtime_checkpoints.schedule_runtime_checkpoint", lambda *_a, **_k: None)
    names = ["read_a", "read_b", "read_c"]
    for name in names:
        job_run.add_tool(name, lambda _invocation: time.sleep(.05), ToolSideEffectClass.READ)
    job_run.run([(name, {}) for name in names])
    assert sorted(saved_steps(job_run.runtime.checkpoint_path)) == sorted(
        (state, name) for name in names for state in ("started", "completed"))


def test_other_changes_of_the_task_are_saved_after_it(job_run):
    approval = create_approval_request("telegram:42", "use_tool", "opaque")
    job_run.add_tool("save_note", lambda _invocation: job_run.runtime.store.add_approval_request(approval))
    job_run.run([("save_note", {})])
    from nullion.runtime_checkpoints import wait_runtime_checkpoints

    assert wait_runtime_checkpoints(job_run.runtime)
    saved = bootstrap_persistent_runtime(job_run.runtime.checkpoint_path).store
    assert saved.get_approval_request(approval.approval_id) is not None


def test_busy_database_does_not_stop_the_task_and_loses_nothing(job_run):
    path = job_run.runtime.checkpoint_path

    def write(_invocation):
        with sqlite3.connect(path) as db:
            db.execute("BEGIN EXCLUSIVE")
            time.sleep(.3)

    job_run.add_tool("save_note", write)
    job_run.run([("save_note", {})])
    from nullion.runtime_checkpoints import wait_runtime_checkpoints

    assert wait_runtime_checkpoints(job_run.runtime)
    assert sorted(saved_steps(path)) == [("completed", "save_note"), ("started", "save_note")]


@pytest.mark.parametrize("fails", [False, True])
def test_change_that_is_undone_leaves_no_record(job_run, fails):
    from nullion.audit import make_audit_record
    from nullion.events import make_event
    from nullion.runtime_checkpoints import wait_runtime_checkpoints
    from nullion.runtime_persistence import commit_skill_mutation

    runtime, path = job_run.runtime, job_run.runtime.checkpoint_path

    def mutate(staged):
        staged.add_event(make_event("skill.created", "telegram:42", {"skill_id": "s"}))
        staged.add_audit_record(make_audit_record("skill.created", "telegram:42", {"skill_id": "s"}))
        if fails:
            raise ValueError("invalid skill")

    job_run.add_tool("save_skill", lambda _invocation: commit_skill_mutation(runtime.store, path, mutate))
    job_run.run([("save_skill", {})])
    assert wait_runtime_checkpoints(runtime)
    with sqlite3.connect(path) as db:
        for table in ("runtime_audit_records", "runtime_events"):
            count, = db.execute(f"SELECT COUNT(*) FROM {table} WHERE payload LIKE '%skill.created%'").fetchone()
            assert count == (0 if fails else 1), table
    assert sorted(saved_steps(path)) == [("completed", "save_skill"), ("started", "save_skill")]


def test_failed_save_keeps_the_result_of_the_step(job_run, monkeypatch):
    def broken(_runtime, *, audit_records=(), **_kwargs):
        if audit_records:
            raise ValueError("cannot be written")

    monkeypatch.setattr("nullion.cron_delivery.checkpoint_cron_delivery_records", broken)
    done = []
    job_run.add_tool("save_note", lambda _invocation: done.append(1))
    result = job_run.run([("save_note", {})])
    assert done == [1]
    assert [(row.tool_name, row.status) for row in result["tool_results"]] == [("save_note", "completed")]


def test_chat_steps_are_not_saved_one_by_one(job_run, monkeypatch):
    from nullion import cron_delivery
    from nullion.runtime import invoke_tool

    saves = []
    monkeypatch.setattr(cron_delivery, "checkpoint_cron_delivery_records", lambda *a, **k: saves.append(k))
    job_run.add_tool("save_note", lambda _invocation: None)
    invoke_tool(job_run.runtime.store, invocation_id="i", tool_name="save_note", principal_id="web:chat",
                arguments={}, registry=job_run.registry)
    assert saves == [] and saved_steps(job_run.runtime.checkpoint_path) == []


def test_next_occurrence_reads_its_sources_again_and_the_same_one_does_not_repeat(job_run):
    from nullion import crons
    from nullion.events import make_event
    from nullion.runtime_checkpoints import wait_runtime_checkpoints
    from tests.cron_scheduler_helpers import finish_scheduler

    reads = []
    job_run.add_tool("read_price", lambda _invocation: reads.append(len(reads)), ToolSideEffectClass.READ)
    job = crons.add_cron("Prijs", "0 8 * * *", "Lees de prijs", delivery_channel="telegram", delivery_target="42")

    def fire(due):
        job_run.runtime.store.add_event(make_event("cron.delivery.started", "cron_scheduler", {"cron_id": due.id}))
        return job_run.run([("read_price", {})])

    def tick(due_at):
        due = crons.get_cron(job.id)
        due.next_run = due_at.isoformat()
        crons.save_crons([due])
        scheduler = crons.CronScheduler(fire)
        scheduler._tick()
        finish_scheduler(scheduler)
        assert wait_runtime_checkpoints(job_run.runtime)
        return len(reads)

    first = datetime.now(UTC)
    assert tick(first) == 1
    assert tick(first) == 1
    assert tick(datetime.now(UTC)) == 2
