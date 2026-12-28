"""A busy terminal status write cannot undo or replay a scheduled upload."""

import json
import os
import sqlite3
import threading
import time
from datetime import UTC, datetime, timedelta

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, telegram_boundary

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("mode", ["scheduled", "manual", "newer_run"])
def test_verified_cron_upload_survives_contended_terminal_status(tmp_path, monkeypatch, mode):
    from nullion import crons
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow
    from nullion.cron_scheduler_state import leases, load_jobs
    from nullion.report_completion import bind_report_outcome
    from nullion.tools import ToolInvocation, ToolResult, create_core_tool_registry, register_cron_tools

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    deliveries, send = telegram_boundary(monkeypatch)
    root = artifact_root_for_principal("telegram:123")
    root.mkdir(parents=True, exist_ok=True)
    report = root / "results.csv"
    contents = b"value\n37\n"
    report.write_bytes(contents)
    expected_files = [str(report)]
    outputs = [ToolResult("producer", "terminal_exec", "completed", {
        "artifact_descriptors": [{"path": str(report), "role": "deliverable"}],
    })]
    record_delivery_manifest(outputs, expected_files, review_status="completed")
    job = crons.CronJob(
        "post-delivery-status", "結果", "0 6 * * *", "本日の結果を添付する。",
        delivery_channel="telegram", delivery_target="123",
        next_run=(datetime.now(UTC) - timedelta(minutes=1)).isoformat(),
    )
    crons.save_crons([job])
    ready, allow_status = threading.Event(), threading.Event()
    outcomes = []
    tool_receipts = []

    def send_before_lock(*args, **kwargs):
        acknowledged = send(*args, **kwargs)
        ready.set()
        assert allow_status.wait(5)
        return acknowledged

    def fire(current):
        producer = {
            "text": "結果を集計しました。", "artifacts": expected_files, "tool_results": outputs,
            "artifact_delivery_required": True, "artifact_delivery_satisfied": True,
            "response_fulfilled": True, "cron_report_request": current.task,
            "cron_report_content_receipt": bind_report_outcome(
                current.task, {"status": "complete", "content_status": "complete"}, expected_files),
        }
        result = run_cron_delivery_workflow(current, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
            effective_channel=lambda job: job.delivery_channel,
            delivery_target=lambda job, channel: job.delivery_target,
            run_agent_turn=lambda *args, **kwargs: producer,
            record_event=lambda *args, **kwargs: None,
            block_reason=cron_delivery_block_reason,
            save_web_delivery=lambda *args: pytest.fail("Expected Telegram upload"),
            send_platform_delivery=send_before_lock,
            health_store_path=runtime.checkpoint_path,
        ))
        outcomes.append(result)
        return result

    if mode == "manual":
        registry = create_core_tool_registry(workspace_root=tmp_path)
        register_cron_tools(registry, cron_runner=fire)

        def run():
            tool_receipts.append(registry.invoke(ToolInvocation("manual", "run_cron", "web:fixture", {"id": job.id})))

        thread = threading.Thread(target=run)
        thread.start()
    else:
        scheduler = crons.CronScheduler(fire, store_path=runtime.checkpoint_path)
        scheduler._tick()
        thread = scheduler._running[job.id][0]

    newer_stamp = (datetime.now(UTC) + timedelta(seconds=20)).isoformat()
    try:
        assert ready.wait(5), outcomes
        uploaded, = deliveries
        assert uploaded["bytes"] == contents and str(uploaded["chat_id"]) == "123"
        with sqlite3.connect(runtime.checkpoint_path) as blocker:
            blocker.execute("BEGIN IMMEDIATE")
            allow_status.set()
            thread.join(timeout=2)
            assert not thread.is_alive(), "Confirmed delivery waited for blocked bookkeeping"
            outcome, = outcomes
            assert outcome["cron_delivery_status"] == "sent", outcome
            if mode == "newer_run":
                raw, = blocker.execute("SELECT payload FROM reminders_crons WHERE item_key = ?", (job.id,)).fetchone()
                edited = {**json.loads(raw), "last_run": newer_stamp, "last_result": "newer result"}
                blocker.execute("UPDATE reminders_crons SET payload = ? WHERE item_key = ?", (json.dumps(edited), job.id))
        if mode == "manual":
            receipt, = tool_receipts
            assert receipt.status == "completed" and receipt.output["cron_delivery_status"] == "sent"
        expected_status = "newer result" if mode == "newer_run" else "ok"
        deadline = time.monotonic() + 5
        while True:
            stored, = load_jobs(runtime.checkpoint_path)
            with sqlite3.connect(runtime.checkpoint_path) as inspection:
                health = inspection.execute("SELECT status FROM cron_tracker_runs").fetchall()
            # The run's own record is written separately, right after the job's lease ends.
            if (stored.last_result == expected_status and job.id not in leases(runtime.checkpoint_path)
                    and health == [("succeeded",)]):
                break
            assert time.monotonic() < deadline, (stored, health)
            time.sleep(.03)
        assert len(deliveries) == 1
        if mode == "newer_run":
            assert stored.last_run == newer_stamp
    finally:
        allow_status.set()
        thread.join(timeout=5)


def test_a_finished_answer_is_sent_after_a_slow_write_by_another_job(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow

    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.CronJob("busy-disk", "Noticias", "0 6 * * *", "Resume las noticias.",
                        delivery_channel="telegram", delivery_target="123",
                        next_run=(datetime.now(UTC) - timedelta(minutes=1)).isoformat())
    crons.save_crons([job])
    timers = []

    def answer(*args, **kwargs):
        # Another job's write takes longer than one attempt to read the claim.
        writer = sqlite3.connect(runtime.checkpoint_path, isolation_level=None, check_same_thread=False)
        writer.execute("BEGIN EXCLUSIVE")
        timers.append(threading.Timer(2.5, writer.close))
        timers[0].start()
        return {"text": "Dos noticias nuevas.", "artifacts": [], "tool_results": [], "response_fulfilled": True}

    def fire(current):
        return run_cron_delivery_workflow(current, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
            effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
            run_agent_turn=answer, record_event=lambda *args, **kwargs: None, block_reason=cron_delivery_block_reason,
            save_web_delivery=lambda *args: pytest.fail("Expected Telegram"), send_platform_delivery=send,
            health_store_path=runtime.checkpoint_path))

    scheduler = crons.CronScheduler(fire, store_path=runtime.checkpoint_path)
    scheduler._tick()
    thread = scheduler._running[job.id][0]
    thread.join(timeout=30)
    timers[0].join()
    assert not thread.is_alive()
    assert ["Dos noticias nuevas." in str(sent) for sent in deliveries] == [True]
    deadline = time.monotonic() + 10
    while True:
        with sqlite3.connect(runtime.checkpoint_path) as inspection:
            health = inspection.execute("SELECT status FROM cron_tracker_runs").fetchall()
        if health == [("succeeded",)]:
            break
        assert time.monotonic() < deadline, health
        time.sleep(.05)
