"""The claim check right before a scheduled answer is sent."""
import sqlite3
import threading
from functools import partial
from types import SimpleNamespace

import pytest

from nullion import cron_delivery, cron_scheduler_state as scheduler, crons


@pytest.mark.parametrize("change", ["none", "busy", "stopped while busy", "taken", "job changed"])
def test_an_answer_is_sent_once_or_not_at_all(tmp_path, monkeypatch, change):
    from nullion.delivery_acknowledgement import check_delivery_boundary

    path = tmp_path / "runtime.db"
    with scheduler.connection(path):
        pass
    job = SimpleNamespace(id="J", name="資料", task="毎朝の資料", workspace_id="w", creator_user_id=None, enabled=True,
                          delivery_channel="telegram", delivery_target="1", last_run=None, schedule="0 9 * * *",
                          artifact_delivery_options={})
    sent, events, target, stopped = [], [], ["1"], threading.Event()
    writers, tries = [], []

    def before_sending():
        if change in {"busy", "stopped while busy"}:
            writer = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
            writer.execute("BEGIN EXCLUSIVE")
            writers.append(threading.Timer(2.5, writer.close))
            writers[0].start()
        if change == "stopped while busy":
            threading.Timer(.5, stopped.set).start()
        if change == "taken":
            with scheduler.connection(path) as conn:
                conn.execute("UPDATE cron_execution_leases SET token='other'")
        if change == "job changed":
            target[0] = "2"

    def send(_job, _channel, _target, text, **kwargs):
        tries.append(text)
        if len(tries) == 1:
            before_sending()
        check_delivery_boundary()
        sent.append(text)
        return True

    monkeypatch.setattr(cron_delivery, "_cron_run_was_cancelled", lambda state: stopped.is_set())
    result = cron_delivery.run_cron_delivery_workflow(job, label="Scheduled task", callbacks=cron_delivery.CronRunDeliveryCallbacks(
        effective_channel=lambda job: "telegram", delivery_target=lambda job, channel: target[0],
        run_agent_turn=lambda *args, **kwargs: {"text": "3 noticias.", "response_fulfilled": True, "tool_results": [], "artifacts": []},
        record_event=lambda event, *args, **kwargs: events.append(event), block_reason=lambda *args: None,
        save_web_delivery=lambda *args: True, send_platform_delivery=send, health_store_path=path,
        load_current_job=lambda job_id: job))
    for writer in writers:
        writer.join()

    if change in {"none", "busy"}:
        assert len(sent) == 1 and sent[0].endswith("3 noticias.")
        assert result["cron_delivery_status"] == "sent" and result["response_fulfilled"] and not result.get("reason")
        assert "cron.delivery.interrupted" not in events and events.count("cron.delivery.sent") == 1
        return
    assert not sent
    ending = {"taken": "cron.delivery.interrupted", "stopped while busy": "cron.delivery.cancelled",
              "job changed": "cron.delivery.failed"}[change]
    assert events.count(ending) == 1 and len(tries) == 1, events


@pytest.mark.parametrize("busy_seconds", [1, 2.5])
def test_a_write_between_the_claim_and_the_job_does_not_lose_the_answer(tmp_path, monkeypatch, busy_seconds):
    path = tmp_path / "runtime.db"
    monkeypatch.setattr(crons, "_runtime_db_path", lambda: path)
    job = crons.CronJob("J", "資料", "0 9 * * *", "毎朝", delivery_channel="telegram", delivery_target="1")
    with scheduler.connection(path):
        pass
    crons.save_crons([job])
    sent, events, answered, writers = [], [], [], []
    owns_claim = scheduler._Lease.owns_claim

    def answer(*args, **kwargs):
        answered.append(True)
        return {"text": "3 noticias.", "response_fulfilled": True, "tool_results": [], "artifacts": []}

    def claim_then_write(lease):
        owned = owns_claim(lease)
        if answered and not writers:
            writer = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
            writer.execute("BEGIN EXCLUSIVE")
            writers.append(threading.Timer(busy_seconds, writer.close))
            writers[0].start()
        return owned

    monkeypatch.setattr(scheduler._Lease, "owns_claim", claim_then_write)
    result = cron_delivery.run_cron_delivery_workflow(job, label="Scheduled task", callbacks=cron_delivery.CronRunDeliveryCallbacks(
        effective_channel=lambda job: "telegram", delivery_target=lambda job, channel: "1", run_agent_turn=answer,
        record_event=lambda event, *args, **kwargs: events.append(event), block_reason=lambda *args: None,
        save_web_delivery=lambda *args: True, send_platform_delivery=lambda job, channel, target, text, **kwargs: sent.append(text) or True,
        health_store_path=path, load_current_job=partial(scheduler.load_job, path)))
    writers[0].join()
    assert len(sent) == 1 and result["cron_delivery_status"] == "sent" and not result.get("reason")
    assert events.count("cron.delivery.sent") == 1
