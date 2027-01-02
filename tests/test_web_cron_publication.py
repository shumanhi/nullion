"""A scheduled result that stands in the web chat counts, also while its records wait for a busy database."""

import sqlite3

import pytest


@pytest.mark.parametrize("the_file_changed", [False, True])
def test_a_shown_result_is_no_waiting_result_and_is_shown_once(tmp_path, monkeypatch, the_file_changed):
    from nullion import chat_store, crons
    from nullion.cron_delivery import _manual_cron_terminal_card, _result_arrived
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.web_cron_publication import SHOWN, WebCronPublication

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(chat_store, "_store", None)
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    shown, completed, chat = [], [], "web:operator"
    publication = WebCronPublication(runtime, None, lambda *args, **facts: shown.append(args), lambda *args, **facts: [])
    monkeypatch.setattr(publication, "_verified_artifacts", lambda payload: None if the_file_changed else [])
    complete = publication._complete

    def busy_at_first(*args, **facts):
        completed.append(args)
        if len(completed) == 1:
            raise sqlite3.OperationalError("database is locked")
        return complete(*args, **facts)

    monkeypatch.setattr(publication, "_complete", busy_at_first)
    job = crons.CronJob(id="job-1", name="灯台", schedule="0 9 * * *", task="調べる", workspace_id="workspace_admin",
                        delivery_channel="web", delivery_target=chat)
    result = {"cron_delivery_status": "saved", "cron_pending_file_updates": []}
    status = publication.prepare(job, chat, chat, "結果", "結果", [], result, run_id="run-1", run_label="Manual")

    assert status == ("failed_published" if the_file_changed else "saved")
    assert result["cron_web_publication_pending"] == SHOWN, "The run leaves its records to the publication"
    assert publication.outbox.get("run-1")["status"] == "pending"
    if the_file_changed:
        result.update(cron_delivery_status="failed", cron_delivery_failed=True)
    assert _result_arrived(result, None) is not the_file_changed
    assert "Waiting" not in _manual_cron_terminal_card(job, label="Manual", result=result).render_text()

    publication._retry("run-1")
    record = publication.outbox.get("run-1")
    publication.outbox.put("run-1", {**record, "retry_at": 0})
    publication.recover_due()
    assert publication.outbox.get("run-1")["status"] == ("failed_terminal" if the_file_changed else "published")
    assert len(completed) == 2 and len(shown) == 1
    assert len(chat_store.get_chat_store().load_messages(chat)) == 1


def test_a_result_that_could_not_be_saved_still_waits(tmp_path, monkeypatch):
    from nullion.cron_delivery import _manual_cron_terminal_card, _result_arrived
    from nullion.crons import CronJob

    result = {"cron_delivery_status": "deferred", "cron_web_publication_pending": True}
    assert not _result_arrived(result, None)
    job = CronJob(id="job-1", name="灯台", schedule="0 9 * * *", task="調べる")
    assert "Waiting" in _manual_cron_terminal_card(job, label="Manual", result=result).render_text()
