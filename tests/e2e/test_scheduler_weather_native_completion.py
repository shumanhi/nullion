"""Verify scheduler writes and current weather through the Web chat boundary."""
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_invalid_cron_create_and_update_do_not_change_persisted_schedule(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", runtime.checkpoint_path)
    invalid = "0 12 * * * America/New_York"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=None), ToolRegistry())) as client:
        job = crons.add_cron("予定", "0 12 * * *", "確認")
        rejected = client.patch(f"/api/crons/{job.id}", json={"schedule": invalid})
        assert rejected.status_code == 400 and "schedule_timezone" in rejected.json()["error"]
        assert client.post("/api/crons", json={"name": "誤り", "schedule": invalid, "task": "確認",
                                               "enabled": False}).status_code == 400
        assert client.patch(f"/api/crons/{job.id}", json={"schedule": "0 0 30 2 *"}).status_code == 400
        saved = crons.get_cron(job.id, refresh_next_runs=False)
        assert (saved.schedule, saved.enabled, saved.next_run) == (job.schedule, True, job.next_run)
        assert len(crons.load_crons()) == 1
        job.schedule = invalid
        job.enabled = False
        job.next_run = None
        crons.save_crons([job])
        assert client.patch(f"/api/crons/{job.id}", json={"enabled": True}).status_code == 400
        assert client.patch(f"/api/crons/{job.id}", json={"name": "変更"}).status_code == 200
        repaired = client.patch(f"/api/crons/{job.id}", json={
            "schedule": "0 12 * * *", "schedule_timezone": "America/New_York", "enabled": True,
        })
        assert repaired.status_code == 200 and repaired.json()["job"]["next_run"]
