"""Exercise scheduled Web publication with real history and artifact download routes."""

import json
import os
import sqlite3
import time
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E only")


def test_verified_report_publication_requires_all_attachments(tmp_path, monkeypatch):
    from nullion.crons import CronJob
    from nullion.report_completion import bind_report_outcome
    from nullion.web_cron_publication import WebCronPublication

    runtime = setup_runtime(tmp_path, monkeypatch)
    report, appendix = tmp_path / "report.html", tmp_path / "appendix.csv"
    report.write_text("<h1>Rapporto</h1>")
    appendix.write_text("value\n37\n")
    job = CronJob(id="complete-report", name="Rapporto", task="Consegna due documenti.", schedule="* * * * *")
    result = {
        "execution_outcome": {"completion_verified": True},
        "cron_report_content_receipt": bind_report_outcome(job.task, {"status": "complete"},
                                                           [str(report), str(appendix)]),
    }
    publication = WebCronPublication(runtime, None, lambda *args: pytest.fail("Incomplete publish"), lambda *args: [])

    status = publication.prepare(job, "web:operator", "web:operator", "Rapporto", "Rapporto",
                                 [{"path": str(report)}], result, run_id="missing-attachment", run_label="Scheduled")

    assert status == "failed"
    assert publication.outbox.get("missing-attachment") is None


@pytest.mark.parametrize("mode", ["unchanged", "changed", "routed_elsewhere", "committed_before_restart", "json", "lookup_fails"])
def test_locked_web_history_recovers_the_original_scheduled_report_after_restart(tmp_path, monkeypatch, mode):
    from anyio import fail_after
    from cron_scheduler_helpers import finish_scheduler
    from nullion import chat_store, config, crons, web_app, web_cron_publication
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.config import NullionSettings
    from nullion.cron_delivery import _responsive_html_with_delivery_guard
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id="verified-file", principal_id=GLOBAL_PERMISSION_PRINCIPAL, kind=BoundaryKind.FILESYSTEM_ACCESS,
        mode=PolicyMode.ALLOW, selector="*", created_by="fixture", created_at=datetime.now(UTC),
    ))
    conversation = "web:operator"
    suffix = ".json" if mode == "json" else ".html"
    report = artifact_root_for_principal(conversation) / ("verified" + suffix)
    html = _responsive_html_with_delivery_guard("<!doctype html><html><body><h1>Valore 37</h1></body></html>")
    if mode == "json":
        html = '{"valore":37}'
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    writes = []
    save = _build_file_write_handler(allowed_roots=(tmp_path,))

    def tracked_file_write(invocation):
        writes.append(invocation.invocation_id)
        return save(invocation)

    registry.register(ToolSpec("file_write", "Salva", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, capability_tags=("local_files",), produced_artifact_extensions=(suffix,),
        input_schema={"type": "object"}), tracked_file_write)

    class Provider:
        calls = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            self.calls += 1
            if self.calls == 1:
                return tool_response("request_tool_scope", {
                    "capabilities": ["local_files"], "tool_names": ["file_write"],
                    "required_tool_names": ["file_write"], "artifact_extensions": [suffix],
                    "required_outcomes": [{"id": "file", "kind": "artifact", "description": f"{suffix[1:].upper()} report"}],
                })
            if self.calls == 2:
                return tool_response("code_mode", {"tool_names": ["file_write"],
                    "code": f"call_tool('file_write', {{'path': {str(report)!r}, 'content': {html!r}}})"})
            if self.calls == 3:
                reply = tool_response("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                    "id": "file", "status": "verified",
                    "evidence": [{"invocation_id": writes[0], "json_pointer": "/artifact_path", "value": str(report)}],
                }]})
                reply["content"][0]["id"] = "verify-the-report"
                return reply
            return text_response("Il valore verificato è 37.")

    settings = NullionSettings(doctor_enabled=False)
    monkeypatch.setattr(config, "load_settings", lambda *args, **kwargs: settings)
    monkeypatch.setattr(web_app, "load_settings", lambda *args, **kwargs: settings)
    schedulers = []
    monkeypatch.setattr(crons.CronScheduler, "start", lambda scheduler: schedulers.append(scheduler))
    provider = Provider()

    def app_for(runtime):
        return web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=registry)

    def rows(client):
        response = client.get(f"/api/chat/history/{conversation}?sync_runtime=1")
        assert response.status_code == 200, response.text
        return response.json()["messages"]

    post_publication_locks = []
    if mode == "committed_before_restart":
        save_publication = chat_store.ChatStore.save_background_publication

        def publish_then_hold_runtime_lock(self, *args, **kwargs):
            receipt, inserted = save_publication(self, *args, **kwargs)
            if inserted:
                runtime_lock = sqlite3.connect(runtime.checkpoint_path, check_same_thread=False)
                runtime_lock.execute("BEGIN IMMEDIATE")
                post_publication_locks.append(runtime_lock)
            return receipt, inserted

        monkeypatch.setattr(chat_store.ChatStore, "save_background_publication", publish_then_hold_runtime_lock)

    first_app = app_for(runtime)
    history_store = chat_store.get_chat_store()
    history_store.save_message(conversation, "user", "Prima")
    with sqlite3.connect(history_store._path) as blocker:
        with TestClient(first_app) as client:
            response = client.post("/api/crons", json={
                "name": "Verifica giornaliera", "schedule": "0 6 * * *", "task": f"Allega il rapporto {suffix[1:].upper()}.",
                "enabled": True, "delivery_channel": "web", "delivery_target": conversation,
                "artifact_delivery_options": {"requires_attachment_delivery": True, "required_artifact_extensions": [suffix]},
            })
            assert response.status_code == 200, response.text
            job_id = response.json()["job"]["id"]
            job = crons.get_cron(job_id)
            job.next_run = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
            crons.save_crons([job])
            if mode != "committed_before_restart":
                blocker.execute("BEGIN IMMEDIATE")
            schedulers[-1]._tick()
            finish_scheduler(schedulers[-1])
            assert report.read_bytes() == html.encode()
            assert len(writes) == 1
            # Only the scheduler lease is recorded until publication is acknowledged.
            assert crons.get_cron(job_id).last_result == "running"
            if mode != "committed_before_restart":
                assert not any(e.event_type in {"cron.delivery.saved", "cron.delivery.failed"}
                               and e.payload.get("cron_id") == job_id for e in runtime.store.list_events())
            history_count = int(mode == "committed_before_restart")
            assert blocker.execute("SELECT COUNT(*) FROM messages WHERE role='bot'").fetchone() == (history_count,)
            sidecar = runtime.checkpoint_path.with_name("runtime.web-cron-publication.db")
            with sqlite3.connect(sidecar) as conn:
                pending, = conn.execute("SELECT payload FROM delivery_outbox").fetchone()
            assert json.loads(pending)["status"] == "pending"
            assert "Valore" not in pending

        for post_publication_lock in post_publication_locks:
            post_publication_lock.rollback()
            post_publication_lock.close()
        if mode == "changed":
            modified = html.replace("37", "99")
            report.write_text(modified)
        if mode == "routed_elsewhere":
            job = crons.get_cron(job_id)
            job.delivery_target = "web:other"
            crons.save_crons([job])
        calls_before_recovery = provider.calls
        # Re-create all process-local publication state from persistent stores.
        monkeypatch.setattr(chat_store, "_store", None)
        web_app._WEB_ARTIFACTS.clear()
        restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
        if mode == "lookup_fails":
            # The report is out, but the saved records can't be read twice. It is settled later, and not sent again.
            failures, lookup = ["locked", "malformed"], web_cron_publication.is_saved

            def is_saved(*args, **kwargs):
                if failures:
                    raise sqlite3.DatabaseError(f"database is {failures.pop()}")
                return lookup(*args, **kwargs)

            monkeypatch.setattr(web_cron_publication, "is_saved", is_saved)
        with TestClient(app_for(restarted)) as client, client.websocket_connect("/ws/chat") as wire:
            blocker.rollback()
            chat_store.get_chat_store().save_message(conversation, "user", "Dopo")
            deadline = time.monotonic() + 8
            while True:
                with sqlite3.connect(sidecar) as conn:
                    terminal, = conn.execute("SELECT payload FROM delivery_outbox").fetchone()
                if json.loads(terminal)["status"] != "pending":
                    break
                assert time.monotonic() < deadline
                time.sleep(.04)
            assert provider.calls == calls_before_recovery and len(writes) == 1
            visible = rows(client)
            assert [m["text"] for m in visible if m["role"] == "user"] == ["Prima", "Dopo"]
            published = [m for m in visible if m["role"] == "bot"]
            if mode in {"unchanged", "committed_before_restart", "json", "lookup_fails"}:
                message, = published
                attachment, = message["artifacts"]
                assert attachment["name"] == report.name
                assert client.get(attachment["url"]).content == html.encode()
                assert crons.get_cron(job_id).last_result in {"ok", "partial_success"}
                assert rows(client) == visible
                if mode == "unchanged":
                    async def next_frame():
                        with fail_after(2):
                            return await wire._send_rx.receive()

                    event = json.loads(wire.portal.call(next_frame)["text"])
                    assert event["type"] == "background_message" and event["conversation_id"] == conversation
                    assert event["web_publication_id"] == message["metadata"]["web_publication_id"]
                    assert event["artifacts"] == message["artifacts"]
                    original = html.encode()
                    changed = html.replace("37", "41").encode()
                    original_stat = report.stat()
                    os.utime(report, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns + 2_000_000_000))
                    web_app._WEB_ARTIFACTS.clear()
                    assert rows(client)[-1]["artifacts"] == [attachment]
                    assert client.get(attachment["url"]).content == original

                    saved_path = tmp_path / "downloaded.html"
                    temporary_copies = []
                    make_snapshot = web_cron_publication.snapshot_verified_file

                    def replace_after_verification(path, digest):
                        snapshot = make_snapshot(path, digest)
                        assert snapshot is not None and snapshot.is_file()
                        temporary_copies.append(snapshot)
                        report.write_bytes(changed)
                        return snapshot

                    with monkeypatch.context() as boundary:
                        boundary.setattr(web_cron_publication, "snapshot_verified_file", replace_after_verification)
                        boundary.setattr(web_app, "_unique_download_path", lambda _: saved_path)

                        value_start = original.index(b"Valore 37") + len(b"Valore ")
                        response = client.get(attachment["url"], headers={"Range": f"bytes={value_start}-{value_start + 1}"})
                        assert response.status_code == 206 and response.content == b"37"
                        assert report.read_bytes() == changed and not temporary_copies[-1].exists()
                        report.write_bytes(original)

                        response = client.get(attachment["preview_url"])
                        assert response.status_code == 200 and response.content == original
                        assert report.read_bytes() == changed and not temporary_copies[-1].exists()
                        report.write_bytes(original)

                        response = client.post(attachment["url"] + "/save")
                        assert response.status_code == 200 and saved_path.read_bytes() == original
                        assert report.read_bytes() == changed and not temporary_copies[-1].exists()
                        report.write_bytes(original)

                        response = client.get(attachment["url"], headers={"Range": "bytes=50000-"})
                        assert response.status_code == 416 and not temporary_copies[-1].exists()

                    os.utime(report, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
                    assert client.get(attachment["url"]).status_code == 404
            elif mode == "changed":
                message, = published
                assert "report file changed" in message["text"] and message["is_error"]
                assert not message.get("artifacts")
                job = crons.get_cron(job_id)
                assert job.last_result.startswith("error:")
                from nullion.tracker_status import tracker_statuses
                facts = tracker_statuses(runtime.checkpoint_path, [job])[job_id]
                assert facts["last_delivery_succeeded"] is True
                assert facts["consecutive_failures"] == 0
            else:
                assert not published
                assert not client.get("/api/chat/history/web:other").json()["messages"]
            with sqlite3.connect(sidecar) as conn:
                terminal, = conn.execute("SELECT payload FROM delivery_outbox").fetchone()
            assert json.loads(terminal)["status"] == (
                "published" if mode in {"unchanged", "committed_before_restart", "json", "lookup_fails"} else "failed_terminal"
            )
            if mode == "committed_before_restart":
                assert len(post_publication_locks) == 1
                with sqlite3.connect(runtime.checkpoint_path) as conn:
                    saved_receipts = conn.execute(
                        "SELECT COUNT(*) FROM runtime_events WHERE collection='events'"
                        " AND json_extract(payload,'$.event_type')='cron.delivery.saved'"
                        " AND json_extract(payload,'$.payload.cron_id')=?",
                        (job_id,),
                    ).fetchone()
                assert saved_receipts == (1,)


@pytest.mark.parametrize("extension", [".json", ".csv"])
def test_delegated_report_keeps_the_selected_download_version_in_history(tmp_path, monkeypatch, extension):
    """Exercise the real outbox, Web delivery, SQLite history and both downloaded file versions."""
    import asyncio
    from nullion import config, crons, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifact_lifecycle import publication_file_digests
    from nullion.artifacts import artifact_root_for_principal
    from nullion.config import NullionSettings
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_queue import TaskRegistry
    from nullion.tools import ToolRegistry

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    settings = NullionSettings(doctor_enabled=False)
    monkeypatch.setattr(config, "load_settings", lambda *args, **kwargs: settings)
    monkeypatch.setattr(web_app, "load_settings", lambda *args, **kwargs: settings)
    monkeypatch.setattr(crons.CronScheduler, "start", lambda scheduler: None)
    conversation = "web:operator"
    report = artifact_root_for_principal(conversation) / ("承認" + extension)
    report.parent.mkdir(exist_ok=True, parents=True)
    data = b'{"value":37}' if extension == ".json" else b'value\n37\n'
    report.write_bytes(data)
    original = report.stat()
    agent = AgentOrchestrator(model_client=object())
    app = web_app.create_app(runtime, orchestrator=agent, registry=ToolRegistry())

    def history(client):
        response = client.get(f"/api/chat/history/{conversation}?sync_runtime=1")
        assert response.status_code == 200, response.text
        return [p for row in response.json()["messages"] for p in row.get("artifacts") or []]

    with TestClient(app) as client:
        service = ResultAggregator(deliver_fn=agent._deliver_fn, task_registry=TaskRegistry(),
                                   outbox_path=tmp_path / "deliveries.db")
        files = publication_file_digests([str(report)], ())
        service._outbox.enqueue("prepared", {"conversation_id": conversation, "summary": "日報",
            "artifact_digests": files, "artifacts": list(files), "delivered_artifacts": [],
            "text_delivered": False, "work_complete": True, "status": "pending", "attempts": 0, "retry_at": 0})
        asyncio.run(service.retry_pending_deliveries())
        asyncio.run(service.retry_pending_deliveries())
        payload, = history(client)
        url = payload["url"]
        assert url.startswith("/api/artifacts/verified-")
        assert client.get(url).content == data
        web_app._WEB_ARTIFACTS.clear()
        os.utime(report, ns=(original.st_atime_ns, original.st_mtime_ns + 2_000_000_000))
        assert history(client)[0]["url"] == url
        assert client.get(url).content == data
        report.write_bytes(data.replace(b"37", b"41"))
        os.utime(report, ns=(original.st_atime_ns, original.st_mtime_ns))
        changed, = history(client)
        assert changed.get("missing") and "url" not in changed and "preview_url" not in changed
        assert client.get(url).status_code in {404, 409, 410}
