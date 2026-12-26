"""Verify scheduler writes and current weather through the Web chat boundary."""
import os
import statistics
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize(("tool_name", "expected_mismatch"), [
    ("create_cron", False), ("update_cron", False), ("weather_forecast", False), ("update_cron", True),
])
def test_verified_native_result_delivers_without_a_model_followup(tmp_path, monkeypatch, tool_name, expected_mismatch):
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_cron_tools, register_weather_forecast_tool
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", runtime.checkpoint_path)
    registry = ToolRegistry()
    register_cron_tools(registry)

    def forecast(url, timeout):
        if "/search?" in url:
            return {"results": [{"name": "Harbor City", "latitude": 41, "longitude": -90,
                                  "timezone": "America/Chicago"}]}
        return {"timezone": "America/Chicago", "current": {
            "time": "2026-12-05T18:00", "temperature_2m": 40, "weather_code": 3,
        }}

    register_weather_forecast_tool(registry, json_get=forecast)
    weather = tool_name == "weather_forecast"
    job = crons.add_cron("予定", "0 12 * * *", "確認", enabled=expected_mismatch)
    args = {
        "update_cron": {"id": job.id, "schedule": "15 12 * * *", "schedule_timezone": "America/New_York",
                        "enabled": False, "task": "更新された非公開の予定内容"},
        "create_cron": {"name": "記録", "schedule": "15 12 * * *", "schedule_timezone": "Asia/Tokyo",
                        "task": "確認", "enabled": False},
        "weather_forecast": {"location_text": "Harbor City", "show_current_summary": True},
    }[tool_name]

    class Model:
        calls = 0

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("{}")
            self.calls += 1
            if self.calls == 1:
                if weather and index == 2:
                    return call(tool_name, dict(args))
                scope = {"tool_names": [tool_name], "required_tool_names": [tool_name],
                         "capabilities": ["weather" if weather else "scheduler_mutate"]}
                if weather:
                    if index == 0:
                        scope["direct_read_complete_request"] = True
                else:
                    expected = {key: value for key, value in args.items() if key != "id"}
                    cron_write = {"fields": expected}
                    if tool_name == "update_cron":
                        cron_write["id"] = job.id
                    scope.update(scheduler_action="mutate", required_outcomes=[
                        {"id": "saved", "kind": "action", "description": "指定した設定を保存し、無効のままにする",
                         "cron_write": cron_write},
                    ])
                return call("request_tool_scope", scope)
            if self.calls == 2:
                return call(tool_name, {key: value for key, value in args.items()
                                        if not (expected_mismatch and key == "enabled")})
            if expected_mismatch:
                assert crons.get_cron(job.id).enabled
                return text("予定は引き続き有効です。")
            time.sleep(1.5)
            return text("Unexpected model follow-up")

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        times = []
        for index in range(1 if expected_mismatch else 4 if tool_name == "create_cron" else 3):
            model.calls = 0
            conversation = f"web:native-{tool_name}-{index % 3}"
            prompt = {"update_cron": "予定を12時15分に変更。無効のままにして。",
                      "create_cron": "日本時間12時15分の記録を作成。無効にして。",
                      "weather_forecast": "Current conditions in Harbor City, please."}[tool_name]
            started = time.monotonic()
            response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
            times.append(time.monotonic() - started)
            assert response.status_code == 200, response.text
            if expected_mismatch:
                assert model.calls >= 3 and crons.get_cron(job.id).enabled, response.text
                turn = next(e for e in runtime.store.list_conversation_events(conversation)
                            if e.get("event_type") == "conversation.chat_turn")
                assert turn["response_fulfilled"] is False, turn
                return
            assert model.calls == (1 if weather and index == 2 else 2), response.text
            reply = response.json()["text"]
            if tool_name == "create_cron" and index == 3:
                assert "matched" in reply.lower() or "updated" in reply.lower()
            if tool_name == "update_cron":
                assert crons.get_cron(job.id).task == args["task"]
                assert args["task"] not in reply
            assert {"update_cron": "予定", "create_cron": "記録", "weather_forecast": "40°F"}[tool_name] in reply
            events = runtime.store.list_conversation_events(conversation)
            turn = next(e for e in reversed(list(events)) if e.get("event_type") == "conversation.chat_turn")
            assert turn["response_fulfilled"] is True
            assert sum(r["tool_name"] == tool_name and r["status"] == "completed"
                       for r in turn["tool_results"]) == 1
        assert statistics.mean(times) < 1.5, times
    if tool_name == "update_cron":
        saved = crons.get_cron(job.id)
        assert saved.schedule == args["schedule"] and saved.schedule_timezone == args["schedule_timezone"]
        assert not saved.enabled
    if tool_name == "create_cron":
        created = [row for row in crons.load_crons() if row.name == args["name"]]
        assert len(created) == 3 and len({row.delivery_target for row in created}) == 3
        assert all(row.schedule_timezone == "Asia/Tokyo" and not row.enabled for row in created)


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
