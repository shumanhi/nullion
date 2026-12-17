"""Exercise the reply footer through the real Web API and durable settings."""

import os
import re

import pytest


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("partial_cache", [False, True])
def test_performance_setting_and_usage_are_scoped_to_one_web_conversation(tmp_path, monkeypatch, partial_cache):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.turn_performance import measure_model_usage
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    registry = ToolRegistry()
    runtime.active_tool_registry = registry

    class Provider:
        calls = 0

        @measure_model_usage
        def auxiliary_call(self):
            return {"usage": {"input_tokens": 4, "output_tokens": 2}}

        @measure_model_usage
        def create(self, **kwargs):
            self.calls += 1
            if partial_cache:
                self.auxiliary_call()
            reply = workflow_provider_reply(kwargs, completion=True) or text("Réponse vérifiée.")
            return {**reply, "usage": {"input_tokens": 30, "output_tokens": 12,
                                     "cached_input_tokens": 0 if partial_cache else 10}}

    provider = Provider()
    app = create_app(runtime, AgentOrchestrator(model_client=provider), registry)
    conversation = "web:test-turn-performance"
    with TestClient(app) as client:
        def submit(message, conversation_id=conversation):
            reply = client.post("/api/chat", json={"text": message, "conversation_id": conversation_id})
            assert reply.status_code == 200, reply.text
            return reply.json()["text"]

        assert "Performance stats are on." in submit("/performance on")
        assert provider.calls == 0
        assert runtime.store.get_conversation_session_setting(conversation, "performance_display_enabled") is True
        measured = submit("Réponds en une phrase.")
        calls = provider.calls
        assert "Réponse vérifiée." in measured and calls > 0
        assert measured.splitlines()[-1].startswith("_Performance ·") and measured.endswith("_")
        assert re.search(r"Performance · \d+\.\d+s · Total tokens", measured)
        expected = ("Cached prompts 0 (0 cached input tokens) reported, some calls unreported" if partial_cache
                    else f"Cached prompts {calls:,} ({10 * calls:,} cached input tokens)")
        total = (48 if partial_cache else 42) * calls
        assert f"Total tokens {total:,} · {expected}" in measured
        assert "Performance ·" not in submit("Réponds en une phrase.", "web:test-performance-other")
        assert "Performance stats are off." in submit("/performance off")
        assert runtime.store.get_conversation_session_setting(conversation, "performance_display_enabled") is False
        assert "Performance ·" not in submit("Donne une autre réponse.")


@pytest.mark.parametrize("enabled, fails", [(False, False), (True, False), (True, True)])
def test_scheduled_telegram_delivery_uses_the_target_chats_performance_setting(tmp_path, monkeypatch, enabled, fails):
    import asyncio

    from nullion.chat_operator import handle_performance_command, performance_display_enabled_for_chat
    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow
    from nullion.crons import CronJob
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    from nullion.turn_performance import measure_model_usage
    from tests.e2e.test_delivery_acknowledgement_boundary import TOKEN, TelegramWire, install_wire, prepared

    runtime, _ = prepared(tmp_path, monkeypatch)
    wire = TelegramWire()
    install_wire(monkeypatch, wire)
    handle_performance_command(runtime, ["on" if enabled else "off"], chat_id="telegram:77")
    job = CronJob(id="scheduled-perf", name="Rapport", task="Vérifie le résultat.", schedule="* * * * *",
                  delivery_channel="telegram", delivery_target="77")

    @measure_model_usage
    def provider():
        return {"usage": {"input_tokens": 25, "output_tokens": 8, "cached_input_tokens": 12}}

    def run_agent(job, conversation_id):
        provider()
        if fails:
            raise TimeoutError("fixture timed out before completion")
        return {"text": "Résultat vérifié.", "response_fulfilled": True}

    result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel,
        delivery_target=lambda job, _channel: job.delivery_target,
        run_agent_turn=run_agent,
        record_event=lambda *args, **kwargs: None,
        block_reason=lambda *args: None,
        save_web_delivery=lambda *args: False,
        send_platform_delivery=lambda job, channel, target, message: asyncio.run(
            _send_operator_telegram_delivery(TOKEN, target, message, principal_id=f"{channel}:{target}")),
        performance_enabled=lambda chat_id: performance_display_enabled_for_chat(runtime, chat_id=chat_id)))

    assert result["cron_delivery_status"] == ("failed" if fails else "sent")
    reply, = wire.texts
    assert ("Résultat vérifié." in reply) is (not fails)
    assert ("Total tokens 33 · Cached prompts 1 (12 cached input tokens)" in reply) is enabled


@pytest.mark.asyncio
async def test_delegated_completion_persists_only_its_own_performance_footer(tmp_path):
    from nullion.mini_agent_runner import ProgressUpdate
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_queue import TaskGroup, TaskPriority, TaskRecord, TaskRegistry, TaskResult, TaskStatus
    from nullion.turn_performance import bind_turn_performance, measure_model_usage, measure_turn_performance

    delivered = []

    async def send(conversation, message, **kwargs):
        if not kwargs.get("is_status"):
            delivered.append((conversation, message))
        return True

    @measure_model_usage
    def provider():
        return {"usage": {"input_tokens": 60, "output_tokens": 10, "cached_input_tokens": 25}}

    class QuietProvider:
        calls = 0

        @measure_model_usage
        def create(self, **options):
            self.calls += 1
            return {"content": [{"type": "text", "text": "Résultat vérifié."}],
                    "usage": {"input_tokens": 20, "output_tokens": 2, "cached_input_tokens": 0}}

    registry = TaskRegistry()
    owner = ResultAggregator(deliver_fn=send, task_registry=registry, outbox_path=tmp_path / "outbox.db")
    for name, enabled in (("measured", True), ("quiet", False)):
        conversation = f"web:{name}"
        task = TaskRecord(name, name, conversation, conversation, "Vérification", "Vérifie le résultat.",
                          TaskStatus.RUNNING, TaskPriority.NORMAL, [], [])
        await registry.add_group(TaskGroup(name, conversation, "Vérifie le résultat.", [task]))
        if enabled:
            with measure_turn_performance() as measurement:
                provider()
            owner.track_performance(name, measurement)
        await registry.update_task(name, status=TaskStatus.COMPLETE,
                                   result=TaskResult(task_id=name, status="success", output="Résultat vérifié."))
        if not enabled:
            quiet_provider = QuietProvider()
            owner._model_client = quiet_provider
        with bind_turn_performance(measurement):
            await owner._handle(ProgressUpdate("agent", name, name, "task_complete"))

    assert quiet_provider.calls > 0
    assert measurement.total_tokens == 70
    measured_reply, quiet_reply = (message for _, message in delivered)
    assert measured_reply.count("Performance ·") == 1
    assert "Total tokens 70 · Cached prompts 1 (25 cached input tokens)" in measured_reply
    assert "Performance ·" not in quiet_reply
    assert "Performance ·" in owner._outbox.get("measured")["summary"]
