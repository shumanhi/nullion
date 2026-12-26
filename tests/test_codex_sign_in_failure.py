"""A failed Codex sign-in is reported and never replaced by a saved OpenAI key."""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, given, settings as rules, strategies as st

from nullion import model_clients, telegram_app
from nullion.agent_orchestrator import AgentOrchestrator
from nullion.config import load_settings
from nullion.credential_store import model_setup_error
from nullion.cron_delivery import (
    CronRunDeliveryCallbacks, _cron_agent_exception_result, run_cron_delivery_workflow, run_single_agent_cron_turn,
)
from nullion.crons import CronJob
from nullion.model_clients import CodexSignInError, ModelClientConfigurationError
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry

KEYS = st.text(st.characters(min_codepoint=33, max_codepoint=0x4FF)).map(lambda text: "sk-" + text)


def codex_settings(key: str = "sk-platform"):
    return load_settings(env={
        "NULLION_TELEGRAM_BOT_TOKEN": "123456:" + "a" * 26, "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42",
        "NULLION_SLACK_ENABLED": "true", "NULLION_MODEL_PROVIDER": "codex", "NULLION_MODEL": "m",
        "OPENAI_API_KEY": key})


@given(KEYS, st.sampled_from(["Telegram", "messaging", "slack/discord"]))
def test_every_messaging_surface_tries_only_the_chosen_sign_in(key, surface):
    tried = []

    def fail(candidate):
        tried.append(candidate.model.provider)
        raise ModelClientConfigurationError("sign-in failed")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(telegram_app, "build_model_client_from_settings", fail)
        settings = codex_settings(key)
        assert telegram_app._build_chat_model_client(settings, surface=surface) is None
    assert tried == ["codex"]
    message = model_setup_error(settings.model)
    assert "Codex sign-in" in message and "nullion-auth --reauth codex" in message
    assert message == model_setup_error(codex_settings().model)


@given(st.text(), st.text())
def test_other_setups_are_not_blamed_on_codex(provider, model):
    message = model_setup_error(SimpleNamespace(
        provider=provider, openai_api_key="sk-x", openai_base_url=None, openai_model=model))
    assert (message is not None) == (provider.strip().lower() == "codex" and bool(model.strip()))


@rules(suppress_health_check=[HealthCheck.function_scoped_fixture], max_examples=8, deadline=None)
@given(failures=st.integers(min_value=1, max_value=7))
def test_sign_in_is_retried_with_growing_gaps_and_recovers(failures, tmp_path_factory):
    runtime = bootstrap_persistent_runtime(tmp_path_factory.mktemp("retry") / "runtime.db")
    clock, tries = [1000.0], []

    def build(_settings):
        tries.append(clock[0])
        if len(tries) <= failures:
            raise ModelClientConfigurationError("offline")
        return SimpleNamespace(provider="codex", model="m")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(telegram_app, "build_model_client_from_settings", build)
        patch.setattr(telegram_app, "time", SimpleNamespace(monotonic=lambda: clock[0]))
        patch.setattr("nullion.config.load_settings", lambda **_: codex_settings())
        patch.setenv("NULLION_CHECKPOINT_PATH", str(runtime.checkpoint_path))
        patch.setenv("NULLION_HOME", str(runtime.checkpoint_path.parent))
        patch.delenv("NULLION_ENV_FILE", raising=False)
        service = telegram_app.build_telegram_operator_service(runtime, settings=codex_settings())
        assert service.model_client is None
        while service.model_client is None and clock[0] < 10_000:
            service.refresh_live_configuration()
            clock[0] += 2
        assert service.model_client.provider == "codex"
        made = len(tries)
        for _ in range(400):
            clock[0] += 2
            service.refresh_live_configuration()
    assert len(tries) == made == failures + 1
    gaps = [after - before for before, after in zip(tries[1:], tries[2:])]
    assert all(60 <= gap <= 602 for gap in gaps) and gaps == sorted(gaps)


class RefusedCodex:
    provider = "codex"
    model = "m"

    def create(self, **_kwargs):
        raise CodexSignInError("HTTP 401: private-detail")


@pytest.mark.parametrize("channel", ["telegram", "slack", "discord", "web"])
@pytest.mark.parametrize("client", [None, RefusedCodex()], ids=["startup", "refused-during-run"])
@pytest.mark.parametrize("has_orchestrator", [True, False])
def test_scheduled_task_delivers_one_notice_that_names_the_sign_in(tmp_path, channel, client, has_orchestrator):
    if client is not None and not has_orchestrator:
        pytest.skip("a client always has an orchestrator")
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    job = CronJob(id="j", name="Informe", schedule="0 8 * * *", task="Resume las noticias", delivery_channel=channel)
    sent, events = [], []
    orchestrator = AgentOrchestrator(model_client=client) if has_orchestrator else None
    result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda _job: channel, delivery_target=lambda _job, _channel: "42",
        run_agent_turn=lambda cron, conversation: run_single_agent_cron_turn(
            cron, conversation, label="Scheduled task", orchestrator=orchestrator, runtime=runtime,
            tool_registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]), settings=codex_settings(),
            model_client=client),
        record_event=lambda name, *_args, **_kwargs: events.append(name),
        block_reason=lambda *_args: None,
        save_web_delivery=lambda _job, _conversation, text, _artifacts, _result: sent.append(text) or True,
        send_platform_delivery=lambda _job, _channel, _target, text, **_options: sent.append(text) or True,
        start_background_delivery=None, clear_background_delivery=None))
    assert result["reason"] == "codex_sign_in_failed"
    assert result["cron_failure_notice_sent"] is True
    assert events[-1] == "cron.delivery.failed"
    notice, = sent
    assert "Informe" in notice and "couldn't use your Codex sign-in" in notice
    assert "private-detail" not in notice


@given(st.text(), st.integers(min_value=0, max_value=4))
def test_only_a_typed_sign_in_failure_is_reported_as_one(detail, depth):
    def wrapped(error):
        for _ in range(depth):
            outer = RuntimeError(detail)
            outer.__cause__ = error
            error = outer
        return error

    assert _cron_agent_exception_result(wrapped(CodexSignInError(detail)))["reason"] == "codex_sign_in_failed"
    assert _cron_agent_exception_result(wrapped(ModelClientConfigurationError(detail)))["reason"] == "cron_run_exception"


@pytest.mark.parametrize("status,typed", [(401, True), (403, False), (429, False), (500, False)])
def test_only_a_refused_sign_in_raises_the_sign_in_error(monkeypatch, status, typed):
    class Response:
        status_code, reason_phrase = status, "refused"
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def read(self): return b"refused"

    class Http:
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def stream(self, *_args, **_kwargs): return Response()
        def close(self): pass

    monkeypatch.setattr(model_clients._httpx, "Client", lambda **_: Http())
    client = model_clients.CodexResponsesModelClient(api_key="t", account_id="a", model="m")
    with pytest.raises(ModelClientConfigurationError) as caught:
        client.create(messages=[{"role": "user", "content": "x"}], tools=[])
    assert isinstance(caught.value, CodexSignInError) is typed
