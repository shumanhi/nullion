"""Nullion renews only its own sign-in, and a used-up ChatGPT plan is explained once."""
import base64
from datetime import UTC, datetime
import json
import time
from types import SimpleNamespace

from hypothesis import given, settings as rules, strategies as st
import pytest

from nullion import chat_operator, model_clients, web_app
from nullion.agent_orchestrator import AgentOrchestrator
from nullion.config import NullionSettings, TelegramSettings
from nullion.cron_delivery import _cron_agent_exception_result, _manual_cron_failure_detail
from nullion.health_probes import recorded_model_error_details
from nullion.model_clients import (
    CodexResponsesModelClient, CodexTokenRefresh, ModelClientConfigurationError, ModelUsageLimitError,
    model_failure_notice,
)
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry


def access(name, expires=9_999_999_999):
    payload = {"https://api.openai.com/auth": {"chatgpt_account_id": "acct"}, "exp": expires, "jti": name}
    return "h." + base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=") + ".s"


@rules(deadline=None)
@given(saved=st.sampled_from([None, "fresh", "expired", "refresh-only"]), configured=st.booleans(),
       app=st.sampled_from([None, "fresh", "expired"]), accepted=st.booleans())
def test_the_codex_app_is_never_renewed_and_only_read_without_an_own_sign_in(saved, configured, app, accepted):
    read, renewed = [], []

    def app_file():
        read.append(1)
        return app and CodexTokenRefresh(access("app", 9_999_999_999 if app == "fresh" else 1), "app-refresh")

    def renew(token):
        renewed.append(token)
        if not accepted:
            raise ModelClientConfigurationError("refused")
        return CodexTokenRefresh(access("new"), "next")

    own = saved and CodexTokenRefresh(
        "" if saved == "refresh-only" else access("own", 9_999_999_999 if saved == "fresh" else 1), "own-refresh")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(model_clients, "_load_codex_auth_json_tokens", app_file)
        patch.setattr(model_clients, "_load_persisted_codex_tokens", lambda: own)
        patch.setattr(model_clients, "_refresh_codex_access_token", renew)
        patch.setattr(model_clients, "_persist_codex_oauth_tokens", lambda *_: None)
        try:
            result = model_clients._refresh_codex_oauth_with_recovery("", ("env-refresh",) if configured else ())
        except ModelClientConfigurationError:
            result = None
    assert "app-refresh" not in renewed
    if saved or configured:
        assert not read
        assert (result is not None) == (saved == "fresh" or accepted)
    else:
        assert not renewed
        assert (result is not None) == (app == "fresh")
        assert result is None or result.refresh_token is None


class Http:
    def __init__(self, body, status=429):
        self.body, self.status, self.calls = body, status, 0

    def stream(self, *_args, **_kwargs):
        self.calls += 1
        return self

    status_code = property(lambda self: self.status)
    reason_phrase = "Too Many Requests"
    __enter__ = lambda self: self
    __exit__ = lambda self, *_: False
    read = lambda self: json.dumps(self.body).encode()
    close = lambda self: None


def codex(monkeypatch, body):
    http = Http(body)
    monkeypatch.setattr(model_clients._httpx, "Client", lambda **_: http)
    return CodexResponsesModelClient(api_key="t", account_id="a", model="m"), http


def used_up(**reset):
    return {"error": {"type": "usage_limit_reached", "message": "上限", "plan_type": "plus", **reset}}


@rules(deadline=None)
@given(seconds=st.integers(60, 7 * 86_400), relative=st.booleans(), padding=st.text(max_size=700))
def test_the_reset_time_survives_long_replies_and_saved_records(seconds, relative, padding):
    at = int(time.time()) + seconds
    body = used_up(**({"resets_in_seconds": seconds} if relative else {"resets_at": at}))
    error = model_clients._codex_usage_limit(json.dumps({"error": {"message": padding, **body["error"]}}))
    assert abs(error.resets_at - at) <= 2
    facts = recorded_model_error_details({"error": str(error), "details": {"service_id": "model_api"}})
    assert facts["category"] == "quota" and abs(facts["resets_at"] - at) <= 2
    assert padding not in str(error) or len(padding) < 40


@pytest.mark.parametrize("value", [None, "soon", True, [], -5, 10**15])
def test_a_malformed_reset_time_is_never_shown(value):
    error = model_clients._codex_usage_limit(json.dumps(used_up(resets_at=value)))
    assert error.resets_at is None
    assert "didn't say when" in model_failure_notice(error)


@pytest.mark.parametrize("body", [{"error": {"type": "rate_limit_exceeded", "message": "usage_limit_reached"}},
                                  {"error": "usage_limit_reached"}, [], {"type": "usage_limit_reached"}])
def test_only_the_providers_own_type_is_a_used_up_plan(body):
    assert model_clients._codex_usage_limit(json.dumps(body)) is None


def test_the_notice_uses_the_saved_time_zone_and_clock(monkeypatch):
    from nullion import preferences

    monkeypatch.setattr(preferences, "load_preferences", lambda: SimpleNamespace(
        timezone="Asia/Tokyo", time_format="24h", date_format="YYYY-MM-DD"))
    notice = model_clients.usage_limit_notice(datetime(2030, 1, 1, 15, 30, tzinfo=UTC).timestamp())
    assert "Jan 2, 2030, 00:30 JST" in notice


@pytest.mark.parametrize("prompt", ["今日の予定は？", "¿Qué hay hoy?"])
def test_chat_says_when_it_works_again_without_a_second_try(tmp_path, monkeypatch, prompt):
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    at = int(time.time()) + 3600
    client, http = codex(monkeypatch, used_up(resets_at=at))
    turns = []
    original = AgentOrchestrator.run_turn

    def run_turn(self, **kwargs):
        before = http.calls
        try:
            return original(self, **kwargs)
        finally:
            turns.append(http.calls - before)

    monkeypatch.setattr(AgentOrchestrator, "run_turn", run_turn)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.active_tool_registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    ask = lambda request: chat_operator.handle_chat_operator_message(runtime, prompt, chat_id="2222",
        settings=NullionSettings(telegram=TelegramSettings(operator_chat_id="2222", chat_enabled=True)),
        request_id=request, model_client=client, agent_orchestrator=AgentOrchestrator(model_client=client),
        append_activity_trace=False, allow_mini_agents=False)
    expected = model_clients.usage_limit_notice(at)
    assert ask("first") == expected
    assert turns == [1]
    # The next question gets the same sentence.
    assert ask("second") == expected


def test_a_question_after_the_reset_checks_the_model_at_once(tmp_path, monkeypatch):
    from nullion import health_probes

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    past = int(time.time()) - 5
    client = SimpleNamespace(last_model_observation=health_probes.ProbeResult(
        "model_api", False, details={"category": "quota", "terminal": True, "resets_at": past}))
    monkeypatch.setattr(chat_operator, "_recent_model_issue_doctor_records", lambda *_: [
        {"error": str(ModelUsageLimitError(past)), "details": {"service_id": "model_api"}}])
    checks = []
    monkeypatch.setattr(health_probes, "confirm_model_health",
                        lambda _client: checks.append(1) or health_probes.ProbeResult("model_api", True))
    health_probes.model_recovery(runtime, client).checked_at = datetime.now(UTC)
    assert chat_operator._chat_model_issue_reply(runtime, message="x", model_client=client) is None
    assert checks == [1]


@given(st.integers(0, 4), st.booleans())
def test_every_surface_uses_the_same_sentence(depth, limit):
    cause = ModelUsageLimitError(time.time() + 600) if limit else ModelClientConfigurationError("HTTP 429: busy")
    error = cause
    for _ in range(depth):
        outer = RuntimeError("wrapped")
        outer.__cause__ = error
        error = outer
    notice = model_failure_notice(error)
    assert (notice is not None) == limit
    job = _cron_agent_exception_result(error)
    if limit:
        assert web_app._chat_error_text(error) == job["text"] == notice
        assert _manual_cron_failure_detail(job["reason"], job["error"]).strip() == notice
    else:
        assert web_app._chat_error_text(error).startswith("Error: ") and job["reason"] == "cron_run_exception"


def test_a_saved_chatgpt_limit_is_not_shown_for_another_provider(monkeypatch):
    at = int(time.time()) + 3600
    records = [{"error": str(ModelUsageLimitError(at)), "details": {"service_id": "model_api"}}]
    codex_client = CodexResponsesModelClient(api_key=access("own"), account_id="acct", model="m")
    other = model_clients.OpenAIChatCompletionsModelClient(client=None, model="m")
    assert chat_operator._model_usage_limit_reset(codex_client, records) == at
    assert chat_operator._model_usage_limit_reset(other, records) is None


@rules(deadline=None)
@given(st.integers(1, 86_400))
def test_a_reset_time_in_the_past_is_not_shown(seconds):
    past = int(time.time()) - seconds
    detail = json.dumps({"error": {"type": "usage_limit_reached", "resets_at": past}})
    assert model_clients._codex_usage_limit(detail).resets_at is None
