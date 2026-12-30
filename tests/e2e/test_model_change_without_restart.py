"""A model chosen in one place answers the next question everywhere, and nothing needs a restart."""
import os
import subprocess
import sys
import threading

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E only")

START = {
    "NULLION_MODEL_PROVIDER": "openai", "NULLION_MODEL": "first", "OPENAI_API_KEY": "sk-openai-made-up",
    "NULLION_OPENAI_API_KEY": "sk-openai-made-up", "NULLION_TELEGRAM_CHAT_ENABLED": "true",
    "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz", "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42",
}
OTHER_PROCESS = """
import os, pathlib, sys
from nullion.config import load_env_file_into_environ, load_settings
from nullion.operator_commands import handle_operator_command
from nullion.runtime import bootstrap_persistent_runtime
from nullion.telegram_app import ChatOperatorService
load_env_file_into_environ(pathlib.Path(os.environ["NULLION_ENV_FILE"]), override=True)
runtime = bootstrap_persistent_runtime(pathlib.Path(os.environ["NULLION_CHECKPOINT_PATH"]))
service = ChatOperatorService(runtime, "", "42", load_settings())
service.refresh_live_configuration(force=True)
if len(sys.argv) > 1:
    print(handle_operator_command(runtime, sys.argv[1], service=service))
service.refresh_live_configuration()
print("model", getattr(service.model_client, "model", None))
"""


@pytest.fixture
def home(tmp_path, monkeypatch):
    for name in list(os.environ):
        if name.endswith(("_API_KEY", "_BASE_URL")) or "MODEL" in name or "CODEX" in name:
            monkeypatch.delenv(name)
    env_file = tmp_path / ".env"
    env_file.write_text("".join(f"{name}={value}\n" for name, value in START.items()))
    env_file.chmod(0o600)
    runtime = setup_runtime(tmp_path, monkeypatch)
    for name, value in {
        **START, "HOME": str(tmp_path), "NULLION_ENV_FILE": str(env_file), "NULLION_KEY_STORAGE": "local",
        "NULLION_CREDENTIALS_KEY_PATH": str(tmp_path / "credentials.key"), "NULLION_CHAT_STARTUP_WARMUP": "0",
        "NULLION_CHECKPOINT_PATH": str(tmp_path / "runtime.db"), "NULLION_MEMORY_ENABLED": "false",
        "NULLION_CREDENTIALS_DB_PATH": str(tmp_path / "runtime.db"), "NULLION_TASK_PLANNER_FEED_MODE": "off",
        # Set here so that pytest also restores what a switch adds.
        "ANTHROPIC_API_KEY": "", "NULLION_OPENAI_BASE_URL": "", "OPENAI_BASE_URL": "",
    }.items():
        monkeypatch.setenv(name, value)
    return runtime


def messaging(command=None):
    """The messaging service is another process, as in an installation."""
    env = {name: value for name, value in os.environ.items() if name not in START}
    done = subprocess.run([sys.executable, "-W", "ignore", "-c", OTHER_PROCESS, *([command] if command else [])],
                          env=env, capture_output=True, text=True, timeout=90)
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout


@pytest.fixture
def provider(monkeypatch):
    """Only the calls to the providers are replaced. The clients, keys and addresses are real."""
    from nullion import model_clients

    class Provider:
        asked = []
        answer = staticmethod(lambda model, kwargs: text_response(f"from {model}"))

    provider = Provider()
    provider.asked = []

    def create(client, **kwargs):
        inner = getattr(client, "client", None) or getattr(client, "_client", None)
        provider.asked.append((client.model, str(getattr(inner, "api_key", ""))))
        protocol = workflow_provider_reply(kwargs)
        if protocol is not None:
            return protocol
        if is_tool_scope_request(kwargs):
            return text_response("{}")
        return provider.answer(client.model, kwargs)

    for kind in ("OpenAIChatCompletionsModelClient", "AnthropicMessagesModelClient", "CodexResponsesModelClient"):
        monkeypatch.setattr(getattr(model_clients, kind), "create", create)

    def renew(*_args, **_kwargs):
        raise AssertionError("A valid sign-in must not be renewed")

    monkeypatch.setattr(model_clients, "_refresh_codex_oauth_with_recovery", renew)
    return provider


def web_app_with(runtime):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.model_clients import build_model_client_from_settings
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    client = runtime.model_client = build_model_client_from_settings(load_settings())
    return create_app(runtime, AgentOrchestrator(model_client=client), ToolRegistry())


def ask(client, text, conversation="web:model-change"):
    response = client.post("/api/chat", json={"conversation_id": conversation, "text": text})
    assert response.status_code == 200, response.text
    return response.json()["text"]


def test_a_choice_in_any_place_answers_the_next_question_everywhere(home, provider):
    from fastapi.testclient import TestClient

    with TestClient(web_app_with(home)) as client:
        assert "from first" in ask(client, "こんにちは")

        saved = client.post("/api/config", json={"model_provider": "anthropic", "model_name": "second", "api_key": "sk-ant-x"})
        assert saved.status_code == 200 and "live_swap_error" not in saved.json(), saved.text
        assert "from second" in ask(client, "もう一度")
        assert "model second" in messaging()

        # The first provider's key was only in the settings file. It is still there, and is used again.
        said = messaging("/model openai third")
        assert "Switched to openai · third" in said and "model third" in said
        assert client.get("/api/config/header").json()["model_name"] == "third"
        provider.asked.clear()
        assert "from third" in ask(client, "もう一度")
        assert set(provider.asked) == {("third", "sk-openai-made-up")}

        reply = ask(client, "/model anthropic fourth")
        assert "Switched to anthropic · fourth" in reply and "estart" not in reply
        provider.asked.clear()
        assert "from fourth" in ask(client, "もう一度")
        assert set(provider.asked) == {("fourth", "sk-ant-x")}
        assert "model fourth" in messaging()


@pytest.mark.parametrize("choice", ["mistral", "codex"])
def test_the_old_model_stays_when_the_new_one_has_no_key_or_sign_in(home, provider, choice):
    from fastapi.testclient import TestClient

    with TestClient(web_app_with(home)) as client:
        refused = client.post("/api/config", json={"model_provider": choice, "model_name": "new"})
        assert refused.status_code == 400
        assert "openai · first stays in use" in refused.json()["error"] and "Settings → Model" in refused.json()["error"]
        assert "not changed" in ask(client, f"/model {choice} new")
        assert "not changed" in messaging("/model codex new")
        assert "from first" in ask(client, "こんにちは")
        assert "model first" in messaging()


def codex_token():
    """A made-up ChatGPT sign-in that has not expired."""
    import base64
    import json
    import time

    parts = ({"alg": "none"}, {"exp": int(time.time()) + 86400,
                               "https://api.openai.com/auth": {"chatgpt_account_id": "made-up"}})
    return ".".join(base64.urlsafe_b64encode(json.dumps(part).encode()).decode().rstrip("=") for part in parts) + ".x"


@pytest.fixture
def signed_in(home, tmp_path, monkeypatch):
    """Codex is in use and the settings file still has an OpenAI key that is stored nowhere else."""
    from nullion.web_app import _write_credentials_json

    token = codex_token()
    _write_credentials_json({"provider": "codex", "model": "first", "api_key": token, "refresh_token": "made-up",
                                "keys": {"codex": token, "anthropic": "sk-ant-x"}}, before={})
    env_file = tmp_path / ".env"
    env_file.write_text(env_file.read_text().replace("PROVIDER=openai", "PROVIDER=codex"))
    monkeypatch.setenv("NULLION_MODEL_PROVIDER", "codex")
    return home


def saved_keys(tmp_path):
    from nullion.config import _read_env_file

    values = _read_env_file(tmp_path / ".env")
    return {values.get("OPENAI_API_KEY", ""), values.get("NULLION_OPENAI_API_KEY", "")}


@pytest.mark.parametrize("place", ["settings", "chat", "messaging"])
def test_the_sign_in_and_an_unused_key_both_survive_every_switch(signed_in, provider, tmp_path, place):
    from fastapi.testclient import TestClient

    def choose(client, name, model):
        if place == "settings":
            saved = client.post("/api/config", json={"model_provider": name, "model_name": model})
            assert saved.status_code == 200 and "live_swap_error" not in saved.json(), saved.text
        elif place == "chat":
            assert "Switched" in ask(client, f"/model {name} {model}")
        else:
            assert "Switched" in messaging(f"/model {name} {model}")

    with TestClient(web_app_with(signed_in)) as client:
        assert "from first" in ask(client, "こんにちは")
        choose(client, "codex", "second")
        assert saved_keys(tmp_path) == {"sk-openai-made-up"}
        assert "from second" in ask(client, "もう一度") and "model second" in messaging()

        choose(client, "anthropic", "third")
        assert "from third" in ask(client, "もう一度")
        choose(client, "openai", "fourth")
        provider.asked.clear()
        assert "from fourth" in ask(client, "もう一度") and "model fourth" in messaging()
        assert set(provider.asked) == {("fourth", "sk-openai-made-up")}

        choose(client, "codex", "fifth")
        assert saved_keys(tmp_path) == {""}
        assert "from fifth" in ask(client, "もう一度") and "model fifth" in messaging()
        assert codex_token().split(".")[0] not in (tmp_path / ".env").read_text()


def test_starting_and_restarting_change_no_saved_setting(signed_in, provider, tmp_path):
    """The ChatGPT sign-in is chosen and a paid key is saved beside it, unused."""
    from fastapi.testclient import TestClient
    from nullion.auth import load_stored_credentials

    env_file = tmp_path / ".env"
    before = env_file.read_bytes(), load_stored_credentials()
    for _start in range(2):
        with TestClient(web_app_with(signed_in)) as client:
            assert client.get("/api/config").status_code == 200
            assert "from first" in ask(client, "こんにちは")
        assert "model first" in messaging()
        assert (env_file.read_bytes(), load_stored_credentials()) == before
    assert {key for _model, key in provider.asked}.isdisjoint({"sk-openai-made-up"})

    # Saving another model with the page's masked key touches neither the key nor the sign-in.
    with TestClient(web_app_with(signed_in)) as client:
        saved = client.post("/api/config", json={
            "model_provider": "codex", "model_name": "second", "api_key": "••••••••"})
        assert saved.status_code == 200 and "live_swap_error" not in saved.json(), saved.text
    assert saved_keys(tmp_path) == {"sk-openai-made-up"}
    assert load_stored_credentials()["keys"]["codex"] == before[1]["keys"]["codex"]
    assert before[1]["keys"]["codex"] not in env_file.read_text()


def test_a_failed_sign_in_never_falls_back_to_the_paid_key(signed_in, provider, monkeypatch):
    from nullion import model_clients
    from nullion.auth import load_stored_credentials
    from nullion.config import load_settings
    from nullion.web_app import _write_credentials_json

    def refused(*_args, **_kwargs):
        raise model_clients.ModelClientConfigurationError("The sign-in was refused.")

    monkeypatch.setattr(model_clients, "_refresh_codex_oauth_with_recovery", refused)
    for sign_in in ({"refresh_token": "made-up"}, {}):
        _write_credentials_json({"provider": "codex", "model": "first", "keys": {"openai": "sk-openai-made-up"}, **sign_in},
                                before=load_stored_credentials())
        with pytest.raises(model_clients.ModelClientConfigurationError):
            model_clients.build_model_client_from_settings(load_settings())
    assert provider.asked == []


@pytest.mark.parametrize("in_chat", [True, False])
def test_a_newer_key_in_the_settings_file_survives_a_switch(home, provider, tmp_path, monkeypatch, in_chat):
    from fastapi.testclient import TestClient
    from nullion.web_app import _write_credentials_json

    _write_credentials_json({"provider": "openai", "api_key": "sk-older", "keys": {
        "openai": "sk-older", "anthropic": "sk-ant-x"}}, before={})
    with TestClient(web_app_with(home)) as client:
        for name, model in (("anthropic", "second"), ("openai", "third")):
            if in_chat:
                assert "Switched" in ask(client, f"/model {name} {model}")
            else:
                assert client.post("/api/config", json={"model_provider": name, "model_name": model}).status_code == 200
        provider.asked.clear()
        assert "from third" in ask(client, "こんにちは")
        assert set(provider.asked) == {("third", "sk-openai-made-up")}


def test_a_running_question_finishes_with_the_model_it_started_with(home, provider):
    from fastapi.testclient import TestClient

    asking, go_on = threading.Event(), threading.Event()
    asked_by_first = []

    def answer(model, kwargs):
        if "長い" not in str(kwargs.get("messages")):
            return text_response(f"from {model}")
        asked_by_first.append(model)
        if len(asked_by_first) > 1:
            return text_response(f"42 from {model}")
        asking.set()
        assert go_on.wait(60)
        # The question needs another step, which comes after the switch.
        return tool_response("request_tool_scope", {"capabilities": [], "tool_names": [], "required_tool_names": []})

    provider.answer = answer
    with TestClient(web_app_with(home)) as client:
        replies = []
        running = threading.Thread(target=lambda: replies.append(ask(client, "長い質問", "web:long")))
        running.start()
        try:
            assert asking.wait(60)
            saved = client.post("/api/config", json={"model_provider": "openai", "model_name": "second"})
            assert saved.status_code == 200 and "live_swap_error" not in saved.json(), saved.text
            assert "from second" in ask(client, "短い", "web:short")
        finally:
            go_on.set()
            running.join(90)
        assert replies and "42 from first" in replies[0]
        assert len(asked_by_first) > 1 and set(asked_by_first) == {"first"}
        assert "from second" in ask(client, "短い", "web:long-2")


def test_settings_page_says_when_a_choice_was_not_taken_over(home, provider):
    from playwright.sync_api import expect
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    with _UvicornThread(web_app_with(home), _free_port()) as server:
        pw, browser, page, _ = _open_page(server.base_url)
        try:
            page.evaluate("openSettings(); showTab('model');")
            feedback = page.locator("#save-feedback")
            page.route("**/api/config", lambda route: route.fulfill(
                json={"ok": True, "live_swap_error": "no connection"}) if route.request.method == "POST"
                else route.continue_())
            expect(page.locator("#settings-overlay .modal-body")).not_to_have_attribute("inert", "")
            page.evaluate("saveConfig()")
            expect(feedback).to_contain_text("could not start: no connection")
            expect(feedback).to_have_class("err")
        finally:
            browser.close()
            pw.stop()


def test_a_connection_that_failed_is_tried_again(home, monkeypatch):
    from nullion import live_model

    watch = live_model.SavedModelWatch()
    watch.try_again()
    assert not watch.changed()
    now = live_model.time.monotonic()
    monkeypatch.setattr(live_model.time, "monotonic", lambda: now + 120)
    assert watch.changed() and not watch.changed()


def test_noticing_a_change_costs_an_ordinary_question_almost_nothing(home):
    import time
    from nullion.live_model import SavedModelWatch

    watch = SavedModelWatch()
    start = time.perf_counter()
    assert not any(watch.changed() for _ in range(1000))
    assert time.perf_counter() - start < 1


@pytest.mark.parametrize("body,reported", [
    ({"model_provider": "openai", "model_name": "", "web_access": True}, False),
    ({"model_provider": "openai", "model_name": "", "api_key": "sk-fixture-only"}, True),
    ({"model_provider": "codex", "model_name": ""}, True),
    ({"model_provider": "ollama", "model_name": ""}, True)])
def test_a_save_before_any_model_is_set_up_reports_only_a_model_problem(tmp_path, monkeypatch, body, reported):
    """Someone who saves another setting first gets no error about a model they did not choose yet."""
    from fastapi.testclient import TestClient
    from nullion import web_app
    from tests.e2e.test_web_surface_contracts import _web_app

    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setattr(web_app, "_CREDENTIALS_PATH", tmp_path / "credentials.json", raising=False)
    for name in ("NULLION_MODEL_PROVIDER", "NULLION_MODEL", "NULLION_OPENAI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    app, _runtime, _registry = _web_app(tmp_path)
    with TestClient(app) as client:
        saved = client.post("/api/config", json=body)
    assert saved.status_code == 200 and saved.json()["ok"], saved.text
    assert ("live_swap_error" in saved.json()) is reported, saved.text
