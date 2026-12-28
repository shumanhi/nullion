"""Pictures through the ChatGPT sign-in: made on the plan, refused in plain words, never paid for with a key."""
import base64
import json
import time

import pytest

from nullion import auth, credential_store, model_clients, providers, web_app  # noqa: F401 - auth keeps its own names
from nullion.model_clients import CodexTokenRefresh
from nullion.tools import ToolInvocation, ToolRegistry, register_media_plugin
from nullion.turn_performance import TurnPerformance, bind_turn_performance

PICTURE = b"\x89PNG picture"
DRAWN = {"type": "response.output_item.done", "item": {
    "type": "image_generation_call", "status": "completed", "result": base64.b64encode(PICTURE).decode()}}
DONE = {"type": "response.completed", "response": {
    "status": "completed", "usage": {"input_tokens": 100, "output_tokens": 10, "total_tokens": 110},
    "tool_usage": {"image_gen": {"input_tokens": 5, "output_tokens": 400, "total_tokens": 405}}}}


def access(name="own"):
    payload = {"https://api.openai.com/auth": {"chatgpt_account_id": "acct"}, "exp": 9_999_999_999, "jti": name}
    return "h." + base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=") + ".s"


class Reply:
    reason_phrase = "refused"

    def __init__(self, status, body):
        self.status_code, self.body = status, body

    __enter__ = lambda self: self
    __exit__ = lambda self, *_: None
    read = lambda self: json.dumps(self.body).encode()
    iter_lines = lambda self: iter("data: " + json.dumps(event) for event in self.body)


@pytest.fixture
def plan(monkeypatch):
    """Answers for OpenAI, and what it was sent. Every other way to an image fails the test."""
    sent, replies = [], []

    class Http:
        def __init__(self, **_):
            pass

        def stream(self, _method, url, *, json, headers, timeout):
            sent.append({"url": url, "headers": headers, "timeout": timeout, **json})
            return replies.pop(0)

        def close(self):
            pass

        __enter__ = lambda self: self
        __exit__ = lambda self, *_: None

    def paid(*_args, **_kwargs):
        raise AssertionError("a paid API client was made")

    import openai

    monkeypatch.setattr(openai, "OpenAI", paid)
    monkeypatch.setattr(model_clients._httpx, "Client", Http)
    monkeypatch.setattr(credential_store, "load_encrypted_credentials", lambda *_a, **_k: {
        "provider": "anthropic", "keys": {"codex": access(), "openai": "sk-paid"}, "models": {}})
    monkeypatch.delenv("NULLION_CODEX_SIGN_IN_HOME", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-paid")
    monkeypatch.setenv("NULLION_MODEL_PROVIDER", "anthropic")
    monkeypatch.setenv("NULLION_MODEL", "some-other-model")
    monkeypatch.setenv("NULLION_IMAGE_GENERATE_ENABLED", "true")
    monkeypatch.setenv("NULLION_IMAGE_GENERATE_COMMAND", "")
    monkeypatch.setenv("NULLION_IMAGE_GENERATE_PROVIDER", "codex")
    monkeypatch.setenv("NULLION_IMAGE_GENERATE_MODEL", "gpt-6.2-sol")
    return sent, replies


def ask(folder, **arguments):
    registry = ToolRegistry(filesystem_allowed_roots=(folder,))
    register_media_plugin(registry, image_generator=providers._local_image_generate)
    return registry.invoke(ToolInvocation("image", "image_generate", "web:operator",
                                          {"prompt": "孔雀", "output_path": str(folder / "out.png"), **arguments}))


SAID = {"type": "message", "content": [{"type": "output_text", "text": "I can't draw that."}]}
SPOKEN = {"type": "response.output_item.done", "item": SAID}


def ending(*items):
    return {**DONE, "response": {**DONE["response"], "output": list(items)}}


@pytest.mark.parametrize("active,events", [("anthropic", [DRAWN, DONE]), ("codex", [DRAWN, DONE]), ("codex", [ending(DRAWN["item"])]),
    ("codex", [SPOKEN, ending(SAID, DRAWN["item"])])],
                         ids=["another provider", "the sign-in", "only in the last event", "in the last event after a sentence"])
def test_a_picture_is_made_with_the_sign_in_whatever_answers_the_chat(plan, tmp_path, monkeypatch, active, events):
    sent, replies = plan
    monkeypatch.setenv("NULLION_MODEL_PROVIDER", active)
    replies.append(Reply(200, events))
    with bind_turn_performance(TurnPerformance()) as counted:
        result = ask(tmp_path, size="1792x1024")
    assert result.status == "completed", result.error
    assert (tmp_path / "out.png").read_bytes() == PICTURE
    assert result.output["artifact_paths"] == [str((tmp_path / "out.png").resolve())]
    request, = sent
    assert request["url"].startswith("https://chatgpt.com/") and request["model"] == "gpt-6.2-sol"
    assert request["headers"]["Authorization"] == f"Bearer {access()}"
    assert request["tools"] == [{"type": "image_generation", "output_format": "png", "size": "1536x1024"}]
    assert "孔雀" in json.dumps(request["input"], ensure_ascii=False)
    assert counted.totals()["total_tokens"] == 110 + 405


def test_a_photo_to_change_is_sent_along_and_kept(plan, tmp_path):
    sent, replies = plan
    photo = tmp_path / "photo.jpg"
    photo.write_bytes(b"photo")
    replies.append(Reply(200, [DRAWN, DONE]))
    assert ask(tmp_path, source_path=str(photo), output_path=str(tmp_path / "new.jpg")).status == "completed"
    assert base64.b64encode(b"photo").decode() in json.dumps(sent[0]["input"])
    assert sent[0]["tools"] == [{"type": "image_generation", "output_format": "jpeg"}]
    assert photo.read_bytes() == b"photo"


def test_a_used_up_plan_is_said_once_with_its_time_and_never_paid(plan, tmp_path):
    sent, replies = plan
    at = time.time() + 3600
    replies.append(Reply(429, {"error": {"type": "usage_limit_reached", "resets_at": at}}))
    result = ask(tmp_path)
    assert result.status == "failed" and len(sent) == 1
    assert result.error == model_clients.usage_limit_notice(at)
    assert result.output["terminal_user_action_required"] and result.output["failure_scope"] == "tool"
    assert not (tmp_path / "out.png").exists() and not (tmp_path / "out.svg").exists()


@pytest.mark.parametrize("reply,told,retryable", [
    (Reply(400, {"detail": "tool not supported"}), "tool not supported", False),
    (Reply(503, {"detail": "busy"}), "busy", True),
    (Reply(200, [{"type": "response.output_item.done", "item": {"type": "message", "content": [
        {"type": "output_text", "text": "I can't draw that."}]}}, DONE]), "I can't draw that.", None),
    (Reply(200, [{"type": "response.failed", "response": {"error": {
        "code": "moderation_blocked", "message": "Not allowed"}}}]), "Not allowed", None),
    (Reply(200, []), "no_image", None),
])
def test_a_refusal_is_reported_and_not_sent_again(plan, tmp_path, reply, told, retryable):
    sent, replies = plan
    replies.append(reply)
    result = ask(tmp_path)
    assert result.status == "failed" and told in result.error and len(sent) == 1
    assert result.output.get("retryable") is retryable
    assert not list(tmp_path.glob("out.*"))


def test_a_sentence_that_the_last_event_repeats_is_told_once(plan, tmp_path):
    _sent, replies = plan
    replies.append(Reply(200, [SPOKEN, ending(SAID)]))
    assert ask(tmp_path).error == "OpenAI made no picture: I can't draw that."


def test_a_picture_may_take_longer_than_a_silent_answer(plan, tmp_path):
    """Nothing is written while OpenAI draws, so the limit for silent answers doesn't count here."""
    sent, replies = plan

    class Slow(Reply):
        iter_lines = lambda self: (time.sleep(0.05) or line for line in Reply.iter_lines(self))
    replies.append(Slow(200, [DRAWN, DONE]))
    with model_clients.model_silence_limit(0.01):
        result = ask(tmp_path)
    assert result.status == "completed", result.error
    assert sent[0]["timeout"] > 100


def test_an_expired_sign_in_is_renewed_once(plan, tmp_path, monkeypatch):
    sent, replies = plan
    monkeypatch.setattr(model_clients, "_refresh_codex_oauth_with_recovery",
                        lambda *_: CodexTokenRefresh(access("new"), "next"))
    replies += [Reply(401, {"error": {"code": "token_expired"}}), Reply(200, [DRAWN, DONE])]
    assert ask(tmp_path).status == "completed"
    assert [request["headers"]["Authorization"] for request in sent] == [f"Bearer {access()}", f"Bearer {access('new')}"]


def test_a_borrowed_sign_in_is_never_renewed(plan, tmp_path, monkeypatch):
    sent, replies = plan

    def renewed(*_args, **_kwargs):
        raise AssertionError("only the owner renews")

    monkeypatch.setenv("NULLION_CODEX_SIGN_IN_HOME", str(tmp_path / "owner"))
    monkeypatch.setattr(credential_store, "read_other_install_credentials", lambda _home: {"keys": {"codex": access("lent")}})
    monkeypatch.setattr(model_clients, "_refresh_codex_access_token", renewed)
    replies.append(Reply(401, {"error": {"code": "token_expired"}}))
    result = ask(tmp_path)
    assert result.status == "failed" and result.error == credential_store.MODEL_SETUP_ERRORS["codex_sign_in_failed"]
    assert [request["headers"]["Authorization"] for request in sent] == [f"Bearer {access('lent')}"]


@pytest.mark.parametrize("provider,model,offered", [
    ("codex", "gpt-6.2-sol", True), ("gemini", "gemini-3.1-flash-image", True), ("openrouter", "x/some-image-1", True),
    ("openai", "gpt-5.4", False), ("anthropic", "claude-sonnet", False), ("custom", "local-model", False),
])
def test_settings_offer_the_chat_model_for_images_only_when_it_can_make_them(tmp_path, monkeypatch, provider, model, offered):
    from fastapi.testclient import TestClient
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setenv("NULLION_MODEL_PROVIDER", provider)
    monkeypatch.setenv("NULLION_MODEL", model)
    monkeypatch.setattr(web_app, "_read_credentials_json", lambda *_a, **_k: {
        "provider": provider, "model": model, "keys": {provider: access() if provider == "codex" else "sk-test"}})
    page = TestClient(web_app.create_app(bootstrap_persistent_runtime(tmp_path / "runtime.db"), orchestrator=None,
                                         registry=ToolRegistry())).get("/api/config").json()
    rows = [(row["provider"], row["model"]) for row in page["image_generate_model_options"]]
    assert rows == ([(provider, model)] if offered else [])
    assert provider not in page["media_models"], "the offer is not saved as a media model"
    if offered:
        assert web_app._media_selection_supported("image_generate", provider=provider, model=model, media_models={})


def test_an_image_model_name_is_explained_for_the_sign_in():
    error, = web_app._invalid_media_model_capabilities({"codex": [{"model": "gpt-image-2", "capabilities": ["image_output"]}]})
    assert "the chat model makes images" in error
