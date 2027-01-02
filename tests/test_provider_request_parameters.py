"""Requests must use the parameters each provider documents today."""

from copy import deepcopy
import json
from types import SimpleNamespace

import httpx
import httpx2
import pytest
from anthropic import Anthropic
from openai import BadRequestError, OpenAI

from nullion.config import load_settings, provider_environment
from nullion.model_clients import (
    AnthropicMessagesModelClient,
    CodexResponsesModelClient,
    ModelClientConfigurationError,
    OpenAIChatCompletionsModelClient,
    build_model_client_from_settings,
    clone_model_client_with_model,
)
from nullion.personal_tasks import _SPECS
from nullion.tools import _default_tool_schemas

TOOLS = [{"name": "lookup", "description": "Look up", "input_schema": {"type": "object", "properties": {}}}]
ASK = [{"role": "user", "content": "hello"}]


def _reject(param, message, *, code="unsupported_parameter"):
    return httpx.Response(400, json={"error": {
        "message": message, "type": "invalid_request_error", "param": param, "code": code}})


def _chat_reply(**message):
    return httpx.Response(200, json={
        "id": "c", "object": "chat.completion", "created": 1, "model": "m",
        "choices": [{"index": 0, "finish_reason": "stop",
                     "message": {"role": "assistant", "content": "ok", **message}}]})


def _client(respond, *, provider, model, base_url=None, **fields):
    """A real SDK client whose network boundary is replaced."""
    requests = []

    def handler(request):
        body = json.loads(request.content)
        requests.append((request, body))
        return respond(request, body)

    sdk = OpenAI(api_key="sk-test", base_url=base_url or "https://api.openai.com/v1", max_retries=0,
                 http_client=httpx.Client(transport=httpx.MockTransport(handler)))
    return OpenAIChatCompletionsModelClient(client=sdk, model=model, provider=provider, **fields), requests


def _response(*output, status="completed", **extra):
    return httpx.Response(200, json={
        "id": "r", "object": "response", "created_at": 1, "model": "gpt-5.5", "status": status,
        "output": list(output), "parallel_tool_calls": True, "tool_choice": "auto", "tools": [],
        "usage": {"input_tokens": 9, "output_tokens": 4, "total_tokens": 13,
                  "input_tokens_details": {"cached_tokens": 3}, "output_tokens_details": {"reasoning_tokens": 1}},
        **extra})


def test_openai_tool_turn_with_reasoning_uses_responses():
    client, requests = _client(lambda *_: _response(
        {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "lookup",
         "arguments": '{"q": "x"}', "status": "completed"}),
        provider="openai", model="gpt-5.5", reasoning_effort="medium")
    history = [*ASK, {"role": "assistant", "content": [{"type": "tool_use", "id": "a", "name": "lookup", "input": {}}]},
               {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "a", "content": "found"}]}]

    result = client.create(messages=history, tools=TOOLS, max_tokens=16, system="Be brief")

    request, body = requests[0]
    assert request.url.path == "/v1/responses"
    assert not {"max_tokens", "messages", "reasoning_effort"} & body.keys()
    assert body["instructions"] == "Be brief"
    assert body["reasoning"] == {"effort": "medium"}
    assert body["max_output_tokens"] == 4096
    assert body["store"] is False
    assert [row.get("type", row.get("role")) for row in body["input"]] == [
        "user", "function_call", "function_call_output"]
    assert result["stop_reason"] == "tool_use"
    assert result["content"] == [{"type": "tool_use", "id": "call_1", "name": "lookup", "input": {"q": "x"}}]
    assert result["usage"]["input_tokens"] == 9 and result["usage"]["cached_input_tokens"] == 3


def test_openai_model_without_reasoning_is_retried_once_and_remembered():
    def respond(_request, body):
        if "reasoning" in body:
            return _reject("reasoning.effort", "Unsupported parameter: 'reasoning.effort' is not supported with this model.")
        return _response({"type": "message", "id": "m", "role": "assistant", "status": "completed",
                          "content": [{"type": "output_text", "text": "ok", "annotations": []}]})

    client, requests = _client(respond, provider="openai", model="gpt-4o", reasoning_effort="low")
    assert client.create(messages=ASK, tools=[])["content"] == [{"type": "text", "text": "ok"}]
    clone_model_client_with_model(client, "gpt-4o").create(messages=ASK, tools=[])
    assert ["reasoning" in body for _, body in requests] == [True, False, False]


def test_openai_incomplete_tool_call_is_never_executable():
    client, _ = _client(lambda *_: _response(
        {"type": "function_call", "id": "f", "call_id": "c", "name": "lookup", "arguments": "{}",
         "status": "incomplete"}, status="incomplete", incomplete_details={"reason": "max_output_tokens"}),
        provider="openai", model="gpt-5.5")
    result = client.create(messages=ASK, tools=TOOLS)
    assert result["content"][0]["input_error"]["code"] == "incomplete_response"


def test_proxied_openai_adapts_to_the_reported_token_parameter():
    message = "Unsupported parameter: 'max_tokens' is not supported with this model. Use 'max_completion_tokens' instead."

    def respond(_request, body):
        return _reject("max_tokens", message) if "max_tokens" in body else _chat_reply()

    client, requests = _client(respond, provider="custom", model="gpt-5.5", base_url="https://proxy.test/v1")
    client.create(messages=ASK, tools=[], max_tokens=50)
    client.create(messages=ASK, tools=[], max_tokens=60)
    assert [body.get("max_completion_tokens") for _, body in requests] == [None, 50, 60]
    assert requests[0][0].url.path == "/v1/chat/completions"


@pytest.mark.parametrize("message,param,code", [
    ("max_tokens is too large: 999999", "max_tokens", "invalid_value"),
    ("The model does not exist", "model", "model_not_found"),
    ("Unsupported parameter: 'messages'", "messages", "unsupported_parameter"),
])
def test_other_rejections_are_reported_without_a_retry(message, param, code):
    client, requests = _client(lambda *_: _reject(param, message, code=code),
                               provider="custom", model="m", base_url="https://proxy.test/v1")
    with pytest.raises(BadRequestError):
        client.create(messages=ASK, tools=[], max_tokens=50)
    assert len(requests) == 1


@pytest.mark.parametrize("provider,model,name,limit,effort", [
    ("xai", "grok-4.7", "max_completion_tokens", 4096, {"reasoning_effort": "high"}),
    ("xai", "grok-4.3", "max_completion_tokens", 4096, {"reasoning_effort": "medium"}),
    ("groq", "openai/gpt-oss-120b", "max_completion_tokens", 4096, {"reasoning_effort": "high"}),
    ("deepseek", "deepseek-flash", "max_tokens", 4096, {"reasoning_effort": "high"}),
    ("openrouter", "any/model", "max_tokens", 4096, {"reasoning": {"effort": "high"}}),
    ("mistral", "mistral-large-latest", "max_tokens", 16, {}),
    ("ollama", "local", "max_tokens", 16, {"reasoning_effort": "high"}),
])
def test_token_and_reasoning_parameters_by_provider(provider, model, name, limit, effort):
    client, requests = _client(lambda *_: _chat_reply(), provider=provider, model=model,
                               base_url="https://provider.test/v1", reasoning_effort="high")
    client.create(messages=ASK, tools=[], max_tokens=16)
    body = requests[0][1]
    assert body[name] == limit
    assert len({"max_tokens", "max_completion_tokens"} & body.keys()) == 1
    assert {k: v for k, v in body.items() if k.startswith("reasoning")} == effort


def test_gemini_signature_returns_with_its_call_and_reaches_no_other_provider():
    signed = {"google": {"thought_signature": "sig"}}
    client, requests = _client(lambda *_: _chat_reply(content=None, tool_calls=[
        {"id": "a", "type": "function", "function": {"name": "lookup", "arguments": "{}"}, "extra_content": signed}]),
        provider="gemini", model="gemini-3.8-flash", base_url="https://gemini.test/v1")
    blocks = client.create(messages=ASK, tools=TOOLS)["content"]
    assert blocks[0]["extra_content"] == signed
    result = {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "a", "content": "x"}]}
    client.create(messages=[*ASK, {"role": "assistant", "content": blocks}, result], tools=TOOLS)
    assert requests[-1][1]["messages"][1]["tool_calls"][0]["extra_content"] == signed

    foreign = [{"type": "tool_use", "id": "a", "name": "lookup", "input": {}}]
    client.create(messages=[*ASK, {"role": "assistant", "content": foreign}, result], tools=TOOLS)
    assert requests[-1][1]["messages"][1]["tool_calls"][0]["extra_content"]["google"][
        "thought_signature"] == "skip_thought_signature_validator"

    other, sent = _client(lambda *_: _chat_reply(), provider="groq", model="m", base_url="https://groq.test/v1")
    other.create(messages=[*ASK, {"role": "assistant", "content": blocks}, result], tools=TOOLS)
    assert "extra_content" not in sent[0][1]["messages"][1]["tool_calls"][0]


def test_gemini_signature_survives_the_langchain_round_trip():
    from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
    from nullion.langchain_adapters import _chat_result_from_nullion_response, _nullion_messages_from_langchain_messages

    signed = {"google": {"thought_signature": "sig"}}
    message = _chat_result_from_nullion_response({"stop_reason": "tool_use", "content": [
        {"type": "tool_use", "id": "a", "name": "lookup", "input": {}, "extra_content": signed}]}).generations[0].message
    rows, _system = _nullion_messages_from_langchain_messages(
        [message], message_types=(AIMessage, HumanMessage, SystemMessage, ToolMessage))
    assert rows[0]["content"] == [
        {"type": "tool_use", "id": "a", "name": "lookup", "input": {}, "extra_content": signed}]


def test_deepseek_history_carries_reasoning_and_falls_back_when_it_was_not_kept():
    def respond(_request, body):
        incomplete = any(row["role"] == "assistant" and not row.get("reasoning_content") for row in body["messages"])
        if incomplete and body.get("thinking") != {"type": "disabled"}:
            return _reject(None, "The reasoning_content in the thinking mode must be passed back to the API.",
                           code="invalid_request_error")
        return _chat_reply()

    client, requests = _client(respond, provider="deepseek", model="deepseek-flash",
                               base_url="https://deepseek.test/v1", reasoning_effort="high")
    history = [*ASK, {"role": "assistant", "content": "earlier"}, *ASK]
    assert client.create(messages=history, tools=TOOLS)["stop_reason"] == "end_turn"
    assert requests[0][1]["messages"][1]["reasoning_content"] == ""
    assert "reasoning_effort" not in requests[1][1]
    client.create(messages=ASK, tools=TOOLS)
    assert requests[2][1]["reasoning_effort"] == "high"


@pytest.mark.parametrize("model,expected", [
    ("claude-opus-5-6", {"thinking": {"type": "adaptive"}, "output_config": {"effort": "high"}}),
    ("claude-sonnet-4-6", {"thinking": {"type": "adaptive"}, "output_config": {"effort": "high"}}),
    ("claude-haiku-4-5-20251001", {"thinking": {"type": "enabled", "budget_tokens": 3072}}),
])
def test_anthropic_thinking_by_model_and_unsigned_history(model, expected):
    sent = []
    api = SimpleNamespace(create=lambda **kw: sent.append(kw) or SimpleNamespace(stop_reason="end_turn", content=[]))
    AnthropicMessagesModelClient(client=SimpleNamespace(messages=api), model=model, reasoning_effort="high").create(
        messages=[*ASK, {"role": "assistant", "content": [
            {"type": "thinking", "text": "unsigned"},
            {"type": "tool_use", "id": "a", "name": "lookup", "input": {}, "extra_content": {"x": 1}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "a", "content": "x"}]}],
        tools=TOOLS)
    assert {k: sent[0][k] for k in ("thinking", "output_config") if k in sent[0]} == expected
    assert sent[0]["messages"][1]["content"] == [{"type": "tool_use", "id": "a", "name": "lookup", "input": {}}]


ACTIVE_CUSTOM = {"NULLION_MODEL_PROVIDER": "custom", "NULLION_OPENAI_API_KEY": "local-key",
                 "OPENAI_API_KEY": "local-key", "NULLION_OPENAI_BASE_URL": "http://127.0.0.1:9/v1",
                 "OPENAI_BASE_URL": "http://127.0.0.1:9/v1"}


@pytest.mark.parametrize("provider,url", [
    ("openai", "https://api.openai.com/v1/"), ("groq", "https://api.groq.com/openai/v1/"),
    ("openrouter", "https://openrouter.ai/api/v1/")])
def test_another_provider_never_inherits_the_active_endpoint_or_key(provider, url, monkeypatch):
    monkeypatch.setenv("OPENAI_BASE_URL", ACTIVE_CUSTOM["OPENAI_BASE_URL"])
    env = provider_environment(provider, "m", api_key="sk-selected", environ=ACTIVE_CUSTOM)
    client = build_model_client_from_settings(load_settings(env=env))
    assert str(client.client.base_url) == url
    assert client.client.api_key == "sk-selected"
    keyless = provider_environment(provider, "m", environ=ACTIVE_CUSTOM)
    assert load_settings(env=keyless).model.openai_api_key is None


def test_saved_endpoint_and_active_endpoint_are_kept():
    stored = {"provider": "custom", "keys": {"openai": "sk-o"}, "base_urls": {"openai": "https://proxy.test/v1"}}
    env = provider_environment("openai", "m", stored=stored, environ=ACTIVE_CUSTOM)
    assert (env["NULLION_OPENAI_BASE_URL"], env["NULLION_OPENAI_API_KEY"]) == ("https://proxy.test/v1", "sk-o")
    env = provider_environment("custom", "m", stored=stored, environ=ACTIVE_CUSTOM)
    assert env["NULLION_OPENAI_BASE_URL"] == ACTIVE_CUSTOM["NULLION_OPENAI_BASE_URL"]


def test_endpoint_from_an_environment_that_names_no_provider():
    unnamed = {k: v for k, v in ACTIVE_CUSTOM.items() if k != "NULLION_MODEL_PROVIDER"}
    stored = {"provider": "codex", "keys": {"codex": "token"}}
    custom = load_settings(env=provider_environment("custom", "m", stored=stored, environ=unnamed)).model
    assert (custom.openai_base_url, custom.openai_api_key) == (ACTIVE_CUSTOM["OPENAI_BASE_URL"], "local-key")
    env = provider_environment("openai", "m", api_key="sk-o", stored=stored, environ=unnamed)
    assert load_settings(env=env).model.openai_base_url is None


def test_custom_provider_without_an_endpoint_never_calls_openai():
    settings = load_settings(env={"NULLION_MODEL_PROVIDER": "custom", "NULLION_MODEL": "m", "OPENAI_API_KEY": "k"})
    with pytest.raises(ModelClientConfigurationError, match="Base URL"):
        build_model_client_from_settings(settings)


def test_openrouter_sign_in_uses_pkce(monkeypatch):
    import base64
    import hashlib
    import io
    import threading
    from urllib.parse import parse_qs, urlparse
    from urllib.request import urlopen as real_urlopen

    from nullion import auth

    opened, exchanged = {}, {}

    def browser(url):
        opened.update({k: v[0] for k, v in parse_qs(urlparse(url).query).items()})
        threading.Thread(target=lambda: real_urlopen(opened["callback_url"] + "?code=abc", timeout=5).read()).start()
        return True

    def exchange(request, timeout):
        exchanged.update(json.loads(request.data))
        return io.BytesIO(b'{"key": "sk-or-test"}')

    monkeypatch.setattr(auth.webbrowser, "open", browser)
    monkeypatch.setattr(auth.urllib.request, "urlopen", exchange)
    assert auth._openrouter_oauth() == "sk-or-test"
    assert opened["code_challenge_method"] == exchanged["code_challenge_method"] == "S256"
    assert exchanged["code"] == "abc"
    digest = hashlib.sha256(exchanged["code_verifier"].encode()).digest()
    assert opened["code_challenge"] == base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
    assert "code_verifier" not in opened


@pytest.mark.parametrize("edit", [False, True])
def test_openrouter_images_use_the_images_api(monkeypatch, tmp_path, edit):
    import io

    from nullion import providers

    source = tmp_path / "in.png"
    source.write_bytes(b"in")
    sent = []

    def urlopen(request, timeout):
        sent.append((request.full_url, json.loads(request.data)))
        return io.BytesIO(b'{"data": [{"b64_json": "b3V0"}]}')

    monkeypatch.setattr(providers.urllib.request, "urlopen", urlopen)
    output = tmp_path / "out.png"
    providers._openrouter_image_generate("k", "openai/gpt-image-2.6-flare", "cat", str(output), "2048x2048",
                                         source_path=str(source) if edit else None)
    url, body = sent[0]
    assert url == "https://openrouter.ai/api/v1/images"
    assert (body["aspect_ratio"], body["resolution"]) == ("1:1", "2K")
    assert not {"messages", "modalities"} & body.keys()
    assert ("input_references" in body) is edit
    assert output.read_bytes() == b"out"


def _media_sdk(monkeypatch, reply):
    import openai

    from nullion import providers

    sent = []

    def handler(request):
        sent.append(request)
        return httpx.Response(200, json=reply)

    monkeypatch.setattr(openai, "OpenAI", lambda **kw: OpenAI(
        **kw, http_client=httpx.Client(transport=httpx.MockTransport(handler))))
    monkeypatch.setattr(providers, "_provider_key_for_media", lambda _provider: "sk-test")
    return providers, sent


@pytest.mark.parametrize("edit", [False, True])
def test_xai_images_use_ratio_and_json_edits(monkeypatch, tmp_path, edit):
    providers, sent = _media_sdk(monkeypatch, {"created": 1, "data": [{"b64_json": "b3V0"}]})
    source = tmp_path / "in.png"
    source.write_bytes(b"in")
    output = tmp_path / "out.png"
    providers._model_image_generate("xai", "grok-imagine-image-2.0", "cat", str(output), "1920x1080",
                                    source_path=str(source) if edit else None)
    body = json.loads(sent[0].content)
    assert sent[0].url.path == ("/v1/images/edits" if edit else "/v1/images/generations")
    assert body["aspect_ratio"] == "16:9" and "size" not in body
    assert ("image" in body) is edit
    assert output.read_bytes() == b"out"


@pytest.mark.parametrize("model,field", [("gpt-transcribe", 'name="languages[]"'), ("whisper-1", 'name="language"')])
def test_transcription_language_field_matches_the_model(monkeypatch, tmp_path, model, field):
    providers, sent = _media_sdk(monkeypatch, {"text": "hello"})
    audio = tmp_path / "a.wav"
    audio.write_bytes(b"RIFF")
    assert providers._model_audio_transcribe("openai", model, str(audio), "en")["text"] == "hello"
    content = sent[0].read().decode(errors="replace")
    assert field in content
    assert content.count('name="language') == 1


@pytest.mark.asyncio
async def test_pool_without_a_shared_client_uses_the_configured_provider(monkeypatch):
    from nullion.warm_pool import SharedResources

    for name, value in {**ACTIVE_CUSTOM, "NULLION_MODEL": "local"}.items():
        monkeypatch.setenv(name, value)
    SharedResources.reset()
    client = await SharedResources.get_client()
    SharedResources.reset()
    assert (client.provider, client.model, client.client.base_url.host) == ("custom", "local", "127.0.0.1")


ROOT_RULES = {"oneOf", "anyOf", "allOf", "enum", "const", "not"}


def _tools_with_root_rules():
    """Every built-in tool, a personal task and the shapes that an added connection can bring."""
    foreign = {
        "only_rules": {"oneOf": [{"required": ["a"]}, {"required": ["b"]}]},
        "all_rules": {"type": "object", "properties": {"a": {"anyOf": [{"type": "string"}, {"type": "null"}]}},
                      "allOf": [{"required": ["a"]}], "not": {"required": ["b"]}},
    }
    task = _SPECS["personal_task_save"].input_schema
    return [{"name": name, "description": f"About {name}", "input_schema": schema}
            for name, schema in {**_default_tool_schemas(), "personal_task_save": task, **foreign}.items()]


def _refusal(schemas, message):
    """Refuse like the real service: one such root refuses the whole request."""
    if any(ROOT_RULES & schema.keys() or schema.get("type") != "object" for schema in schemas):
        return {"type": "error", "error": {
            "type": "invalid_request_error", "message": message, "code": "invalid_function_parameters"}}
    return None


def _sent_by(service, tools):
    sent = []
    if service == "anthropic":
        def respond(request):
            sent.extend((tool["name"], tool["description"], tool["input_schema"]) for tool in json.loads(request.content)["tools"])
            refusal = _refusal([row[2] for row in sent],
                "tools.7.custom.input_schema: input_schema does not support oneOf, allOf, or anyOf at the top level")
            return httpx2.Response(400 if refusal else 200, json=refusal or {
                "id": "m", "type": "message", "role": "assistant", "model": "claude-opus-4-6", "stop_reason": "end_turn",
                "stop_sequence": None, "content": [{"type": "text", "text": "ok"}],
                "usage": {"input_tokens": 1, "output_tokens": 1}})
        sdk = Anthropic(api_key="sk-test", max_retries=0, http_client=httpx2.Client(transport=httpx2.MockTransport(respond)))
        client = AnthropicMessagesModelClient(client=sdk, model="claude-opus-4-6")
    else:
        def respond(_request, body):
            rows = [tool.get("function", tool) for tool in body["tools"]]
            sent.extend((row["name"], row["description"], row["parameters"]) for row in rows)
            if refusal := _refusal([row[2] for row in sent], "schema must have type 'object' and not have 'oneOf'"):
                return httpx.Response(400, json=refusal)
            return _response({"type": "message", "id": "m", "role": "assistant", "status": "completed", "content": [
                {"type": "output_text", "text": "ok", "annotations": []}]}) if service == "openai" else _chat_reply()
        client, _ = _client(respond, provider=service, model="gpt-4o",
                            base_url=None if service == "openai" else "https://openrouter.ai/api/v1")
    result = client.create(messages=ASK, tools=tools)
    assert result["content"] == [{"type": "text", "text": "ok"}]
    return {name: (description, schema) for name, description, schema in sent}


@pytest.mark.parametrize("service", ["anthropic", "openai", "openrouter"])
def test_a_rule_at_the_root_of_a_tool_never_refuses_the_request(service):
    tools = _tools_with_root_rules()
    before = deepcopy(tools)
    sent = _sent_by(service, tools)
    assert tools == before and sent.keys() == {tool["name"] for tool in tools}
    moved = 0
    for tool in tools:
        description, schema = sent[tool["name"]]
        rules = {key: value for key, value in tool["input_schema"].items() if key in ROOT_RULES}
        if not rules:
            assert (description, schema) == (tool["description"], tool["input_schema"])
            continue
        moved += 1
        assert description.startswith(tool["description"])
        assert json.loads(description.split("JSON Schema rule: ")[1]) == rules
        assert {"type": "object", **tool["input_schema"]} == {**schema, **rules}
    assert moved >= 8


def test_the_chatgpt_sign_in_keeps_the_schema_it_accepts():
    tools = _tools_with_root_rules()
    assert {tool["name"]: tool["parameters"] for tool in CodexResponsesModelClient._to_tools(tools)} == {
        tool["name"]: tool["input_schema"] for tool in tools}
