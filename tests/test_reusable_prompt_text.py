"""Follow-up calls keep their start identical, and Claude is asked to reuse it."""
import json
from dataclasses import replace

import anthropic
import pytest

try:
    import httpx2 as httpx  # current SDK releases
except ImportError:
    import httpx

from nullion.model_clients import AnthropicMessagesModelClient
from nullion.research_budget import ResearchBudget, prepare_model_request

TOOLS = [{"name": "lookup", "description": "Look up", "input_schema": {"type": "object", "properties": {}}}]
ASK = [{"role": "user", "content": "你好"}]


def _claude(refuse=(), wording="Extra inputs are not permitted"):
    requests = []

    def answer(request):
        body = json.loads(request.content)
        requests.append(body)
        for name in refuse:
            if name in body:
                return httpx.Response(400, json={"type": "error", "error": {
                    "type": "invalid_request_error", "message": f"{name}: {wording}"}})
        return httpx.Response(200, json={
            "id": "m", "type": "message", "role": "assistant", "model": "claude-opus-5-6",
            "content": [{"type": "text", "text": "ok"}], "stop_reason": "end_turn", "stop_sequence": None,
            "usage": {"input_tokens": 10, "output_tokens": 2, "cache_read_input_tokens": 90,
                      "cache_creation_input_tokens": 0}})

    sdk = anthropic.Anthropic(api_key="test", max_retries=0,
                              http_client=httpx.Client(transport=httpx.MockTransport(answer)))
    return AnthropicMessagesModelClient(client=sdk, model="claude-opus-5-6", reasoning_effort="low"), requests


def test_claude_reuses_tool_work_but_not_a_single_answer():
    client, requests = _claude()
    reply = client.create(messages=ASK, tools=TOOLS, system="rules")
    assert requests[0]["cache_control"] == {"type": "ephemeral"}
    assert reply["usage"]["cached_input_tokens"] == 90 and reply["usage"]["input_tokens"] == 100
    client.create(messages=ASK, tools=[], system="rules")
    assert "cache_control" not in requests[1]


@pytest.mark.parametrize("refuse", [("cache_control",), ("cache_control", "thinking"), ("thinking",)])
def test_an_endpoint_that_refuses_an_option_still_answers(refuse):
    client, requests = _claude(refuse)
    assert client.create(messages=ASK, tools=TOOLS)["content"][0]["text"] == "ok"
    assert len(requests) == 1 + len(refuse)
    assert ("cache_control" in requests[-1]) == ("cache_control" not in refuse)
    assert ("thinking" in requests[-1]) == ("thinking" not in refuse)
    if "cache_control" in refuse:
        # The next call does not try the refused option again, also from a copy of this client.
        requests.clear()
        replace(client, reasoning_effort=None).create(messages=ASK, tools=TOOLS)
        assert all("cache_control" not in request for request in requests)


def test_any_refusal_that_names_prompt_reuse_leaves_it_out():
    client, requests = _claude(("cache_control",), wording="only allowed on content blocks here")
    assert client.create(messages=ASK, tools=TOOLS)["content"][0]["text"] == "ok"
    assert len(requests) == 2 and "cache_control" not in requests[1]


def test_another_error_is_not_retried():
    client, requests = _claude()
    client.client = anthropic.Anthropic(api_key="test", max_retries=0, http_client=httpx.Client(
        transport=httpx.MockTransport(lambda request: requests.append(1) or httpx.Response(400, json={
            "type": "error", "error": {"type": "invalid_request_error", "message": "prompt is too long"}}))))
    with pytest.raises(anthropic.BadRequestError):
        client.create(messages=ASK, tools=TOOLS)
    assert len(requests) == 1


def test_research_instructions_stay_the_same_while_work_advances():
    budget = ResearchBudget()
    budget.activate()
    seen = set()
    for _ in range(4):
        request = {"system": "rules", "tools": TOOLS}
        prepare_model_request(request, budget)
        seen.add(request["system"])
        budget.native_calls += 3
    assert budget.model_calls == 4 and len(seen) == 1
    # The limits are still stated, and the runtime still enforces them.
    assert '"limits"' in seen.pop()
    budget.native_calls = budget.limits()["native_calls"]
    assert budget.writing()
