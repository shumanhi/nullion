"""A thinking Mistral model answers with a list of parts. The user sees only its text."""
from types import SimpleNamespace as NS

import httpx
import pytest
from hypothesis import given, strategies as st

from nullion.model_clients import OpenAIChatCompletionsModelClient as Client

THINKING = {"type": "thinking", "thinking": [{"type": "text", "text": "Let me look."}]}


def blocks(content, calls=()):
    return Client._content_blocks_from_choice(NS(finish_reason="stop", message=NS(content=content, tool_calls=list(calls))))


def test_the_real_library_response_becomes_a_plain_answer():
    """The wire answer goes through the real OpenAI library."""
    openai = pytest.importorskip("openai")
    sent = []

    def answer(request):
        sent.append(request)
        return httpx.Response(200, json={"id": "1", "object": "chat.completion", "created": 1, "model": "m",
            "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": [
                THINKING, {"type": "text", "text": "17 × 23 "}, {"type": "text", "text": "= 391"}]}}]})
    with httpx.Client(transport=httpx.MockTransport(answer)) as http:
        service = openai.OpenAI(api_key="test", base_url="https://mistral.invalid/v1", http_client=http)
        result = Client(client=service, model="mistral-small-latest", provider="mistral").create(
            messages=[{"role": "user", "content": "17 × 23?"}], tools=[])
    assert len(sent) == 1 and result["stop_reason"] == "end_turn"
    assert result["content"] == [{"type": "thinking", "text": "Let me look."}, {"type": "text", "text": "17 × 23 = 391"}]


def test_a_tool_call_next_to_parts_stays_a_tool_call():
    call = NS(id="c", function=NS(name="look", arguments="{}"))
    stop, content = blocks([THINKING], [call])
    assert stop == "tool_use" and [block["type"] for block in content] == ["thinking", "tool_use"]


PART = st.one_of(st.builds(lambda text: {"type": "text", "text": text}, st.text(max_size=20)), st.just(THINKING),
                 st.sampled_from([{"type": "reference", "reference_ids": [1]}, {"type": "text", "text": None}, "odd", None]))


@given(st.lists(PART, max_size=6))
def test_any_list_of_parts_shows_exactly_its_texts(parts):
    expected = "".join(part["text"] or "" for part in parts if isinstance(part, dict) and part["type"] == "text")
    shown = "".join(block["text"] for block in blocks(parts)[1] if block["type"] == "text")
    assert shown == expected


@given(st.one_of(st.none(), st.text(max_size=60)))
def test_a_plain_answer_stays_as_it_is(text):
    assert blocks(text)[1] == ([{"type": "text", "text": text}] if text else [])
