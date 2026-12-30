"""An answer that is followed while it is written is the same answer, on every connection that isn't the ChatGPT sign-in."""
import json
from types import SimpleNamespace

import anthropic
import openai
import pytest

from nullion.model_clients import (
    AnthropicMessagesModelClient,
    ModelClientTimeoutError,
    OpenAIChatCompletionsModelClient,
    clone_model_client_with_model,
    follow_tool_arguments,
)
from nullion.turn_performance import measure_turn_performance

FORM = [{"name": "final_answer", "description": "Submit", "input_schema": {"type": "object", "properties": {"answer": {"type": "string"}}}}]
ASK = [{"role": "user", "content": "Wann offen?"}]
WRITTEN = {"answer": "Sonntag 10-17.\n\nMontag zu – „immer“."}
TEXT = json.dumps(WRITTEN, ensure_ascii=False)
PIECES = [TEXT[at:at + 7] for at in range(0, len(TEXT), 7)]
# The network package of each library. A client of another one is refused, and the versions differ in what they use.
NETWORK = {library: getattr(library._base_client, "httpx2", None) or library._base_client.httpx for library in (openai, anthropic)}
CONNECTIONS = ["openai", "openrouter", "gemini", "groq", "mistral", "deepseek", "xai", "together", "ollama", "custom", "anthropic"]


class Reader:
    closed = False

    def __init__(self):
        self.starts, self.text, self.names = 0, "", set()

    def start(self):
        self.starts += 1

    def feed(self, name, delta):
        self.names.add(name)
        self.text += delta


def sse(events, *, broken=False, named=False, library=openai):
    httpx = NETWORK[library]
    body = "".join((f"event: {event['type']}\n" if named else "") + f"data: {json.dumps(event)}\n\n" for event in events)

    def chunks():
        yield body.encode()
        if broken:
            raise httpx.ReadError("synthetic")
    return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=chunks())


def reply(status, body):
    """A normal answer. The connection turns it into a response of its own library."""
    return status, body


def responses(streaming, *, pieces=PIECES, stop="completed", second=False, cut=None):
    calls = [{"type": "function_call", "id": "f", "call_id": "c", "name": "final_answer", "arguments": "".join(pieces), "status": "completed"}]
    calls += [{**calls[0], "id": "f2", "call_id": "c2"}] if second else []
    whole = {"id": "r", "object": "response", "created_at": 1, "model": "m", "status": stop, "output": calls, "parallel_tool_calls": True,
             "tool_choice": "auto", "tools": [], "usage": {"input_tokens": 9, "output_tokens": 4, "total_tokens": 13,
             "input_tokens_details": {"cached_tokens": 3}, "output_tokens_details": {"reasoning_tokens": 1}}}
    if not streaming:
        return reply(200, whole)
    events = [event for at, call in enumerate(calls) for event in (
        {"type": "response.output_item.added", "output_index": at, "item": {**call, "arguments": ""}},
        *({"type": "response.function_call_arguments.delta", "output_index": at, "item_id": call["id"], "delta": piece} for piece in pieces))]
    events.append({"type": f"response.{stop}", "response": whole})
    return sse([{**event, "sequence_number": at} for at, event in enumerate(events)][:cut], broken=cut is not None, named=True)


def chat(streaming, *, pieces=PIECES, stop="tool_calls", second=False, cut=None, index=True, usage=True, text=None):
    calls = [] if text else [{"id": f"c{at}", "type": "function", "function": {"name": "final_answer", "arguments": "".join(pieces)},
                              "extra_content": {"google": {"thought_signature": "s"}}} for at in range(2 if second else 1)]
    counts = {"prompt_tokens": 9, "completion_tokens": 4, "total_tokens": 13, "prompt_tokens_details": {"cached_tokens": 3}}
    base = {"id": "c", "created": 1, "model": "m"}
    if not streaming:
        return reply(200, {**base, "object": "chat.completion", "usage": counts, "choices": [{"index": 0, "finish_reason": stop,
            "message": {"role": "assistant", "content": text, "reasoning_content": "Hm. Ja.", **({"tool_calls": calls} if calls else {})}}]})

    def chunk(delta, finish=None):
        return {**base, "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
    rows = [chunk({"role": "assistant", "reasoning_content": part}) for part in ("Hm. ", "Ja.")] + ([chunk({"content": text})] if text else [])
    for at, call in enumerate(calls):
        place = {"index": at} if index else {}
        rows.append(chunk({"tool_calls": [{**place, **call, "function": {"name": "final_answer", "arguments": ""}}]}))
        rows += [chunk({"tool_calls": [{**place, "function": {"arguments": piece}}]}) for piece in pieces]
    rows += [chunk({}, stop)] + ([{**base, "object": "chat.completion.chunk", "choices": [], "usage": counts}] if usage else [])
    return sse(rows[:cut], broken=cut is not None)


def claude(streaming, *, pieces=PIECES, stop="tool_use", second=False, cut=None, empty=False):
    calls = [] if empty else [{"type": "tool_use", "id": f"c{at}", "name": "final_answer"} for at in range(2 if second else 1)]
    counts = {"input_tokens": 9, "cache_read_input_tokens": 3, "cache_creation_input_tokens": 2}
    base = {"id": "m", "type": "message", "role": "assistant", "model": "claude", "stop_sequence": None}
    if not streaming:
        value = json.loads("".join(pieces)) if stop == "tool_use" else {}
        return reply(200, {**base, "stop_reason": stop, "usage": {**counts, "output_tokens": 4}, "content": [] if empty else [
            {"type": "thinking", "thinking": "Hm. Ja.", "signature": "s"}, *({**call, "input": value} for call in calls)]})
    events = [{"type": "message_start", "message": {**base, "content": [], "stop_reason": None, "usage": {**counts, "output_tokens": 1}}},
              *(() if empty else ({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": "", "signature": ""}},
              *({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": part}} for part in ("Hm. ", "Ja.")),
              {"type": "content_block_stop", "index": 0}))]
    for at, call in enumerate(calls, 1):
        events += [{"type": "content_block_start", "index": at, "content_block": {**call, "input": {}}},
                   *({"type": "content_block_delta", "index": at, "delta": {"type": "input_json_delta", "partial_json": piece}} for piece in pieces),
                   {"type": "content_block_stop", "index": at}]
    events += [{"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": None}, "usage": {"output_tokens": 4}}, {"type": "message_stop"}]
    return sse(events[:cut], broken=cut is not None, named=True, library=anthropic)


def connect(provider, respond, max_retries=0):
    """A real client of the provider's own library. Only the network is replaced."""
    asked = []

    def handler(request):
        body = json.loads(request.content)
        asked.append(body)
        answer = respond(body)
        return httpx.Response(answer[0], json=answer[1]) if isinstance(answer, tuple) else answer
    httpx = NETWORK[anthropic if provider == "anthropic" else openai]
    http = httpx.Client(transport=httpx.MockTransport(handler))
    if provider == "anthropic":
        return AnthropicMessagesModelClient(client=anthropic.Anthropic(api_key="k", http_client=http, max_retries=max_retries), model="claude-opus-5-6"), asked
    address = "https://api.openai.com/v1" if provider == "openai" else "https://models.test/v1"
    return OpenAIChatCompletionsModelClient(client=openai.OpenAI(api_key="k", base_url=address, http_client=http, max_retries=max_retries),
                                            model="m", provider=provider), asked


def maker(provider):
    return {"openai": responses, "anthropic": claude}.get(provider, chat)


def ask(client, reader=None, **options):
    with follow_tool_arguments(reader):
        return client.create(messages=ASK, tools=FORM, **options)


@pytest.mark.parametrize("second", [False, True])
@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_followed_answer_is_the_same_answer(provider, second):
    client, asked = connect(provider, lambda body: maker(provider)(body.get("stream"), second=second))
    whole, reader = ask(client), Reader()
    followed = ask(client, reader, timeout=30)
    assert followed == whole and len([block for block in whole["content"] if block["type"] == "tool_use"]) == 1 + second
    assert whole["usage"]["output_tokens"] == 4 and whole["usage"]["cached_input_tokens"] == 3
    # Only the first form is read along, whole and in order.
    assert (reader.starts, reader.text, reader.names) == (1, TEXT, {"final_answer"})
    assert [bool(body.get("stream")) for body in asked] == [False, True]


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_request_that_nobody_follows_stays_as_it_was(provider):
    client, asked = connect(provider, lambda body: maker(provider)(False))
    ask(client)
    assert not {"stream", "stream_options"} & asked[0].keys() and "eager_input_streaming" not in json.dumps(asked[0])


@pytest.mark.parametrize("provider", CONNECTIONS)
@pytest.mark.parametrize("status", [400, 404, 422])
def test_a_provider_that_refuses_is_asked_as_before_and_only_once(provider, status):
    client, asked = connect(provider, lambda body: reply(status, {"error": {"message": "Your organization must be verified to stream",
        "param": "stream", "code": "unsupported_value"}}) if body.get("stream") else maker(provider)(False))
    whole, reader = ask(client), Reader()
    assert [ask(client, reader), ask(clone_model_client_with_model(client, client.model), reader)] == [whole, whole]
    assert [bool(body.get("stream")) for body in asked] == [False, True, False, False] and not reader.text
    # The normal request after a refusal is the one from before.
    assert asked[0] == asked[2] == asked[3]


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_form_in_one_piece_is_fine(provider):
    client, asked = connect(provider, lambda body: maker(provider)(body.get("stream"), pieces=[TEXT]))
    assert ask(client, Reader()) == ask(client) and len(asked) == 2


def test_an_answer_without_a_form_is_fine():
    client, asked = connect("ollama", lambda body: chat(body.get("stream"), stop="stop", text="Sonntag offen."))
    reader = Reader()
    assert ask(client, reader) == ask(client) and len(asked) == 2
    # Plain words come without a name, so no form can take them for its own.
    assert (reader.text, reader.names) == ("Sonntag offen.", {None})


@pytest.mark.parametrize("cut", [1, 7])
@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_broken_connection_costs_one_normal_request_and_is_not_held_against_the_model(provider, cut):
    client, asked = connect(provider, lambda body: maker(provider)(body.get("stream"), cut=cut if len(asked) == 2 else None))
    whole, reader = ask(client), Reader()
    with measure_turn_performance() as measurement:
        assert ask(client, reader) == whole
    # The broken call ran too. Its own count is lost, so the total says that it is estimated.
    assert measurement.totals()["model_calls"] == 2 and measurement.totals()["estimated_tokens"] > 0
    assert bool(reader.text) is (cut == 7)
    assert ask(client, reader) == whole and [bool(body.get("stream")) for body in asked] == [False, True, False, True]


@pytest.mark.parametrize("pieces", [['{"answer": "Sonn', 'tag"'], ["[1, 2]"]])
@pytest.mark.parametrize("provider", ["groq", "anthropic"])
def test_one_unreadable_form_is_a_bad_moment_and_two_in_a_row_are_not(provider, pieces):
    bad = [True, False, True, True]
    client, asked = connect(provider, lambda body: maker(provider)(True, pieces=pieces if bad.pop(0) else PIECES) if body.get("stream") else maker(provider)(False))
    whole = ask(client)
    assert all(ask(client, Reader()) == whole for _ in range(5))
    # Unreadable, usable (the count starts again), unreadable twice, and then nobody asks for pieces any more.
    assert [bool(body.get("stream")) for body in asked] == [False, True, False, True, True, False, True, False, False]


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_server_that_ignores_the_wish_is_asked_only_once(provider):
    client, asked = connect(provider, lambda body: maker(provider)(False))
    whole, reader = ask(client), Reader()
    assert [ask(client, reader), ask(client, reader)] == [whole, whole] and not reader.text
    assert [bool(body.get("stream")) for body in asked] == [False, True, False, False]


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_server_that_fails_with_pieces_costs_two_answers_an_extra_request(provider):
    client, asked = connect(provider, lambda body: reply(500, {"error": {"message": "no"}}) if body.get("stream") else maker(provider)(False))
    assert len({json.dumps(ask(client, Reader())) for _ in range(3)}) == 1
    assert [bool(body.get("stream")) for body in asked] == [True, False, True, False, False]


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_refused_key_is_raised_at_once(provider):
    client, asked = connect(provider, lambda body: reply(401, {"error": {"message": "no"}}))
    with pytest.raises((openai.APIStatusError, anthropic.APIStatusError)):
        ask(client, Reader())
    assert len(asked) == 1


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_a_full_allowance_is_no_missing_feature(provider):
    busy = [True]
    client, asked = connect(provider, lambda body: reply(429, {"error": {"message": "no"}}) if busy else maker(provider)(body.get("stream")))
    for _ in range(3):
        with pytest.raises((openai.APIStatusError, anthropic.APIStatusError)):
            ask(client, Reader())
    # The normal request decides, with the library's own retries, as before.
    assert [bool(body.get("stream")) for body in asked] == [True, False] * 3
    busy.clear()
    ask(client, reader := Reader())
    assert reader.text == TEXT


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_only_the_normal_request_is_retried_by_the_library(provider):
    client, asked = connect(provider, lambda body: reply(500, {"error": {"message": "no"}}), max_retries=1)
    with pytest.raises((openai.APIStatusError, anthropic.APIStatusError)):
        ask(client, Reader())
    assert [bool(body.get("stream")) for body in asked] == [True, False, False]


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_nothing_is_sent_again_when_nobody_waits_any_more(provider):
    reader = Reader()

    def respond(body):
        reader.closed = True
        return maker(provider)(True, cut=7)
    client, asked = connect(provider, respond)
    with pytest.raises(Exception):
        ask(client, reader)
    assert len(asked) == 1


def test_a_plan_nobody_waits_for_is_not_sent_again():
    from nullion.agent_turn.early_search import PlanReader

    reader = PlanReader("final_answer", lambda fields: None)

    def respond(body):
        reader.close()
        return maker("openai")(True, cut=7)
    client, asked = connect("openai", respond)
    with pytest.raises(Exception):
        ask(client, reader)
    assert len(asked) == 1


def test_a_refusal_of_claude_stays_a_finished_answer():
    client, asked = connect("anthropic", lambda body: claude(body.get("stream"), stop="refusal", empty=True))
    assert ask(client, Reader()) == ask(client) and len(asked) == 2


@pytest.mark.parametrize("library", [openai, anthropic])
def test_a_timeout_is_known_from_every_network_package(library):
    from nullion.model_clients import is_model_timeout_error

    assert is_model_timeout_error(NETWORK[library].ReadTimeout("synthetic")) and not is_model_timeout_error(NETWORK[library].ReadError("synthetic"))


@pytest.mark.parametrize("provider", CONNECTIONS)
def test_the_time_limit_holds_for_the_whole_answer(monkeypatch, provider):
    from nullion import answer_stream

    clock = [0.0]
    monkeypatch.setattr(answer_stream, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    class Slow(Reader):
        def feed(self, name, delta):
            super().feed(name, delta)
            clock[0] += 4

    client, asked = connect(provider, lambda body: maker(provider)(body.get("stream")))
    with pytest.raises(ModelClientTimeoutError):
        ask(client, Slow(), timeout=10)
    assert len(asked) == 1
    ask(client, reader := Reader())
    assert reader.text == TEXT


@pytest.mark.parametrize(("provider", "stop"), [("openai", "incomplete"), ("groq", "length"), ("anthropic", "max_tokens")])
def test_a_cut_off_form_stays_a_cut_off_form(provider, stop):
    client, _ = connect(provider, lambda body: maker(provider)(body.get("stream"), pieces=PIECES[:3], stop=stop))
    whole, followed = ask(client), ask(client, Reader())
    assert followed == whole and followed["completion"]["status"] == "incomplete"


def test_calls_without_a_place_in_the_list_are_kept_apart():
    client, _ = connect("gemini", lambda body: chat(body.get("stream"), second=True, index=False))
    assert ask(client, Reader()) == ask(client)


def test_a_provider_without_a_count_is_followed_only_once():
    client, asked = connect("custom", lambda body: chat(body.get("stream"), usage=False))
    assert ask(client, Reader())["content"] == ask(client, Reader())["content"]
    assert [bool(body.get("stream")) for body in asked] == [True, False]


@pytest.mark.parametrize("provider", ["openai", "anthropic"])
def test_plain_words_are_read_along_in_order(provider):
    words = ["Sonntag 10-17.\n", "\nMontag zu ", "– „immer“."]

    def answer(body):
        if provider == "openai":
            message = {"type": "message", "id": "t", "role": "assistant", "status": "completed",
                       "content": [{"type": "output_text", "text": "".join(words), "annotations": []}]}
            whole = {"id": "r", "object": "response", "created_at": 1, "model": "m", "status": "completed", "output": [message],
                     "parallel_tool_calls": True, "tool_choice": "auto", "tools": [], "usage": {"input_tokens": 9, "output_tokens": 4,
                     "total_tokens": 13, "input_tokens_details": {"cached_tokens": 3}, "output_tokens_details": {"reasoning_tokens": 1}}}
            if not body.get("stream"):
                return reply(200, whole)
            events = [*({"type": "response.output_text.delta", "output_index": 0, "content_index": 0, "item_id": "t", "delta": word,
                         "logprobs": []} for word in words), {"type": "response.completed", "response": whole}]
            return sse([{**event, "sequence_number": at} for at, event in enumerate(events)], named=True)
        base = {"id": "m", "type": "message", "role": "assistant", "model": "claude", "stop_sequence": None}
        if not body.get("stream"):
            return reply(200, {**base, "stop_reason": "end_turn", "usage": {"input_tokens": 9, "output_tokens": 4},
                               "content": [{"type": "text", "text": "".join(words)}]})
        return sse([{"type": "message_start", "message": {**base, "content": [], "stop_reason": None, "usage": {"input_tokens": 9, "output_tokens": 1}}},
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
                    *({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": word}} for word in words),
                    {"type": "content_block_stop", "index": 0},
                    {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": {"output_tokens": 4}},
                    {"type": "message_stop"}], named=True, library=anthropic)

    client, asked = connect(provider, answer)
    reader = Reader()
    assert ask(client, reader) == ask(client) and len(asked) == 2
    assert (reader.text, reader.names) == ("".join(words), {None})
