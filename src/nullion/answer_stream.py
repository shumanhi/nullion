"""Read one answer piece by piece on a connection that otherwise delivers it whole.

Nothing depends on it. If a provider or model can't send its answer form in usable pieces, the normal request follows
without an error. After a clear no, or two failures in a row, it isn't asked for pieces again until Nullion restarts.
"""
import json
import logging
import time
from types import SimpleNamespace

logger = logging.getLogger(__name__)


TOO_MANY = 2  # Failures in a row after which a model isn't asked for pieces any more.


class UnusableStream(Exception):
    """The pieces don't make up a complete answer."""


def answer_in_pieces(once, call, request, assemble, *, tell, extra, failures, model, timeout=None, abandoned=lambda: False):
    """The response to ``request``: from its pieces if the provider can send them, else from the normal call.

    ``once`` asks for the pieces without retries, and ``call`` sends the normal request. ``assemble`` puts the pieces
    together and passes on each new part of the first tool call and of the plain text. A refused key, a missing payment and the end of the time
    limit are raised as before. ``abandoned`` says that nobody waits for the answer any longer, so nothing is sent again.
    """
    from nullion.model_clients import ModelClientTimeoutError, is_model_timeout_error
    from nullion.turn_performance import current_turn_performance

    deadline = time.monotonic() + timeout if timeout else None

    def left():
        if deadline is None:
            return {}
        if (seconds := deadline - time.monotonic()) <= 0:
            raise ModelClientTimeoutError("The model request exceeded its timeout budget.")
        return {"timeout": seconds}

    opened = arrived = False

    def pieces(stream):
        nonlocal arrived
        for piece in stream:
            arrived = True
            left()  # A read limit alone starts again with each piece.
            yield piece

    try:
        stream = once(**{**request, **extra, "stream": True})
        opened = True
        try:
            tell("start")
            response, counted = assemble(pieces(stream), lambda name, text: tell("feed", name, text))
        finally:
            if callable(close := getattr(stream, "close", None)):
                close()
    except Exception as exc:
        status = getattr(exc, "status_code", None)
        if is_model_timeout_error(exc) or status in {401, 402}:
            raise
        if abandoned():
            raise
        remaining = left()
        if opened and (measurement := current_turn_performance()) is not None:
            # The provider ran it, but its count is lost. It's estimated, like any other call without a count.
            measurement.record({}, measurement.begin(request))
        response = call(**{**request, **remaining})
        # Only now is it certain that the pieces were the problem. A busy moment says nothing about them.
        refused = type(status) is int and 400 <= status < 500
        if status not in {408, 409, 429}:
            clear = refused or opened and not arrived and isinstance(exc, UnusableStream)
            failures[model] = TOO_MANY if clear else failures.get(model, 0) + 1
        logger.info("No answer in pieces from model %s (%s), used the normal request", model, type(exc).__name__)
        return response
    # The tokens of a request must stay countable.
    failures[model] = 0 if counted else TOO_MANY
    return response


def _parsed(arguments):
    try:
        value = json.loads(arguments or "{}")
    except ValueError as exc:
        raise UnusableStream("broken arguments") from exc
    if not isinstance(value, dict):
        raise UnusableStream("arguments are no object")
    return value


def responses_api(events, feed):
    """OpenAI's Responses API. Its last event holds the whole response."""
    names = {}
    for event in events:
        kind = getattr(event, "type", "")
        if kind == "response.output_item.added" and getattr(event.item, "type", None) == "function_call":
            names[event.output_index] = event.item.name
        elif kind == "response.output_text.delta":
            feed(None, event.delta)
        elif kind == "response.function_call_arguments.delta" and names and event.output_index == min(names):
            feed(names[event.output_index], event.delta)
        elif kind in {"response.completed", "response.incomplete", "response.failed", "response.cancelled"}:
            return event.response, getattr(event.response, "usage", None) is not None
    raise UnusableStream("no closing event")


def chat_completions(chunks, feed):
    """The chat format that OpenRouter, Gemini, Groq, Ollama and others share, with their small differences."""
    text, parts, thoughts, calls = [], [], {}, []
    finish = usage = None
    for chunk in chunks:
        usage = getattr(chunk, "usage", None) or usage
        for choice in (getattr(chunk, "choices", None) or ())[:1]:
            finish = getattr(choice, "finish_reason", None) or finish
            delta = getattr(choice, "delta", None)
            content = getattr(delta, "content", None)
            if isinstance(content, list):
                parts.extend(content)
            elif content:
                text.append(content)
                feed(None, content)
            for name in ("reasoning_content", "reasoning", "thinking"):
                if isinstance(value := getattr(delta, name, None), str):
                    thoughts.setdefault(name, []).append(value)
            for piece in getattr(delta, "tool_calls", None) or ():
                call_id, function = getattr(piece, "id", None), getattr(piece, "function", None)
                index, name = getattr(piece, "index", None), getattr(function, "name", None)
                known = next((call for call in reversed(calls) if index is None or call.index == index), None)
                # Some providers give several calls the same index. A new ID with a name starts a new call.
                if known is None or call_id and name and known.id and call_id != known.id:
                    known = SimpleNamespace(index=index, id=None, extra_content=None,
                                            function=SimpleNamespace(name=None, arguments=""))
                    calls.append(known)
                known.id = known.id or call_id
                known.function.name = known.function.name or name
                known.extra_content = getattr(piece, "extra_content", None) or known.extra_content
                if arguments := getattr(function, "arguments", None):
                    if not isinstance(arguments, str):
                        raise UnusableStream("arguments are no text")
                    known.function.arguments += arguments
                    if known is calls[0] and known.function.name:
                        feed(known.function.name, arguments)
    if finish is None or not (text or parts or calls):
        raise UnusableStream("no finished answer")
    for call in calls:
        if not call.id or not call.function.name:
            raise UnusableStream("a tool call without a name")
        if finish != "length":
            _parsed(call.function.arguments)
    if text and parts:
        parts.append({"type": "text", "text": "".join(text)})
    message = SimpleNamespace(content=parts or "".join(text), tool_calls=calls,
                              **{name: "".join(values) for name, values in thoughts.items()})
    return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason=finish)], usage=usage), usage is not None


def anthropic_messages(events, feed):
    """Claude's Messages API. Nothing checks the pieces of a tool call on the way, so a broken one is caught here."""
    blocks, arguments, usage = {}, {}, {}
    stop, finished = None, False

    def count(row):
        for name in ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"):
            if type(value := getattr(row, name, None)) is int:
                usage[name] = value  # Later counts are totals and replace earlier ones.

    for event in events:
        kind = getattr(event, "type", "")
        if kind == "message_start":
            count(event.message.usage)
        elif kind == "content_block_start":
            block = event.content_block
            blocks[event.index] = SimpleNamespace(**{name: getattr(block, name, None) for name in ("type", "id", "name")},
                text=getattr(block, "text", None) or "", thinking=getattr(block, "thinking", None) or "", input={})
            if block.type == "tool_use":
                arguments[event.index] = ""
        elif kind == "content_block_delta":
            block, delta = blocks[event.index], event.delta
            if delta.type == "text_delta":
                block.text += delta.text
                feed(None, delta.text)
            elif delta.type == "thinking_delta":
                block.thinking += delta.thinking
            elif delta.type == "input_json_delta" and event.index in arguments:
                arguments[event.index] += delta.partial_json
                if event.index == min(arguments):
                    feed(block.name, delta.partial_json)
        elif kind == "message_delta":
            stop = event.delta.stop_reason
            count(event.usage)
        elif kind == "message_stop":
            finished = True
    if not finished:  # A refusal is a finished answer without content.
        raise UnusableStream("no finished answer")
    for index, text in arguments.items():
        if stop == "tool_use":
            blocks[index].input = _parsed(text)
    return (SimpleNamespace(content=[blocks[index] for index in sorted(blocks)], stop_reason=stop, usage=SimpleNamespace(**usage)),
            "output_tokens" in usage)
