"""Decode complete model payloads before caller-specific schema checks."""

import json

_DECODER = json.JSONDecoder()


def structured_tool_call(response):
    """Read a single provider decision without interpreting any text alongside it."""
    if not isinstance(response, dict):
        return None
    blocks = response.get('content') or ()
    calls = [block for block in blocks if isinstance(block, dict) and block.get('type') == 'tool_use']
    if not calls:
        return None
    if (len(calls) != 1 or calls[0].get('input_error')
            or not isinstance(calls[0].get('name'), str) or not isinstance(payload := calls[0].get('input'), dict)):
        raise ValueError('The model did not return the requested structured tool payload.')
    return calls[0]['name'], payload


def structured_tool_payload(response, name):
    """Read one named provider tool result. Plain text supports older response fixtures."""
    choice = structured_tool_call(response)
    if choice is None:
        return None
    if choice[0] != name:
        raise ValueError('The model did not return the requested structured tool payload.')
    return choice[1]


def parse_model_json(raw, *, container=(dict, list), allow_trailing=False, strict_wrapper=False):
    """Accept a complete JSON container, optionally wrapped in prose or a fence."""
    text = str(raw or "").strip()
    if not text:
        return None

    try:
        payload = _DECODER.decode(text)
    except (ValueError, RecursionError):
        if strict_wrapper:
            if not (text.startswith("```") and text.endswith("```")):
                return None
            # Decode exactly one object. Markdown recovery may repair truncated
            # JSON or change escaped values, which is unsafe for a decision.
            body = text.removeprefix("```").removesuffix("```")
            if body[:4].casefold() == "json":
                body = body[4:]
            try:
                payload = _DECODER.decode(body.strip())
            except (ValueError, RecursionError):
                return None
        else:
            payload = _decode_wrapped_json(text, allow_trailing=allow_trailing)
    return payload if isinstance(payload, container) else None


def _decode_wrapped_json(text, *, allow_trailing):
    def decode(candidate):
        if candidate not in text:
            raise ValueError("The decoder changed the source payload")
        if allow_trailing and candidate.startswith(("{", "[")):
            return _DECODER.raw_decode(candidate)[0]
        return _DECODER.decode(candidate)

    if "```" in text:
        from langchain_core.utils.json import parse_json_markdown

        try:
            return parse_json_markdown(text, parser=decode)
        except (ValueError, RecursionError):
            pass

    start = next((index for index, char in enumerate(text) if char in "{["), None)
    if start is None:
        return None
    try:
        payload, end = _DECODER.raw_decode(text, start)
    except (ValueError, RecursionError):
        return None
    # Keep the legacy prose contract while letting the decoder find the
    # exact end, including quoted brackets and nested containers.
    closer = "}" if text[start] == "{" else "]"
    return payload if allow_trailing or closer not in text[end:] else None
