"""Streamable HTTP details for MCP servers reached through connector_request."""

from __future__ import annotations

import base64
import json
import threading
import time
from collections.abc import Mapping

from cachetools import TTLCache

_PROTOCOL_META = "io.modelcontextprotocol/protocolVersion"
_NAME_FIELDS = {"tools/call": "name", "prompts/get": "name", "resources/read": "uri"}
_SESSIONS: TTLCache = TTLCache(256, 3600)
_SESSIONS_LOCK = threading.Lock()


def is_mcp_message(message: object) -> bool:
    """A JSON-RPC 2.0 request or notification is structured evidence of MCP."""
    return isinstance(message, Mapping) and message.get("jsonrpc") == "2.0" and isinstance(message.get("method"), str)


def _header_text(value: str) -> str:
    plain = value.isascii() and value.isprintable() and value == value.strip()
    if plain and not (value.startswith("=?base64?") and value.endswith("?=")):
        return value
    return f"=?base64?{base64.b64encode(value.encode('utf-8')).decode('ascii')}?="


def mcp_request_headers(message: Mapping, session_key: object) -> dict[str, str]:
    method = message["method"]
    params = message.get("params")
    params = params if isinstance(params, Mapping) else {}
    headers = {"Accept": "application/json, text/event-stream", "Mcp-Method": _header_text(method)}
    name = params.get(_NAME_FIELDS.get(method, ""))
    if isinstance(name, str) and name:
        headers["Mcp-Name"] = _header_text(name)
    with _SESSIONS_LOCK:
        if method == "initialize":
            _SESSIONS.pop(session_key, None)
        session_id, version = _SESSIONS.get(session_key, (None, None))
    meta = params.get("_meta")
    declared = meta.get(_PROTOCOL_META) if isinstance(meta, Mapping) else None
    version = declared if isinstance(declared, str) and declared else version
    if version:
        headers["MCP-Protocol-Version"] = _header_text(version)
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    return headers


def remember_mcp_session(message: Mapping, session_key: object, response_headers, payload: object) -> None:
    """Keep the session the server opened, so later calls on this connection join it."""
    if message["method"] != "initialize" or not isinstance(payload, Mapping):
        return
    result = payload.get("result")
    if not isinstance(result, Mapping):
        return
    version = result.get("protocolVersion")
    with _SESSIONS_LOCK:
        _SESSIONS[session_key] = (response_headers.get("Mcp-Session-Id"), version if isinstance(version, str) else None)


def forget_mcp_session(session_key: object) -> None:
    with _SESSIONS_LOCK:
        _SESSIONS.pop(session_key, None)


def read_mcp_event_stream(response, message: Mapping, *, timeout: float, max_bytes: int = 1_000_000) -> dict:
    """Return the reply to this request. The server may leave the stream open afterwards."""
    deadline = time.monotonic() + timeout
    remaining = max_bytes
    data: list[str] = []
    while True:
        if time.monotonic() > deadline:
            raise TimeoutError("The MCP server did not answer in time.")
        line = response.readline(remaining + 1)
        remaining -= len(line)
        if remaining < 0:
            raise RuntimeError(f"The MCP response exceeded the {max_bytes}-byte limit.")
        text = line.decode("utf-8", "replace").rstrip("\r\n")
        if text.startswith("data:"):
            data.append(text[5:].removeprefix(" "))
        elif not text:
            if data:
                try:
                    event = json.loads("\n".join(data))
                except json.JSONDecodeError:
                    event = None
                data = []
                if isinstance(event, dict) and event.get("id") == message.get("id") and (
                        "result" in event or "error" in event):
                    return event
            if not line:
                raise RuntimeError("The MCP server closed the stream without answering the request.")
