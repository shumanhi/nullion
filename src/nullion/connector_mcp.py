"""Streamable HTTP details for MCP servers reached through connector_request."""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
import threading
import time
import urllib.error
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from email.message import Message
from urllib.parse import quote

from cachetools import TTLCache

from nullion.policy import MCP_TOOL_PREFIX

logger = logging.getLogger(__name__)

# From this revision on there is no handshake or session: every request describes itself.
STATELESS_VERSION = "2026-07-28"
_HANDSHAKE_VERSION = "2025-11-25"
_CLIENT = {"name": "nullion", "version": "1"}
_META = "io.modelcontextprotocol/"
_PROTOCOL_META = _META + "protocolVersion"
_HEADER_MISMATCH, _UNSUPPORTED_VERSION = -32020, -32022
_MAX_TOOL_PAGES = 20
# These only connect or read what the server offers. Running a tool is never one of them.
MCP_READ_METHODS = frozenset({
    "initialize", "notifications/initialized", "ping", "server/discover", "tools/list", "prompts/list", "prompts/get",
    "resources/list", "resources/templates/list", "resources/read"})
_NAME_FIELDS = {"tools/call": "name", "prompts/get": "name", "resources/read": "uri"}
_SESSIONS: TTLCache = TTLCache(256, 3600)
_TOOL_HEADERS: TTLCache = TTLCache(2048, 3600)
_SESSIONS_LOCK = threading.Lock()


class McpStreamEnded(RuntimeError):
    """The server accepted the request but its answer never arrived."""


def is_mcp_message(message: object) -> bool:
    """A JSON-RPC 2.0 request or notification is structured evidence of MCP."""
    return isinstance(message, Mapping) and message.get("jsonrpc") == "2.0" and isinstance(message.get("method"), str)


_TOOL_NAME = re.compile(r"[A-Za-z0-9_.-]{1,128}")


def tool_call_problem(message: Mapping) -> str | None:
    """Why this tools/call can't be sent. The name also names a permission, so only plain ones are accepted."""
    params = message.get("params")
    params = params if isinstance(params, Mapping) else {}
    if not isinstance(params.get("name"), str) or not _TOOL_NAME.fullmatch(params["name"]):
        return "params.name must be the exact name of one tool: 1 to 128 letters, digits, _, - or ."
    if not isinstance(params.get("arguments") or {}, Mapping):
        return "params.arguments must be an object."
    return None


def shown_tool_call(message: Mapping) -> dict:
    """The part of a tools/call that its card shows. Nothing else is sent."""
    params = message["params"]
    return {"jsonrpc": "2.0", **({"id": message["id"]} if "id" in message else {}), "method": "tools/call",
            "params": {name: params[name] for name in ("name", "arguments") if name in params}}


def service_key(connection: object) -> str:
    """Names one saved connection at its saved address. Permissions carry it, never a name from the request."""
    address = str(getattr(connection, "provider_profile", None) or "").strip()
    return (f"{quote(str(getattr(connection, 'connection_id', '') or ''), safe='')}"
            f"@{hashlib.sha256(address.encode('utf-8')).hexdigest()[:16]}")


def tool_input_digest(params: Mapping) -> str:
    given = json.dumps([params.get("name"), params.get("arguments")], sort_keys=True, default=str)
    return hashlib.sha256(given.encode("utf-8")).hexdigest()[:32]


def mcp_tool_target(connection: object, params: Mapping) -> str:
    """Name one tool of one connection, and behind the # the exact input it was asked to run with."""
    return f"{MCP_TOOL_PREFIX}{service_key(connection)}:{params['name']}#{tool_input_digest(params)}"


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
    if method == "tools/call":
        headers.update(_parameter_headers(session_key, name, params.get("arguments")))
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
                raise McpStreamEnded("The MCP server closed the stream without answering the request.")


@dataclass
class McpReply:
    """One HTTP answer. `refused` holds the HTTP error when the server did not accept the request."""

    status: int
    headers: Message
    body: str = ""
    truncated: bool = False
    refused: urllib.error.HTTPError | None = None

    @property
    def payload(self) -> object:
        try:
            return json.loads(self.body)
        except ValueError:
            return None

    @property
    def error_code(self) -> object:
        payload = self.payload
        error = payload.get("error") if isinstance(payload, Mapping) else None
        return error.get("code") if isinstance(error, Mapping) else None


def call_mcp(message: Mapping, session_key: object, send: Callable[[Mapping, dict[str, str]], McpReply]) -> McpReply:
    """Send one message. Connecting, reconnecting and the protocol version are handled here, not by the model.

    A message is only sent again when the server refused it before doing anything.
    """
    method = message["method"]
    if method == "initialize":
        return _connect(session_key, send)
    with _SESSIONS_LOCK:
        known = session_key in _SESSIONS
    if not known:
        opened = _connect(session_key, send)
        if opened.refused is not None and opened.status in {401, 403}:
            return opened
    if method == "notifications/initialized":
        return McpReply(202, Message())  # Connecting already said so.
    reply = _transmit(message, session_key, send)
    session_id, _ = _session(session_key)
    if (reply.status == 404 and session_id) or reply.error_code == _UNSUPPORTED_VERSION:
        opened = _connect(session_key, send)
        if opened.refused is not None:
            return opened
        reply = _transmit(message, session_key, send)
    elif reply.error_code == _HEADER_MISMATCH and method == "tools/call":
        _read_tool_headers(session_key, send)
        reply = _transmit(message, session_key, send)
    if method == "tools/list":
        _remember_tool_headers(session_key, reply.payload)
    return reply


def mcp_failure(payload: object) -> str | None:
    """Why an accepted HTTP request still did not do what was asked, in the server's own words."""
    if not isinstance(payload, Mapping):
        return None
    error = payload.get("error")
    if isinstance(error, Mapping):
        return str(error.get("message") or "The MCP server reported an error.").strip()
    result = payload.get("result")
    if not isinstance(result, Mapping):
        return None
    if result.get("isError") is True:
        content = result.get("content")
        texts = [str(part.get("text") or "") for part in content if isinstance(part, Mapping)] if isinstance(
            content, list) else []
        return "\n".join(filter(None, texts)).strip()[:2000] or "The MCP tool reported an error."
    if result.get("resultType") == "input_required":
        requests = result.get("inputRequests")
        params = [value.get("params") for value in requests.values() if isinstance(value, Mapping)] if isinstance(
            requests, Mapping) else []
        asks = [str(value["message"]) for value in params if isinstance(value, Mapping) and value.get("message")]
        return " ".join(["The action is not done yet. The service needs more information first.", *asks])[:2000]
    return None


_LISTS = ("tools", "resources", "resourceTemplates", "prompts", "content", "contents")


_OUTLINE_STEPS, _OUTLINE_DEPTH = 300, 12
_OUTLINE_KEEPS_WHOLE = {"oneOf", "allOf", "not", "patternProperties", "prefixItems", "if", "$dynamicRef"}


class _KeepWhole(Exception):
    """The short form would lose a field, a choice or a rule of this schema."""


def _followed(part: object, root: Mapping) -> tuple[Mapping, bool]:
    """The part itself behind a shared name or "this or null", and whether it can be null. Words beside a reference win."""
    nullable = False
    for _ in range(_OUTLINE_DEPTH):
        if not isinstance(part, Mapping) or part.keys() & _OUTLINE_KEEPS_WHOLE:
            raise _KeepWhole
        nullable = nullable or part.get("nullable") is True
        if "$ref" in part:
            match str(part["$ref"]).split("/"):
                case ["#", "$defs" | "definitions" as group, name] if isinstance(root.get(group), Mapping):
                    inner = root[group].get(name)
                case _:
                    raise _KeepWhole
            left = "$ref"
        elif "anyOf" in part:
            ways = part["anyOf"] if isinstance(part["anyOf"], list) else []
            real = [way for way in ways if not (isinstance(way, Mapping) and way.get("type") == "null")]
            if len(real) != 1 or len(real) == len(ways):
                raise _KeepWhole
            inner, left, nullable = real[0], "anyOf", True
        else:
            return part, nullable
        if not isinstance(inner, Mapping):
            raise _KeepWhole
        beside = {key: value for key, value in part.items() if key != left}
        if beside.keys() & inner.keys() - {"title", "description", "default", "nullable"}:
            raise _KeepWhole  # Two rules for the same thing, and both count.
        part = {**inner, **beside}
    raise _KeepWhole


def output_outline(schema: object) -> dict[str, str] | None:
    """What a tool returns, as field paths with the server's own words: {"rows[].version": "string: A is current, B is old"}.

    A whole schema says the same in several times the room, so a list of tools gets cut and has to be looked up again.
    None if this form would lose a field or a choice, or if the schema is too large to look through quickly."""
    found: dict[str, str] = {}
    steps = 0

    def walk(part: object, path: str, depth: int, optional: bool) -> None:
        nonlocal steps
        steps += 1
        if steps > _OUTLINE_STEPS or depth > _OUTLINE_DEPTH:
            raise _KeepWhole
        part, nullable = _followed(part, schema)
        fields, rows = part.get("properties", {}), part.get("items")
        if not isinstance(fields, Mapping) or isinstance(part.get("additionalProperties"), Mapping):
            raise _KeepWhole
        kinds = part.get("type") or []
        kinds = [str(kind) for kind in (kinds if isinstance(kinds, list) else [kinds])]
        choices = [part["const"]] if "const" in part else part.get("enum")
        label = " or ".join([*kinds, "null"] if nullable and "null" not in kinds else kinds)
        label += f", {part['format']}" if part.get("format") else ""
        label += f" of {json.dumps(choices, ensure_ascii=False)}" if choices else ""
        label += " (may be missing)" if optional else ""
        words = " ".join(str(part.get("description") or "").split())
        if words or choices or optional or nullable or "null" in kinds or not (fields or rows):
            found[path or "."] = ": ".join(filter(None, [label.strip(), words]))
        required = part.get("required")
        for name, field in fields.items():
            if not name or any(mark in name for mark in ".[]"):
                raise _KeepWhole  # Its path could be read as another one.
            walk(field, f"{path}.{name}" if path else name, depth + 1, isinstance(required, list) and name not in required)
        if rows is not None:
            walk(rows, f"{path}[]", depth + 1, False)

    try:
        walk(schema, "", 0, False)
    except _KeepWhole:
        return None
    return found if found.keys() - {"."} else None


def _with_outline(tool: object) -> object:
    """The tool with a short form of its output. Its input stays whole, because a call is written from it."""
    if not isinstance(tool, Mapping) or "outputSchema" not in tool or "output" in tool:
        return tool
    outline = output_outline(tool["outputSchema"])
    if outline is None or len(json.dumps(outline)) >= len(json.dumps(tool["outputSchema"])):
        return tool
    return {**{key: value for key, value in tool.items() if key != "outputSchema"}, "output": outline}


def without_protocol_details(payload: object) -> object:
    """The reply without what is only meant for programs, such as an icon that fills the room of the answer."""
    result = payload.get("result") if isinstance(payload, Mapping) else None
    if not isinstance(result, Mapping):
        return payload
    kept = {name: value for name, value in result.items() if name != "_meta"}
    for name in _LISTS:
        if isinstance(kept.get(name), list):
            kept[name] = [{key: value for key, value in row.items() if key not in {"_meta", "icons"}}
                          if isinstance(row, Mapping) else row for row in kept[name]]
    if isinstance(kept.get("tools"), list):
        kept["tools"] = [_with_outline(tool) for tool in kept["tools"]]
    return {**payload, "result": kept}


_TOOL_NAMES_CACHE = "connector.mcp_tool_names"
_SHOWN_TOOL_NAMES, _SHOWN_TOOL_NAME_CHARS = 12, 300


def _tool_names_key(connection: object) -> dict[str, str]:
    address = str(getattr(connection, "provider_profile", None) or "")
    return {"connection": str(getattr(connection, "connection_id", "") or ""),
            "address": hashlib.sha256(address.encode("utf-8")).hexdigest()}


def remember_tool_names(connection: object, payload: object) -> None:
    """Keep the names of a server's tools. They say what the service holds before anyone asks it."""
    result = payload.get("result") if isinstance(payload, Mapping) else None
    tools = result.get("tools") if isinstance(result, Mapping) else None
    # The server chooses these names. Only plain identifiers get into a prompt.
    names = [tool["name"] for tool in tools if isinstance(tool, Mapping) and isinstance(tool.get("name"), str)
             and len(tool["name"]) <= 48 and _TOOL_NAME.fullmatch(tool["name"])] if isinstance(tools, list) else []
    if not names:
        return
    from nullion import runtime_cache

    try:
        runtime_cache.set_json(_TOOL_NAMES_CACHE, _tool_names_key(connection), names[:_SHOWN_TOOL_NAMES], max_entries=64)
    except Exception:
        logger.debug("Could not keep the tool names of a connection", exc_info=True)


def known_tool_names(connection: object) -> list[str]:
    from nullion import runtime_cache

    try:
        found = runtime_cache.get_json(_TOOL_NAMES_CACHE, _tool_names_key(connection))
    except Exception:
        return []
    names, room = [], _SHOWN_TOOL_NAME_CHARS
    for name in found.value if found.hit and isinstance(found.value, list) else ():
        if (room := room - len(str(name)) - 2) < 0:
            break
        names.append(str(name))
    return names


def _session(session_key: object) -> tuple[str | None, str | None]:
    with _SESSIONS_LOCK:
        return _SESSIONS.get(session_key, (None, None))


def _transmit(message: Mapping, session_key: object, send) -> McpReply:
    _, version = _session(session_key)
    if version == STATELESS_VERSION:
        message = _described(message)
    return send(message, mcp_request_headers(message, session_key))


def _described(message: Mapping) -> dict:
    params = message.get("params")
    params = dict(params) if isinstance(params, Mapping) else {}
    meta = params.get("_meta")
    params["_meta"] = {**(meta if isinstance(meta, Mapping) else {}), _PROTOCOL_META: STATELESS_VERSION,
                       _META + "clientInfo": _CLIENT, _META + "clientCapabilities": {}}
    return {**message, "params": params}


def _connect(session_key: object, send) -> McpReply:
    """Find out which protocol the server speaks, and open a session where that protocol has one."""
    forget_mcp_session(session_key)
    discover = _described({"jsonrpc": "2.0", "id": "nullion-discover", "method": "server/discover"})
    try:
        reply = send(discover, mcp_request_headers(discover, session_key))
    except TimeoutError:
        reply = None  # An older server may leave a message it doesn't know unanswered.
    payload = reply.payload if reply is not None else None
    result = payload.get("result") if isinstance(payload, Mapping) else None
    versions = result.get("supportedVersions") if isinstance(result, Mapping) else None
    if reply is not None and reply.refused is None and isinstance(versions, list) and STATELESS_VERSION in versions:
        with _SESSIONS_LOCK:
            _SESSIONS[session_key] = (None, STATELESS_VERSION)
        return reply
    initialize = {"jsonrpc": "2.0", "id": "nullion-initialize", "method": "initialize", "params": {
        "protocolVersion": _HANDSHAKE_VERSION, "capabilities": {}, "clientInfo": _CLIENT}}
    reply = send(initialize, mcp_request_headers(initialize, session_key))
    if reply.refused is None:
        remember_mcp_session(initialize, session_key, reply.headers, reply.payload)
        if _session(session_key) != (None, None):
            ready = {"jsonrpc": "2.0", "method": "notifications/initialized"}
            send(ready, mcp_request_headers(ready, session_key))
    return reply


def _read_tool_headers(session_key: object, send) -> None:
    cursor = None
    for page in range(_MAX_TOOL_PAGES):
        reply = _transmit({"jsonrpc": "2.0", "id": f"nullion-tools-{page}", "method": "tools/list",
                           "params": {"cursor": cursor} if cursor else {}}, session_key, send)
        payload = reply.payload
        _remember_tool_headers(session_key, payload)
        result = payload.get("result") if isinstance(payload, Mapping) else None
        cursor = result.get("nextCursor") if isinstance(result, Mapping) else None
        if not cursor:
            return


def _remember_tool_headers(session_key: object, payload: object) -> None:
    result = payload.get("result") if isinstance(payload, Mapping) else None
    tools = result.get("tools") if isinstance(result, Mapping) else None
    for tool in tools if isinstance(tools, list) else ():
        if isinstance(tool, Mapping) and isinstance(tool.get("name"), str):
            with _SESSIONS_LOCK:
                _TOOL_HEADERS[(session_key, tool["name"])] = tuple(_marked_properties(tool.get("inputSchema")))


def _marked_properties(schema: object, path: tuple[str, ...] = ()):
    properties = schema.get("properties") if isinstance(schema, Mapping) else None
    for name, field in properties.items() if isinstance(properties, Mapping) else ():
        if not isinstance(field, Mapping):
            continue
        header = field.get("x-mcp-header")
        if isinstance(header, str) and re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", header):
            yield header, (*path, name)
        yield from _marked_properties(field, (*path, name))


def _parameter_headers(session_key: object, tool: object, arguments: object) -> dict[str, str]:
    with _SESSIONS_LOCK:
        marked = _TOOL_HEADERS.get((session_key, tool), ())
    headers = {}
    for header, path in marked:
        value = arguments
        for part in path:
            value = value.get(part) if isinstance(value, Mapping) else None
        if isinstance(value, bool):
            value = str(value).lower()
        if isinstance(value, (str, int)):
            headers[f"Mcp-Param-{header}"] = _header_text(str(value))
    return headers
