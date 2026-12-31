"""Add, change, check and remove one saved connection at a time (Settings > Connections)."""

from __future__ import annotations

import json
import os
import re
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from types import SimpleNamespace
from urllib.parse import urlsplit

from nullion.connections import (
    ProviderConnection, _coerce_connection, _external_provider_credential_candidates, _provider_id_looks_external_connector,
    clean_auth_header, clean_request_headers, normalize_connection_text,
)
from nullion.env_secrets import is_secret

MAIL_FIELDS = {
    "imap_host": "HOST", "imap_port": "PORT", "imap_security": "SECURITY", "mailbox": "MAILBOX", "username": "USERNAME",
    "password": "PASSWORD", "smtp_host": "SMTP_HOST", "smtp_port": "SMTP_PORT", "smtp_security": "SMTP_SECURITY",
    "smtp_username": "SMTP_USERNAME", "smtp_password": "SMTP_PASSWORD", "timeout_seconds": "TIMEOUT_SECONDS",
}
_MAIL_SECRETS = {"password", "smtp_password"}
_MAX_TOOL_PAGES = 20
# Settings of the installer that hold the key of a connector, not of Nullion itself.
_CONNECTOR_SETTINGS = frozenset({
    "MATON_API_KEY", "COMPOSIO_API_KEY", "NANGO_SECRET_KEY", "ACTIVEPIECES_API_KEY", "N8N_API_KEY",
    "NULLION_CUSTOM_CONNECTOR_TOKEN", "NULLION_CUSTOM_API_TOKEN"})


def names_of_other_settings() -> frozenset[str]:
    """Where the model, messaging, search and media keys are kept. No connection may write, send or delete them."""
    from nullion.auth import _APIKEY_PROVIDERS, _OAUTH_PROVIDERS
    from nullion.env_secrets import INSTALLER_SECRETS

    models = {re.sub(r"[^A-Z0-9]+", "_", provider["id"].upper()) for provider in (*_APIKEY_PROVIDERS, *_OAUTH_PROVIDERS)}
    return frozenset(INSTALLER_SECRETS - _CONNECTOR_SETTINGS) | {f"{name}_API_KEY" for name in models}


def _belongs_to_nullion(name: str) -> bool:
    """Nullion's own secrets start with its name. The only others are the ones made for connections."""
    made_here = name.startswith(("NULLION_SHARED_", "NULLION_WORKSPACE_")) and name.endswith("_API_KEY")
    return name in names_of_other_settings() or (
        name.startswith("NULLION_") and not made_here and name not in _CONNECTOR_SETTINGS)


def _saved_settings() -> dict[str, str]:
    """What Nullion itself saved. The environment also holds settings of the computer."""
    from nullion.admin_settings import env_path
    from nullion.config import read_env_file_values

    return read_env_file_values(env_path())


@dataclass
class PreparedConnection:
    record: dict[str, object]
    # What goes into the settings file. An empty value clears that setting.
    settings: dict[str, str] = field(default_factory=dict)
    key: str = ""
    mail: dict[str, str] = field(default_factory=dict)


def key_name(connection: object) -> str:
    return str(getattr(connection, "credential_ref", None) or "").removeprefix("env:")


def mail_prefix(reference: object) -> str:
    return "NULLION_IMAP_" + (re.sub(r"[^A-Z0-9_]+", "_", normalize_connection_text(reference).upper()).strip("_") or "ACCOUNT")


def _name_part(value: object) -> str:
    return re.sub(r"[^A-Z0-9]+", "_", normalize_connection_text(value).upper()).strip("_")


def _unused(base: str, taken: Callable[[str], bool]) -> str:
    name, number = base, 2
    while taken(name):
        name, number = f"{base}_{number}", number + 1
    return name


def _address(value: object) -> str:
    address = normalize_connection_text(value)
    if not address:
        raise ValueError("Enter the address.")
    parts = urlsplit(address)
    if parts.scheme.lower() not in {"http", "https"} or not parts.hostname:
        raise ValueError("The address must start with https:// or http://.")
    if parts.username or parts.password:
        raise ValueError("Leave the user name and password out of the address. Put the key into its own field.")
    return address


def prepare_connection(body: Mapping, connections: Iterable[ProviderConnection]) -> PreparedConnection:
    """Turn the form into the record that is saved, and its keys into settings with names of their own."""
    connections = list(connections)
    given = lambda name: normalize_connection_text(body.get(name) or "")
    connection_id = given("connection_id")
    saved = next((row for row in connections if row.connection_id == connection_id), None) if connection_id else None
    if connection_id and saved is None:
        raise ValueError("This connection no longer exists. Someone removed it in the meantime.")
    record = saved.to_dict() if saved else {
        "connection_id": f"conn_{uuid.uuid4().hex[:12]}", "provider_id": given("provider_id"), "active": True, "notes": ""}
    provider_id = str(record["provider_id"])
    others = [row for row in connections if row is not saved]
    if not provider_id:
        raise ValueError("Choose what you want to connect.")
    if not saved and given("protocol") == "mcp":
        record["protocol"] = "mcp"
    is_mcp = record.get("protocol") == "mcp"
    name = given("display_name")
    if not name:
        raise ValueError("Give the connection a name.")
    who = given("who") or "workspace_admin"
    record.update(display_name=name, credential_scope="shared" if who == "shared" else "workspace",
                  workspace_id="workspace_admin" if who == "shared" else who,
                  permission_mode="write" if is_mcp or given("permission_mode") == "write" else "read")
    prepared = PreparedConnection(record)
    if provider_id == "imap_smtp_provider":
        _prepare_mail(prepared, body, saved, others)
    elif provider_id == "google_workspace_provider":
        profile = given("profile")
        if not profile:
            raise ValueError("Enter the name of the Himalaya account.")
        record.update(provider_profile=profile, credential_ref=profile)
    else:
        _prepare_service(prepared, body, saved, others, given)
    return prepared


def _prepare_mail(prepared: PreparedConnection, body: Mapping, saved, others) -> None:
    prepared.mail = {name: normalize_connection_text(body.get(name) or "") for name in MAIL_FIELDS if name in body}
    for name, message in (("username", "Enter the email address."), ("imap_host", "Enter the incoming server.")):
        if not prepared.mail.get(name):
            raise ValueError(message)
    if not saved and not prepared.mail.get("password"):
        raise ValueError("Enter the password or app password.")
    reference = key_name(saved) or str(getattr(saved, "provider_profile", None) or "")
    if not reference:
        # The whole address, so the same name at two providers stays two accounts.
        used = {mail_prefix(key_name(row) or row.provider_profile) for row in others if row.provider_id == "imap_smtp_provider"}
        reference = _unused(_name_part(prepared.mail["username"]) or _name_part(prepared.record["connection_id"]),
                            lambda name: mail_prefix(name) in used or bool(os.environ.get(f"{mail_prefix(name)}_HOST")))
    prepared.record.update(credential_ref=reference, provider_profile=reference)
    prefix = mail_prefix(reference)
    # An empty password field means that the saved one stays. Every other empty field is meant.
    prepared.settings = {f"{prefix}_{MAIL_FIELDS[name]}": value for name, value in prepared.mail.items()
                         if value or name not in _MAIL_SECRETS and os.environ.get(f"{prefix}_{MAIL_FIELDS[name]}")}


def _prepare_service(prepared: PreparedConnection, body: Mapping, saved, others, given) -> None:
    record, is_mcp = prepared.record, prepared.record.get("protocol") == "mcp"
    # An older connection may take its address from a skill. It keeps doing so while the field stays empty.
    if given("address") or not saved or saved.provider_profile:
        record["provider_profile"] = _address(body.get("address"))
    record["auth_header"] = clean_auth_header(body.get("auth_header"))
    record["request_headers"] = clean_request_headers(body.get("request_headers"))
    prepared.key, current, wanted = given("key"), key_name(saved), given("key_name").removeprefix("env:").upper()
    used = {key_name(row) for row in others}
    if wanted and wanted != current:
        if not re.fullmatch(r"[A-Z_][A-Z0-9_]*", wanted):
            raise ValueError("The name of a saved key can hold only letters, digits and underscores.")
        if not is_secret(wanted):
            raise ValueError("The name of a saved key must say what it holds, for example by ending in _API_KEY or _TOKEN.")
        if wanted in names_of_other_settings() or _belongs_to_nullion(wanted) and wanted not in used:
            raise ValueError(f"{wanted} belongs to another setting of Nullion. Use a different name.")
        if prepared.key and (wanted in used or os.environ.get(wanted, "").strip()):
            raise ValueError(f"{wanted} already holds another key. Use a different name, or leave the name empty.")
        if not prepared.key and not _saved_settings().get(wanted, "").strip():
            raise ValueError(f"No key is saved as {wanted}.")
        current = wanted
    elif prepared.key and (not current or current in used or _belongs_to_nullion(current)):
        # A new key must not replace the one of another connection.
        owner = "SHARED" if record["credential_scope"] == "shared" else _name_part(record["workspace_id"])
        label = _name_part(record["display_name"]) or _name_part(record["connection_id"])
        taken = used | names_of_other_settings()
        current = _unused(f"NULLION_{owner}_{label}_API_KEY", lambda name: name in taken or bool(os.environ.get(name)))
    if not current and not is_mcp:
        raise ValueError("Enter the key.")
    record["credential_ref"] = current or None
    if prepared.key:
        prepared.settings = {current: prepared.key}


def check_connection(prepared: PreparedConnection, other_check: Callable[[dict], Mapping], *, look_for_mcp: bool = False
                     ) -> dict[str, object]:
    """Contact the service as Nullion would. `other_check` tests everything that is not an MCP server."""
    record = prepared.record
    provider_id = str(record["provider_id"])
    if record.get("protocol") == "mcp":
        return check_mcp_server(record, prepared.key)
    connector = _provider_id_looks_external_connector(provider_id)
    if connector and not record.get("provider_profile"):
        return {"ok": True, "contacted": False, "summary": "Ready. Its skill knows the address."}
    if look_for_mcp and connector and record["permission_mode"] == "write":
        # Only when a person presses Check, because this sends a message to the address.
        found = check_mcp_server(record, prepared.key)
        if found["ok"]:
            return {**found, "protocol": "mcp"}
        if found.get("key_refused"):
            return {"ok": False, "error": "This address refused a test request." + (
                f" It says: {found['reason']}" if found.get("reason") else "")}
    try:
        result = other_check({
            "provider_id": provider_id, "connection_id": record["connection_id"], "credential_ref": record.get("credential_ref"),
            "provider_profile": record.get("provider_profile"), "token_value": prepared.key,
            **{name: value for name, value in prepared.mail.items() if value}})
    except Exception as exc:
        return {"ok": False, "error": _hidden(str(exc) or type(exc).__name__, prepared)}
    if connector:
        return {"ok": True, "contacted": False, "summary": "Ready. Nullion contacts it when it's first needed."}
    return {"ok": True, "contacted": True, "summary": str(result.get("summary") or "It works.")}


def _hidden(text: str, prepared: PreparedConnection) -> str:
    for secret in (prepared.key, *(prepared.mail.get(name) for name in _MAIL_SECRETS)):
        if secret:
            text = text.replace(secret, "[hidden]")
    return text


def check_mcp_server(record: Mapping, typed_key: str = "") -> dict[str, object]:
    """Connect and count the tools, with the same code that uses them later."""
    from nullion.tools import ToolInvocation, _build_connector_request_handler

    connection = _coerce_connection({**record, "permission_mode": "write"})
    details = SimpleNamespace(**{name: getattr(connection, name) for name in ProviderConnection.__dataclass_fields__},
                              typed_key=typed_key)
    ask = _build_connector_request_handler(connection=details)
    tools, cursor = 0, None
    for page in range(_MAX_TOOL_PAGES):
        result = ask(ToolInvocation(f"connection-check-{page}", "connector_request", "web:operator", {
            "provider_id": connection.provider_id, "url": connection.provider_profile, "method": "POST",
            "json": {"jsonrpc": "2.0", "id": f"check-{page}", "method": "tools/list",
                     "params": {"cursor": cursor} if cursor else {}}}))
        answer = result.output.get("json") if isinstance(result.output, Mapping) else None
        listed = answer.get("result") if isinstance(answer, Mapping) else None
        if result.status != "completed" or not isinstance(listed, Mapping) or not isinstance(listed.get("tools"), list):
            key = typed_key or os.environ.get(key_name(connection), "").strip()
            return _why_not(result, key)
        tools += len(listed["tools"])
        cursor = listed.get("nextCursor")
        if not cursor:
            break
    return {"ok": True, "contacted": True, "tools": tools, "summary": f"Connected · {tools} {'tool' if tools == 1 else 'tools'}"}


def _why_not(result, key: str) -> dict[str, object]:
    output = result.output if isinstance(result.output, Mapping) else {}
    status = output.get("status_code")
    reason = re.sub(r"^HTTP Error \d+:\s*", "", str(result.error or "")).strip()
    if key:
        reason = reason.replace(key, "[hidden]")
    reason = reason[:1].upper() + reason[1:]
    if status == 401:
        lead = "The server doesn't accept this key." if key else "The server asks for a key."
    elif status == 403:
        lead = "The server knows this key but doesn't allow it in." if key else "The server refused access without a key."
    elif status in {404, 405} or status and result.status == "completed":
        lead = "No MCP server answered at this address."
        reason = reason if status in {404, 405} else ""
    elif status:
        lead = "The server answered with an error."
    else:
        lead = "Nullion couldn't reach the server."
    text = lead + (f" It says: {reason}" if reason and status else f" {reason}" if reason else "")
    return {"ok": False, "error": text, "reason": reason, "key_refused": status in {401, 403}}


def settings_to_forget(removed: ProviderConnection, remaining: Iterable[ProviderConnection]) -> dict[str, str]:
    """The saved key of a removed connection, unless something else still uses it."""
    remaining = list(remaining)
    if removed.provider_id == "imap_smtp_provider":
        prefix = mail_prefix(key_name(removed) or removed.provider_profile)
        if any(row.provider_id == "imap_smtp_provider" and mail_prefix(key_name(row) or row.provider_profile) == prefix
               for row in remaining):
            return {}
        names = [f"{prefix}_{part}" for part in MAIL_FIELDS.values()]
    elif removed.provider_id == "google_workspace_provider":
        return {}  # Himalaya keeps that account itself.
    else:
        names = [key_name(removed)]
        names = [name for name in names if is_secret(name) and not _belongs_to_nullion(name)]
    # A connection without a named key takes one by its own name.
    kept = {name for row in remaining for name in _external_provider_credential_candidates(row)}
    saved = _saved_settings()
    return {name: "" for name in names if name not in kept and saved.get(name)}


def end_permissions(store, before, after) -> bool:
    """Take back what was allowed for each connection that is gone or has another address, however it was changed.

    Permissions for its tools carry the connection itself. The others carry only its name, which the next one could get.
    """
    from nullion.connector_mcp import service_key
    from nullion.policy import CONNECTOR_ADDRESS_PREFIX, MCP_SERVICE_PREFIX, MCP_TOOL_PREFIX, BoundaryKind, PolicyMode
    from nullion.runtime import revoke_related_boundary_permission

    old = {(row.provider_id, service_key(row)) for row in before}
    kept = old & {(row.provider_id, service_key(row)) for row in after}
    keys = {key for _, key in old} - {key for _, key in kept}
    names = {name for name, _ in old} - {name for name, _ in kept}
    if not keys and not names:
        return False
    whole = {*names, *(MCP_SERVICE_PREFIX + key for key in keys)}
    parts = (*(f"{prefix}{name}:" for prefix in ("", CONNECTOR_ADDRESS_PREFIX) for name in names),
             *(f"{MCP_TOOL_PREFIX}{key}:" for key in keys))
    ended = lambda row, kind: (kind is BoundaryKind.ACCOUNT_ACCESS and row.revoked_at is None
                               and (row.selector in whole or row.selector.startswith(parts)))
    found = [("boundary-rule", row.rule_id) for row in store.list_boundary_policy_rules()
             if row.mode is PolicyMode.ALLOW and ended(row, row.kind)]
    found += [("boundary-permit", row.permit_id) for row in store.list_boundary_permits() if ended(row, row.boundary_kind)]
    for kind, name in found:
        revoke_related_boundary_permission(store, permission_kind=kind, permission_id=name, actor="operator",
                                           reason="The connection was removed or got another address")
    return bool(found)


def carry_over_tool_permissions(database) -> None:
    """Permissions for a connection's tools once carried the name from the request. Give them the connection itself.

    Only one that belongs to exactly one saved connection is kept. The others end, and Nullion asks once more.
    This runs at every start. It can go once no version with the old names is in use.
    """
    from datetime import UTC, datetime

    from nullion import connections
    from nullion.connector_mcp import service_key, tool_call_problem
    from nullion.policy import MCP_TOOL_PREFIX
    from nullion.sqlite_connections import sqlite_connection

    with sqlite_connection(str(database), timeout=5) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'boundary_rules'").fetchone():
            return
        rows = conn.execute("SELECT item_key, payload FROM boundary_rules WHERE collection = 'boundary_policy_rules' "
                            "AND instr(payload, ?) > 0", (f'"{MCP_TOOL_PREFIX}',)).fetchall()
        if not rows:
            return
        connections._refuse_damaged_file(connections._CONNECTIONS_PATH)  # Unreadable doesn't mean that they are gone.
        saved = connections.load_connection_registry().connections
        now = datetime.now(UTC).isoformat()
        for item_key, payload in rows:
            rule = json.loads(payload)
            selector = str(rule.get("selector") or "")
            # A provider's name never holds an @, the key of a connection always does.
            if rule.get("revoked_at") or not selector.startswith(MCP_TOOL_PREFIX) or "@" in selector:
                continue
            name, _, tool = selector.removeprefix(MCP_TOOL_PREFIX).rpartition(":")
            matches = [row for row in saved if row.provider_id == name]
            if len(matches) == 1 and not tool_call_problem({"params": {"name": tool}}):
                rule["selector"] = f"{MCP_TOOL_PREFIX}{service_key(matches[0])}:{tool}"
            else:
                rule["revoked_at"] = now
            conn.execute("UPDATE boundary_rules SET payload = ?, updated_at = ? "
                         "WHERE collection = 'boundary_policy_rules' AND item_key = ?", (json.dumps(rule), now, item_key))
