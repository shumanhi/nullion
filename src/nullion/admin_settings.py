"""The narrow settings surface shared by admin chat and existing settings stores."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
import json
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic
from threading import Lock as ThreadLock

from portalocker import Lock
from portalocker.exceptions import LockException

from nullion.approvals import ApprovalStatus, create_approval_request
from nullion.config import load_settings, read_env_file_values
from nullion.events import make_event


SETTINGS_REQUEST_KIND = "admin_settings_update"
SETTINGS_TOOLS = frozenset({"settings_read", "settings_update"})
_APPROVAL_LIFETIME = timedelta(minutes=10)
_actor: ContextVar[str | None] = ContextVar("admin_settings_actor", default=None)
_web_sync_lock = ThreadLock()
_web_env_stamp: tuple[Path, str] | None = None
_web_last_sync = float("-inf")
_log = logging.getLogger(__name__)

# (label, environment key, default). Values are instance defaults, which
# existing per-chat or per-device preferences can override.
_SWITCHES = {
    "planner_feed": ("Planner feed", "NULLION_TASK_PLANNER_FEED_MODE", True),
    "activity_display": ("Activity display default", "NULLION_ACTIVITY_TRACE_ENABLED", False),
    "chat_streaming": ("Telegram chat streaming default", "NULLION_TELEGRAM_CHAT_STREAMING_ENABLED", True),
    "setup_tips": ("Setup tips", "NULLION_SETUP_TIPS_ENABLED", True),
}
_CAPACITY = "live_tracker_concurrency"
_WRITABLE = (*_SWITCHES, _CAPACITY)
_READABLE = (*_WRITABLE, "active_model", "browser_backend", "credential_status")


def env_path() -> Path:
    explicit = os.environ.get("NULLION_ENV_FILE")
    if explicit:
        return Path(explicit).expanduser()
    default = Path(os.path.expanduser("~/.nullion/.env"))
    if not default.exists() and Path(".env").exists():
        return Path(".env")
    return default


@contextmanager
def _env_lock(path: Path, *, timeout=3):
    path.parent.mkdir(parents=True, exist_ok=True)
    with Lock(str(path.with_name(path.name + ".lock")), timeout=timeout):
        yield


def _write_env_locked(path: Path, updates: dict[str, str | None]) -> None:
    """Change these lines and keep the others. None removes a line."""
    from dotenv.parser import parse_stream

    # Keep comments and unrelated multiline bindings intact in one atomic write.
    remaining = dict(updates)
    chunks = []
    if path.exists():
        with path.open(encoding="utf-8") as source:
            for binding in parse_stream(source):
                key = binding.key
                if key is None or key not in updates:
                    chunks.append(binding.original.string)
                    continue
                remaining.pop(key, None)
                if updates[key] is not None:
                    chunks.append(f"{key}={json.dumps(updates[key], ensure_ascii=False)}\n")
    if chunks and not chunks[-1].endswith("\n"):
        chunks.append("\n")
    chunks.extend(f"{key}={json.dumps(value, ensure_ascii=False)}\n" for key, value in remaining.items()
                  if value is not None)
    with NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8", delete=False) as temporary:
        temp_path = Path(temporary.name)
        try:
            temporary.writelines(chunks)
            temporary.flush()
            os.fsync(temporary.fileno())
            temporary.close()
            os.replace(temp_path, path)
        finally:
            temp_path.unlink(missing_ok=True)


def write_env_updates(path: Path, updates: dict[str, str]) -> None:
    path = path.resolve()
    from nullion.env_secrets import store_updates

    with _env_lock(path):
        _write_env_locked(path, store_updates(path, updates))
        for _, key, _ in _SWITCHES.values():
            if key in updates:
                os.environ[key] = updates[key]


def _env_revision(path: Path) -> str:
    try:
        stamp = path.stat()
    except FileNotFoundError:
        return "missing"
    return f"{stamp.st_ino}:{stamp.st_mtime_ns}:{stamp.st_size}"


def sync_instance_switches() -> None:
    """Refresh only these inexpensive switches after a cross-process save."""
    global _web_env_stamp, _web_last_sync
    with _web_sync_lock:
        now = monotonic()
        if now - _web_last_sync < 1:
            return
        _web_last_sync = now
        try:
            path = env_path().resolve()
            if (path, _env_revision(path)) == _web_env_stamp:
                return
            if not path.exists():
                _web_env_stamp = path, "missing"
                return
            with _env_lock(path, timeout=0):
                values = read_env_file_values(path)
                for _, name, _ in _SWITCHES.values():
                    if name in values:
                        os.environ[name] = values[name]
                _web_env_stamp = path, _env_revision(path)
        except (OSError, LockException):
            _log.debug("Admin settings refresh deferred")


def _enabled(raw: object, default: bool) -> bool:
    value = str(raw or "").strip().lower()
    return value not in {"off", "no", "0", "false", "none"} if value else default


def _switch_value(setting: str, values) -> bool:
    _, key, default = _SWITCHES[setting]
    raw = values.get(key)
    if setting == "planner_feed" and not raw:
        raw = values.get("NULLION_TASK_PLANNER_FEED_ENABLED")
    return _enabled(raw, default)


def setup_tips_enabled() -> bool:
    return _switch_value("setup_tips", os.environ)


def settings_switch_env(setting: str, value: bool) -> tuple[str, str]:
    if type(value) is not bool:
        raise ValueError(f"{_SWITCHES[setting][0]} must be a boolean.")
    _, key, _ = _SWITCHES[setting]
    if setting == "planner_feed":
        return key, "task" if value else "off"
    return key, "true" if value else "false"


def _configured_actor(channel: str, settings) -> str:
    fields = {
        "telegram": ("telegram", "operator_chat_id"),
        "slack": ("slack", "operator_user_id"),
        "discord": ("discord", "operator_user_id"),
    }
    if channel == "phone":
        return "admin"
    if channel not in fields:
        return ""
    group, field = fields[channel]
    return str(getattr(getattr(settings, group, None), field, None) or "").strip()


def messaging_settings_actor(channel: str, sender: object, settings) -> str | None:
    identity = str(sender or "").strip()
    if identity and identity == _configured_actor(channel, settings):
        return f"{channel}:{identity}"
    return None


def telegram_settings_actor(message, settings, *, sender=None) -> str | None:
    sender = sender if sender is not None else getattr(message, "from_user", None)
    chat = getattr(message, "chat", None)
    identity = getattr(sender, "id", None)
    if (getattr(chat, "type", None) != "private" or getattr(sender, "is_bot", False)
            or identity is None or identity != getattr(chat, "id", None)):
        return None
    return messaging_settings_actor("telegram", identity, settings)


@contextmanager
def settings_actor_scope(actor: str | None):
    token = _actor.set(actor)
    try:
        yield
    finally:
        _actor.reset(token)


def current_settings_actor() -> str | None:
    return _actor.get()


def _still_admin(actor: str | None) -> bool:
    if actor == "web:local-operator":
        return True
    if not isinstance(actor, str) or not actor:
        return False
    channel, _, identity = actor.partition(":")
    # Saved configuration wins over this process's copy after another surface edits it.
    settings = load_settings(env={**os.environ, **read_env_file_values(env_path())})
    return actor == messaging_settings_actor(channel, identity, settings)


def validate_settings_decision(approval, *, mode: str | None) -> str:
    actor = current_settings_actor()
    context = approval.context or {}
    if actor != context.get("settings_actor") or not _still_admin(actor):
        raise ValueError("Only the admin who requested this change can decide it in that chat.")
    if mode not in {None, "once"}:
        raise ValueError("Choose Apply once for this settings change.")
    if datetime.now(UTC) - approval.created_at >= _APPROVAL_LIFETIME:
        raise ValueError("This settings proposal expired. Ask for a fresh preview.")
    return actor


def pending_settings_choice(store, conversation: str):
    actor = current_settings_actor()
    if actor is None:
        return None
    turn = store.latest_conversation_event_after_reset(conversation, "conversation.chat_turn")
    if not turn:
        return None
    for result in reversed(turn.get("tool_results") or ()):
        if result.get("tool_name") != "settings_update":
            continue
        approval_id = (result.get("output") or {}).get("approval_id")
        approval = store.get_approval_request(approval_id) if approval_id else None
        context = (approval.context or {}) if approval else {}
        if (approval and approval.request_kind == SETTINGS_REQUEST_KIND
                and approval.status is ApprovalStatus.PENDING
                and context.get("conversation_id") == conversation
                and context.get("settings_actor") == actor):
            return approval, turn.get("turn_id")
    return None


def _capacity_store(registry):
    from nullion.live_tracking_tools import tracker_store_for_registry

    return tracker_store_for_registry(registry)


def _snapshot(setting: str, registry, store, *, flow=None) -> dict:
    if setting in _SWITCHES:
        label, _, _ = _SWITCHES[setting]
        path = env_path().resolve()
        with _env_lock(path):
            saved_values = read_env_file_values(path)
            active = _switch_value(setting, os.environ)
            saved = _switch_value(setting, {**os.environ, **saved_values})
            revision = _env_revision(path)
        snapshot = {"setting": setting, "label": label, "scope": "instance", "value": active,
                    "saved_value": saved, "status": "active" if active == saved else "pending", "revision": revision}
        conversation = (flow or {}).get("conversation_id")
        if isinstance(conversation, str):
            override_key = {"activity_display": "activity_trace_enabled",
                            "chat_streaming": "chat_streaming_enabled"}.get(setting)
            if override_key and (setting == "activity_display" or conversation.startswith("telegram:")):
                override = store.get_conversation_session_setting(conversation, override_key)
                if type(override) is bool:
                    snapshot["chat_override"] = override
        return snapshot
    if setting == _CAPACITY:
        value, revision = _capacity_store(registry).capacity_snapshot()
        return {"setting": setting, "label": "Live tracker concurrency", "scope": "instance",
                "value": value, "saved_value": value, "status": "active", "revision": revision}
    if setting == "active_model":
        value = (flow or {}).get("settings_active_model")
        if value is None:
            provider = os.environ.get("NULLION_MODEL_PROVIDER") or None
            configured = os.environ.get("NULLION_MODEL", "").split(",", 1)[0].strip() or None
            value = {"provider": provider, "model": configured}
            status = "configured" if configured else "unavailable"
        else:
            status = "active"
        label = "Active model"
    elif setting == "browser_backend":
        value = os.environ.get("NULLION_BROWSER_BACKEND", "").strip().lower()
        if not _enabled(os.environ.get("NULLION_BROWSER_ENABLED"), True):
            value, status = "disabled", "active"
        elif registry.can_invoke_tool("browser_navigate"):
            value, status = value if value in {"auto", "playwright", "cdp"} else "auto", "active"
        else:
            value, status = (value if value in {"auto", "playwright", "cdp"} else None), "unavailable"
        label = "Browser backend"
    else:
        values = {**os.environ, **read_env_file_values(env_path())}
        value = {platform: "configured" if values.get(key) else "missing" for platform, key in (
            ("telegram", "NULLION_TELEGRAM_BOT_TOKEN"), ("slack", "NULLION_SLACK_BOT_TOKEN"),
            ("discord", "NULLION_DISCORD_BOT_TOKEN"))}
        label, status = "Credential status", "active"
    scope = "current_chat" if setting == "active_model" and (flow or {}).get("settings_active_model") else "instance"
    return {"setting": setting, "label": label, "scope": scope,
            "value": value, "status": status, "read_only": True}


def _public(snapshot: dict) -> dict:
    return {key: value for key, value in snapshot.items() if key != "revision"}


def _display(value: object) -> str:
    return ("On" if value else "Off") if type(value) is bool else str(value)


def settings_review_detail(approval) -> str:
    review = (approval.context or {}).get("settings_review")
    if not isinstance(review, dict):
        return "The settings preview is unavailable."
    current = review["saved_value"]
    detail = f"{review['label']} · {review['scope']} settings\n{_display(current)} → {_display(review['new_value'])}"
    return detail if current == review["value"] else f"{detail}\nActive value · {_display(review['value'])}"


def _apply(review: dict, registry, store, *, approval_id: str, actor: str) -> dict:
    if not _still_admin(actor):
        raise ValueError("Admin access changed after this preview.")
    setting, value = review["setting"], review["new_value"]
    if setting in _SWITCHES:
        env_key, raw = settings_switch_env(setting, value)
        path = env_path().resolve()
        with _env_lock(path):
            current = _switch_value(setting, {**os.environ, **read_env_file_values(path)})
            if _env_revision(path) != review["revision"] or current != review["saved_value"]:
                raise ValueError("Settings changed after this preview. Ask for a fresh preview.")
            _write_env_locked(path, {env_key: raw})
            os.environ[env_key] = raw
    else:
        _capacity_store(registry).set_capacity(value, expected_revision=review["revision"])
        wake = getattr(registry, "live_tracker_wake", None)
        if callable(wake):
            wake()
    verified = _snapshot(setting, registry, store)
    event = {"setting": setting, "scope": "instance", "before": review["saved_value"],
             "after": value, "approval_id": approval_id, "active": verified["value"] == value}
    store.add_event(make_event("settings.admin_updated", actor, event))
    return verified


def register_admin_settings_tools(registry):
    from nullion.tools import (
        ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _action_receipt, tool_execution_store,
    )

    def run(invocation):
        store = tool_execution_store()
        flow = invocation.flow_context or {}
        def result(status, message, **output):
            return ToolResult(invocation.invocation_id, invocation.tool_name, status,
                              {"message": message, **output}, None if status == "completed" else message)

        actor = flow.get("settings_actor")
        conversation = flow.get("conversation_id")
        actor_owns_chat = (isinstance(conversation, str) and
                           (conversation.startswith("web:") if actor == "web:local-operator" else conversation == actor))
        if store is None or not actor_owns_chat or flow.get("scheduled_task_run") or not _still_admin(actor):
            return result("denied", "Settings access requires an authenticated admin chat.", reason="settings_admin_required")
        args = invocation.arguments
        try:
            if invocation.tool_name == "settings_read":
                names = args.get("settings") or _READABLE
                if not isinstance(names, (list, tuple)) or any(name not in _READABLE for name in names):
                    raise ValueError("Choose a supported setting.")
                return result("completed", "Read the current settings.",
                              settings=[_public(_snapshot(name, registry, store, flow=flow)) for name in dict.fromkeys(names)])

            setting, value = args.get("setting"), args.get("value")
            if setting not in _WRITABLE or (type(value) is not bool if setting in _SWITCHES else
                                              type(value) is not int or not 1 <= value <= 16):
                raise ValueError("Choose a writable setting and a value of the required type.")

            from nullion.approval_resume import claim_approved_tool_use

            for approval in store.list_approval_requests():
                context = approval.context or {}
                if (approval.request_kind != SETTINGS_REQUEST_KIND
                        or context.get("approval_invocation_id") != invocation.invocation_id
                        or approval.requested_by != invocation.principal_id
                        or context.get("settings_actor") != actor
                        or context.get("tool_arguments") != args):
                    continue
                if approval.status is ApprovalStatus.PENDING:
                    return result("denied", "Review the proposed settings change.", reason="approval_required",
                                  requires_approval=True, approval_id=approval.approval_id)
                if (approval.status is not ApprovalStatus.APPROVED
                        or context.get("settings_approved_by") != actor
                        or context.get("decision_mode") != "once"
                        or (context.get("settings_review") or {}).get("setting") != setting
                        or (context.get("settings_review") or {}).get("new_value") != value
                        or datetime.now(UTC) - approval.created_at >= _APPROVAL_LIFETIME
                        or not claim_approved_tool_use(store, approval.approval_id)):
                    return result("denied", "This settings approval is no longer available.", reason="settings_approval_unavailable")
                verified = _apply(context["settings_review"], registry, store,
                                  approval_id=approval.approval_id, actor=actor)
                message = (f"{verified['label']} is now {_display(value)}."
                           if verified["value"] == value else f"{verified['label']} was saved and is pending activation.")
                return result("completed", message, setting=_public(verified),
                              action_receipt=_action_receipt(action="updated", object_type="setting",
                                  object_id=setting, object_name=verified["label"], summary=message))

            before = _snapshot(setting, registry, store)
            if before["saved_value"] == value and before["value"] == value:
                message = f"{before['label']} is already {_display(value)}."
                return result("completed", message, setting=_public(before),
                              action_receipt=_action_receipt(action="unchanged", object_type="setting",
                                  object_id=setting, object_name=before["label"], summary=message))
            approval = create_approval_request(
                requested_by=invocation.principal_id, action="use_tool", resource=invocation.tool_name,
                request_kind=SETTINGS_REQUEST_KIND,
                context={"tool_name": invocation.tool_name, "tool_arguments": dict(args),
                         "tool_permission_scope": "exact_invocation", "approval_invocation_id": invocation.invocation_id,
                         "settings_actor": actor, "settings_review": {**before, "new_value": value},
                         "conversation_id": flow.get("conversation_id"),
                         "trigger_flow": {"settings_actor": actor, "conversation_id": flow.get("conversation_id")}},
            )
            store.add_approval_request(approval)
            return result("denied", "Review the proposed settings change.", reason="approval_required",
                          requires_approval=True, approval_id=approval.approval_id)
        except (ValueError, TypeError) as exc:
            return result("failed", str(exc), reason="settings_invalid_or_stale", executed=False)

    registry.register(ToolSpec("settings_read", "Read allowlisted instance settings for a verified admin. Optional settings limits which values are returned.",
        ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 8, capability_tags=("settings", "explicit_scope_only"),
        code_mode_allowed=False, input_schema={"type": "object", "additionalProperties": False,
            "properties": {"settings": {"type": "array", "items": {"enum": list(_READABLE)}}}}), run)
    registry.register(ToolSpec("settings_update",
        "Propose one admin setting change for exact one-time approval. planner_feed, activity_display, chat_streaming and setup_tips take booleans. live_tracker_concurrency takes an integer from 1 to 16.",
        ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, True, 8, permission_scope="exact_invocation",
        capability_tags=("settings", "explicit_scope_only"), code_mode_allowed=False, handler_managed_approval=True,
        input_schema={"type": "object", "additionalProperties": False, "required": ["setting", "value"],
            "properties": {"setting": {"enum": list(_WRITABLE)},
                "value": {"anyOf": [{"type": "boolean"}, {"type": "integer", "minimum": 1, "maximum": 16}]}}}), run)
