"""Local user/workspace registry for Nullion.

The app stays single-admin by default.  When people/workspaces are enabled,
additional Telegram identities can be mapped to member workspaces without
granting them admin control over global settings.
"""
from __future__ import annotations

import json
import logging
import os
import re
import uuid
from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from nullion.config import NullionSettings

def _nullion_home() -> Path:
    configured = str(os.environ.get("NULLION_HOME") or "").strip()
    return Path(configured).expanduser() if configured else Path.home() / ".nullion"


_USERS_PATH = _nullion_home() / "users.json"
log = logging.getLogger(__name__)

_ADMIN_ID = "admin"
# Chat apps. A conversation there is named "<channel>:<person>". For the phone app the person is the user ID.
MESSAGING_CHANNELS = frozenset({"telegram", "slack", "discord", "phone"})
_SHARED_CHANNELS = frozenset({"slack", "discord"})  # Here an ID can also name the place where several people read.
_ADMIN_WORKSPACE_ID = "workspace_admin"


@dataclass(slots=True)
class NullionUser:
    user_id: str
    display_name: str
    role: str = "member"
    workspace_id: str = ""
    telegram_chat_id: str | None = None
    messaging_channel: str = "telegram"
    messaging_user_id: str | None = None
    active: bool = True
    notes: str = ""
    blocked_tools: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "user_id": self.user_id,
            "display_name": self.display_name,
            "role": self.role,
            "workspace_id": self.workspace_id or _workspace_id_for_name(self.display_name),
            "telegram_chat_id": self.telegram_chat_id,
            "messaging_channel": self.messaging_channel,
            "messaging_user_id": self.messaging_user_id or self.telegram_chat_id,
            "active": self.active,
            "notes": self.notes,
            "blocked_tools": list(self.blocked_tools),
        }


@dataclass(slots=True)
class UserRegistry:
    multi_user_enabled: bool = False
    users: list[NullionUser] = field(default_factory=list)
    # False when the saved list exists but could not be read.
    readable: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "multi_user_enabled": self.multi_user_enabled,
            "users": [user.to_dict() for user in self.users],
        }


@dataclass(frozen=True, slots=True)
class MessagingDeliveryTarget:
    channel: str
    target_id: str
    principal_id: str
    workspace_id: str
    user_id: str
    display_name: str


def _workspace_id_for_name(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_") or "member"
    return f"workspace_{slug[:40]}"


def _normalize_chat_id(chat_id: str | int | None) -> str | None:
    if chat_id is None:
        return None
    text = str(chat_id).strip()
    return text or None


def _normalize_channel(value: object) -> str:
    channel = re.sub(r"[^a-z0-9_]+", "_", str(value or "telegram").strip().lower()).strip("_")
    return channel or "telegram"


def _normalize_blocked_tools(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        raw_items = value.split(",")
    elif isinstance(value, (list, tuple, set)):
        raw_items = value
    else:
        raw_items = ()
    tools: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        tool = str(item or "").strip()
        if not tool:
            continue
        normalized = tool.removeprefix("tool:").removeprefix("tool.")
        normalized = re.sub(r"[^a-zA-Z0-9_*.-]+", "_", normalized).strip("_")
        if not normalized:
            continue
        key = normalized.lower()
        if key in seen:
            continue
        seen.add(key)
        tools.append(normalized)
    return tuple(tools)


def _admin_user(settings: NullionSettings | None = None) -> NullionUser:
    chat_id = None if settings is None else _normalize_chat_id(settings.telegram.operator_chat_id)
    return NullionUser(
        user_id=_ADMIN_ID,
        display_name="Admin",
        role="admin",
        workspace_id=_ADMIN_WORKSPACE_ID,
        telegram_chat_id=chat_id,
        messaging_channel="telegram",
        messaging_user_id=chat_id,
        active=True,
    )


def _coerce_user(raw: object) -> NullionUser | None:
    if not isinstance(raw, dict):
        return None
    display_name = str(raw.get("display_name") or raw.get("name") or "Member").strip() or "Member"
    role = str(raw.get("role") or "member").strip().lower()
    if role not in {"admin", "member"}:
        role = "member"
    user_id = str(raw.get("user_id") or uuid.uuid4().hex).strip() or uuid.uuid4().hex
    user_id = user_id.replace(":chat:", "-chat-")       # In the name of a phone chat that begins the chat.
    workspace_id = str(raw.get("workspace_id") or _workspace_id_for_name(display_name)).strip()
    if role == "admin":
        user_id = _ADMIN_ID
        workspace_id = _ADMIN_WORKSPACE_ID
    messaging_channel = _normalize_channel(raw.get("messaging_channel") or raw.get("channel") or "telegram")
    messaging_user_id = _normalize_chat_id(raw.get("messaging_user_id") or raw.get("external_user_id"))
    telegram_chat_id = _normalize_chat_id(raw.get("telegram_chat_id"))
    if messaging_channel == "telegram" and telegram_chat_id is None:
        telegram_chat_id = messaging_user_id
    if messaging_user_id is None:
        messaging_user_id = telegram_chat_id
    return NullionUser(
        user_id=user_id,
        display_name=display_name,
        role=role,
        workspace_id=workspace_id,
        telegram_chat_id=telegram_chat_id,
        messaging_channel=messaging_channel,
        messaging_user_id=messaging_user_id,
        active=bool(raw.get("active", True)),
        notes=str(raw.get("notes") or "").strip(),
        blocked_tools=_normalize_blocked_tools(raw.get("blocked_tools")),
    )


def prompt_owner(principal_id: str | None) -> str:
    """Web conversation IDs identify chats for the authenticated local operator."""
    principal = str(principal_id or "")
    if principal.startswith("web:") and (owner := user_id_for_authenticated_principal(principal)):
        return f"web:{owner}"
    return principal


def registry_revision() -> tuple:
    """Detect edits, replacements and removals without reloading user data on a cache hit."""
    path = Path(_USERS_PATH)
    try:
        info = path.stat()
    except OSError as error:
        return (str(path), error.errno)
    return (str(path), info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns, info.st_size)


def load_user_registry(
    *,
    path: Path | str | None = None,
    settings: NullionSettings | None = None,
) -> UserRegistry:
    registry_path = Path(path) if path else _USERS_PATH
    raw: dict[str, Any] = {}
    readable = True
    if registry_path.exists():
        try:
            loaded = json.loads(registry_path.read_text(encoding="utf-8"))
        except Exception:
            loaded = None
        if isinstance(loaded, dict):
            raw = loaded
        else:
            readable = False
            log.warning("The list of people could not be read. Only the admin has access until it can.")

    users = [_admin_user(settings)]
    seen = {_ADMIN_ID}
    for item in raw.get("users", []):
        user = _coerce_user(item)
        if user is None:
            continue
        if user.role == "admin":
            admin = users[0]
            admin.display_name = user.display_name or admin.display_name
            admin.notes = user.notes
            admin.active = True
            admin.telegram_chat_id = _normalize_chat_id(user.telegram_chat_id) or admin.telegram_chat_id
            continue
        if user.user_id in seen:
            user.user_id = uuid.uuid4().hex
        seen.add(user.user_id)
        users.append(user)

    return UserRegistry(
        multi_user_enabled=bool(raw.get("multi_user_enabled", False)),
        users=users,
        readable=readable,
    )


def save_user_registry(
    registry: UserRegistry | dict[str, Any],
    *,
    path: Path | str | None = None,
    settings: NullionSettings | None = None,
) -> None:
    registry_path = Path(path) if path else _USERS_PATH
    if isinstance(registry, dict):
        users = [_coerce_user(item) for item in registry.get("users", [])]
        cleaned = UserRegistry(
            multi_user_enabled=bool(registry.get("multi_user_enabled", False)),
            users=[user for user in users if user is not None],
        )
    else:
        cleaned = registry

    # Always persist exactly one admin row, synchronized with Telegram settings.
    admin = _admin_user(settings)
    members = [user for user in cleaned.users if user.role != "admin"]
    cleaned = UserRegistry(
        multi_user_enabled=cleaned.multi_user_enabled,
        users=[admin, *members],
    )
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    # A check during the save must see the old list or the new one, never half of it.
    pending = registry_path.with_name(f"{registry_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        pending.write_text(json.dumps(cleaned.to_dict(), indent=2) + "\n", encoding="utf-8")
        if registry_path.exists():
            pending.chmod(registry_path.stat().st_mode & 0o777)
        pending.replace(registry_path)
    finally:
        pending.unlink(missing_ok=True)


def is_authorized_telegram_chat(chat_id: str | int | None, settings: NullionSettings | None) -> bool:
    """Return whether a Telegram chat may talk to this Nullion instance."""
    if settings is None:
        return True
    chat_id_text = _normalize_chat_id(chat_id)
    configured_admin_chat_id = _normalize_chat_id(settings.telegram.operator_chat_id)
    if configured_admin_chat_id is None:
        return True
    if chat_id_text == configured_admin_chat_id:
        return True

    registry = load_user_registry(settings=settings)
    if not registry.multi_user_enabled:
        return False
    return any(
        user.active
        and user.role == "member"
        and _normalize_chat_id(user.telegram_chat_id) == chat_id_text
        for user in registry.users
    )


def is_authorized_messaging_identity(
    channel: str,
    identity: str | int | None,
    settings: NullionSettings | None,
) -> bool:
    """Return whether a non-web messaging identity may talk to Nullion."""
    channel_name = _normalize_channel(channel)
    identity_text = _normalize_chat_id(identity)
    if channel_name == "telegram":
        return is_authorized_telegram_chat(identity_text, settings)
    if channel_name == "phone":
        return _phone_user(identity_text, settings) is not None
    if settings is None or identity_text is None:
        return False
    if channel_name == "slack" and _normalize_chat_id(settings.slack.operator_user_id) == identity_text:
        return True
    if channel_name == "discord" and _normalize_chat_id(getattr(getattr(settings, "discord", None), "operator_user_id", None)) == identity_text:
        return True

    registry = load_user_registry(settings=settings)
    if not registry.multi_user_enabled:
        return False
    return any(
        user.active
        and user.role == "member"
        and _normalize_channel(user.messaging_channel) == channel_name
        and _normalize_chat_id(user.messaging_user_id) == identity_text
        for user in registry.users
    )


def _phone_user(user_id: str | None, settings: NullionSettings | None) -> NullionUser | None:
    """The person a paired phone belongs to, while they may use Nullion."""
    if user_id == _ADMIN_ID:
        return _admin_user(settings)
    registry = load_user_registry(settings=settings)
    if not registry.multi_user_enabled:
        return None
    return next((user for user in registry.users
                 if user.active and user.role == "member" and user.user_id == user_id), None)


def display_name_for_user_id(user_id: str) -> str:
    return next((user.display_name for user in load_user_registry().users if user.user_id == user_id), user_id)


def resolve_telegram_user(chat_id: str | int | None, settings: NullionSettings | None) -> NullionUser:
    """Map a Telegram chat to a user/workspace identity."""
    chat_id_text = _normalize_chat_id(chat_id)
    registry = load_user_registry(settings=settings)
    for user in registry.users:
        if user.active and _normalize_chat_id(user.telegram_chat_id) == chat_id_text:
            return user
    return _admin_user(settings)


def resolve_messaging_user(
    channel: str,
    identity: str | int | None,
    settings: NullionSettings | None,
) -> NullionUser:
    """Map a messaging sender to a user/workspace identity."""
    channel_name = _normalize_channel(channel)
    identity_text = _normalize_chat_id(identity)
    if channel_name == "telegram":
        return resolve_telegram_user(identity_text, settings)
    if channel_name == "phone":
        user = _phone_user(identity_text, settings)
        if user is None:
            raise ValueError("This phone belongs to nobody who may use Nullion.")
        return user
    if (
        channel_name == "slack"
        and settings is not None
        and _normalize_chat_id(settings.slack.operator_user_id) == identity_text
    ):
        return _admin_user(settings)
    if (channel_name == "discord" and settings is not None
            and identity_text is not None
            and _normalize_chat_id(getattr(getattr(settings, "discord", None), "operator_user_id", None)) == identity_text):
        return _admin_user(settings)

    registry = load_user_registry(settings=settings)
    for user in registry.users:
        if (
            user.active
            and _normalize_channel(user.messaging_channel) == channel_name
            and _normalize_chat_id(user.messaging_user_id) == identity_text
        ):
            return user
    return _admin_user(settings)


# True: one-to-one chat. False: other people can read it. None: not reported.
_CHAT_IS_PRIVATE: ContextVar[bool | None] = ContextVar("chat_is_private", default=None)


@contextmanager
def chat_audience_scope(is_private: bool | None):
    token = _CHAT_IS_PRIVATE.set(is_private)
    try:
        yield
    finally:
        _CHAT_IS_PRIVATE.reset(token)


_SHARED_CHAT_PERSON = ":user:"
_PHONE_CHAT = ":chat:"


@dataclass(frozen=True, slots=True)
class MessagingChat:
    """The parts of a messaging conversation ID."""

    channel: str
    person: str
    # Set for a channel other people can read. A private chat has only a person.
    place: str | None = None
    # The phone app has several chats per person. The first one is only named after the person.
    chat: str | None = None

    @property
    def target_id(self) -> str:
        """Where a message for this conversation is sent."""
        return self.place or self.person


def shared_chat_id(channel: str, place: str, person: str) -> str:
    """One conversation per person and shared channel, never the person's private one."""
    return f"{channel}:{place}{_SHARED_CHAT_PERSON}{person}"


def phone_chat_id(person: str, chat: str | None = None) -> str:
    return f"phone:{person}{_PHONE_CHAT}{chat}" if chat else f"phone:{person}"


def parse_messaging_chat(chat_id: object) -> MessagingChat | None:
    """Split the conversation ID of a chat app. Other IDs return None."""
    text = str(chat_id or "").strip().split(":background:", 1)[0]
    channel, separator, identity = text.partition(":")
    channel, identity = channel.strip().lower(), identity.strip()
    if not separator or channel not in MESSAGING_CHANNELS or not identity:
        return None
    if channel == "phone":
        person, several, chat = identity.partition(_PHONE_CHAT)
        return MessagingChat(channel, person, chat=chat or None) if person and bool(several) == bool(chat) else None
    if channel in _SHARED_CHANNELS:
        place, shared, person = identity.partition(_SHARED_CHAT_PERSON)
        if shared:
            return MessagingChat(channel, person.strip(), place.strip()) if place.strip() and person.strip() else None
    return MessagingChat(channel, identity)


def messaging_target(chat_id: object) -> tuple[str, str]:
    """Return the platform and where a message for this conversation is sent."""
    chat = parse_messaging_chat(chat_id)
    return (chat.channel, chat.target_id) if chat is not None else ("", "")


def is_owner_chat(chat_id: str | int | None, settings: NullionSettings | None) -> bool:
    """Return whether the owner's personal details may be used in this chat.

    Unlike resolve_messaging_user, this never falls back to the admin. Anything
    unknown, unconfigured or readable by other people is not the owner's chat.
    """
    text = str(chat_id or "").strip().split(":background:", 1)[0]
    channel, separator, identity = text.partition(":")
    if not separator:
        channel, identity = "telegram", text
    channel, identity = channel.lower(), identity.strip()
    if channel == "web":
        # The web server is the loopback-only operator surface.
        return bool(identity)
    if channel not in MESSAGING_CHANNELS or not identity:
        return False
    if channel == "phone":
        chat = parse_messaging_chat(text)
        identity = chat.person if chat is not None else ""
    return _is_owner_identity(channel, identity, settings) and chat_has_one_reader(text)


def _is_owner_identity(channel: str, identity: str, settings: NullionSettings | None) -> bool:
    """Return whether the settings name this account as the owner's. Nothing configured means no."""
    if channel == "phone":
        # A phone chat names the user it was paired for.
        return identity == _ADMIN_ID
    if settings is None:
        try:
            from nullion.config import load_settings

            settings = load_settings()
        except Exception:
            return False
    field_name = "operator_chat_id" if channel == "telegram" else "operator_user_id"
    owner = _normalize_chat_id(getattr(getattr(settings, channel, None), field_name, None))
    return owner is not None and identity == owner


def is_same_persons_private_chat(
    other_chat_id: str, settings: NullionSettings | None, *, principal_id: str | None,
) -> bool:
    """Return whether another saved chat belongs to the person writing now and nobody else reads it.

    The caller has checked with personal_details_allowed that the current chat may show their own history.
    A saved chat has no report of who reads it, so only its ID counts: a shared channel names its place there,
    and Telegram gives groups negative ids.
    """
    if other_chat_id == "web" or other_chat_id.startswith("web:"):
        # Members have no web chat of their own.
        return not str(principal_id or "").startswith("user:")
    chat = parse_messaging_chat(other_chat_id)
    if chat is None or chat.place is not None or chat.person.startswith("-"):
        return False
    if str(principal_id or "").startswith("user:"):
        return member_principal(other_chat_id, settings=settings) == principal_id
    return (_is_owner_identity(chat.channel, chat.person, settings)
            and member_principal(other_chat_id, settings=settings) is None)


def chat_has_one_reader(chat_id: str | int | None) -> bool:
    """Return whether only the person writing can read this chat. Unknown means no."""
    text = str(chat_id or "").strip().split(":background:", 1)[0]
    channel, separator, identity = text.partition(":")
    if not separator:
        channel, identity = "telegram", text
    channel, identity = channel.lower(), identity.strip()
    if channel in {"web", "phone"}:
        return bool(identity)
    chat = parse_messaging_chat(text)
    if chat is not None and chat.place is not None:
        return False
    if channel == "telegram":
        # Telegram gives groups and channels negative ids.
        return bool(identity) and not identity.startswith("-") and _CHAT_IS_PRIVATE.get() is not False
    return channel in {"slack", "discord"} and bool(identity) and _CHAT_IS_PRIVATE.get() is True


def personal_details_allowed(
    chat_id: str | int | None, settings: NullionSettings | None, *, principal_id: str | None,
) -> bool:
    """Return whether this chat may show the writer their own saved facts and history."""
    if str(principal_id or "").startswith("user:"):
        return chat_has_one_reader(chat_id)
    return is_owner_chat(chat_id, settings)


def is_owner_scheduled_job(job: object, conversation_id: str | None, settings: NullionSettings | None) -> bool:
    """Return whether a job is the owner's own and reports to the owner's chat."""
    return (str(getattr(job, "workspace_id", None) or "") == _ADMIN_WORKSPACE_ID
            and is_owner_chat(conversation_id, settings))


def owner_details_allowed_for_tool(principal_id: str | None, flow_context: object) -> bool:
    """Prefer the decision made for the turn; otherwise accept only operator principals."""
    decision = flow_context.get("owner_details_allowed") if isinstance(flow_context, Mapping) else None
    if isinstance(decision, bool):
        return decision
    principal = str(principal_id or "").strip()
    return principal in {"operator", "telegram_chat"} or is_owner_chat(principal, None)


def user_id_for_authenticated_principal(principal_id: str | None) -> str | None:
    """Resolve a runtime-supplied principal to a stable user registry ID."""
    from nullion.connections import principal_has_admin_access

    principal = str(principal_id or "").strip()
    if principal.startswith("user:"):
        user_id = principal.removeprefix("user:")
        return next((user.user_id for user in load_user_registry().users
                     if user.active and user.user_id == user_id), None)
    if principal_has_admin_access(principal):
        return _ADMIN_ID
    return None


NO_ACCESS_WORKSPACE_ID = "workspace_no_access"
UNKNOWN_MEMBER_PRINCIPAL = "user:unknown"


def member_principal(principal_id: str | None, *, settings: NullionSettings | None = None) -> str | None:
    """Return who a member's work belongs to, or None when it is the admin's.

    Chats, scheduled jobs and background runs name the same person in different
    ways. A chat identity that is neither the admin's nor a member's gets a
    principal without any access, never the admin's.
    """
    text = str(principal_id or "").strip().split(":background:", 1)[0]
    kind, _, identity = text.partition(":")
    identity = identity.strip()
    if kind == "user":
        if identity == _ADMIN_ID:
            return None
        return f"user:{identity}" if identity else UNKNOWN_MEMBER_PRINCIPAL
    if kind not in {*MESSAGING_CHANNELS, "workspace"} or not identity:
        return None
    if (chat := parse_messaging_chat(text)) is not None:
        identity = chat.person
    if kind == "workspace" and identity == _ADMIN_WORKSPACE_ID:
        return None
    if kind == "phone":
        # Names the user itself, so nothing has to be looked up and nobody unknown can become the admin.
        return None if identity == _ADMIN_ID else f"user:{identity}"
    registry = load_user_registry(settings=settings)
    members = [user for user in registry.users if user.role == "member"]
    if kind == "workspace":
        # Also when nobody is left there: another workspace is never the admin's.
        owners = [user for user in members if workspace_id_for_user(user) == identity]
        return f"user:{owners[0].user_id}" if len(owners) == 1 else text
    if registry.readable and not members and not registry.multi_user_enabled:
        return None
    matches = [user for user in members if _user_has_identity(user, kind, identity)]
    if matches:
        # An old, inactive row must not hide the person's current one.
        return f"user:{next((user for user in matches if user.active), matches[0]).user_id}"
    return None if _is_admin_identity(kind, identity, registry, settings) else UNKNOWN_MEMBER_PRINCIPAL


def _user_has_identity(user: NullionUser, channel: str, identity: str) -> bool:
    if channel == "phone":
        return user.user_id == identity
    if channel == "telegram" and _normalize_chat_id(user.telegram_chat_id) == identity:
        return True
    return (_normalize_channel(user.messaging_channel) == channel
            and _normalize_chat_id(user.messaging_user_id) == identity)


def _is_admin_identity(
    channel: str, identity: str, registry: UserRegistry, settings: NullionSettings | None,
) -> bool:
    if any(user.role == "admin" and _user_has_identity(user, channel, identity) for user in registry.users):
        return True
    if channel == "phone":
        return identity == _ADMIN_ID
    if channel == "discord" and _normalize_chat_id(os.environ.get("NULLION_DISCORD_OPERATOR_CHANNEL_ID")) == identity:
        return True
    if settings is None:
        try:
            from nullion.config import load_settings

            settings = load_settings()
        except Exception:
            log.warning("The settings could not be read, so the admin's %s chat is not recognised.", channel)
            return False
    field_name = "operator_chat_id" if channel == "telegram" else "operator_user_id"
    return _normalize_chat_id(getattr(getattr(settings, channel, None), field_name, None)) == identity


def users_for_member_principal(
    member: str | None, *, settings: NullionSettings | None = None,
) -> tuple[NullionUser, ...]:
    """Return the active people a value from member_principal stands for."""
    kind, _, identity = str(member or "").partition(":")
    registry = load_user_registry(settings=settings)
    if not registry.multi_user_enabled:
        return ()
    return tuple(
        user for user in registry.users
        if user.active and user.role == "member"
        and (user.user_id if kind == "user" else workspace_id_for_user(user)) == identity
    )


def tool_blocked_for_principal(
    principal_id: str | None,
    tool_name: str | None,
    *,
    settings: NullionSettings | None = None,
) -> bool:
    """Return whether a member may not use a tool at all.

    The admin's block list for a person wins over any permission that person
    has. Someone inactive or unknown may not use any tool.
    """
    member = member_principal(principal_id, settings=settings)
    if member is None:
        return False
    users = users_for_member_principal(member, settings=settings)
    if not users:
        return True
    tool = str(tool_name or "").strip().lower()
    blocked = {str(item).strip().lower() for user in users for item in user.blocked_tools}
    return bool(tool) and ("*" in blocked or tool in blocked)


def workspace_users(
    workspace_id: str | None,
    *,
    settings: NullionSettings | None = None,
) -> tuple[NullionUser, ...]:
    requested_workspace = str(workspace_id or _ADMIN_WORKSPACE_ID).strip() or _ADMIN_WORKSPACE_ID
    registry = load_user_registry(settings=settings)
    return tuple(
        user
        for user in registry.users
        if user.active and (user.workspace_id or _workspace_id_for_name(user.display_name)) == requested_workspace
    )


def workspace_id_for_user(user: NullionUser) -> str:
    return user.workspace_id or _workspace_id_for_name(user.display_name)


def registered_workspace_ids(*, settings: NullionSettings | None = None) -> tuple[str, ...]:
    registry = load_user_registry(settings=settings)
    ids = [
        workspace_id_for_user(user)
        for user in registry.users
        if user.active or user.role == "admin"
    ]
    return tuple(dict.fromkeys(workspace_id for workspace_id in ids if workspace_id))




def messaging_delivery_targets_for_workspace(
    workspace_id: str | None,
    *,
    settings: NullionSettings | None = None,
) -> tuple[MessagingDeliveryTarget, ...]:
    """Return structured chat delivery targets for a workspace.

    This intentionally relies on the user registry and platform settings rather
    than LLM text or prompt content.  A workspace can have more than one active
    user/adapter identity, and notifications should fan out to those identities.
    """
    requested_workspace = str(workspace_id or _ADMIN_WORKSPACE_ID).strip() or _ADMIN_WORKSPACE_ID
    targets: list[MessagingDeliveryTarget] = []
    seen: set[tuple[str, str]] = set()
    for user in workspace_users(requested_workspace, settings=settings):
        principal_id = f"user:{user.user_id}" if user.role == "member" else "telegram_chat"
        channel = _normalize_channel(user.messaging_channel)
        target_id = _normalize_chat_id(user.messaging_user_id)
        if channel == "telegram":
            target_id = _normalize_chat_id(user.telegram_chat_id) or target_id
        if target_id:
            key = (channel, target_id)
            if key not in seen:
                seen.add(key)
                targets.append(
                    MessagingDeliveryTarget(
                        channel=channel,
                        target_id=target_id,
                        principal_id=principal_id,
                        workspace_id=requested_workspace,
                        user_id=user.user_id,
                        display_name=user.display_name,
                    )
                )
    if requested_workspace == _ADMIN_WORKSPACE_ID and settings is not None:
        configured_targets = (
            ("telegram", _normalize_chat_id(settings.telegram.operator_chat_id), "telegram_chat"),
            ("slack", _normalize_chat_id(settings.slack.operator_user_id), "telegram_chat"),
            (
                "discord",
                _normalize_chat_id(os.environ.get("NULLION_DISCORD_OPERATOR_CHANNEL_ID")),
                "telegram_chat",
            ),
        )
        for channel, target_id, principal_id in configured_targets:
            if not target_id:
                continue
            key = (channel, target_id)
            if key in seen:
                continue
            seen.add(key)
            targets.append(
                MessagingDeliveryTarget(
                    channel=channel,
                    target_id=target_id,
                    principal_id=principal_id,
                    workspace_id=requested_workspace,
                    user_id=_ADMIN_ID,
                    display_name="Admin",
                )
            )
    # Last, so a paired phone never takes the place of the chat somebody already gets their messages in.
    from nullion.phone_store import users_with_phones

    with_phone = users_with_phones(settings)
    people = {user.user_id: user for user in workspace_users(requested_workspace, settings=settings)}
    if requested_workspace == _ADMIN_WORKSPACE_ID:
        people.setdefault(_ADMIN_ID, _admin_user(settings))
    targets.extend(
        MessagingDeliveryTarget(
            channel="phone", target_id=user_id,
            principal_id=f"user:{user_id}" if user.role == "member" else "telegram_chat",
            workspace_id=requested_workspace, user_id=user_id, display_name=user.display_name)
        for user_id, user in people.items()
        if user_id in with_phone and is_authorized_messaging_identity("phone", user_id, settings))
    return tuple(targets)


def build_messaging_user_context_prompt(
    channel: str,
    identity: str | int | None,
    settings: NullionSettings | None,
) -> str | None:
    """Build the prompt snippet for the current messaging user's local profile."""
    user = resolve_messaging_user(channel, identity, settings)
    parts = [
        f"Name: {user.display_name}",
        f"Role: {user.role}",
        f"Workspace: {user.workspace_id or _workspace_id_for_name(user.display_name)}",
        f"Messaging app: {user.messaging_channel}",
    ]
    messaging_id = user.messaging_user_id or user.telegram_chat_id
    if messaging_id:
        parts.append(f"Messaging user ID: {messaging_id}")
    if user.notes:
        parts.append(f"Notes: {user.notes}")
    if user.role == "member":
        parts.append("Treat this person as the current end user for this conversation.")
    return "Current messaging user:\n" + "\n".join(parts)


def format_workspace_registry_for_prompt(
    *,
    settings: NullionSettings | None = None,
    only_workspace_id: str | None = None,
) -> str | None:
    """Return structured workspace IDs available to routing/tool prompts."""
    registry = load_user_registry(settings=settings)
    rows: list[str] = []
    seen: set[str] = set()
    for user in registry.users:
        if not user.active:
            continue
        workspace_id = workspace_id_for_user(user)
        if workspace_id in seen or only_workspace_id is not None and workspace_id != only_workspace_id:
            continue
        seen.add(workspace_id)
        rows.append(
            "workspace_id="
            f"{workspace_id}; display_name={user.display_name}; role={user.role}; user_id={user.user_id}"
        )
    if not rows:
        return None
    return (
        "Known workspaces:\n"
        + "\n".join(rows)
        + "\nUse one of these workspace IDs for existing users before creating a new workspace."
    )


__all__ = [
    "build_messaging_user_context_prompt",
    "chat_audience_scope",
    "MessagingChat",
    "is_owner_chat",
    "is_same_persons_private_chat",
    "messaging_target",
    "parse_messaging_chat",
    "shared_chat_id",
    "is_owner_scheduled_job",
    "owner_details_allowed_for_tool",
    "format_workspace_registry_for_prompt",
    "MessagingDeliveryTarget",
    "NullionUser",
    "UserRegistry",
    "is_authorized_messaging_identity",
    "is_authorized_telegram_chat",
    "load_user_registry",
    "messaging_delivery_targets_for_workspace",
    "format_workspace_registry_for_prompt",
    "registered_workspace_ids",
    "resolve_messaging_user",
    "resolve_telegram_user",
    "save_user_registry",
    "tool_blocked_for_principal",
    "workspace_id_for_user",
    "workspace_users",
]
