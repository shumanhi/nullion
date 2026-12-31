"""Shared helpers for Slack and Discord messaging adapters."""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
import json
import html
from hashlib import sha256
import logging
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from urllib.parse import unquote
from uuid import uuid4
import zipfile

from nullion.artifacts import (
    artifact_descriptor_for_path,
    artifact_format_extension,
    artifact_root_for_principal,
    is_deliverable_explicit_media_path,
    path_is_within,
    without_new_attachments,
    is_safe_artifact_path,
    media_candidate_paths_from_text,
    nullion_data_home,
    split_media_reply_attachments,
)
from nullion.approval_context import approval_trigger_flow_label
from nullion.approval_markers import split_tool_approval_marker, strip_tool_approval_marker
from nullion.attachment_format_graph import extension_for_artifact_kind, VALID_ATTACHMENT_EXTENSIONS, plan_attachment_format
from nullion.builder import format_builder_proposal_notification
from nullion.chat_attachments import guess_media_type, image_media_type_from_bytes
from nullion.chat_text import UserMessage, render_user_message, WORKING_ACK_TEXT
from nullion.config import NullionSettings
from nullion.doctor_notices import CLOSE_COMMAND, doctor_notice
from nullion.response_sanitizer import _sanitize_local_paths, sanitize_user_visible_reply
from nullion.shared_location import SharedLocation
from nullion.users import shared_chat_id, is_authorized_messaging_identity, resolve_messaging_user
from nullion.workspace_storage import workspace_storage_roots_for_principal
from nullion.task_frames import TaskFrameStatus


logger = logging.getLogger(__name__)
from nullion.delivery_acknowledgement import (
    delivery_request_id,
    DeliveryRevoked, UnconfirmedDelivery, check_delivery_boundary, send_error_replay_safety,
)


class MessagingAdapterConfigurationError(ValueError):
    """Raised when a messaging adapter is enabled without required settings."""


class MessagingAdapterDependencyError(RuntimeError):
    """Raised when an adapter dependency is not installed."""


@dataclass(frozen=True, slots=True)
class MessagingIngress:
    channel: str
    user_id: str
    text: str
    attachments: tuple[dict[str, str], ...] = ()
    request_id: str | None = None
    message_id: str | None = None
    delivery_target_id: str | None = None
    delivery_topic_id: str | None = None
    reply_context: dict[str, object] | None = None
    # None means the platform did not say; treated as readable by other people.
    is_private: bool | None = None
    # Which of the person's chats, in an app that has several.
    conversation_id: str | None = None
    # What the person shared for this one message.
    shared_location: SharedLocation | None = None

    @property
    def operator_chat_id(self) -> str:
        """The conversation. A chat other people can read never shares the person's private one."""
        if self.conversation_id:
            return self.conversation_id
        if self.is_private is not True and self.delivery_target_id and self.channel != "telegram":
            return shared_chat_id(self.channel, self.delivery_target_id, self.user_id)
        return f"{self.channel}:{self.user_id}"

    @property
    def reminder_chat_id(self) -> str:
        return f"{self.channel}:{self.delivery_target_id or self.user_id}"


@dataclass(frozen=True, slots=True)
class PlatformDelivery:
    text: str | None
    attachments: tuple[Path, ...]
    media_directive_count: int = 0
    unavailable_attachment_count: int = 0
    pending_attachment_count: int = 0

    @property
    def requires_attachment_delivery(self) -> bool:
        return self.media_directive_count > 0 or self.pending_attachment_count > 0

    @property
    def has_deliverable_attachments(self) -> bool:
        return bool(self.attachments)


@dataclass(frozen=True, slots=True)
class PlatformDeliveryReceipt:
    receipt_id: str
    channel: str
    target_id: str | None
    status: str
    text_delivered: bool
    attachment_count: int
    attachment_required: bool
    unavailable_attachment_count: int = 0
    pending_attachment_count: int = 0
    request_id: str | None = None
    message_id: str | None = None
    error: str | None = None
    created_at: datetime | None = None
    delivered_text: str | None = None
    attachment_names: tuple[str, ...] = ()
    delivery_progress: dict | None = None
    hard_limit_approval_id: str | None = None
    hard_limit_topic_id: str | None = None

    def to_record(self) -> dict[str, object]:
        created_at = self.created_at or datetime.now(UTC)
        return {
            "receipt_id": self.receipt_id,
            "channel": self.channel,
            "target_id": self.target_id,
            "status": self.status,
            "text_delivered": self.text_delivered,
            "attachment_count": self.attachment_count,
            "attachment_required": self.attachment_required,
            "unavailable_attachment_count": self.unavailable_attachment_count,
            "pending_attachment_count": self.pending_attachment_count,
            "request_id": self.request_id,
            "message_id": self.message_id,
            "error": self.error,
            "created_at": created_at.isoformat(),
            "delivered_text": self.delivered_text,
            "attachment_names": list(self.attachment_names),
            "delivery_progress": self.delivery_progress,
            **({"hard_limit_approval_id": self.hard_limit_approval_id,
                "hard_limit_topic_id": self.hard_limit_topic_id} if self.hard_limit_approval_id else {}),
        }


@dataclass(frozen=True, slots=True)
class PlatformDeliveryResult:
    delivery: PlatformDelivery
    receipt: PlatformDeliveryReceipt
    text_sent: bool = False
    attachments_sent: bool = False
    fallback_text_sent: bool = False
    unconfirmed: UnconfirmedDelivery | None = None
    hard_limit_control_receipt: PlatformDeliveryReceipt | None = None
    separate_text_receipt: PlatformDeliveryReceipt | None = None

    @property
    def ok(self) -> bool:
        return (self.unconfirmed is None and delivery_receipt_transport_succeeded(self.receipt)
                and (self.hard_limit_control_receipt is None or self.hard_limit_control_receipt.hard_limit_approval_id is not None)
                and (self.separate_text_receipt is None or delivery_receipt_transport_succeeded(self.separate_text_receipt)))

    @property
    def publication_receipt(self) -> PlatformDeliveryReceipt:
        """The whole reply may be incomplete even after a successful document upload."""
        if self.receipt.status == "succeeded" and (
            not self.ok or any(part is not None and part.status != "succeeded"
                               for part in (self.separate_text_receipt, self.hard_limit_control_receipt))
        ):
            return replace(self.receipt, status="partial")
        return self.receipt

    def require_delivery_acknowledgement(self) -> bool:
        if self.unconfirmed is not None:
            raise self.unconfirmed
        if self.fallback_text_sent and not self.ok:
            # A delivered failure notice doesn't confirm any part of the requested file.
            outcome = UnconfirmedDelivery(status='failed', unsent=self.delivery.attachments)
            outcome.confirmed_notice = platform_delivery_failure_reply(self.delivery)
            outcome.any_output_confirmed = outcome.notice_sent = outcome.notice_attempted = True
            raise outcome
        return self.ok


PlatformTextSender = Callable[[str], Awaitable[bool | None]]
PlatformAttachmentSender = Callable[[str | None, tuple[Path, ...]], Awaitable[bool]]
PlatformControlSender = Callable[[str], Awaitable[str | None]]


@dataclass(frozen=True, slots=True)
class HardLimitControl:
    approval_id: str
    choices: tuple[str, ...]
    progress: str | None = None
    title: str = ""

    def render(self, *, recovery=False, explicit_only=False) -> str:
        paragraph = ("The budget card could not be confirmed."
                     if recovery else "This request reached its tool limit. Continue from saved progress or stop here.")
        command = f"Use /approve {self.approval_id} followed by the choice number."
        paragraphs = (self.title, paragraph) if self.title and not recovery else (paragraph,)
        return render_user_message(UserMessage(paragraphs=paragraphs, choices=self.choices,
            footer=command if recovery or explicit_only else f"Reply with a number here. {command}"))


@dataclass(frozen=True, slots=True)
class DeliveryContract:
    """Platform-neutral contract for the final delivery boundary.

    `requires_attachment_delivery` is authoritative. It must come from graph
    state, task contracts, generated artifact directives, or tool outputs by
    the time we send. User text classifiers are deliberately kept out of this
    boundary so delivery cannot depend on brittle verb matching.
    """

    requires_text_delivery: bool = True
    requires_attachment_delivery: bool = False
    allow_attachment_delivery: bool = False
    allow_plain_path_attachment_delivery: bool = False
    required_attachment_extensions: tuple[str, ...] = ()
    source: str = "message"

    @classmethod
    def message_only(cls) -> "DeliveryContract":
        return cls()

    @classmethod
    def attachment_required(
        cls,
        *,
        source: str,
        allow_plain_paths: bool = False,
        required_attachment_extensions: tuple[str, ...] = (),
    ) -> "DeliveryContract":
        return cls(
            requires_attachment_delivery=True,
            allow_attachment_delivery=True,
            allow_plain_path_attachment_delivery=allow_plain_paths,
            required_attachment_extensions=required_attachment_extensions,
            source=source,
        )


_ATTACHMENT_UNAVAILABLE_REPLY = (
    "I couldn't attach the requested file."
)
_ATTACHMENT_UPLOAD_FAILED_REPLY = (
    "I couldn't upload the requested attachment to this platform. "
    "I won't mark it delivered."
)
_PRIMARY_RENDERED_ATTACHMENT_SUFFIXES = frozenset(
    {".pdf", ".docx", ".pptx", ".xlsx", ".html", ".htm"}
)
_TEXT_SIDECAR_ATTACHMENT_SUFFIXES = frozenset({".txt", ".md"})
_INTERNAL_STATE_ATTACHMENT_SUFFIXES = frozenset({".json", ".jsonl", ".db", ".sqlite", ".sqlite3"})
_DATA_SIDECAR_ATTACHMENT_SUFFIXES = frozenset({".csv", ".tsv"}) | _INTERNAL_STATE_ATTACHMENT_SUFFIXES
_IMAGE_ATTACHMENT_SUFFIXES = frozenset({".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp"})
_SUPPORT_IMAGE_ATTACHMENT_SUFFIXES = _IMAGE_ATTACHMENT_SUFFIXES | frozenset({".svg"})
_MESSAGING_ATTACHMENT_UPLOAD_ATTEMPTS = 3
_MESSAGING_ATTACHMENT_UPLOAD_RETRY_DELAY_SECONDS = 0.5
_MESSAGING_DELIVERY_RETRY_AFTER_MAX_SECONDS = 600.0
_DEFAULT_MAX_AUTOMATIC_ATTACHMENT_BATCH = 12
_DEFAULT_TELEGRAM_ATTACHMENT_UPLOAD_LIMIT_BYTES = 50 * 1024 * 1024
_EXTERNAL_INLINE_TAG_PATTERN = re.compile(
    r"</?(?:b|strong|i|em|u|s|strike|code|span)(?:\s+[^>]*)?>",
    re.IGNORECASE,
)


def messaging_upload_root() -> Path:
    return nullion_data_home() / "uploads"


def messaging_media_scratch_root() -> Path:
    return nullion_data_home() / "tmp" / "media"


def ensure_messaging_storage_roots() -> tuple[Path, Path]:
    upload_root = messaging_upload_root()
    media_scratch_root = messaging_media_scratch_root()
    upload_root.mkdir(parents=True, exist_ok=True)
    media_scratch_root.mkdir(parents=True, exist_ok=True)
    return upload_root, media_scratch_root


def messaging_delivery_receipts_path() -> Path:
    return nullion_data_home() / "delivery_receipts.jsonl"


def delivery_receipt_status(
    delivery: PlatformDelivery,
    *,
    transport_ok: bool,
) -> str:
    if not transport_ok:
        return "failed"
    unavailable = int(getattr(delivery, "unavailable_attachment_count", 0) or 0)
    required = bool(getattr(delivery, "requires_attachment_delivery", False))
    attachments = tuple(getattr(delivery, "attachments", ()) or ())
    pending = int(getattr(delivery, "pending_attachment_count", 0) or 0)
    if pending and not attachments:
        return "pending_confirmation"
    if required and not attachments:
        return "failed"
    if unavailable:
        return "partial"
    return "succeeded"


def delivery_receipt_transport_succeeded(receipt: PlatformDeliveryReceipt) -> bool:
    """Return whether the platform boundary accepted the message we sent.

    `pending_confirmation` means Nullion intentionally sent a confirmation or
    narrowing prompt instead of flooding the chat with attachments. That is a
    successful platform delivery even though the original attachment request is
    still pending user choice.
    """
    return receipt.status in {"succeeded", "partial", "pending_confirmation"}


def build_platform_delivery_receipt(
    *,
    channel: str,
    target_id: str | None,
    delivery: PlatformDelivery,
    transport_ok: bool,
    request_id: str | None = None,
    message_id: str | None = None,
    error: str | None = None,
    hard_limit_approval_id: str | None = None,
    hard_limit_topic_id: str | None = None,
) -> PlatformDeliveryReceipt:
    delivered_text = str(getattr(delivery, "text", None) or "").strip()
    delivered_attachments = tuple(getattr(delivery, "attachments", ()) or ())
    return PlatformDeliveryReceipt(
        receipt_id=f"dr-{uuid4().hex}",
        channel=str(channel or "unknown"),
        target_id=None if target_id is None else str(target_id),
        status=delivery_receipt_status(delivery, transport_ok=transport_ok),
        text_delivered=bool(delivered_text) and transport_ok,
        attachment_count=len(delivered_attachments) if transport_ok else 0,
        attachment_required=bool(getattr(delivery, "requires_attachment_delivery", False)),
        unavailable_attachment_count=int(getattr(delivery, "unavailable_attachment_count", 0) or 0),
        pending_attachment_count=int(getattr(delivery, "pending_attachment_count", 0) or 0),
        request_id=request_id or delivery_request_id.get(),
        message_id=message_id,
        error=error,
        hard_limit_approval_id=hard_limit_approval_id if transport_ok and message_id and delivered_text else None,
        hard_limit_topic_id=hard_limit_topic_id,
        created_at=datetime.now(UTC),
        delivered_text=delivered_text if transport_ok and delivered_text else None,
        attachment_names=(
            tuple(path.name for path in delivered_attachments if path.name)
            if transport_ok
            else ()
        ),
    )


def _receipt_ids(receipt):
    progress = receipt.delivery_progress or {}
    return tuple(progress.get("message_ids") or ((receipt.message_id,) if receipt.message_id else ()))


def _combine_caption_failure(text_result, documents):
    """A delivered prefix or a complete file cannot confirm the other parts."""
    if text_result is None:
        return documents
    caption = text_result.receipt
    progress = caption.delivery_progress or {}
    text_issue = text_result.unconfirmed
    documents.confirmed_text = bool(text_result.ok and caption.text_delivered
                                    and progress.get("confirmed_text", True))
    documents.partial_text = bool(not documents.confirmed_text and (
        caption.text_delivered or progress.get("partial_text") or (text_issue and text_issue.partial_text)))
    if documents.partial_text:
        documents.text_status = text_issue.status if text_issue is not None else caption.status
    documents.message_ids = tuple(dict.fromkeys((*_receipt_ids(caption), *documents.message_ids)))
    documents.any_output_confirmed = bool(documents.any_output_confirmed or documents.confirmed
                                          or documents.confirmed_text or documents.partial_text)
    if text_issue is not None and text_issue.status == "unknown" and not isinstance(documents, DeliveryRevoked):
        documents.status = "unknown"
    return documents


def record_unconfirmed_delivery(delivery, exc, *, channel, target_id, request_id=None, receipt_transform=None):
    receipt = replace(build_platform_delivery_receipt(channel=channel, target_id=target_id,
        delivery=delivery, transport_ok=False, request_id=request_id), status=exc.status,
        attachment_count=len(exc.confirmed), attachment_names=tuple(Path(p).name for p in exc.confirmed),
        error=str(exc), delivery_progress=exc.progress(), text_delivered=exc.confirmed_text,
        delivered_text=delivery.text if exc.confirmed_text else None,
        message_id=exc.message_ids[0] if exc.message_ids else None)
    return _persist_delivery(receipt, receipt_transform)


def record_acknowledged_text(delivery, *, channel, target_id, request_id, message_id, receipt_transform=None):
    """Persist an acknowledged stream edit without replaying the transport."""
    receipt = build_platform_delivery_receipt(channel=channel, target_id=target_id,
        delivery=delivery, transport_ok=True, request_id=request_id, message_id=message_id)
    return _persist_delivery(receipt, receipt_transform)


def _persist_delivery(receipt, transform):
    """Apply transport acknowledgements before writing the one durable receipt."""
    if transform is not None:
        receipt = transform(receipt)
    record_platform_delivery_receipt(receipt)
    return receipt


def record_platform_delivery_receipt(
    receipt: PlatformDeliveryReceipt,
    *,
    path: Path | None = None,
) -> bool:
    """Persist a best-effort platform delivery receipt without affecting delivery."""
    try:
        receipt_path = path or messaging_delivery_receipts_path()
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        with receipt_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(receipt.to_record(), sort_keys=True) + "\n")
        return True
    except Exception:
        return False


def list_platform_delivery_receipts(
    *,
    limit: int = 20,
    status: str | None = None,
    path: Path | None = None,
) -> list[dict[str, object]]:
    receipt_path = path or messaging_delivery_receipts_path()
    try:
        lines = receipt_path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []
    except Exception:
        return []
    records: list[dict[str, object]] = []
    normalized_status = str(status or "").strip().lower()
    for line in reversed(lines):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(record, dict):
            continue
        if normalized_status and str(record.get("status") or "").strip().lower() != normalized_status:
            continue
        records.append(record)
        if len(records) >= max(1, limit):
            break
    return records


def messaging_file_allowed_roots(*extra_roots: object) -> tuple[Path, ...]:
    upload_root, media_scratch_root = ensure_messaging_storage_roots()
    roots: list[Path] = [upload_root, media_scratch_root]
    for root in extra_roots:
        if root is None:
            continue
        if isinstance(root, (list, tuple, set, frozenset)):
            roots.extend(Path(item).expanduser() for item in root if str(item).strip())
            continue
        if str(root).strip():
            roots.append(Path(root).expanduser())
    return tuple(dict.fromkeys(root.resolve() for root in roots))


def require_authorized_ingress(ingress: MessagingIngress, settings: NullionSettings) -> bool:
    return is_authorized_messaging_identity(ingress.channel, ingress.user_id, settings)


def messaging_chat_enabled(channel: str, settings: NullionSettings | None) -> bool:
    normalized = str(channel or "").strip().lower()
    if settings is None:
        return False
    if normalized == "telegram":
        return bool(getattr(getattr(settings, "telegram", None), "chat_enabled", False))
    if normalized == "slack":
        return bool(getattr(getattr(settings, "slack", None), "enabled", False))
    if normalized == "discord":
        return bool(getattr(getattr(settings, "discord", None), "enabled", False))
    if normalized == "phone":
        return bool(getattr(getattr(settings, "phone", None), "enabled", False))
    if normalized == "web":
        return True
    return False


def _history_channel_label(ingress: MessagingIngress) -> str:
    labels = {
        "telegram": "Telegram",
        "slack": "Slack",
        "discord": "Discord",
        "web": "Web",
    }
    prefix = labels.get(ingress.channel, ingress.channel.title() or ingress.channel)
    return f"{prefix} · {ingress.user_id}" if ingress.user_id else prefix


def save_messaging_chat_history(ingress: MessagingIngress, reply: str | None) -> None:
    """Best-effort persistence for the admin all-channel history viewer."""
    if ingress.channel == "phone":
        return  # The phone shows this history, so its app saves each message when it shows it.
    try:
        from nullion.chat_store import get_chat_store

        conversation_id = ingress.operator_chat_id
        if not conversation_id:
            return
        store = get_chat_store()
        channel_label = _history_channel_label(ingress)
        if ingress.text:
            store.save_message(
                conversation_id,
                "user",
                ingress.text,
                channel=conversation_id,
                channel_label=channel_label,
            )
        if reply:
            store.save_message(
                conversation_id,
                "bot",
                str(reply),
                channel=conversation_id,
                channel_label=channel_label,
            )
    except Exception:
        # Chat delivery should never fail because local history persistence did.
        return


@dataclass(frozen=True, slots=True)
class _MessagingDecisionSnapshot:
    pending_approval_ids: frozenset[str]
    pending_builder_proposal_ids: frozenset[str]
    pending_doctor_action_ids: frozenset[str]
    reminder_ids: frozenset[str]


def _pending_doctor_action_ids(runtime) -> frozenset[str]:
    store = getattr(runtime, "store", None)
    list_actions = getattr(store, "list_doctor_actions", None)
    if list_actions is None:
        return frozenset()
    try:
        return frozenset(
            str(action.get("action_id") or "")
            for action in list_actions()
            if str(action.get("status") or "").lower() == "pending" and action.get("action_id")
        )
    except Exception:
        return frozenset()


def _pending_approval_ids(runtime) -> frozenset[str]:
    store = getattr(runtime, "store", None)
    list_approvals = getattr(store, "list_approval_requests", None)
    if list_approvals is None:
        return frozenset()
    try:
        return frozenset(
            str(getattr(approval, "approval_id", "") or "")
            for approval in list_approvals()
            if str(getattr(getattr(approval, "status", None), "value", getattr(approval, "status", ""))).lower() == "pending"
            and getattr(approval, "approval_id", None)
        )
    except Exception:
        return frozenset()


def _pending_builder_proposal_ids(runtime) -> frozenset[str]:
    list_proposals = getattr(runtime, "list_pending_builder_proposals", None)
    if list_proposals is None:
        return frozenset()
    try:
        return frozenset(
            str(getattr(proposal, "proposal_id", "") or "")
            for proposal in list_proposals()
            if getattr(proposal, "proposal_id", None)
        )
    except Exception:
        return frozenset()


def _reminder_ids(runtime) -> frozenset[str]:
    store = getattr(runtime, "store", None)
    list_reminders = getattr(store, "list_reminders", None)
    if list_reminders is None:
        return frozenset()
    try:
        return frozenset(
            str(getattr(reminder, "task_id", "") or "")
            for reminder in list_reminders()
            if getattr(reminder, "task_id", None)
        )
    except Exception:
        return frozenset()


def _capture_messaging_decision_snapshot(service) -> _MessagingDecisionSnapshot:
    runtime = getattr(service, "runtime", None)
    return _MessagingDecisionSnapshot(
        pending_approval_ids=_pending_approval_ids(runtime),
        pending_builder_proposal_ids=_pending_builder_proposal_ids(runtime),
        pending_doctor_action_ids=_pending_doctor_action_ids(runtime),
        reminder_ids=_reminder_ids(runtime),
    )


def _new_approval_text_fallbacks(
    runtime, before_ids: frozenset[str], *, conversation_id: str, own_requests_only: bool,
) -> tuple[str, ...]:
    from nullion.approval_context import approval_belongs_to_conversation
    from nullion.admin_settings import SETTINGS_REQUEST_KIND
    from nullion.agent_turn_limits import is_bound_hard_limit, is_research_pause
    store = getattr(runtime, "store", None)
    list_approvals = getattr(store, "list_approval_requests", None)
    if list_approvals is None or conversation_id.startswith("phone:"):
        return ()  # The phone app shows every open request as a card with buttons.
    from nullion.approval_display import numbered_approval_message
    from nullion.approvals import has_numbered_choices
    from nullion.member_approvals import approval_member, is_memory_card

    def belongs_here(approval):
        return approval_belongs_to_conversation(store, approval, conversation_id)

    try:
        approvals = [
            approval
            for approval in list_approvals()
            if str(getattr(getattr(approval, "status", None), "value", getattr(approval, "status", ""))).lower() == "pending"
            and str(getattr(approval, "approval_id", "") or "") not in before_ids
            and getattr(approval, "request_kind", None) != SETTINGS_REQUEST_KIND
            and not is_bound_hard_limit(approval, None)
            # This conversation's paused turn already shows its own card with the choices.
            and not (is_research_pause(approval) and belongs_here(approval))
            and not is_memory_card(approval)
            # The admin gets a member's request directly, and the member's own reply says it is waiting.
            and approval_member(approval) is None
            and (not own_requests_only or belongs_here(approval))
        ]
    except Exception:
        return ()
    fallbacks: list[str] = []
    for approval in approvals:
        approval_id = str(getattr(approval, "approval_id", "") or "")
        if not approval_id:
            continue
        if has_numbered_choices(approval):
            fallbacks.append(numbered_approval_message(approval, reply_here=False))
            continue
        requested_by = str(getattr(approval, "requested_by", "") or "unknown")
        action = str(getattr(approval, "action", "") or "action")
        resource = str(getattr(approval, "resource", "") or "resource")
        trigger_label = approval_trigger_flow_label(approval)
        trigger_lines = [f"Triggered by: {trigger_label}"] if trigger_label else []
        fallbacks.append(
            "\n".join([
                "Approval pending",
                f"ID: {approval_id}",
                f"Request: {requested_by} wants {action} on {resource}",
                *trigger_lines,
                "",
                f"Inspect: /approval {approval_id}",
                f"Approve: /approve {approval_id}",
                f"Deny: /deny {approval_id}",
            ])
        )
    return tuple(fallbacks)


def _approval_status_value(approval) -> str:
    status = getattr(approval, "status", None)
    return str(getattr(status, "value", status)).lower()


def owned_hard_limit_control(runtime, approval_id, ingress) -> HardLimitControl | None:
    """Identify a pending card owned by this conversation without changing approval state."""
    from nullion.agent_turn_limits import hard_limit_checkpoint_matches, is_research_pause
    from nullion.approval_display import approval_display_from_request

    store = getattr(runtime, "store", None)
    if not approval_id or store is None or ingress.channel not in {"slack", "discord"}:
        return None
    approval = store.get_approval_request(approval_id)
    if (approval is None or approval.requested_by != ingress.operator_chat_id
            or _approval_status_value(approval) != "pending"):
        return None
    suspended = store.get_suspended_turn(approval_id)
    display = approval_display_from_request(approval)
    if is_research_pause(approval):
        if getattr(suspended, "conversation_id", None) != ingress.operator_chat_id:
            return None
        return HardLimitControl(approval.approval_id, display.choices, display.detail, display.title)
    if not hard_limit_checkpoint_matches(approval, suspended):
        return None
    context = approval.context or {}
    return HardLimitControl(approval.approval_id, display.choices, context.get("tool_limit_evidence"), display.title)


def without_own_card(runtime, approval_id: str | None, fallbacks: tuple[str, ...]) -> tuple[str, ...]:
    """The paused turn shows its own card, so drop the general notice for the same request."""
    from nullion.approval_display import numbered_approval_message
    from nullion.approvals import has_numbered_choices

    approval = runtime.store.get_approval_request(approval_id) if runtime is not None and approval_id else None
    if not has_numbered_choices(approval):
        return fallbacks
    notice = numbered_approval_message(approval, reply_here=False)
    return tuple(text for text in fallbacks if text != notice)


def _approval_text_fallback_for_marker(runtime, approval_id: str | None, *, conversation_id=None) -> tuple[str, ...]:
    from nullion.admin_settings import SETTINGS_REQUEST_KIND, settings_review_detail
    from nullion.agent_turn_limits import hard_limit_checkpoint_matches, is_bound_hard_limit, is_research_pause
    from nullion.approval_display import approval_display_from_request, numbered_approval_message
    from nullion.approval_context import approval_belongs_to_conversation
    from nullion.approvals import has_numbered_choices
    from nullion.member_approvals import approval_member, is_memory_card, waiting_text
    store = getattr(runtime, "store", None)
    if store is None:
        return ()
    approvals = []
    if approval_id:
        get_approval = getattr(store, "get_approval_request", None)
        if get_approval is None:
            return ()
        approval = get_approval(approval_id)
        if approval is not None:
            approvals.append(approval)
    else:
        list_approvals = getattr(store, "list_approval_requests", None)
        if list_approvals is None:
            return ()
        approvals = [
            approval
            for approval in list_approvals()
            if _approval_status_value(approval) == "pending"
            and (conversation_id is None or approval_belongs_to_conversation(store, approval, conversation_id))
        ]
        if len(approvals) != 1:
            return ()
    fallbacks = []
    for approval in approvals:
        if _approval_status_value(approval) != "pending":
            continue
        if str(conversation_id or "").startswith("phone:") and approval_member(approval) is None:
            continue  # The phone app shows it as a card with buttons.
        current_id = str(getattr(approval, "approval_id", "") or "")
        if not current_id:
            continue
        if is_bound_hard_limit(approval, None):
            if (approval_id != current_id or conversation_id != approval.requested_by
                    or not hard_limit_checkpoint_matches(approval, store.get_suspended_turn(current_id))):
                continue
            display = approval_display_from_request(approval)
            fallbacks.append(render_user_message(UserMessage(paragraphs=(display.title, display.copy, display.detail,
                "Reply with a number in this conversation."), choices=display.choices,
                footer=f"If you’ve moved on to another turn, use /approve {current_id} followed by the choice number.")))
            continue
        if is_research_pause(approval):
            display = approval_display_from_request(approval)
            fallbacks.append(render_user_message(UserMessage(paragraphs=(display.title, display.copy, display.detail),
                choices=display.choices, footer=f"Use /approve {current_id} followed by the choice number.")))
            continue
        if getattr(approval, "request_kind", None) == SETTINGS_REQUEST_KIND:
            fallbacks.append("\n".join(("Review settings change", settings_review_detail(approval),
                                       "", "1. Apply once", "2. Cancel")))
            continue
        if is_memory_card(approval):
            if approval_belongs_to_conversation(store, approval, conversation_id):
                display = approval_display_from_request(approval)
                fallbacks.append(render_user_message(UserMessage(paragraphs=(display.title, display.detail, display.copy),
                    choices=display.choices, footer="Reply with a number in this conversation.")))
            continue
        if approval_member(approval):
            fallbacks.append(waiting_text(approval))
            continue
        if has_numbered_choices(approval):
            fallbacks.append(numbered_approval_message(approval, reply_here=bool(approval_id)))
            continue
        requested_by = str(getattr(approval, "requested_by", "") or "unknown")
        action = str(getattr(approval, "action", "") or "action")
        resource = str(getattr(approval, "resource", "") or "resource")
        trigger_label = approval_trigger_flow_label(approval)
        trigger_lines = [f"Triggered by: {trigger_label}"] if trigger_label else []
        fallbacks.append(
            "\n".join([
                "Approval pending",
                f"ID: {current_id}",
                f"Request: {requested_by} wants {action} on {resource}",
                *trigger_lines,
                "",
                f"Inspect: /approval {current_id}",
                f"Approve: /approve {current_id}",
                f"Deny: /deny {current_id}",
            ])
        )
    return tuple(fallbacks)


def _new_builder_proposal_text_fallbacks(runtime, before_ids: frozenset[str]) -> tuple[str, ...]:
    list_proposals = getattr(runtime, "list_pending_builder_proposals", None)
    if list_proposals is None:
        return ()
    try:
        proposals = [
            proposal
            for proposal in list_proposals()
            if str(getattr(proposal, "proposal_id", "") or "") not in before_ids
        ]
    except Exception:
        return ()
    fallbacks: list[str] = []
    for record in proposals:
        fallbacks.append(format_builder_proposal_notification(record))
    return tuple(fallbacks)


def _new_doctor_action_text_fallbacks(runtime, before_ids: frozenset[str], *, settings=None) -> tuple[str, ...]:
    store = getattr(runtime, "store", None)
    list_actions = getattr(store, "list_doctor_actions", None)
    if list_actions is None:
        return ()
    try:
        pending_actions = [
            action
            for action in list_actions()
            if str(action.get("status") or "").lower() == "pending"
            and str(action.get("action_id") or "") not in before_ids
        ]
    except Exception:
        return ()
    fallbacks: list[str] = []
    for action in pending_actions:
        action_id = str(action.get("action_id") or "")
        if not action_id:
            continue
        notice = doctor_notice(action, settings=settings)
        if not notice.push:
            continue
        fallbacks.append("\n\n".join(part for part in (
            f"Doctor: {notice.title}", notice.happened, notice.done,
            "\n".join(f"{index}. {label} ({effect}): "
                      + (f"/doctor dismiss {action_id}" if command == CLOSE_COMMAND else f"/doctor run {action_id} {command}")
                      for index, (label, command, effect) in enumerate(notice.choices, 1)),
        ) if part))
    return tuple(fallbacks)


def _new_reminder_text_fallbacks(
    runtime, before_ids: frozenset[str], *, chat_id: str | None = None,
) -> tuple[str, ...]:
    from nullion.reminders import format_reminder_due_at

    store = getattr(runtime, "store", None)
    list_reminders = getattr(store, "list_reminders", None)
    if list_reminders is None:
        return ()
    try:
        reminders = [
            reminder
            for reminder in list_reminders()
            if str(getattr(reminder, "task_id", "") or "") not in before_ids
            and (chat_id is None or getattr(reminder, "chat_id", None) == chat_id)
        ]
    except Exception:
        return ()
    fallbacks: list[str] = []
    for reminder in reminders:
        task_id = str(getattr(reminder, "task_id", "") or "")
        text = str(getattr(reminder, "text", "") or "Reminder")
        due_at = getattr(reminder, "due_at", None)
        due_text = format_reminder_due_at(due_at)
        fallbacks.append(
            "\n".join([
                "Reminder set",
                f"ID: {task_id}",
                f"When: {due_text}",
                f"Text: {text}",
                "",
                f"Cancel: /reminder cancel {task_id}",
                "Edit: send a new reminder request, then cancel this one if needed.",
            ])
        )
    return tuple(fallbacks)


def _new_decision_text_fallbacks(
    service, before: _MessagingDecisionSnapshot, ingress: MessagingIngress,
) -> tuple[str, ...]:
    runtime = getattr(service, "runtime", None)
    if ingress.is_private is not True or _is_member(ingress.operator_chat_id):
        # Other work can create notices while this turn runs. Only the admin's private chat may show those.
        return (
            *_new_approval_text_fallbacks(
                runtime, before.pending_approval_ids, conversation_id=ingress.operator_chat_id,
                own_requests_only=True),
            *_new_reminder_text_fallbacks(runtime, before.reminder_ids, chat_id=ingress.reminder_chat_id),
        )
    return (
        *_new_approval_text_fallbacks(runtime, before.pending_approval_ids, conversation_id=ingress.operator_chat_id,
                                      own_requests_only=False),
        *_new_builder_proposal_text_fallbacks(runtime, before.pending_builder_proposal_ids),
        *_new_doctor_action_text_fallbacks(runtime, before.pending_doctor_action_ids,
                                          settings=getattr(service, "settings", None)),
        *_new_reminder_text_fallbacks(runtime, before.reminder_ids),
    )


def _append_decision_fallbacks(reply: str | None, fallbacks: tuple[str, ...]) -> str | None:
    if not fallbacks:
        return reply
    text = str(reply or "").strip()
    suffix = "\n\n".join(fallbacks)
    return f"{text}\n\n{suffix}" if text else suffix


def handle_messaging_ingress_result(
    service,
    ingress: MessagingIngress,
    *,
    turn_dispatch_decision=None,
    text_delta_callback=None,
    activity_callback=None,
    cancellation_checker=None,
):
    from nullion.messaging_turn_graph import run_messaging_turn_graph

    return run_messaging_turn_graph(
        service,
        ingress,
        turn_dispatch_decision=turn_dispatch_decision,
        text_delta_callback=text_delta_callback,
        activity_callback=activity_callback,
        cancellation_checker=cancellation_checker,
    )


def handle_messaging_ingress(service, ingress: MessagingIngress, *, turn_dispatch_decision=None) -> str | None:
    return handle_messaging_ingress_result(
        service,
        ingress,
        turn_dispatch_decision=turn_dispatch_decision,
    ).reply


def principal_id_for_messaging_identity(channel: str, user_id: object, settings: NullionSettings | None = None) -> str:
    user = resolve_messaging_user(channel, str(user_id or "").strip(), settings)
    return f"user:{user.user_id}" if user.role == "member" else "telegram_chat"


def _is_member(principal_id: str | None) -> bool:
    from nullion.users import member_principal

    return member_principal(principal_id) is not None


def _messaging_output_roots(*, principal_id: str | None) -> tuple[Path, ...]:
    roots = [artifact_root_for_principal(principal_id)]
    try:
        workspace_roots = workspace_storage_roots_for_principal(principal_id)
        roots.extend([workspace_roots.artifacts, workspace_roots.files, workspace_roots.media])
    except Exception:
        pass
    if _is_member(principal_id):
        return tuple(dict.fromkeys(root.resolve() for root in roots))
    workspace_root = os.environ.get("NULLION_WORKSPACE_ROOT")
    if isinstance(workspace_root, str) and workspace_root.strip():
        workspace_path = Path(workspace_root).expanduser()
        roots.extend([workspace_path / "artifacts", workspace_path / "files", workspace_path / "media"])
    try:
        cwd = Path.cwd().resolve()
        roots.extend([cwd / "artifacts", cwd / "files", cwd / "media"])
    except Exception:
        pass
    data_root = nullion_data_home()
    roots.extend([data_root / "outputs", data_root / ".nullion-artifacts"])
    return tuple(dict.fromkeys(root.resolve() for root in roots))


def _is_deliverable_messaging_attachment(
    path: Path,
    *,
    principal_id: str | None,
    own_files: frozenset[Path] = frozenset(),
) -> bool:
    for root in _messaging_output_roots(principal_id=principal_id):
        if artifact_descriptor_for_path(path, artifact_root=root) is not None:
            return True
    return _comes_from_the_run(path, principal_id=principal_id, own_files=own_files) and is_deliverable_explicit_media_path(path)


def _comes_from_the_run(path: Path, *, principal_id: str | None, own_files: frozenset[Path]) -> bool:
    """Whether a file outside this conversation's output folders was uploaded, or made, opened or found by the run."""
    if _looks_like_workspace_artifact_path(path) or _is_member(principal_id):
        # A member gets files from their own workspace only.
        return False
    resolved = path.expanduser().resolve()
    return resolved in own_files or path_is_within(resolved, messaging_upload_root().resolve()) or is_safe_artifact_path(path)


def _as_tool_results(tool_results) -> list:
    from nullion.tools import ToolResult

    return [ToolResult(str(row.get("invocation_id") or ""), str(row.get("tool_name") or ""), str(row.get("status") or ""),
                       row.get("output"), row.get("error")) if isinstance(row, dict) else row for row in tool_results or ()]


def _files_of_run(tool_results) -> frozenset[Path]:
    """Files that a local tool of this run made, opened or found. Words of the reply or of a page never add one."""
    from nullion.response_fulfillment_contract import artifact_paths_from_tool_results
    from nullion.tools import normalize_tool_status

    results = _as_tool_results(tool_results)
    results = [result for result in results if normalize_tool_status(getattr(result, "status", None)) == "completed"
               and isinstance(getattr(result, "output", None), dict)]
    # What a command printed can come from a page. The tool itself says which files the command named or changed.
    paths = artifact_paths_from_tool_results([
        replace(result, output={**result.output, "stdout": ""}) if result.tool_name == "terminal_exec" else result for result in results])
    for result in results:
        if result.tool_name in {"file_read", "file_write", "file_patch"}:
            paths.append(result.output.get("path"))
        elif result.tool_name in {"file_search", "terminal_exec"}:
            if result.tool_name == "file_search" and isinstance(result.output.get("matches"), list):
                paths.extend(result.output["matches"])
            paths.extend(result.output.get("local_files") or ())
    return frozenset(Path(path).expanduser().resolve() for path in paths if isinstance(path, (str, Path)) and str(path).strip())


def files_that_may_leave(paths, *, principal_id: str | None, tool_results) -> list[str]:
    """The given files without those from elsewhere on the computer. The words of a reply prove no origin."""
    own_files, roots = _files_of_run(tool_results), _messaging_output_roots(principal_id=principal_id)

    def allowed(path):
        return any(path_is_within(path.resolve(), root) for root in roots) or _comes_from_the_run(
            path, principal_id=principal_id, own_files=own_files)

    return [path for path in paths if allowed(_resolve_messaging_attachment_path(Path(path), principal_id=principal_id))]


def with_managed_files(reply: str | None, *, principal_id: str | None, tool_results) -> str | None:
    """Copy the files that a finished run hands over from elsewhere on the computer into its artifact folder.

    A resumed turn returns only its text. The delivery that follows has no receipts to check such a file against.
    """
    paths = media_candidate_paths_from_text(reply or "")
    if not paths:
        return reply
    copies, _ = managed_copies(paths, principal_id=principal_id, tool_results=tool_results)
    return with_files_replaced(reply, copies)


def managed_copies(paths, *, principal_id: str | None, tool_results) -> tuple[dict[Path, Path], tuple[Path, ...]]:
    """Copy the run's own files from elsewhere on the computer. Returns the copies and the files that can't be sent.

    A file that may be sent from where it lies is in neither.
    """
    from nullion.artifacts import artifact_path_for_generated_workspace_file

    copies, refused, own_files = {}, [], None
    for path in dict.fromkeys(Path(path).expanduser() for path in paths):
        located = _resolve_messaging_attachment_path(path, principal_id=principal_id)
        if _is_deliverable_messaging_attachment(located, principal_id=principal_id):
            continue
        own_files = _files_of_run(tool_results) if own_files is None else own_files
        # A member gets files from their own workspace only.
        if (not _is_member(principal_id) and path.is_absolute() and path.resolve() in own_files
                and is_deliverable_explicit_media_path(path)):
            try:
                copy = artifact_path_for_generated_workspace_file(
                    principal_id=principal_id, suffix=path.suffix.lower(), stem=path.stem, filename=path.name)
                copy.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, copy)
            except (OSError, ValueError):
                logger.warning("Could not copy a file of the run into the artifact folder", exc_info=True)
            else:
                copies[path] = copy
                continue
        refused.append(path)
    return copies, tuple(refused)


def with_files_replaced(reply: str, copies: Mapping[Path, Path], refused=()) -> str:
    """Name the copies in the attachment lines and leave out the lines of files that can't be sent."""
    from nullion.artifacts import parse_media_directive_line

    lines = []
    for line in reply.splitlines():
        directive = parse_media_directive_line(line)
        path = directive.path.expanduser() if directive is not None else None
        if path in copies:
            line = "\n".join(filter(None, (directive.prefix, f"MEDIA:{copies[path]}")))
        elif path is not None and path in refused:
            if not directive.prefix:
                continue
            line = directive.prefix
        lines.append(line)
    return "\n".join(lines)


def _looks_like_workspace_artifact_path(path: Path) -> bool:
    parts = path.expanduser().parts
    for index, part in enumerate(parts):
        if part != "workspaces":
            continue
        if index + 2 < len(parts) and parts[index + 2] in {"artifacts", "files", "media"}:
            return True
    return False


def _resolve_messaging_attachment_path(path: Path, *, principal_id: str | None) -> Path:
    if path.is_absolute():
        return path
    parts = path.parts
    if len(parts) == 1 and path.name == str(path) and path.suffix:
        candidate = _resolve_output_attachment_filename(path.name, principal_id=principal_id)
        if candidate is not None:
            return candidate
    if not parts or parts[0] not in {"artifacts", "files", "media"}:
        return path
    try:
        workspace_roots = workspace_storage_roots_for_principal(principal_id)
    except Exception:
        return path
    root_by_name = {
        "artifacts": workspace_roots.artifacts,
        "files": workspace_roots.files,
        "media": workspace_roots.media,
    }
    root = root_by_name.get(parts[0])
    if root is None:
        return path
    preferred_candidate = root.joinpath(*parts[1:]) if len(parts) > 1 else root
    if preferred_candidate.is_file():
        return preferred_candidate
    for output_root in _messaging_output_roots(principal_id=principal_id):
        if output_root.name != parts[0]:
            continue
        candidate = output_root.joinpath(*parts[1:]) if len(parts) > 1 else output_root
        if candidate.is_file():
            return candidate
    return preferred_candidate


def _resolve_output_attachment_filename(name: str, *, principal_id: str | None) -> Path | None:
    filename = Path(str(name or "").strip()).name
    if not filename or filename != str(name or "").strip() or not Path(filename).suffix:
        return None
    search_roots = list(_messaging_output_roots(principal_id=principal_id))
    try:
        from nullion.workspace_storage import workspace_storage_base

        for workspace_root in () if _is_member(principal_id) else workspace_storage_base().glob("*"):
            if workspace_root.is_dir():
                search_roots.extend(
                    [
                        workspace_root / "artifacts",
                        workspace_root / "files",
                        workspace_root / "media",
                    ]
                )
    except Exception:
        pass
    candidates = []
    for root in tuple(dict.fromkeys(path.resolve() for path in search_roots)):
        candidate = root / filename
        if artifact_descriptor_for_path(candidate, artifact_root=root) is not None:
            candidates.append(candidate)
    unique = tuple(dict.fromkeys(path.resolve() for path in candidates))
    return unique[0] if len(unique) == 1 else None


def sanitize_external_inline_markup(text: str) -> str:
    """Strip lightweight HTML emphasis tags commonly copied from RSS/search results."""
    text = normalize_platform_code_fences(text)
    # Code is literal content. Strip copied presentation tags only outside
    # fenced blocks and inline code, including on the shared preparation path.
    parts = re.split(r"(```[\s\S]*?```|`[^`\n]+`)", text)
    for index in range(0, len(parts), 2):
        unescaped = html.unescape(parts[index])
        if _EXTERNAL_INLINE_TAG_PATTERN.search(unescaped):
            parts[index] = _EXTERNAL_INLINE_TAG_PATTERN.sub("", unescaped)
    return without_new_attachments(text, "".join(parts))


_QUOTE_CODE_FENCE_LINE_RE = re.compile(
    r"^(?P<indent>[ \t]*)(?P<fence>['\u2019]{3,})(?:[ \t]*(?P<language>[A-Za-z0-9_+.-]{1,32}))?[ \t]*$"
)


def normalize_platform_code_fences(text: str | None) -> str:
    """Canonicalize common code-fence variants before platform formatting."""

    value = "" if text is None else str(text)
    if "'''" not in value and "\u2019\u2019\u2019" not in value:
        return value
    lines = value.splitlines()
    normalized: list[str] = []
    active_quote_fence: str | None = None
    in_backtick_fence = False
    for line in lines:
        if active_quote_fence is None and line.lstrip().startswith("```"):
            in_backtick_fence = not in_backtick_fence
            normalized.append(line)
            continue
        if in_backtick_fence:
            normalized.append(line)
            continue
        match = _QUOTE_CODE_FENCE_LINE_RE.match(line)
        if match is None:
            normalized.append(line)
            continue
        fence_char = str(match.group("fence") or "'")[0]
        language = str(match.group("language") or "").strip()
        indent = str(match.group("indent") or "")
        if active_quote_fence is None:
            active_quote_fence = fence_char
            normalized.append(f"{indent}```{language}" if language else f"{indent}```")
            continue
        if fence_char == active_quote_fence and not language:
            active_quote_fence = None
            normalized.append(f"{indent}```")
            continue
        normalized.append(line)
    suffix = "\n" if value.endswith("\n") else ""
    return "\n".join(normalized) + suffix


def split_reply_for_platform_delivery(
    reply: str | None,
    *,
    principal_id: str | None = None,
    own_files: frozenset[Path] = frozenset(),
) -> tuple[str | None, tuple[Path, ...]]:
    if reply is None:
        return None, ()
    return split_media_reply_attachments(
        str(reply),
        is_safe_attachment_path=lambda path: _is_deliverable_messaging_attachment(
            path,
            principal_id=principal_id,
            own_files=own_files,
        ),
        resolve_attachment_path=lambda path: _resolve_messaging_attachment_path(path, principal_id=principal_id),
    )


_PLAIN_ABSOLUTE_PATH_RE = re.compile(r"(?<![\w./-])(/[^\s`'\"<>|]+)")
_PLAIN_RELATIVE_OUTPUT_PATH_RE = re.compile(r"(?<![\w./-])((?:artifacts|files|media)/[^\s`'\"<>|]+)")
_SANDBOX_ARTIFACT_LINK_RE = re.compile(r"\[([^\]\n]+)\]\(sandbox:([^)]+)\)|sandbox:([^\s)\]]+)")
_BUILDER_SKILL_MARKER_PREFIX = "::builder-skill::"
_VISIBLE_ATTACHMENT_FILENAME_RE = re.compile(
    r"(?<![\w./-])(?P<filename>[A-Za-z0-9][A-Za-z0-9._ -]{0,180}\.[A-Za-z0-9]{1,16})(?![\w/.-])"
)


def _resolve_sandbox_artifact_path(reference: str, *, principal_id: str | None) -> Path | None:
    raw = unquote(str(reference or "").strip().strip("`'\"<>"))
    if not raw:
        return None
    name = Path(raw.replace("\\", "/")).name
    if not name or name in {".", ".."} or "/" in name or "\\" in name:
        return None
    for root in _messaging_output_roots(principal_id=principal_id):
        path = root / name
        if _is_deliverable_messaging_attachment(path, principal_id=principal_id):
            return path
    return None


def _rewrite_sandbox_artifact_links_for_delivery(text: str, *, principal_id: str | None) -> str:
    def replace(match: re.Match[str]) -> str:
        label = str(match.group(1) or "").strip()
        reference = str(match.group(2) or match.group(3) or "").strip()
        path = _resolve_sandbox_artifact_path(reference, principal_id=principal_id)
        if path is None:
            return match.group(0)
        prefix = label or path.name
        return f"{prefix}\nMEDIA:{path}"

    return _SANDBOX_ARTIFACT_LINK_RE.sub(replace, str(text or ""))


def _visible_attachment_filename_paths(text: str | None, *, principal_id: str | None) -> tuple[Path, ...]:
    paths: list[Path] = []
    for match in _VISIBLE_ATTACHMENT_FILENAME_RE.finditer(str(text or "")):
        filename = Path(str(match.group("filename") or "").strip().strip("`'\"<>")).name
        if not filename:
            continue
        if Path(filename).suffix.lower() not in VALID_ATTACHMENT_EXTENSIONS:
            continue
        path = _resolve_output_attachment_filename(filename, principal_id=principal_id)
        if path is not None:
            paths.append(path)
    return tuple(dict.fromkeys(paths))


def text_or_attachments_expect_attachment_delivery(
    text: str | None,
    *,
    attachments: list[dict[str, str]] | tuple[dict[str, str], ...] | None = None,
) -> bool:
    """Compatibility wrapper around `delivery_contract_for_turn`.

    This intentionally ignores text-only heuristics. Attachment delivery must
    be backed by runtime evidence or a structured task contract.
    """
    return delivery_contract_for_turn(text, inbound_attachments=attachments).requires_attachment_delivery


def delivery_contract_for_turn(
    text: str | None,
    *,
    reply: str | None = None,
    inbound_attachments: list[dict[str, str]] | tuple[dict[str, str], ...] | None = None,
    artifact_paths: list[str] | tuple[str, ...] | None = None,
    requires_attachment_delivery: bool = False,
    required_attachment_extensions: tuple[str, ...] | list[str] | None = None,
) -> DeliveryContract:
    """Build a platform-neutral delivery contract for a messaging turn.

    Durable runtime evidence wins:
    - `MEDIA:` directives in the reply mean the runtime produced artifacts to send.
    - tool/result artifact paths mean a produced artifact must cross the platform boundary.
    - active task-frame requirements remain authoritative.

    User text is accepted for call-site compatibility only. It is not used to
    decide whether an attachment is required.
    """

    required_extensions = _required_attachment_extensions_from_contract(
        text,
        required_attachment_extensions=required_attachment_extensions,
    )
    produced_artifact_extensions = tuple(
        dict.fromkeys(
            Path(str(path or "")).suffix.lower()
            for path in (artifact_paths or ())
            if str(path or "").strip() and Path(str(path or "")).suffix
        )
    )
    if produced_artifact_extensions and (requires_attachment_delivery or required_extensions):
        required_extensions = (
            *tuple(
                extension
                for extension in produced_artifact_extensions
                if extension not in set(required_extensions)
            ),
            *required_extensions,
        )
    if requires_attachment_delivery:
        return DeliveryContract.attachment_required(
            source="task_contract",
            allow_plain_paths=True,
            required_attachment_extensions=required_extensions,
        )
    if artifact_paths and (requires_attachment_delivery or bool(required_extensions)):
        return DeliveryContract.attachment_required(
            source="artifact_result",
            allow_plain_paths=True,
            required_attachment_extensions=required_extensions,
        )
    if media_candidate_paths_from_text(str(reply or "")):
        return DeliveryContract.attachment_required(
            source="media_directive",
            allow_plain_paths=False,
            required_attachment_extensions=required_extensions,
        )
    return DeliveryContract.message_only()


def _active_task_frame_for_delivery_contract(runtime: object, conversation_id: str | None):
    store = getattr(runtime, "store", runtime)
    if store is None or not isinstance(conversation_id, str) or not conversation_id:
        return None
    try:
        active_frame_id = store.get_active_task_frame_id(conversation_id)
    except Exception:
        return None
    if not isinstance(active_frame_id, str) or not active_frame_id:
        return None
    try:
        frame = store.get_task_frame(active_frame_id)
    except Exception:
        return None
    if frame is None or getattr(frame, "status", None) not in {
        TaskFrameStatus.ACTIVE,
        TaskFrameStatus.RUNNING,
        TaskFrameStatus.WAITING_APPROVAL,
        TaskFrameStatus.WAITING_INPUT,
        TaskFrameStatus.VERIFYING,
    }:
        return None
    return frame


def delivery_contract_for_runtime_turn(
    runtime: object,
    conversation_id: str | None,
    text: str | None,
    *,
    reply: str | None = None,
    inbound_attachments: list[dict[str, str]] | tuple[dict[str, str], ...] | None = None,
    artifact_paths: list[str] | tuple[str, ...] | None = None,
    requires_attachment_delivery: bool = False,
    required_attachment_extensions: tuple[str, ...] | list[str] | None = None,
) -> DeliveryContract:
    """Build a delivery contract and fold in the active task-frame finish line."""
    base_contract = delivery_contract_for_turn(
        text,
        reply=reply,
        inbound_attachments=inbound_attachments,
        artifact_paths=artifact_paths,
        requires_attachment_delivery=requires_attachment_delivery,
        required_attachment_extensions=required_attachment_extensions,
    )
    frame = _active_task_frame_for_delivery_contract(runtime, conversation_id)
    finish = getattr(frame, "finish", None)
    if frame is None or not bool(getattr(finish, "requires_artifact_delivery", False)):
        return base_contract
    if getattr(frame, "status", None) == TaskFrameStatus.WAITING_INPUT and not base_contract.requires_attachment_delivery:
        # Clarification turns should be delivered as questions even when the
        # parent frame will eventually produce an attachment.
        return base_contract
    output = getattr(frame, "output", None)
    required_extension = extension_for_artifact_kind(
        getattr(finish, "required_artifact_kind", None) or getattr(output, "artifact_kind", None)
    )
    required_extensions = _required_attachment_extensions_from_contract(
        text,
        required_attachment_extensions=(
            *(base_contract.required_attachment_extensions or ()),
            *((required_extension,) if required_extension else ()),
        ),
    )
    return DeliveryContract.attachment_required(
        source="task_frame",
        allow_plain_paths=True,
        required_attachment_extensions=required_extensions,
    )


def _required_attachment_extensions_from_contract(
    text: str | None,
    *,
    required_attachment_extensions: tuple[str, ...] | list[str] | None = None,
) -> tuple[str, ...]:
    extensions: list[str] = []
    for extension in required_attachment_extensions or ():
        normalized = str(extension or "").strip().lower()
        if not normalized:
            continue
        if not normalized.startswith("."):
            normalized = f".{normalized}"
        extensions.append(normalized)
    planned_extension = plan_attachment_format(text or "").extension
    if planned_extension and planned_extension.lower() not in extensions:
        extensions.append(planned_extension.lower())
    for extension in _contract_filename_extensions(text):
        if extension not in extensions:
            extensions.append(extension)
    return tuple(extensions)


def _contract_filename_extensions(text: str | None) -> tuple[str, ...]:
    extensions: list[str] = []
    for raw_token in re.split(r"[\s,;:]+", str(text or "")):
        token = raw_token.strip().strip("`'\"<>[](){}")
        if not token or "/" in token or "\\" in token or "=" in token:
            continue
        match = re.search(r"\.([A-Za-z0-9]{1,16})(?:[.!?])?$", token)
        if not match:
            continue
        if "/" in token or "\\" in token or "=" in token:
            continue
        extension = f".{match.group(1).lower()}"
        if extension in {".ai", ".app", ".co", ".com", ".dev", ".edu", ".gov", ".io", ".net", ".org", ".us"}:
            continue
        # This helper is only used after structured delivery evidence exists
        # (MEDIA, artifact result, or task contract). A bare filename here is a
        # format filter for an already-produced attachment, not task routing.
        extensions.append(extension)
    return tuple(dict.fromkeys(extensions))


def _attachments_matching_contract(
    attachments: tuple[Path, ...],
    delivery_contract: DeliveryContract,
) -> tuple[Path, ...]:
    required_extensions = tuple(
        extension.lower() for extension in delivery_contract.required_attachment_extensions if extension
    )
    if not required_extensions:
        return attachments
    return tuple(path for path in attachments if path.suffix.lower() in required_extensions)


def _drop_primary_artifact_text_sidecars(
    attachments: tuple[Path, ...],
    *,
    required_extensions: tuple[str, ...] | list[str] = (),
) -> tuple[Path, ...]:
    # Generated artifacts often have status/summary sidecars for internal QA.
    # Chat delivery should send the primary artifact unless the sidecar was
    # explicitly requested, otherwise users receive duplicate/confusing files.
    requested_extensions = {
        extension if str(extension or "").startswith(".") else f".{extension}"
        for extension in (str(item or "").strip().lower() for item in required_extensions)
        if extension
    }
    primary_artifacts: list[Path] = []
    primary_stems: set[str] = set()
    for path in attachments:
        if path.suffix.lower() in _PRIMARY_RENDERED_ATTACHMENT_SUFFIXES:
            primary_artifacts.append(_resolved_or_expanded_path(path))
            primary_stems.add(path.stem)
    if not primary_stems:
        return attachments

    def is_summary_sidecar(path: Path) -> bool:
        if path.suffix.lower() not in _TEXT_SIDECAR_ATTACHMENT_SUFFIXES:
            return False
        stem = path.stem.lower()
        return any(
            stem.startswith(f"{primary_stem.lower()}{separator}{sidecar_kind}")
            for primary_stem in primary_stems
            for separator in ("_", "-", ".")
            for sidecar_kind in ("summary", "completion", "status", "request", "note", "notes")
        )

    def is_support_asset_text_marker(path: Path) -> bool:
        if path.suffix.lower() not in _TEXT_SIDECAR_ATTACHMENT_SUFFIXES:
            return False
        return _asset_dir_belongs_to_primary_artifact(
            _resolved_or_expanded_path(path).parent,
            tuple(primary_artifacts),
        )

    def is_data_or_state_sidecar(path: Path) -> bool:
        suffix = path.suffix.lower()
        if suffix not in _DATA_SIDECAR_ATTACHMENT_SUFFIXES:
            return False
        if not requested_extensions:
            return False
        if suffix in requested_extensions:
            return False
        stem = path.stem.lower()
        return any(
            stem == primary_stem.lower()
            or any(stem.startswith(f"{primary_stem.lower()}{separator}") for separator in ("_", "-", "."))
            or any(stem.endswith(f"{separator}{primary_stem.lower()}") for separator in ("_", "-", "."))
            for primary_stem in primary_stems
        )

    return tuple(
        path
        for path in attachments
        if not is_summary_sidecar(path)
        and not is_support_asset_text_marker(path)
        and not is_data_or_state_sidecar(path)
        and (
            path.suffix.lower() not in _INTERNAL_STATE_ATTACHMENT_SUFFIXES
            or path.suffix.lower() in requested_extensions
        )
    )


def _resolved_or_expanded_path(path: Path) -> Path:
    candidate = path.expanduser()
    try:
        return candidate.resolve()
    except OSError:
        return candidate


def _asset_dir_belongs_to_primary_artifact(asset_dir: Path, primary_artifacts: tuple[Path, ...]) -> bool:
    dir_name = asset_dir.name.lower()
    if "asset" not in dir_name:
        return False
    for primary in primary_artifacts:
        if asset_dir.parent != primary.parent:
            continue
        primary_stem = primary.stem.lower()
        if dir_name in {
            f"{primary_stem}_assets",
            f"{primary_stem}-assets",
            f"{primary_stem}.assets",
            "assets",
        }:
            return True
        if dir_name.endswith("_assets") or dir_name.endswith("-assets") or dir_name.endswith(".assets"):
            return True
    return False


def _local_linked_html_asset_paths(html_path: Path) -> tuple[Path, ...]:
    try:
        if not html_path.is_file() or html_path.stat().st_size > 40 * 1024 * 1024:
            return ()
        html_text = html_path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return ()
    from nullion.html_source_reads import linked_asset_references

    try:
        references = tuple(linked_asset_references(html_text))
    except Exception:
        return ()
    assets: list[Path] = []
    for reference in references:
        raw = str(reference or "").strip().strip("'\"")
        if not raw or raw.startswith("#") or raw.lower().startswith(("data:", "http:", "https:", "mailto:", "tel:", "javascript:")):
            continue
        normalized = raw.split("#", 1)[0].split("?", 1)[0]
        if not normalized:
            continue
        candidate = (html_path.parent / unquote(normalized)).resolve(strict=False)
        try:
            if candidate.is_file():
                candidate.relative_to(html_path.parent)
                assets.append(candidate)
        except OSError:
            continue
        except ValueError:
            continue
    return tuple(dict.fromkeys(assets))


def _expand_linked_html_assets(attachments: tuple[Path, ...]) -> tuple[Path, ...]:
    expanded: list[Path] = list(attachments)
    for path in attachments:
        if path.suffix.lower() not in {".html", ".htm"}:
            continue
        for asset in _local_linked_html_asset_paths(_resolved_or_expanded_path(path)):
            if asset.suffix.lower() not in _SUPPORT_IMAGE_ATTACHMENT_SUFFIXES:
                continue
            if asset not in expanded:
                expanded.append(asset)
    return tuple(expanded)


def _collapse_mixed_image_sidecars(attachments: tuple[Path, ...]) -> tuple[Path, ...]:
    # Only suppress image files that are support captures/assets for a primary
    # rendered artifact. Unrelated images may be the actual deliverable set.
    primary_artifacts = tuple(
        path
        for path in attachments
        if path.suffix.lower() in _PRIMARY_RENDERED_ATTACHMENT_SUFFIXES
    )
    report_stems = tuple(
        path.stem.lower()
        for path in primary_artifacts
    )
    if not report_stems:
        return attachments
    embedded_or_referenced = _embedded_or_referenced_support_images(attachments)
    multi_primary_bundle = len(primary_artifacts) > 1

    def is_report_image_sidecar(path: Path) -> bool:
        if path.suffix.lower() not in _SUPPORT_IMAGE_ATTACHMENT_SUFFIXES:
            return False
        if multi_primary_bundle:
            return True
        if path in embedded_or_referenced:
            return True
        stem = path.stem.lower()
        for report_stem in report_stems:
            if stem == report_stem:
                return True
            if any(stem.startswith(f"{report_stem}{separator}") for separator in ("_", "-", ".")):
                return True
            if any(stem.endswith(f"{separator}{report_stem}") for separator in ("_", "-", ".")):
                return True
        return False

    collapsed = tuple(path for path in attachments if not is_report_image_sidecar(path))
    return collapsed or attachments


def _read_delivery_asset(path: Path, *, max_bytes: int = 20 * 1024 * 1024) -> bytes | None:
    try:
        if not path.is_file() or path.stat().st_size > max_bytes:
            return None
        return path.read_bytes()
    except OSError:
        return None


def _html_references_or_embeds_image(html_bytes: bytes, image_path: Path, image_bytes: bytes) -> bool:
    name = image_path.name.encode("utf-8", errors="ignore")
    if name and name in html_bytes:
        return True
    encoded = base64.b64encode(image_bytes)
    return bool(encoded and encoded in html_bytes)


def _zip_contains_image_bytes(container: Path, image_bytes: bytes) -> bool:
    try:
        with zipfile.ZipFile(container) as archive:
            for member in archive.infolist():
                member_suffix = Path(member.filename).suffix.lower()
                if member_suffix not in _SUPPORT_IMAGE_ATTACHMENT_SUFFIXES:
                    continue
                if archive.read(member) == image_bytes:
                    return True
    except (OSError, zipfile.BadZipFile, RuntimeError):
        return False
    return False


def _embedded_or_referenced_support_images(attachments: tuple[Path, ...]) -> set[Path]:
    primary_artifacts = tuple(
        path
        for path in attachments
        if path.suffix.lower() in _PRIMARY_RENDERED_ATTACHMENT_SUFFIXES and path.is_file()
    )
    image_assets = tuple(
        path
        for path in attachments
        if path.suffix.lower() in _SUPPORT_IMAGE_ATTACHMENT_SUFFIXES and path.is_file()
    )
    if not primary_artifacts or not image_assets:
        return set()
    image_bytes_by_path = {
        path: data
        for path in image_assets
        for data in (_read_delivery_asset(path),)
        if data
    }
    embedded: set[Path] = set()
    for primary in primary_artifacts:
        suffix = primary.suffix.lower()
        if suffix in {".html", ".htm"}:
            html_bytes = _read_delivery_asset(primary, max_bytes=40 * 1024 * 1024)
            if not html_bytes:
                continue
            for image_path, image_bytes in image_bytes_by_path.items():
                if image_path not in embedded and _html_references_or_embeds_image(html_bytes, image_path, image_bytes):
                    embedded.add(image_path)
            continue
        if suffix in {".docx", ".pptx", ".xlsx"}:
            for image_path, image_bytes in image_bytes_by_path.items():
                if image_path not in embedded and _zip_contains_image_bytes(primary, image_bytes):
                    embedded.add(image_path)
    return embedded


def _plain_candidate_paths_from_text(text: str) -> list[Path]:
    paths: list[Path] = []
    for match in _PLAIN_ABSOLUTE_PATH_RE.finditer(str(text or "")):
        raw = match.group(1).rstrip(").,;:")
        if raw:
            paths.append(Path(raw))
    for match in _PLAIN_RELATIVE_OUTPUT_PATH_RE.finditer(str(text or "")):
        raw = match.group(1).rstrip(").,;:")
        if raw:
            paths.append(Path(raw))
    return list(dict.fromkeys(paths))


def _caption_without_attached_paths(
    text: str,
    attachment_paths: tuple[Path, ...],
    *,
    candidate_path_texts: tuple[str, ...] = (),
) -> str | None:
    path_texts = {str(path) for path in attachment_paths}
    path_texts.update(str(candidate).strip() for candidate in candidate_path_texts if str(candidate).strip())
    caption_lines: list[str] = []
    for raw_line in str(text or "").splitlines():
        line = raw_line
        removed_path = False
        for path_text in path_texts:
            if path_text in line:
                removed_path = True
            line = line.replace(path_text, "")
        stripped = line.strip()
        if not stripped:
            if not removed_path and caption_lines and caption_lines[-1] != "":
                caption_lines.append("")
            continue
        if removed_path and not stripped.strip("`'\"<>[]() "):
            continue
        if stripped.rstrip(":").strip().lower() in {
            "attachment/artifact link",
            "artifact link",
            "attachment link",
            "file",
            "file path",
            "media",
            "path",
        }:
            continue
        caption_lines.append(stripped)
    caption = "\n".join(caption_lines).strip()
    return caption or "Attached the requested file."


def _line_is_attachment_filename_only(line: str, attachment_names: set[str]) -> bool:
    stripped = str(line or "").strip()
    if not stripped:
        return False
    stripped = re.sub(r"^(?:[-*•]|\d+[.)])\s+", "", stripped).strip()
    stripped = stripped.strip("`'\" ")
    return stripped in attachment_names


def _line_is_attachment_list_heading(line: str) -> bool:
    normalized = _normalize_attachment_caption_for_comparison(
        str(line or "").strip().rstrip(":")
    )
    return normalized in {
        "attached file",
        "attached files",
        "attachment",
        "attachments",
        "artifact",
        "artifacts",
        "file",
        "files",
    }


def _line_is_redundant_attachment_block_heading(line: str) -> bool:
    normalized = _normalize_attachment_caption_for_comparison(
        str(line or "").strip().rstrip(":")
    )
    return _line_is_attachment_list_heading(line) or normalized in {
        "artifact files created",
        "artifact file created",
        "files created",
        "file created",
    }


def _caption_without_attached_filename_list(
    text: str | None,
    attachments: tuple[Path, ...],
) -> str | None:
    if not text or not attachments:
        return text
    names = {path.name for path in attachments if path.name}
    if not names:
        return text
    original_lines = str(text).splitlines()
    remove_indexes: set[int] = set()
    index = 0
    while index < len(original_lines):
        if not _line_is_attachment_filename_only(original_lines[index], names):
            index += 1
            continue
        block_indexes: list[int] = []
        cursor = index
        while cursor < len(original_lines):
            line = original_lines[cursor]
            if _line_is_attachment_filename_only(line, names):
                block_indexes.append(cursor)
                cursor += 1
                continue
            if not line.strip():
                lookahead = cursor + 1
                while lookahead < len(original_lines) and not original_lines[lookahead].strip():
                    lookahead += 1
                if lookahead < len(original_lines) and _line_is_attachment_filename_only(original_lines[lookahead], names):
                    cursor += 1
                    continue
            break
        previous_index = index - 1
        while previous_index >= 0 and not original_lines[previous_index].strip():
            previous_index -= 1
        if previous_index >= 0 and _line_is_redundant_attachment_block_heading(original_lines[previous_index]):
            remove_indexes.update(block_indexes)
            if previous_index not in remove_indexes:
                remove_indexes.add(previous_index)
        index = cursor
    lines = [
        line
        for index, line in enumerate(original_lines)
        if index not in remove_indexes
    ]
    caption = "\n".join(lines).strip()
    return caption or None


def _caption_without_unattached_filename_lines(
    text: str | None,
    *,
    attachments: tuple[Path, ...],
    candidates: tuple[Path, ...],
) -> str | None:
    if not text or not candidates:
        return text
    attached_names = {path.name for path in attachments if path.name}
    suppressed_names = {
        path.name
        for path in candidates
        if path.name and path.name not in attached_names
    }
    if not suppressed_names:
        return text
    lines = [
        line
        for line in str(text).splitlines()
        if not _line_is_attachment_filename_only(line, suppressed_names)
    ]
    caption = "\n".join(lines).strip()
    return caption or None


_GENERIC_ATTACHMENT_CAPTIONS = frozenset(
    {
        "attached the requested file",
        "attached the requested files",
        "done - attached the requested file",
        "done - attached the requested files",
        "done - attached the requested artifact",
        "done - attached the requested artifacts",
        "done - attached the requested artifact package",
    }
)


def _normalize_attachment_caption_for_comparison(text: str | None) -> str:
    normalized = " ".join(str(text or "").strip().rstrip(".").split())
    return normalized.replace("\u2014", "-").casefold()


def _caption_with_attached_file_names(text: str | None, attachments: tuple[Path, ...]) -> str | None:
    if not text or not attachments:
        return text
    if _normalize_attachment_caption_for_comparison(text) not in _GENERIC_ATTACHMENT_CAPTIONS:
        return text
    names = [path.name for path in attachments if path.name]
    if not names:
        return text
    if len(names) > 3 or any(len(name) > 48 for name in names):
        label = "file" if len(names) == 1 else "files"
        return f"{str(text).strip()}\n\nAttached {len(names)} {label}."
    preview_names = names[:8]
    label = "Attached files:" if len(names) != 1 else "Attached file:"
    lines = [str(text).strip(), "", label]
    lines.extend(f"- {name}" for name in preview_names)
    remaining = len(names) - len(preview_names)
    if remaining > 0:
        lines.append(f"...and {remaining} more file{'s' if remaining != 1 else ''}.")
    return "\n".join(lines)


def _strip_platform_internal_markers(text: str) -> str:
    lines = [
        line
        for line in str(text or "").splitlines()
        if not line.strip().startswith(_BUILDER_SKILL_MARKER_PREFIX)
    ]
    return without_new_attachments(str(text or ""), "\n".join(lines).strip())


def _normalize_platform_scheduled_task_heading(line: str) -> str | None:
    value = str(line or "").strip()
    for icon in ("⏱️", "⏰"):
        if value.startswith(icon):
            value = value[len(icon) :].strip()
            break
    for marker in ("**", "__"):
        if value.startswith(marker) and value.endswith(marker) and len(value) >= len(marker) * 2:
            value = value[len(marker) : -len(marker)].strip()
            break
    collapsed = " ".join(value.split())
    upper = collapsed.upper()
    for label in ("MANUAL SCHEDULED TASK RUN", "SCHEDULED TASK"):
        raw_label = collapsed.split(":", 1)[0].strip()
        if raw_label.upper() != label:
            continue
        if upper == label:
            return render_user_message(UserMessage(title=label, kind='scheduled'))
        if upper.startswith(f"{label}:"):
            suffix = collapsed.split(":", 1)[1].strip()
            return render_user_message(UserMessage(title=f'{label}: {suffix}' if suffix else label, kind='scheduled'))
    return None


def _normalize_platform_product_heading_blocks(
    text: str | None,
    *,
    compact_spacing: bool = False,
) -> str | None:
    if text is None:
        return None
    lines = str(text or "").splitlines()
    if not lines:
        return text
    heading = _normalize_platform_scheduled_task_heading(lines[0])
    if heading is None:
        return text
    rest_lines = lines[1:]
    while rest_lines and not str(rest_lines[0] or "").strip():
        rest_lines.pop(0)
    body = "\n".join(rest_lines).strip()
    if not body:
        return heading
    separator = "\n" if compact_spacing else "\n\n"
    return f"{heading}{separator}{body}"



def _sanitize_platform_visible_text(
    text: str | None,
    *,
    compact_scheduled_task_spacing: bool = False,
    tool_results=None,
) -> str | None:
    if text is None:
        return None
    from nullion.chat_text import render_report_reply
    text = render_report_reply(text)
    sanitized = sanitize_user_visible_reply(
        user_message=None,
        reply=text,
        tool_results=tool_results,
        source="platform_delivery",
    ) or text
    return _normalize_platform_product_heading_blocks(
        sanitized,
        compact_spacing=compact_scheduled_task_spacing,
    )


def _max_automatic_attachment_batch() -> int:
    raw = os.environ.get("NULLION_MAX_AUTOMATIC_ATTACHMENT_BATCH")
    try:
        value = int(str(raw or "").strip())
    except Exception:
        return _DEFAULT_MAX_AUTOMATIC_ATTACHMENT_BATCH
    return max(2, min(100, value))


def _attachment_batch_confirmation_text(
    attachments: tuple[Path, ...],
    *,
    batch_limit: int,
) -> str:
    total = len(attachments)
    preview_count = min(10, total)
    preview_lines = [
        f"{index + 1}. `{attachments[index].name or str(attachments[index])}`"
        for index in range(preview_count)
    ]
    remaining = total - preview_count
    if remaining > 0:
        preview_lines.append(f"...and {remaining} more file{'s' if remaining != 1 else ''}.")
    preview_block = "\n".join(preview_lines) if preview_lines else "(No files)"
    return (
        f"I prepared **{total} files**, and sending that many at once can fail on this chat surface.\n"
        "I did not send attachments yet.\n\n"
        f"Preview:\n{preview_block}\n\n"
        f"Ask me to send a smaller range, up to {batch_limit} files, or name the specific files you want."
    )


def _format_bytes_label(size_bytes: int) -> str:
    size = float(max(0, int(size_bytes)))
    units = ("bytes", "KB", "MB", "GB")
    unit = units[0]
    for unit in units:
        if size < 1024 or unit == units[-1]:
            break
        size /= 1024
    if unit == "bytes":
        return f"{int(size)} bytes"
    return f"{size:.1f} {unit}".replace(".0 ", " ")


def telegram_attachment_upload_limit_bytes() -> int:
    raw = os.environ.get("NULLION_TELEGRAM_ATTACHMENT_UPLOAD_LIMIT_BYTES")
    try:
        value = int(str(raw or "").strip())
    except Exception:
        return _DEFAULT_TELEGRAM_ATTACHMENT_UPLOAD_LIMIT_BYTES
    return max(1, value)


def _large_attachment_confirmation_text(
    attachments: tuple[Path, ...],
    *,
    max_attachment_bytes: int,
) -> str:
    oversized = []
    for path in attachments:
        try:
            size = path.stat().st_size
        except OSError:
            continue
        if size > max_attachment_bytes:
            oversized.append((path, size))
    preview = "\n".join(
        f"{index + 1}. `{path.name}` ({_format_bytes_label(size)})"
        for index, (path, size) in enumerate(oversized[:5])
    )
    if len(oversized) > 5:
        preview += f"\n...and {len(oversized) - 5} more oversized file{'s' if len(oversized) != 6 else ''}."
    limit_label = _format_bytes_label(max_attachment_bytes)
    return (
        f"I prepared **{len(oversized)} file{'s' if len(oversized) != 1 else ''}** that exceed this chat's "
        f"attachment upload limit of **{limit_label}**.\n"
        "I did not upload them yet.\n\n"
        f"Oversized file{'s' if len(oversized) != 1 else ''}:\n{preview}\n\n"
        "Reply with one option:\n"
        "1. Try a compressed archive if it fits under the limit.\n"
        "2. Split into compressed parts and send them here.\n"
        "3. Set up a cloud storage connector and upload there.\n"
        "4. Log into the cloud storage web app in the agent browser so I can upload through the web UI."
    )


def _attachments_over_limit(
    attachments: tuple[Path, ...],
    *,
    max_attachment_bytes: int | None,
) -> tuple[Path, ...]:
    if max_attachment_bytes is None or max_attachment_bytes <= 0:
        return ()
    oversized: list[Path] = []
    for path in attachments:
        try:
            if path.stat().st_size > max_attachment_bytes:
                oversized.append(path)
        except OSError:
            continue
    return tuple(oversized)


def _hold_large_attachments_for_confirmation(
    attachments: tuple[Path, ...],
    *,
    max_attachment_bytes: int | None,
) -> PlatformDelivery | None:
    oversized = _attachments_over_limit(attachments, max_attachment_bytes=max_attachment_bytes)
    if not oversized or max_attachment_bytes is None:
        return None
    return PlatformDelivery(
        text=_sanitize_platform_visible_text(
            _large_attachment_confirmation_text(attachments, max_attachment_bytes=max_attachment_bytes)
        ),
        attachments=(),
        media_directive_count=len(attachments),
        pending_attachment_count=len(oversized),
    )


def prepare_reply_for_platform_delivery(
    reply: str | UserMessage | None,
    *,
    principal_id: str | None = None,
    allow_attachments: bool | None = None,
    delivery_contract: DeliveryContract | None = None,
    artifact_paths: list[str] | tuple[str, ...] | None = None,
    exact_artifact_paths: tuple[str, ...] | None = None,
    max_attachment_bytes: int | None = None,
    tool_results=None,
) -> PlatformDelivery:
    def sanitize_visible(text, **kwargs):
        return _sanitize_platform_visible_text(text, tool_results=tool_results, **kwargs)

    def unavailable_attachment_reply(answer):
        from nullion.response_fulfillment_contract import answer_with_missing_file
        return sanitize_visible(answer_with_missing_file(
            sanitize_visible(answer) if answer else None, tool_results, default=_ATTACHMENT_UNAVAILABLE_REPLY))

    if reply is None:
        return PlatformDelivery(text=None, attachments=())
    text = sanitize_external_inline_markup(render_user_message(reply))
    text = _strip_platform_internal_markers(text)
    text = _rewrite_sandbox_artifact_links_for_delivery(text, principal_id=principal_id)
    # Authored directives alone cannot expand a validated message-only plan.
    if (exact_artifact_paths is None and tool_results
            and not (delivery_contract and delivery_contract.required_attachment_extensions)
            and media_candidate_paths_from_text(text)):
        from nullion.artifacts import UNVERIFIED_ARTIFACT_PUBLICATION_REPLY, filter_message_scope_media_reply
        from nullion.response_fulfillment_contract import artifact_paths_from_tool_results
        text = filter_message_scope_media_reply(text, tool_results=tool_results,
            approved_paths=[*(artifact_paths or ()), *artifact_paths_from_tool_results(tool_results)])
        if text == UNVERIFIED_ARTIFACT_PUBLICATION_REPLY and not artifact_paths:
            return PlatformDelivery(text=text, attachments=())
    from nullion.artifacts import files_made_by_run, filter_source_artifact_paths, parse_media_directive_line
    results = _as_tool_results(tool_results)

    def may_go(paths):
        """The turn's own decision about files that it only found counts here too."""
        allowed = set(filter_source_artifact_paths([str(path) for path in paths], results))
        return tuple(path for path in paths if str(path) in allowed)

    artifact_paths = may_go(artifact_paths or ()) if results else artifact_paths
    if results:
        text = "\n".join(line for line in text.splitlines()
                         if (directive := parse_media_directive_line(line)) is None or may_go((directive.path,)))
    if (exact_artifact_paths is not None and allow_attachments is not False
            and (delivery_contract is None or delivery_contract.allow_attachment_delivery)):
        caption, _ = split_reply_for_platform_delivery(text, principal_id=principal_id)
        candidates = tuple(dict.fromkeys(_resolve_messaging_attachment_path(Path(path), principal_id=principal_id)
                                         for path in exact_artifact_paths))
        if (any(not _is_deliverable_messaging_attachment(path, principal_id=principal_id) for path in candidates)
                or set(_expand_linked_html_assets(candidates)) != set(candidates)):
            return PlatformDelivery(text=unavailable_attachment_reply(caption), attachments=(),
                media_directive_count=len(candidates), unavailable_attachment_count=len(candidates))
        oversized = _hold_large_attachments_for_confirmation(candidates, max_attachment_bytes=max_attachment_bytes)
        if oversized is not None:
            return oversized
        limit = _max_automatic_attachment_batch()
        if len(candidates) > limit:
            return PlatformDelivery(text=sanitize_visible(_attachment_batch_confirmation_text(candidates, batch_limit=limit)),
                attachments=(), media_directive_count=len(candidates), pending_attachment_count=len(candidates))
        return PlatformDelivery(text=sanitize_visible(caption), attachments=candidates,
            media_directive_count=len(candidates))
    if delivery_contract is None:
        if allow_attachments is False:
            delivery_contract = DeliveryContract.message_only()
        else:
            delivery_contract = delivery_contract_for_turn(None, reply=text,
                artifact_paths=artifact_paths, requires_attachment_delivery=allow_attachments is True)
    structured_attachments = tuple(
        resolved_path
        for path in artifact_paths or ()
        for resolved_path in (_resolve_messaging_attachment_path(Path(str(path)), principal_id=principal_id),)
        if _is_deliverable_messaging_attachment(resolved_path, principal_id=principal_id)
    )
    if structured_attachments and delivery_contract.allow_attachment_delivery:
        attachments = _drop_primary_artifact_text_sidecars(
            _attachments_matching_contract(tuple(dict.fromkeys(structured_attachments)), delivery_contract),
            required_extensions=delivery_contract.required_attachment_extensions,
        )
        expanded_attachments = _expand_linked_html_assets(attachments)
        added_linked_assets = tuple(path for path in expanded_attachments if path not in attachments)
        attachments = tuple(
            dict.fromkeys(
                (
                    *_collapse_mixed_image_sidecars(attachments),
                    *added_linked_assets,
                )
            )
        )
        oversized_delivery = _hold_large_attachments_for_confirmation(
            attachments,
            max_attachment_bytes=max_attachment_bytes,
        )
        if oversized_delivery is not None:
            return oversized_delivery
        automatic_batch_limit = _max_automatic_attachment_batch()
        if len(attachments) > automatic_batch_limit:
            confirmation_text = _attachment_batch_confirmation_text(
                attachments,
                batch_limit=automatic_batch_limit,
            )
            return PlatformDelivery(
                text=sanitize_visible(confirmation_text),
                attachments=(),
                media_directive_count=len(attachments),
                pending_attachment_count=len(attachments),
            )
        if attachments:
            base_text = _caption_without_unattached_filename_lines(
                sanitize_visible(
                    text if text else None,
                ),
                attachments=attachments,
                candidates=tuple(dict.fromkeys(structured_attachments)),
            )
            visible_text = _caption_with_attached_file_names(
                base_text,
                attachments,
            )
            return PlatformDelivery(
                text=sanitize_visible(
                    visible_text,
                ),
                attachments=attachments,
                media_directive_count=len(attachments),
            )
    raw_media_candidate_paths = tuple(media_candidate_paths_from_text(text))
    raw_media_directive_count = len(raw_media_candidate_paths)
    resolved_raw_media_candidate_paths = tuple(
        _resolve_messaging_attachment_path(path, principal_id=principal_id)
        for path in raw_media_candidate_paths
    )
    media_candidates = list(
        _drop_primary_artifact_text_sidecars(
            raw_media_candidate_paths,
            required_extensions=delivery_contract.required_attachment_extensions,
        )
    )
    automatic_batch_limit = _max_automatic_attachment_batch()
    own_files = _files_of_run(tool_results) if raw_media_candidate_paths else frozenset()
    caption, attachments = split_reply_for_platform_delivery(text, principal_id=principal_id, own_files=own_files)
    attachments = may_go(attachments)
    split_attachment_identities = {
        str(_resolved_or_expanded_path(path))
        for path in attachments
    }
    undeliverable_raw_media_count = sum(
        1
        for path in resolved_raw_media_candidate_paths
        if str(_resolved_or_expanded_path(path)) not in split_attachment_identities
        and not _is_deliverable_messaging_attachment(
            path,
            principal_id=principal_id,
            own_files=own_files,
        )
    )
    if media_candidates and delivery_contract.allow_attachment_delivery:
        made = {str(Path(path).resolve()) for path in files_made_by_run(results)}
        missing = set(delivery_contract.required_attachment_extensions) - {
            artifact_format_extension(str(path)) for path in attachments}
        attachments = tuple(
            dict.fromkeys(
                (
                    *attachments,
                    # A name in the text attaches only what this request made. Without any receipt, a
                    # required format that is still missing decides.
                    *(path for path in _visible_attachment_filename_paths(caption or text, principal_id=principal_id)
                      if (str(path.resolve()) in made if results else artifact_format_extension(str(path)) in missing)),
                )
            )
        )
    plain_candidates = may_go(_plain_candidate_paths_from_text(text))
    if media_candidates and not delivery_contract.allow_attachment_delivery:
        return PlatformDelivery(
            text=sanitize_visible(caption if caption else None),
            attachments=(),
            media_directive_count=0,
        )
    if (
        not media_candidates
        and delivery_contract.allow_attachment_delivery
        and delivery_contract.allow_plain_path_attachment_delivery
    ):
        plain_attachments = tuple(
            resolved_path
            for path in plain_candidates
            for resolved_path in (_resolve_messaging_attachment_path(path, principal_id=principal_id),)
            if _is_deliverable_messaging_attachment(resolved_path, principal_id=principal_id)
        )
        plain_attachments = _attachments_matching_contract(plain_attachments, delivery_contract)
        plain_attachments = _drop_primary_artifact_text_sidecars(
            plain_attachments,
            required_extensions=delivery_contract.required_attachment_extensions,
        )
        plain_attachments = tuple(dict.fromkeys(plain_attachments))
        expanded_plain_attachments = _expand_linked_html_assets(plain_attachments)
        added_linked_assets = tuple(path for path in expanded_plain_attachments if path not in plain_attachments)
        plain_attachments = tuple(dict.fromkeys((*_collapse_mixed_image_sidecars(plain_attachments), *added_linked_assets)))
        if plain_attachments:
            oversized_delivery = _hold_large_attachments_for_confirmation(
                plain_attachments,
                max_attachment_bytes=max_attachment_bytes,
            )
            if oversized_delivery is not None:
                return oversized_delivery
            if len(plain_attachments) > automatic_batch_limit:
                confirmation_text = _attachment_batch_confirmation_text(
                    plain_attachments,
                    batch_limit=automatic_batch_limit,
                )
                return PlatformDelivery(
                    text=sanitize_visible(confirmation_text),
                    attachments=(),
                    media_directive_count=len(plain_attachments),
                    pending_attachment_count=len(plain_attachments),
                )
            visible_text = _caption_without_attached_paths(
                text,
                plain_attachments,
                candidate_path_texts=tuple(str(path) for path in plain_candidates),
            )
            visible_text = _caption_without_unattached_filename_lines(
                visible_text,
                attachments=plain_attachments,
                candidates=tuple(plain_candidates),
            )
            visible_text = _caption_with_attached_file_names(visible_text, plain_attachments) or visible_text
            return PlatformDelivery(
                text=sanitize_visible(
                    visible_text,
                ),
                attachments=plain_attachments,
                media_directive_count=len(plain_attachments),
            )
    if not media_candidates:
        if delivery_contract.requires_attachment_delivery:
            return PlatformDelivery(
                text=unavailable_attachment_reply(text),
                attachments=(),
                media_directive_count=1,
                unavailable_attachment_count=1,
            )
        return PlatformDelivery(text=sanitize_visible(text if text else None), attachments=())
    attachments = _drop_primary_artifact_text_sidecars(
        _attachments_matching_contract(attachments, delivery_contract),
        required_extensions=delivery_contract.required_attachment_extensions,
    )
    expanded_attachments = _expand_linked_html_assets(attachments)
    added_linked_assets = tuple(path for path in expanded_attachments if path not in attachments)
    collapsed_attachments = _collapse_mixed_image_sidecars(attachments)
    collapsed_attachments = tuple(dict.fromkeys((*collapsed_attachments, *added_linked_assets)))
    suppressed_sidecar_count = max(0, len(attachments) - len(collapsed_attachments))
    attachments = collapsed_attachments
    oversized_delivery = _hold_large_attachments_for_confirmation(
        attachments,
        max_attachment_bytes=max_attachment_bytes,
    )
    if oversized_delivery is not None:
        return oversized_delivery
    if len(attachments) > automatic_batch_limit:
        confirmation_text = _attachment_batch_confirmation_text(
            attachments,
            batch_limit=automatic_batch_limit,
        )
        return PlatformDelivery(
            text=sanitize_visible(confirmation_text),
            attachments=(),
            media_directive_count=raw_media_directive_count,
            pending_attachment_count=len(attachments),
        )
    expected_media_candidates = _attachments_matching_contract(
        tuple(
            _resolve_messaging_attachment_path(path, principal_id=principal_id)
            for path in media_candidates
        ),
        delivery_contract,
    )
    expected_media_gap = (
        max(0, len(expected_media_candidates) - len(attachments))
        if delivery_contract.required_attachment_extensions
        else 0
    )
    missing_required_count = 1 if delivery_contract.requires_attachment_delivery and not attachments else 0
    delivered_attachment_identities = {
        str(_resolved_or_expanded_path(path))
        for path in attachments
    }
    filtered_required_sidecar_count = 0
    if delivery_contract.required_attachment_extensions:
        sidecar_suffixes = _TEXT_SIDECAR_ATTACHMENT_SUFFIXES | _DATA_SIDECAR_ATTACHMENT_SUFFIXES
        filtered_required_sidecar_count = sum(
            1
            for path in resolved_raw_media_candidate_paths
            if str(_resolved_or_expanded_path(path)) not in delivered_attachment_identities
            and path.suffix.lower() in sidecar_suffixes
        )
    unavailable_count = max(
        undeliverable_raw_media_count,
        expected_media_gap,
        missing_required_count,
        filtered_required_sidecar_count,
    )
    if not attachments:
        return PlatformDelivery(
            text=unavailable_attachment_reply(caption),
            attachments=(),
            media_directive_count=raw_media_directive_count,
            unavailable_attachment_count=unavailable_count or len(media_candidates),
        )
    delivery_text = _caption_without_attached_paths(caption, attachments) if caption else None
    delivery_text = _caption_without_unattached_filename_lines(
        delivery_text,
        attachments=attachments,
        candidates=tuple(
            resolved
            for path in raw_media_candidate_paths
            for resolved in (_resolve_messaging_attachment_path(path, principal_id=principal_id),)
            if resolved is not None
        ),
    )
    delivery_text = _caption_without_attached_filename_list(delivery_text, attachments)
    delivery_text = _caption_with_attached_file_names(delivery_text, attachments)
    delivery_text = sanitize_visible(
        delivery_text,
    )
    # Filename cleanup can leave only a presentation icon. Detect an empty
    # caption by Unicode content, without language-specific intent matching.
    if not any(character.isalnum() for character in str(delivery_text or "")):
        delivery_text = "Attached the requested file." if len(attachments) == 1 else f"Attached {len(attachments)} files."
    if unavailable_count:
        suffix = (
            f"I attached {len(attachments)} file{'s' if len(attachments) != 1 else ''}, "
            f"but {unavailable_count} attachment{'s were' if unavailable_count != 1 else ' was'} unavailable."
        )
        delivery_text = f"{delivery_text}\n\n{suffix}" if delivery_text else suffix
    return PlatformDelivery(
        text=delivery_text,
        attachments=attachments,
        media_directive_count=raw_media_directive_count,
        unavailable_attachment_count=unavailable_count,
    )


def platform_delivery_failure_reply(_delivery: PlatformDelivery | None = None) -> str:
    return _ATTACHMENT_UPLOAD_FAILED_REPLY


class VerifiedUploadChanged(RuntimeError):
    """A scheduled report could not be copied with its verified byte identity."""


@asynccontextmanager
async def verified_platform_upload_paths(
    attachments: tuple[Path, ...], expected_digests: Mapping[str, str] | None,
    *, snapshot_digests: list[str] | None = None,
):
    """Hold private copies of an already authorized batch for every upload attempt."""
    if expected_digests is None:
        yield attachments
        return

    snapshots: dict[str, str] = {}
    with TemporaryDirectory(prefix="nullion-verified-upload-", ignore_cleanup_errors=True) as directory:
        try:
            sources = tuple(path.resolve(strict=True) for path in attachments)
            if len(sources) != len(expected_digests) or {str(path) for path in sources} != expected_digests.keys():
                raise VerifiedUploadChanged()
            for index, (attachment, source) in enumerate(zip(attachments, sources, strict=True)):
                destination = Path(directory) / str(index) / attachment.name
                destination.parent.mkdir()
                digest = sha256()
                with source.open("rb") as original, destination.open("xb") as snapshot:
                    for chunk in iter(lambda: original.read(1024 * 1024), b""):
                        digest.update(chunk)
                        snapshot.write(chunk)
                if digest.hexdigest() != expected_digests[str(source)]:
                    raise VerifiedUploadChanged()
                snapshots[str(destination)] = str(attachment)
                if snapshot_digests is not None:
                    snapshot_digests.append(digest.hexdigest())
        except (OSError, RuntimeError, ValueError) as exc:
            if isinstance(exc, VerifiedUploadChanged):
                raise
            raise VerifiedUploadChanged() from exc

        try:
            yield tuple(Path(snapshot) for snapshot in snapshots)
        except UnconfirmedDelivery as exc:
            exc.confirmed = tuple(snapshots.get(path, path) for path in exc.confirmed)
            exc.uncertain = tuple(snapshots.get(path, path) for path in exc.uncertain)
            exc.unsent = tuple(snapshots.get(path, path) for path in exc.unsent)
            raise


async def _deliver_hard_limit_control(control, send_control, *, channel, target_id, topic_id, request_id):
    async def publish(text, *, approval_id=None):
        delivery = PlatformDelivery(text=text, attachments=())
        outbound_id = None
        if send_control is not None:
            try:
                outbound_id = await retry_messaging_delivery_operation(
                    lambda: send_control(text), attempts=1, replay_safe=False)
            except UnconfirmedDelivery as exc:
                receipt = record_unconfirmed_delivery(delivery, exc, channel=channel,
                    target_id=target_id, request_id=request_id)
                return PlatformDeliveryResult(delivery=delivery, receipt=receipt, unconfirmed=exc)
            except Exception:
                logger.debug("Budget control message was rejected", exc_info=True)
        receipt = build_platform_delivery_receipt(channel=channel, target_id=target_id,
            delivery=delivery, transport_ok=bool(outbound_id), request_id=request_id,
            message_id=outbound_id, hard_limit_approval_id=approval_id, hard_limit_topic_id=topic_id)
        record_platform_delivery_receipt(receipt)
        return PlatformDeliveryResult(delivery=delivery, receipt=receipt, text_sent=bool(outbound_id))

    result = await publish(control.render(), approval_id=control.approval_id)
    if not result.ok and send_control is not None:
        # This is a distinct recovery message. An unacknowledged numbered
        # card may already exist and must not be replayed.
        recovery = await publish(control.render(recovery=True))
        result = replace(result, text_sent=recovery.text_sent, unconfirmed=result.unconfirmed or recovery.unconfirmed)
    return result


async def execute_platform_reply_delivery(
    reply: str | None,
    *,
    channel: str,
    target_id: str | None,
    principal_id: str | None = None,
    delivery_contract: DeliveryContract | None = None,
    artifact_paths: list[str] | tuple[str, ...] | None = None,
    exact_artifact_paths: tuple[str, ...] | None = None,
    verified_artifact_digests: Mapping[str, str] | None = None,
    request_id: str | None = None,
    message_id: str | None = None,
    delivered_message_id: Callable[[], str | None] | None = None,
    delivered_reply_text: Callable[[], str | None] | None = None,
    hard_limit_control: HardLimitControl | None = None,
    delivery_topic_id: str | None = None,
    send_control: PlatformControlSender | None = None,
    attachment_caption_limit: int | None = None,
    separate_caption: Callable[[str], bool] | None = None,
    send_error_policy: Callable[[Exception], str] | None = None,
    reply_already_sent: bool = False,
    send_text: PlatformTextSender,
    send_attachments: PlatformAttachmentSender | None = None,
    finalize_stream: PlatformTextSender | None = None,
    allow_attachments: bool | None = None,
    max_attachment_bytes: int | None = None,
    receipt_transform: Callable[[PlatformDeliveryReceipt], PlatformDeliveryReceipt] | None = None,
    publication_gate=None,
    tool_results=None,
) -> PlatformDeliveryResult:
    """Run the common final-delivery boundary for chat platforms.

    Platform wrappers own the actual API calls. This helper owns the shared
    Nullion delivery contract: normalize/split the reply, choose attachment or
    text delivery, persist receipts, and use one failure message for upload
    failures. A text sender can report the observed display text when it used
    a native representation instead of the prepared fallback.
    """
    if publication_gate is not None:
        from nullion.turn_dispatch_graph import TurnPublicationRevoked
        try:
            if not await publication_gate.wait():
                raise TurnPublicationRevoked()
            return await execute_platform_reply_delivery(
                reply, channel=channel, target_id=target_id, principal_id=principal_id,
                allow_attachments=allow_attachments, max_attachment_bytes=max_attachment_bytes,
                receipt_transform=receipt_transform,
                tool_results=tool_results,
                delivery_contract=delivery_contract, artifact_paths=artifact_paths,
                exact_artifact_paths=exact_artifact_paths,
                verified_artifact_digests=verified_artifact_digests,
                request_id=request_id, message_id=message_id, reply_already_sent=reply_already_sent,
                delivered_message_id=delivered_message_id,
                delivered_reply_text=delivered_reply_text,
                hard_limit_control=hard_limit_control, delivery_topic_id=delivery_topic_id,
                send_control=publication_gate.guard(send_control) if send_control else None,
                attachment_caption_limit=attachment_caption_limit, separate_caption=separate_caption,
                send_error_policy=send_error_policy,
                send_text=publication_gate.guard(send_text),
                send_attachments=publication_gate.guard(send_attachments) if send_attachments else None,
                finalize_stream=publication_gate.guard(finalize_stream) if finalize_stream else None,
            )
        except TurnPublicationRevoked:
            delivery = prepare_reply_for_platform_delivery("", allow_attachments=False)
            receipt = build_platform_delivery_receipt(channel=channel, target_id=target_id,
                delivery=delivery, transport_ok=False, request_id=request_id,
                message_id=message_id, error="turn_superseded")
            return PlatformDeliveryResult(delivery=delivery, receipt=receipt)
    if hard_limit_control is not None:
        result = None
        if str(reply or "").strip() or artifact_paths or exact_artifact_paths:
            # Deliver retained work before publishing a control whose answer
            # may start another turn immediately.
            result = await execute_platform_reply_delivery(
                reply, channel=channel, target_id=target_id, principal_id=principal_id,
                allow_attachments=allow_attachments, max_attachment_bytes=max_attachment_bytes,
                receipt_transform=receipt_transform,
                tool_results=tool_results, delivery_contract=delivery_contract, artifact_paths=artifact_paths,
                exact_artifact_paths=exact_artifact_paths, verified_artifact_digests=verified_artifact_digests,
                request_id=request_id, message_id=message_id, delivered_message_id=delivered_message_id,
                delivered_reply_text=delivered_reply_text, reply_already_sent=reply_already_sent,
                send_text=send_text, send_attachments=send_attachments, finalize_stream=finalize_stream,
                attachment_caption_limit=attachment_caption_limit, separate_caption=separate_caption,
                send_error_policy=send_error_policy,
            )
        card = await _deliver_hard_limit_control(hard_limit_control, send_control,
            channel=channel, target_id=target_id, topic_id=delivery_topic_id, request_id=request_id)
        if result is None:
            return card
        return replace(result, hard_limit_control_receipt=card.receipt,
                       text_sent=result.text_sent or card.text_sent,
                       unconfirmed=result.unconfirmed or card.unconfirmed)
    delivery = prepare_reply_for_platform_delivery(
        reply,
        principal_id=principal_id, allow_attachments=allow_attachments,
        max_attachment_bytes=max_attachment_bytes,
        delivery_contract=delivery_contract,
        artifact_paths=artifact_paths,
        exact_artifact_paths=exact_artifact_paths,
        tool_results=tool_results,
    )
    target = None if target_id is None else str(target_id)

    def confirmed_message_id():
        return delivered_message_id() if delivered_message_id is not None else message_id
    if exact_artifact_paths and not delivery.attachments:
        receipt = build_platform_delivery_receipt(channel=channel, target_id=target,
            delivery=delivery, transport_ok=False, request_id=request_id, message_id=message_id)
        receipt = _persist_delivery(receipt, receipt_transform)
        return PlatformDeliveryResult(delivery=delivery, receipt=receipt)
    if delivery.text and not delivery.attachments and finalize_stream is not None:
        try:
            # The adapter owns the transport acknowledgement. Reuse its existing
            # streamed message only after the final text is confirmed delivered.
            stream_delivered = bool(await retry_messaging_delivery_operation(
                lambda: finalize_stream(delivery.text), attempts=1, replay_safe=False, retry_policy=send_error_policy))
        except UnconfirmedDelivery as exc:
            receipt = record_unconfirmed_delivery(delivery, exc, channel=channel, receipt_transform=receipt_transform,
                target_id=target, request_id=request_id)
            return PlatformDeliveryResult(delivery=delivery, receipt=receipt, unconfirmed=exc)
        except Exception:
            logger.debug("Stream finalization failed; falling back to final delivery", exc_info=True)
            stream_delivered = False
        reply_already_sent = reply_already_sent or stream_delivered
    if reply_already_sent and not delivery.attachments:
        receipt = record_acknowledged_text(delivery, channel=channel, target_id=target,
            request_id=request_id, message_id=confirmed_message_id(), receipt_transform=receipt_transform)
        return PlatformDeliveryResult(delivery=delivery, receipt=receipt)

    if delivery.attachments:
        separate_text = None
        if delivery.text and send_attachments is not None and (
                separate_caption(delivery.text) if separate_caption is not None else
                attachment_caption_limit is not None and len(delivery.text) > attachment_caption_limit):
            separate_text = await execute_platform_reply_delivery(
                delivery.text, channel=channel, target_id=target, principal_id=principal_id,
                delivery_contract=DeliveryContract.message_only(), allow_attachments=False,
                request_id=request_id, send_text=send_text, send_error_policy=send_error_policy,
                delivered_message_id=delivered_message_id, receipt_transform=receipt_transform)
            if isinstance(separate_text.unconfirmed, DeliveryRevoked):
                raise separate_text.unconfirmed
            delivery = replace(delivery, text=None)

        def attachment_result(receipt, *, text_sent=False, unconfirmed=None, **outcomes):
            return PlatformDeliveryResult(delivery=delivery, receipt=receipt,
                text_sent=text_sent or bool(separate_text and separate_text.text_sent),
                unconfirmed=unconfirmed or (separate_text.unconfirmed if separate_text else None),
                separate_text_receipt=separate_text.receipt if separate_text else None, **outcomes)

        uploaded = False
        snapshot_digests = []

        def with_upload_proof(receipt):
            if receipt.attachment_count and len(snapshot_digests) >= receipt.attachment_count:
                # Verified batch uploads are a prefix of the immutable snapshots.
                # Never hash a mutable file again after the platform has accepted it.
                progress = dict(receipt.delivery_progress or {})
                progress.update(status=receipt.status, attachment_sha256=snapshot_digests[:receipt.attachment_count])
                receipt = replace(receipt, delivery_progress=progress)
            return receipt_transform(receipt) if receipt_transform else receipt

        if send_attachments is not None:
            try:
                async with verified_platform_upload_paths(delivery.attachments, verified_artifact_digests,
                                                          snapshot_digests=snapshot_digests) as paths:
                    uploaded = bool(await send_attachments(delivery.text, paths))
            except VerifiedUploadChanged:
                raise
            except UnconfirmedDelivery as exc:
                _combine_caption_failure(separate_text, exc)
                receipt = record_unconfirmed_delivery(delivery, exc, channel=channel, receipt_transform=with_upload_proof,
                    target_id=target, request_id=request_id)
                if not isinstance(exc, DeliveryRevoked):
                    try:
                        exc.notice_attempted = True
                        exc.notice_sent = await send_text(exc.notice()) is not False
                    except Exception:
                        pass
                return attachment_result(receipt,
                    text_sent=exc.notice_sent, fallback_text_sent=exc.notice_sent, unconfirmed=exc)
            except Exception:
                uploaded = False
        if uploaded:
            receipt = build_platform_delivery_receipt(
                channel=channel,
                target_id=target,
                delivery=delivery,
                transport_ok=True,
                request_id=request_id,
                message_id=confirmed_message_id(),
            )
            receipt = _persist_delivery(receipt, with_upload_proof)
            if separate_text and not separate_text.ok:
                failure = _combine_caption_failure(separate_text, UnconfirmedDelivery(
                    status="partial", confirmed=delivery.attachments, message_ids=_receipt_ids(receipt)))
                failure.confirmed_notice = ("The files were delivered. The accompanying message "
                    + ("could not be confirmed." if failure.status == "unknown" else "was not delivered in full."))
                return attachment_result(receipt, attachments_sent=True, unconfirmed=failure)
            return attachment_result(receipt, attachments_sent=True)

        receipt = build_platform_delivery_receipt(
            channel=channel,
            target_id=target,
            delivery=delivery,
            transport_ok=False,
            request_id=request_id,
            message_id=message_id,
            error="attachment_upload_failed",
        )
        fallback_text = platform_delivery_failure_reply(delivery)
        try:
            fallback_sent = await send_text(fallback_text) is not False
        except UnconfirmedDelivery as exc:
            # The upload was rejected, but the explanatory message may have
            # arrived. Keep these outcomes separate and do not repeat the notice.
            exc.unsent = tuple(str(path) for path in delivery.attachments)
            _combine_caption_failure(separate_text, exc)
            exc.notice_attempted = True
            receipt = record_unconfirmed_delivery(delivery, exc, channel=channel, receipt_transform=receipt_transform,
                target_id=target, request_id=request_id)
            return attachment_result(receipt, unconfirmed=exc)
        except Exception:
            fallback_sent = False
        receipt = _persist_delivery(receipt, receipt_transform)
        issue = None
        if separate_text is not None:
            issue = _combine_caption_failure(separate_text, UnconfirmedDelivery(status="partial", unsent=delivery.attachments))
            issue.notice_attempted, issue.notice_sent = True, fallback_sent
            if fallback_sent:
                issue.confirmed_notice = fallback_text
        return attachment_result(
            receipt, unconfirmed=issue,
            text_sent=fallback_sent,
            fallback_text_sent=fallback_sent,
        )

    text = delivery.text or ""
    try:
        text_ok = bool(await retry_messaging_delivery_operation(
            lambda: send_text(text), attempts=1, replay_safe=False, retry_policy=send_error_policy))
    except UnconfirmedDelivery as exc:
        receipt = record_unconfirmed_delivery(delivery, exc, channel=channel, receipt_transform=receipt_transform,
            target_id=target, request_id=request_id)
        return PlatformDeliveryResult(delivery=delivery, receipt=receipt, unconfirmed=exc)
    except Exception:
        text_ok = False
    receipt_delivery = delivery
    if text_ok and delivered_reply_text is not None:
        observed_reply = delivered_reply_text()
        if observed_reply is not None:
            receipt_delivery = replace(delivery, text=observed_reply)
    receipt = build_platform_delivery_receipt(
        channel=channel,
        target_id=target,
        delivery=receipt_delivery,
        transport_ok=text_ok,
        request_id=request_id,
        message_id=confirmed_message_id() if text_ok else message_id,
        error=None if text_ok else "text_delivery_failed",
    )
    receipt = _persist_delivery(receipt, receipt_transform)
    return PlatformDeliveryResult(delivery=delivery, receipt=receipt, text_sent=text_ok)


def is_retryable_messaging_delivery_error(exc: Exception) -> bool:
    error_name = type(exc).__name__.lower()
    if any(token in error_name for token in ("timeout", "timedout", "network", "connection", "retryafter")):
        return True
    response = getattr(exc, "response", None)
    status_code = getattr(response, "status_code", None) or getattr(exc, "status_code", None)
    try:
        status = int(status_code)
    except (TypeError, ValueError):
        return False
    return status in {408, 409, 425, 429, 500, 502, 503, 504}


def _messaging_delivery_retry_after_seconds(exc: Exception) -> float | None:
    from email.utils import parsedate_to_datetime
    import math

    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None) or {}
    retry_after = headers.get("Retry-After", headers.get("retry-after"))
    for value in (getattr(exc, "retry_after", None), getattr(exc, "retry_after_seconds", None), retry_after):
        if value is None:
            continue
        if hasattr(value, "total_seconds"):
            value = value.total_seconds()
        try:
            seconds = float(value)
        except (TypeError, ValueError):
            if not isinstance(value, str):
                continue
            try:
                seconds = (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                continue
        if math.isfinite(seconds) and seconds > 0:
            return min(seconds, _MESSAGING_DELIVERY_RETRY_AFTER_MAX_SECONDS)
    return None


def _messaging_delivery_retry_delay_seconds(exc: Exception, fallback_seconds: float) -> float:
    retry_after_seconds = _messaging_delivery_retry_after_seconds(exc)
    if retry_after_seconds is not None:
        return retry_after_seconds
    return fallback_seconds


async def retry_messaging_delivery_operation(
    operation,
    *,
    attempts: int = _MESSAGING_ATTACHMENT_UPLOAD_ATTEMPTS,
    retry_delay_seconds: float = _MESSAGING_ATTACHMENT_UPLOAD_RETRY_DELAY_SECONDS,
    replay_safe: bool = True,
    retry_policy=None,
) -> object:
    from tenacity import AsyncRetrying, retry_if_exception, stop_after_attempt

    retryable_send_error = None

    async def invoke():
        nonlocal retryable_send_error
        retryable_send_error = None
        try:
            result = operation()
            return await result if asyncio.iscoroutine(result) else result
        except UnconfirmedDelivery:
            raise
        except Exception as exc:
            if not replay_safe:
                safety = (retry_policy or send_error_replay_safety)(exc)
                if safety not in {'retry', 'rejected'}:
                    raise UnconfirmedDelivery() from exc
                if safety == 'retry':
                    retryable_send_error = exc
            raise

    def should_retry(exc):
        if isinstance(exc, UnconfirmedDelivery):
            return False
        return (is_retryable_messaging_delivery_error(exc) if replay_safe
                else exc is retryable_send_error)

    def retry_delay(state):
        return _messaging_delivery_retry_delay_seconds(
            state.outcome.exception(), retry_delay_seconds * state.attempt_number)

    retry = AsyncRetrying(stop=stop_after_attempt(max(1, attempts)), retry=retry_if_exception(should_retry),
                          wait=retry_delay, sleep=asyncio.sleep, reraise=True,
                          before=lambda _: check_delivery_boundary())
    return await retry(invoke)


def _keep_link_intact(links, start, split_at, budget):
    from bisect import bisect_left
    from operator import attrgetter

    index = bisect_left(links, start + split_at, key=attrgetter('start')) - 1
    if index >= 0:
        link = links[index]
        if link.start >= start and start + split_at < link.end:
            if link.end <= start + budget:
                return link.end - start
            if link.start > start:
                return link.start - start
    return split_at


def split_reply_for_platform(reply: str | None, *, limit: int) -> list[str]:
    if limit < 1:
        raise ValueError("Message chunk limit must be positive")
    if reply is None:
        return []
    text = str(reply).strip()
    if not text:
        return []
    if len(text) <= limit:
        return [text]
    from nullion.markdown_tables import markdown_source_spans

    links = markdown_source_spans(text)[0] if "](" in text else []
    if "```" in text and limit >= 41:
        return _split_fenced_reply_for_platform(text, limit=limit, links=links)
    chunks: list[str] = []
    remaining = text
    while len(remaining) > limit:
        split_at = remaining.rfind("\n\n", 0, limit)
        if split_at < limit // 2:
            split_at = remaining.rfind("\n", 0, limit)
        if split_at < limit // 2:
            split_at = remaining.rfind(" ", 0, limit)
        if split_at < limit // 2:
            split_at = limit
        split_at = _keep_link_intact(links, len(text) - len(remaining), split_at, limit)
        chunks.append(remaining[:split_at].strip())
        remaining = remaining[split_at:].strip()
    if remaining:
        chunks.append(remaining)
    return chunks


def _split_fenced_reply_for_platform(text: str, *, limit: int, links=()) -> list[str]:
    """Reopen literal code blocks when they cross a message boundary."""
    chunks = []
    remaining = text
    fence = None
    while remaining:
        prefix = fence + "\n" if fence else ""
        # Reserve a closing fence, including when this chunk opens a block.
        budget = limit - len(prefix) - 4
        if len(remaining) <= budget:
            split_at = len(remaining)
        else:
            split_at = remaining.rfind("\n\n", 0, budget)
            if split_at < budget // 2:
                split_at = remaining.rfind("\n", 0, budget)
            if split_at < budget // 2:
                split_at = budget
            split_at = _keep_link_intact(links, len(text) - len(remaining), split_at, budget)
        raw = remaining[:split_at]
        for line in raw.splitlines():
            stripped = line.strip()
            if fence is None and re.fullmatch(r"```[A-Za-z0-9_+.-]{0,32}", stripped):
                fence = stripped
            elif stripped == "```":
                fence = None
        chunks.append(prefix + raw + ("\n```" if fence else ""))
        remaining = remaining[split_at:]
        if remaining.startswith("\n"):
            remaining = remaining[1:]
    return chunks


def platform_plain_format_fallback_text(platform: str, plain_text: str) -> str:
    label = str(platform or "platform").strip() or "platform"
    plain = sanitize_external_inline_markup(plain_text or "")
    return (
        f"{label} could not send the formatted reply, so here is the same text as plain output:\n\n"
        "```text\n"
        f"{plain}"
        "\n```"
    )


def formatted_reply_chunks(
    reply: str | None,
    *,
    limit: int,
    formatter: Callable[[str], str],
) -> list[tuple[str, str]]:
    from collections import deque

    pending = deque(split_reply_for_platform(sanitize_external_inline_markup(reply or ""), limit=limit))
    chunks = []
    while pending:
        plain = pending.popleft()
        formatted = formatter(plain)
        if len(formatted) <= limit:
            chunks.append((formatted, plain))
            continue
        # Escaped link labels can expand. Re-split only the overflowing part,
        # preserving its Markdown so the platform can render each piece.
        budget = len(plain) * limit // len(formatted)
        if budget < 1:
            chunks.append((plain, plain))
            continue
        from nullion.markdown_tables import markdown_source_spans

        links = markdown_source_spans(plain)[0] if "](" in plain else []
        if links and links[0].start == 0 and links[0].end > budget:
            # A single source link longer than the formatted allowance can
            # still be delivered verbatim inside the original plain limit.
            budget = links[0].end
            if budget == len(plain):
                chunks.append((plain, plain))
                continue
        pending.extendleft(reversed(split_reply_for_platform(plain, limit=budget)))
    return chunks


async def send_with_plain_text_fallback(
    *,
    platform: str,
    formatted_text: str,
    plain_text: str,
    send_formatted: Callable[[str], Awaitable[object]],
    send_plain: Callable[[str], Awaitable[object]] | None = None,
) -> object:
    try:
        return await retry_messaging_delivery_operation(
            lambda: send_formatted(formatted_text or ""), replay_safe=False)
    except UnconfirmedDelivery:
        raise
    except Exception as exc:
        if send_error_replay_safety(exc) != 'rejected':
            raise
        logger.warning("%s formatted message was not accepted; retrying as plain text.", platform, exc_info=True)
    fallback_sender = send_plain or send_formatted
    return await retry_messaging_delivery_operation(
        lambda: fallback_sender(platform_plain_format_fallback_text(platform, plain_text or "")),
        replay_safe=False)


def save_messaging_attachment(
    *,
    filename: str,
    data: bytes,
    media_type: str | None = None,
    max_bytes: int = 50 * 1024 * 1024,
    principal_id: str | None = None,
) -> dict[str, str] | None:
    if not data or len(data) > max_bytes:
        return None
    if principal_id:
        try:
            from nullion.workspace_storage import workspace_storage_roots_for_principal

            upload_dir = workspace_storage_roots_for_principal(principal_id).uploads
        except Exception:
            upload_dir, _ = ensure_messaging_storage_roots()
    else:
        upload_dir, _ = ensure_messaging_storage_roots()
    safe_name = Path(filename or "upload").name or "upload"
    dest = upload_dir / safe_name
    while True:
        try:
            descriptor = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            break
        except FileExistsError:
            original = Path(safe_name)
            dest = upload_dir / f"{original.stem}-{uuid4().hex}{original.suffix}"
    try:
        with os.fdopen(descriptor, 'wb') as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if os.name != 'nt':
            directory = os.open(upload_dir, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    except BaseException:
        dest.unlink(missing_ok=True)
        raise
    from nullion.connections import workspace_id_for_principal
    return {
        "name": dest.name,
        "path": str(dest),
        "media_type": image_media_type_from_bytes(data) or media_type or guess_media_type(dest.name),
        "content_sha256": sha256(data).hexdigest(),
        "size_bytes": str(len(data)),
        "principal_id": str(principal_id or "telegram_chat"),
        "workspace_id": workspace_id_for_principal(principal_id),
    }


__all__ = [
    "MessagingAdapterConfigurationError",
    "MessagingAdapterDependencyError",
    "MessagingIngress",
    "PlatformDelivery",
    "PlatformDeliveryResult",
    "PlatformDeliveryReceipt",
    "DeliveryContract",
    "build_platform_delivery_receipt",
    "delivery_contract_for_runtime_turn",
    "delivery_contract_for_turn",
    "delivery_receipt_transport_succeeded",
    "delivery_receipt_status",
    "ensure_messaging_storage_roots",
    "execute_platform_reply_delivery",
    "formatted_reply_chunks",
    "handle_messaging_ingress",
    "handle_messaging_ingress_result",
    "list_platform_delivery_receipts",
    "messaging_file_allowed_roots",
    "messaging_media_scratch_root",
    "messaging_upload_root",
    "messaging_delivery_receipts_path",
    "normalize_platform_code_fences",
    "platform_delivery_failure_reply",
    "platform_plain_format_fallback_text",
    "prepare_reply_for_platform_delivery",
    "principal_id_for_messaging_identity",
    "record_platform_delivery_receipt",
    "require_authorized_ingress",
    "retry_messaging_delivery_operation",
    "save_messaging_attachment",
    "save_messaging_chat_history",
    "send_with_plain_text_fallback",
    "split_reply_for_platform_delivery",
    "split_reply_for_platform",
    "text_or_attachments_expect_attachment_delivery",
]


def run_platform_delivery(factory) -> bool:
    """Bridge scheduled sends from a synchronous caller without nesting event loops."""
    import asyncio
    from concurrent.futures import ThreadPoolExecutor
    from contextvars import copy_context

    def send():
        return bool(asyncio.run(factory()))

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return send()
    # Carry the request and cancellation context onto the temporary loop.
    with ThreadPoolExecutor(1, thread_name_prefix="nullion-cron-delivery") as pool:
        return pool.submit(copy_context().run, send).result()
