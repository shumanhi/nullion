"""Slack Socket Mode adapter for Nullion."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
import inspect
from types import SimpleNamespace
import logging
from pathlib import Path
import re
import time

from nullion.approval_resume import ScheduledReportPublication
from nullion.chat_text import without_role_icon
from nullion.messaging_turn_graph import publish_approval_review
from nullion.chat_attachments import FILES_WITHOUT_WORDS, is_supported_chat_file
from nullion.run_activity import task_planner_feed_enabled
from nullion.config import NullionSettings, load_settings
from nullion.entrypoint_guard import run_single_instance_entrypoint, run_user_facing_entrypoint, start_when_keys_open
from nullion.latency_phases import record_surface_latency_timing, threshold_ms, timing_recorder
from nullion.messaging_adapters import (
    VerifiedUploadChanged,
    DeliveryContract,
    MessagingAdapterConfigurationError,
    MessagingAdapterDependencyError,
    MessagingIngress,
    execute_platform_reply_delivery,
    formatted_reply_chunks,
    handle_messaging_ingress_result,
    principal_id_for_messaging_identity,
    require_authorized_ingress,
    retry_messaging_delivery_operation,
    sanitize_external_inline_markup,
    save_messaging_attachment,
    save_messaging_chat_history,
    send_with_plain_text_fallback,
)
from nullion.messaging_runtime import build_messaging_runtime_service_from_settings
from nullion.operator_commands import SLACK_COMMAND_CHAT_REPLY, is_stop_command_text, normalize_operator_command_head
from nullion.platform_activity import (
    PlatformTaskCardStore,
    deliver_platform_status_parts,
    deliver_platform_task_status_update,
    platform_activity_capabilities,
    split_platform_status_text,
)
from nullion.chat_operator import activity_trace_enabled_for_chat
from nullion.session_stop import stop_session_async, stop_session_reply
from nullion.answer_preview import AnswerPreview, ChangeRefused
from nullion.turn_dispatch_graph import GLOBAL_TURN_DISPATCH_TRACKER, TurnPublicationRevoked
from nullion.turn_relationship_evidence import has_structured_turn_relationship_evidence
from nullion.users import messaging_target, resolve_messaging_user
from nullion.voice_messages import show_voice_message_text, voice_message_text


from nullion.delivery_acknowledgement import (
    UnconfirmedDelivery, check_delivery_boundary, deliver_attachment_batch, deliver_text_parts,
    delivery_boundary_check, send_error_replay_safety,
)

logger = logging.getLogger(__name__)


_DEFAULT_ENV_PATH = Path.home() / ".nullion" / ".env"
_DEFAULT_CHECKPOINT_PATH = Path.home() / ".nullion" / "runtime.db"
_NULLION_SLACK_TURN_SLOW_LOG_MS = "NULLION_SLACK_TURN_SLOW_LOG_MS"
_SLACK_MARKDOWN_REJECTIONS = {"invalid_blocks", "invalid_blocks_format"}


def _optional_event_text(value: object) -> str | None:
    text = str(value or "").strip()
    return text or None


# Slack mrkdwn formatting tokens that should be stripped before LLM ingestion.
# • <@UXXXXXXX> / <@UXXXXXXX|name> → mention → keep display name or drop
# • <#CXXXXXXX|channel-name>       → channel link → keep channel name
# • <!here>, <!channel>, <!everyone> → group mentions → drop
# • <URL|label> / <URL>            → hyperlink → keep label or URL
# • *bold*, _italic_, ~strike~, `code` → keep literal text, strip markers
_RE_SLACK_USER_MENTION = re.compile(r"<@[A-Z0-9]+(?:\|([^>]+))?>")
_RE_SLACK_CHANNEL_LINK = re.compile(r"<#[A-Z0-9]+\|([^>]+)>")
_RE_SLACK_GROUP_MENTION = re.compile(r"<!(?:here|channel|everyone)>")
_RE_SLACK_HYPERLINK = re.compile(r"<(https?://[^|>]+)(?:\|([^>]+))?>")
_RE_SLACK_STYLE_MARKERS = re.compile(r"(?<!\w)[*_~`]([^*_~`]+)[*_~`](?!\w)")
_RE_MARKDOWN_BOLD = re.compile(r"\*\*([^*\n]+)\*\*")


def _normalize_slack_text(text: str) -> str:
    """Strip Slack mrkdwn formatting tokens, leaving plain human-readable text."""
    # Replace channel links with #channel-name
    text = _RE_SLACK_CHANNEL_LINK.sub(lambda m: f"#{m.group(1)}", text)
    # Replace user mentions with display name when present, otherwise drop
    text = _RE_SLACK_USER_MENTION.sub(lambda m: m.group(1) or "", text)
    # Drop group mentions
    text = _RE_SLACK_GROUP_MENTION.sub("", text)
    # Replace hyperlinks with label or bare URL
    text = _RE_SLACK_HYPERLINK.sub(lambda m: m.group(2) or m.group(1), text)
    # Strip simple mrkdwn emphasis/code markers while keeping the literal text.
    text = _RE_SLACK_STYLE_MARKERS.sub(lambda m: m.group(1), text)
    return text.strip()


def _format_slack_reply(text: str) -> str:
    """Translate shared Markdown into Slack syntax; leave code literal."""
    from html import escape
    from nullion.chat_text import transform_markdown_prose
    from nullion.markdown_tables import markdown_source_spans

    text = sanitize_external_inline_markup(text)
    if "](" in text:
        links, _ = markdown_source_spans(text)
        for link in reversed(links):
            if text[link.start] == "[" and link.url.startswith(("https://", "http://")):
                label = escape(link.label, quote=False)
                text = text[:link.start] + f"<{link.url}|{label}>" + text[link.end:]

    def render_prose(prose):
        # Slack draws no list for a hyphen.
        prose = re.sub(r'(?m)^([ \t]*)[-+*] (?=\S)', r'\1• ', prose)
        prose = _RE_MARKDOWN_BOLD.sub(lambda m: f"*{m.group(1)}*", prose)
        return re.sub(r'(?m)^ {0,3}#{1,6} +(.+?) *#* *$', r'*\1*', prose)
    return transform_markdown_prose(text, render_prose)


_SLACK_TEXT_LIMIT = 39000


def _separate_slack_caption(text: str) -> bool:
    return len(text) > _SLACK_TEXT_LIMIT or len(_format_slack_reply(text)) > _SLACK_TEXT_LIMIT


def _slack_reply_chunks(text: str | None, *, limit: int = _SLACK_TEXT_LIMIT) -> list[tuple[str, str]]:
    return formatted_reply_chunks(text, limit=limit, formatter=_format_slack_reply)


async def _post_slack_message_with_plain_fallback(client, *, channel: str, formatted_text: str, plain_text: str):
    return await send_with_plain_text_fallback(
        platform="Slack",
        formatted_text=formatted_text,
        plain_text=plain_text,
        send_formatted=lambda text: client.chat_postMessage(channel=channel, text=text),
        send_plain=lambda text: client.chat_postMessage(
            channel=channel,
            text=text,
            mrkdwn=False,
        ),
    )


async def _send_slack_callable_with_plain_fallback(sender, *, formatted_text: str, plain_text: str):
    return await send_with_plain_text_fallback(
        platform="Slack",
        formatted_text=formatted_text,
        plain_text=plain_text,
        send_formatted=sender,
    )


def _slack_response_field(response: object, name: str) -> str | None:
    if isinstance(response, dict):
        value = response.get(name)
    else:
        getter = getattr(response, "get", None)
        if getter is None:
            value = getattr(response, name, None)
        else:
            try:
                value = getter(name)
            except Exception:
                value = getattr(response, name, None)
    text = str(value or "").strip()
    return text or None


def _slack_response_ok(response: object) -> bool:
    if response is None:
        return True
    if isinstance(response, dict):
        value = response.get("ok")
    else:
        getter = getattr(response, "get", None)
        if getter is None:
            value = getattr(response, "ok", None)
        else:
            try:
                value = getter("ok")
            except Exception:
                value = getattr(response, "ok", None)
    if value is None:
        return True
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() not in {"0", "false", "no"}


def _slack_refused(response: object) -> bool:
    """Whether Slack surely did not do it. With these two errors a part may have been done, says its documentation."""
    return not _slack_response_ok(response) and _slack_response_field(response, "error") not in {"internal_error", "fatal_error"}


async def _update_slack_message(client, *, channel: str, ts: str, text: str | None, blocks=None) -> bool:
    if client is None:
        return False
    chat_update = getattr(client, "chat_update", None)
    if chat_update is None:
        return False
    try:
        result = chat_update(channel=channel, ts=ts, text=text, **({"blocks": blocks} if blocks else {}))
        if asyncio.iscoroutine(result):
            result = await result
        return _slack_response_ok(result)
    except UnconfirmedDelivery:
        raise
    except Exception as exc:
        if blocks and _slack_response_field(getattr(exc, "response", None), "error") in _SLACK_MARKDOWN_REJECTIONS:
            return False
        if send_error_replay_safety(exc) == 'unknown':
            raise UnconfirmedDelivery() from exc
        logger.debug("Slack working message update failed", exc_info=True)
        return False


def _slack_status_line(text: str) -> dict[str, object]:
    """What a running request does, in Slack's small gray style. Notifications show the plain text."""
    return {"text": _format_slack_reply(text), "blocks": [{"type": "context", "elements": [
        {"type": "mrkdwn", "text": _format_slack_reply(without_role_icon(text))}]}]}


# Slack takes longer new messages, but refuses to change one to more than 4,000 characters, links included.
_SLACK_EDIT_LIMIT = 3900


def _slack_answer_preview(*, loop, client, channel: str, topic: dict, publication_gate, **chat) -> AnswerPreview:
    async def send(text):
        if not callable(client.chat_postMessage):
            return None
        response = await client.chat_postMessage(channel=channel, text=_format_slack_reply(text),
                                                 unfurl_links=False, unfurl_media=False, **topic)
        return _slack_response_field(response, "ts") if _slack_response_ok(response) else None

    async def edit(ts, text):
        try:
            response = await client.chat_update(channel=channel, ts=ts, text=_format_slack_reply(text))
        except Exception as exc:
            # Slack's library raises a clear "no" as an error with status 200.
            if _slack_response_ok(getattr(exc, "response", None)):
                raise
            raise ChangeRefused() from exc
        if not _slack_response_ok(response):
            raise ChangeRefused()

    async def remove(ts):
        if not _slack_response_ok(await client.chat_delete(channel=channel, ts=ts)):
            raise RuntimeError("Slack did not remove the message")

    # Slack allows about 50 changes a minute for a whole workspace.
    return AnswerPreview(loop=loop, send=send, edit=edit, remove=remove, publication_gate=publication_gate, interval=2.0,
                         fits=lambda text: len(_format_slack_reply(text)) <= _SLACK_EDIT_LIMIT, **chat)


async def _deliver_slack_task_status(
    *,
    client,
    channel: str,
    group_id: str,
    text: str,
    status_kind: str,
    activity_id: str,
    activity_label: str,
    task_card_store: PlatformTaskCardStore,
    status_messages: dict[tuple[str, str], str],
    status_locks: dict[tuple[str, str], asyncio.Lock],
    planner_feed_enabled: bool,
    include_activity: bool,
    terminal: bool = False,
    planner_card=None,
) -> bool:
    async def _publish(target_id: str, rendered_text: str) -> bool:
        async def send_part(part):
            try:
                response = await client.chat_postMessage(channel=target_id, text=part)
            except Exception as exc:
                if _slack_refused(getattr(exc, 'response', None)):
                    return None  # An explicit SDK rejection did not create a message.
                raise
            if _slack_refused(response):
                return None
            identity = _slack_response_field(response, 'ts')
            if identity is None or not _slack_response_ok(response):
                raise UnconfirmedDelivery()
            return identity
        async def edit_part(handle, part):
            return await _update_slack_message(client, channel=target_id, ts=str(handle), text=part)
        async def delete_part(handle):
            response = client.chat_delete(channel=target_id, ts=str(handle))
            if inspect.isawaitable(response):
                response = await response
            return _slack_response_ok(response)
        return await deliver_platform_status_parts(messages=status_messages, key=(target_id, group_id),
            parts=[_format_slack_reply(part) for part in split_platform_status_text(rendered_text, limit=39000)],
            send_part=send_part, edit_part=edit_part, delete_part=delete_part)

    async def _send_new(target_id: str, rendered_text: str) -> object | None:
        return status_messages.get((target_id, group_id)) if await _publish(target_id, rendered_text) else None

    async def _edit_existing(existing: object, target_id: str, rendered_text: str) -> bool:
        return await _publish(target_id, rendered_text)

    return await deliver_platform_task_status_update(
        target_id=channel,
        group_id=group_id,
        text=text,
        status_kind=status_kind,
        activity_id=activity_id,
        activity_label=activity_label,
        task_card_store=task_card_store,
        status_messages=status_messages,
        status_locks=status_locks,
        planner_feed_enabled=planner_feed_enabled,
        include_activity=include_activity,
        send_new=_send_new,
        edit_existing=_edit_existing,
        terminal=terminal,
        planner_card=planner_card,
    )


async def _upload_slack_reply_files(
    client, *, channel: str, paths: tuple[Path, ...], initial_comment: str | None, thread_ts: str | None = None
) -> bool:
    if client is None or not channel or not paths:
        return False
    upload = getattr(client, "files_upload_v2", None)
    if not callable(upload):
        return False
    topic = {"thread_ts": thread_ts} if thread_ts else {}

    async def send_one(index, path):
        comment = initial_comment if index == 0 else None
        return await retry_messaging_delivery_operation(
            lambda: upload(channel=channel, file=str(path), filename=path.name,
                           title=path.name, initial_comment=comment, **topic),
            replay_safe=False,
        )

    try:
        await deliver_attachment_batch(paths, send_one)
        return True
    except UnconfirmedDelivery as exc:
        exc.confirmed_text = bool(exc.confirmed and initial_comment)
        raise
    except Exception:
        logger.warning("Slack file upload failed", exc_info=True)
        return False


async def send_slack_platform_delivery(
    *,
    bot_token: str,
    channel: str,
    text: str,
    principal_id: str | None = None,
    message_only: bool = False,
    exact_artifact_paths: tuple[str, ...] | None = None,
    verified_artifact_digests: dict[str, str] | None = None,
    receipt_callback=None,
) -> bool:
    """Send a platform delivery to Slack, uploading any MEDIA artifacts."""
    if not bot_token or not channel:
        return False
    try:
        from slack_sdk.web.async_client import AsyncWebClient

        client = AsyncWebClient(token=bot_token)
        if delivery_boundary_check.get() is not None and hasattr(client, 'files_completeUploadExternal'):
            complete_upload = client.files_completeUploadExternal

            async def complete_scheduled_upload(**options):
                check_delivery_boundary()
                return await complete_upload(**options)

            client.files_completeUploadExternal = complete_scheduled_upload

        async def _send_text(reply_text: str) -> bool:
            async def post(part):
                formatted, plain = part
                response = await _post_slack_message_with_plain_fallback(
                    client, channel=channel, formatted_text=formatted, plain_text=plain)
                return _slack_response_field(response, "ts") if _slack_response_ok(response) else False

            return await deliver_text_parts(_slack_reply_chunks(reply_text), post)

        result = await execute_platform_reply_delivery(
            text,
            channel="slack",
            target_id=channel,
            principal_id=principal_id,
            delivery_contract=DeliveryContract.message_only() if message_only else None,
            exact_artifact_paths=exact_artifact_paths,
            verified_artifact_digests=verified_artifact_digests,
            send_text=_send_text,
            separate_caption=_separate_slack_caption,
            send_attachments=lambda initial_comment, paths: _upload_slack_reply_files(
                client,
                channel=channel,
                paths=paths,
                initial_comment=_format_slack_reply(initial_comment or "") or None,
            ),
        )
        if receipt_callback is not None:
            receipt_callback(result.publication_receipt)
        return result.require_delivery_acknowledgement()
    except (UnconfirmedDelivery, VerifiedUploadChanged):
        raise
    except Exception:
        logger.warning("Slack platform delivery failed", exc_info=True)
        return False


def _nullion_slack_command_text(command: dict) -> str:
    suffix = str(command.get("text") or "").strip()
    return f"/{suffix}" if suffix else "/help"


def _require_slack_settings(settings: NullionSettings) -> tuple[str, str]:
    if not settings.slack.enabled:
        raise MessagingAdapterConfigurationError("Set NULLION_SLACK_ENABLED=true to run the Slack adapter.")
    if not settings.slack.bot_token:
        raise MessagingAdapterConfigurationError("NULLION_SLACK_BOT_TOKEN is required.")
    if not settings.slack.app_token:
        raise MessagingAdapterConfigurationError("NULLION_SLACK_APP_TOKEN is required for Socket Mode.")
    return settings.slack.bot_token, settings.slack.app_token


async def _download_slack_attachments(
    event: dict,
    *,
    bot_token: str,
    settings: NullionSettings | None = None,
) -> tuple[dict[str, str], ...]:
    files = event.get("files")
    if not isinstance(files, list):
        return ()
    try:
        import httpx
    except Exception:
        return ()
    attachments: list[dict[str, str]] = []
    user = resolve_messaging_user("slack", str(event.get("user") or "").strip(), settings)
    principal_id = f"user:{user.user_id}" if user.role == "member" else "telegram_chat"
    headers = {"Authorization": f"Bearer {bot_token}"}
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as client:
        for file_info in files:
            if not isinstance(file_info, dict):
                continue
            url = str(file_info.get("url_private_download") or file_info.get("url_private") or "").strip()
            if not url:
                continue
            mimetype = str(file_info.get("mimetype") or "").strip() or None
            filename = str(file_info.get("name") or file_info.get("title") or "slack-upload")
            if not is_supported_chat_file(filename=filename, media_type=mimetype):
                continue
            try:
                response = await client.get(url, headers=headers)
                response.raise_for_status()
            except Exception:
                logger.warning("Could not download Slack attachment", exc_info=True)
                continue
            saved = await asyncio.to_thread(save_messaging_attachment,
                filename=filename,
                data=response.content,
                media_type=mimetype or response.headers.get("content-type"),
                principal_id=principal_id,
            )
            if saved is not None:
                if file_info.get("subtype") == "slack_audio":
                    saved["source_kind"] = "voice"
                attachments.append(saved)
    return tuple(attachments)


async def handle_slack_message(service, settings: NullionSettings, *, event: dict, say, client=None) -> None:
    started_at = time.perf_counter()
    timing_marks: list[str] = []
    _mark_timing = timing_recorder(timing_marks, started_at)


    def _log_turn_timing(outcome: str) -> None:
        total_ms = (time.perf_counter() - started_at) * 1000
        if total_ms < threshold_ms(_NULLION_SLACK_TURN_SLOW_LOG_MS, default=1000.0):
            return
        channel_id = str(event.get("channel") or "")
        request_id = str(event.get("client_msg_id") or event.get("event_ts") or "")
        message_id = str(event.get("event_ts") or "")
        logger.warning(
            "slack turn slow timing channel=%s request_id=%s message_id=%s outcome=%s total_ms=%.1f phases=%s",
            channel_id,
            request_id,
            message_id,
            outcome,
            total_ms,
            ", ".join(timing_marks),
        )
        try:
            runtime = getattr(service, "runtime", None)
            if runtime is not None:
                try:
                    turn_id_value = getattr(getattr(turn_registration, "decision", None), "turn_id", None)
                except NameError:
                    turn_id_value = None
                record_surface_latency_timing(
                    runtime,
                    surface="slack",
                    conversation_id=channel_id,
                    turn_id=turn_id_value,
                    request_id=request_id,
                    message_id=message_id,
                    outcome=outcome,
                    total_ms=total_ms,
                    phases=timing_marks,
                    event_details={"channel_id": channel_id},
                    logger=logger,
                )
        except Exception:
            logger.debug("Could not record Slack turn timing event", exc_info=True)

    turn_outcome = "completed"
    _mark_timing("received")
    text = _normalize_slack_text(str(event.get("text") or ""))
    user_id = str(event.get("user") or "").strip()
    if not user_id or event.get("bot_id") or event.get("subtype") == "bot_message":
        turn_outcome = "ignored"
        _log_turn_timing(turn_outcome)
        return
    try:
        attachments = await _download_slack_attachments(event, bot_token=settings.slack.bot_token, settings=settings)
    except TypeError:
        attachments = await _download_slack_attachments(event, bot_token=settings.slack.bot_token)
    _mark_timing("attachments_downloaded")
    if not text and not attachments:
        turn_outcome = "empty"
        _log_turn_timing(turn_outcome)
        return

    topic_id = _optional_event_text(event.get("thread_ts"))
    topic = {"thread_ts": topic_id} if topic_id else {}
    ingress = MessagingIngress(
        channel="slack",
        user_id=user_id,
        text=text or FILES_WITHOUT_WORDS,
        attachments=attachments,
        request_id=_optional_event_text(event.get("client_msg_id") or event.get("event_ts") or event.get("ts")),
        message_id=_optional_event_text(event.get("ts") or event.get("event_ts")),
        delivery_target_id=_optional_event_text(event.get("channel")),
        is_private=_slack_chat_is_private(event.get("channel"), event.get("channel_type")),
        delivery_topic_id=topic_id,
    )
    if not require_authorized_ingress(ingress, settings):
        await say("Unauthorized messaging identity.")
        turn_outcome = "unauthorized"
        _log_turn_timing(turn_outcome)
        return

    voice_words = None if text else await asyncio.to_thread(
        voice_message_text, attachments,
        registry=getattr(getattr(service, "runtime", None), "active_tool_registry", None),
        principal_id=principal_id_for_messaging_identity("slack", user_id, settings),
    )
    if voice_words:
        text = voice_words
        ingress = replace(ingress, text=voice_words, attachments=())
        _mark_timing("voice_transcribed")

        async def send_voice_text(words):
            for formatted, plain in _slack_reply_chunks(words):
                await _send_slack_callable_with_plain_fallback(
                    partial(say, **topic), formatted_text=formatted, plain_text=plain)
        show_voice_message_text(voice_words, send_voice_text)

    if is_stop_command_text(ingress.text):
        stop_result = await stop_session_async(
            conversation_id=ingress.operator_chat_id,
            runtime=getattr(service, "runtime", None),
            agent_orchestrator=getattr(service, "agent_orchestrator", None),
            turn_tracker=GLOBAL_TURN_DISPATCH_TRACKER,
        )
        await say(stop_session_reply(stop_result))
        turn_outcome = "stop_command"
        _log_turn_timing(turn_outcome)
        return

    working_channel = str(event.get("channel") or "").strip()
    working_ts = None

    turn_registration = await GLOBAL_TURN_DISPATCH_TRACKER.register(
        ingress.operator_chat_id,
        ingress.text,
        turn_id=ingress.request_id or ingress.message_id,
        runtime_store=getattr(getattr(service, "runtime", None), "store", None),
        model_client=getattr(service, "model_client", None),
        active_turn_followup_evidence=has_structured_turn_relationship_evidence(
            ingress.text,
            attachments=ingress.attachments,
        ),
        attachments=ingress.attachments,
        sent_without_words=not text and bool(ingress.attachments),
        sent_at=_slack_sent_at(event.get("ts")),
    )
    gate = turn_registration.publication_gate
    async def withdraw_sent(response):
        ts = _slack_response_field(response, "ts")
        delete = getattr(client, "chat_delete", None)
        if ts and callable(delete):
            await delete(channel=working_channel, ts=ts)
    delivery_client = SimpleNamespace(**{
        name: gate.guard(method, withdraw=withdraw_sent if name == "chat_postMessage" else None)
        if callable(method := getattr(client, name, None)) else None
        for name in ("chat_postMessage", "chat_update", "files_upload_v2")
    })
    guarded_say = gate.guard(say, withdraw=withdraw_sent)
    from nullion.request_progress import RequestProgressDelivery
    async def send_progress(text):
        return await delivery_client.chat_postMessage(channel=working_channel, **_slack_status_line(text),
            unfurl_links=False, unfurl_media=False, **topic)
    async def edit_progress(sent, text):
        # The notice also tells that this request was stopped, which its own delivery no longer may.
        return await _update_slack_message(client, channel=working_channel,
            ts=_slack_response_field(sent, 'ts'), **_slack_status_line(text))
    async def remove_progress(sent):
        delete = getattr(client, 'chat_delete', None)
        if callable(delete):
            await delete(channel=working_channel, ts=_slack_response_field(sent, 'ts'))
    progress_delivery = RequestProgressDelivery(loop=asyncio.get_running_loop(),
        send=send_progress, edit=edit_progress, remove=remove_progress, publication_gate=gate,
        on_published=lambda fact: _mark_timing('progress_'+fact['operation']+'_'+fact['phase_id']))
    # A stopped request removes its preview, which its own delivery no longer may.
    preview = _slack_answer_preview(loop=asyncio.get_running_loop(), channel=working_channel, topic=topic, publication_gate=gate,
        client=SimpleNamespace(chat_postMessage=delivery_client.chat_postMessage, chat_update=delivery_client.chat_update,
                               chat_delete=getattr(client, "chat_delete", None)),
        service=service, chat_id=ingress.operator_chat_id)
    _mark_timing("turn_registered")
    reports = ScheduledReportPublication("slack", ingress.delivery_target_id)
    result = None
    try:
        await turn_registration.wait_for_dependencies()
        _mark_timing("wait_dependencies")
        turn_result = await asyncio.to_thread(
            reports.run, handle_messaging_ingress_result,
            service,
            ingress,
            turn_dispatch_decision=turn_registration.decision,
            cancellation_checker=turn_registration.is_cancelled,
            text_delta_callback=preview.emit,
            activity_callback=preview.activity_callback(progress_delivery.emit),
        )
        await progress_delivery.freeze()
        _mark_timing("handler_completed")
        if await turn_registration.is_superseded():
            table_state = getattr(turn_result, "table_delivery_state", None)
            if table_state is not None and table_state.extension is not None:
                from nullion.table_delivery import settle_table_delivery

                await asyncio.to_thread(settle_table_delivery, getattr(service, "runtime", None), table_state, None)
            if working_ts:
                await _update_slack_message(client, channel=working_channel, ts=working_ts, text="Updated by your follow-up.")
            turn_outcome = "superseded"
            _log_turn_timing(turn_outcome)
            return
        principal_id = principal_id_for_messaging_identity("slack", user_id, settings)
        artifact_paths = getattr(turn_result, "artifact_paths", ())
        native_markdown = getattr(turn_result, "native_table_markdown", None) if not artifact_paths else None
        table_state = getattr(turn_result, "table_delivery_state", None)
        table_reply = bool(native_markdown) or table_state is not None
        hard_limit_card = getattr(turn_result, "hard_limit_control", None)
        reply_already_sent = not (table_reply or hard_limit_card) and bool(getattr(turn_result, "reply_already_sent", False))
        delivered_ts = None
        native_sent = False

        async def _send_control(text: str) -> str | None:
            response = await guarded_say(_format_slack_reply(text), **topic)
            if not _slack_response_ok(response):
                return None
            control_id = _slack_response_field(response, "ts")
            if not control_id:
                raise UnconfirmedDelivery()
            return control_id

        async def _send_text(reply_source: str) -> bool:
            nonlocal delivered_ts, native_sent
            if native_markdown and callable(delivery_client.chat_postMessage):
                blocks = [{"type": "markdown", "text": native_markdown}]
                # Slack can build its accessibility text from the blocks when
                # the plain transport fallback is a separate choice prompt.
                accessible_text = _format_slack_reply(reply_source) if table_state is None else None
                if working_ts:
                    if await _update_slack_message(delivery_client, channel=working_channel, ts=working_ts,
                            text=accessible_text, blocks=blocks):
                        delivered_ts = working_ts
                        native_sent = True
                        return True
                else:
                    try:
                        response = await delivery_client.chat_postMessage(channel=working_channel, text=accessible_text,
                            blocks=blocks, unfurl_links=False, unfurl_media=False, **topic)
                    except Exception as exc:
                        if _slack_response_field(getattr(exc, "response", None), "error") not in _SLACK_MARKDOWN_REJECTIONS:
                            raise
                    else:
                        if _slack_response_ok(response):
                            delivered_ts = _slack_response_field(response, "ts")
                            if delivered_ts is None:
                                raise UnconfirmedDelivery()
                            native_sent = True
                            return True
                        if _slack_response_field(response, "error") not in _SLACK_MARKDOWN_REJECTIONS:
                            return False
                if table_state is not None:
                    from nullion.table_delivery import replace_answer_with_offer

                    replace_answer_with_offer(service.runtime.store, table_state, reply_source)

            text_accepted = True

            async def publish(text):
                nonlocal delivered_ts, text_accepted
                response = await guarded_say(text, **topic)
                text_accepted = _slack_response_ok(response)
                if text_accepted and delivered_ts is None:
                    delivered_ts = _slack_response_field(response, "ts")
                return response

            chunks = _slack_reply_chunks(reply_source)
            first_formatted = chunks[0][0] if chunks else ""
            if working_ts and first_formatted:
                updated = await _update_slack_message(
                    delivery_client,
                    channel=working_channel,
                    ts=working_ts,
                    text=first_formatted,
                )
                if updated:
                    delivered_ts = working_ts
                    chunks = chunks[1:]
                elif table_reply:
                    return False
            for formatted_chunk, plain_chunk in chunks:
                try:
                    await _send_slack_callable_with_plain_fallback(
                        publish, formatted_text=formatted_chunk, plain_text=plain_chunk
                    )
                except Exception as exc:
                    if table_state is None or delivered_ts is None:
                        raise
                    if isinstance(exc, UnconfirmedDelivery):
                        exc.message_ids = (delivered_ts, *exc.message_ids)
                        raise
                    status = "unknown" if send_error_replay_safety(exc) == "unknown" else "partial"
                    raise UnconfirmedDelivery(status=status, message_ids=(delivered_ts,)) from exc
                if not text_accepted:
                    if table_state is not None and delivered_ts is not None:
                        raise UnconfirmedDelivery(status="partial", message_ids=(delivered_ts,))
                    return False
            return True

        result = await execute_platform_reply_delivery(
            turn_result.reply_without_hard_limit_control if hard_limit_card else turn_result.reply,
            channel="slack",
            **reports.upload_options,
            tool_results=getattr(turn_result, "tool_results", ()),
            target_id=working_channel,
            principal_id=principal_id,
            delivery_contract=reports.delivery_contract(turn_result.delivery_contract),
            artifact_paths=artifact_paths,
            request_id=ingress.request_id,
            message_id=ingress.message_id,
            delivered_message_id=(lambda: delivered_ts) if table_reply or getattr(turn_result, 'access_review', None) else None,
            delivered_reply_text=(lambda: native_markdown if native_sent else None) if native_markdown else None,
            hard_limit_control=hard_limit_card,
            delivery_topic_id=ingress.delivery_topic_id,
            send_control=_send_control if hard_limit_card else None,
            reply_already_sent=reply_already_sent,
            publication_gate=turn_registration.publication_gate,
            send_text=_send_text,
            finalize_stream=None if table_reply or hard_limit_card or getattr(turn_result, 'access_review', None) else preview.finish,
            separate_caption=_separate_slack_caption,
            send_attachments=lambda initial_comment, paths: _upload_slack_reply_files(
                delivery_client,
                channel=working_channel,
                paths=paths,
                initial_comment=_format_slack_reply(initial_comment or "") or None,
                thread_ts=topic_id,
            ),
        )
        publish_approval_review(service, ingress, turn_result, result.publication_receipt)
        if table_state is not None and not native_sent:
            from nullion.table_delivery import settle_table_delivery

            await asyncio.to_thread(settle_table_delivery, getattr(service, "runtime", None), table_state, result.receipt)
        if native_markdown:
            await asyncio.to_thread(save_messaging_chat_history, ingress, result.receipt.delivered_text)
        if result.attachments_sent:
            if working_ts:
                await _update_slack_message(
                    client,
                    channel=working_channel,
                    ts=working_ts,
                    text="Attached the requested file.",
                )
        _mark_timing("delivery_complete")
        _log_turn_timing(turn_outcome)
    finally:
        await preview.discard()
        await progress_delivery.finish()
        await turn_registration.finish()
        await reports.finish(result.publication_receipt if result is not None else None)


def _slack_sent_at(ts: object) -> datetime | None:
    """When the person sent it. Slack names a message by that time."""
    try:
        return datetime.fromtimestamp(float(ts), UTC)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _slack_chat_is_private(channel_id: object, channel_type: object = None) -> bool:
    # Slack ids for one-to-one conversations start with D; group ones are C or G.
    return str(channel_id or "").startswith("D") and channel_type in (None, "", "im")


async def handle_slack_command(service, settings: NullionSettings, *, command: dict, respond) -> None:
    user_id = str(command.get("user_id") or "").strip()
    if not user_id:
        return

    ingress = MessagingIngress(
        channel="slack",
        user_id=user_id,
        text=_nullion_slack_command_text(command),
        request_id=_optional_event_text(command.get("trigger_id")),
        message_id=_optional_event_text(command.get("trigger_id")),
        delivery_target_id=_optional_event_text(command.get("channel_id")),
        is_private=_slack_chat_is_private(command.get("channel_id")),
    )
    if not require_authorized_ingress(ingress, settings):
        await respond("Unauthorized messaging identity.")
        return

    if not ingress.is_private:
        # Slack shows a command and its answer only to the person who typed it. Anything that
        # joins the channel's conversation must be visible to everyone there.
        head = normalize_operator_command_head(ingress.text.split()[0])
        if head in {"/chat", "/planner"}:
            await respond(SLACK_COMMAND_CHAT_REPLY)
            return
        if head in {"/approve", "/deny"}:
            respond = partial(respond, response_type="in_channel")

    reports = ScheduledReportPublication("slack", ingress.delivery_target_id)
    accepted = False
    receipts = []
    try:
        turn_result = await asyncio.to_thread(reports.run, handle_messaging_ingress_result, service, ingress)
        if reports.files:
            # The command response URL cannot carry the approved files.
            accepted = await send_slack_platform_delivery(
                bot_token=settings.slack.bot_token, channel=ingress.delivery_target_id,
                principal_id=ingress.operator_chat_id, text=turn_result.reply or "",
                receipt_callback=receipts.append, **reports.upload_options,
            )
            if not accepted:
                await respond("The email was sent. I couldn't confirm the report reached Slack.")
            return
        chunks = _slack_reply_chunks(turn_result.reply or "")
        if not chunks:
            await respond("Done.")
            return
        for formatted_chunk, plain_chunk in chunks:
            response = await _send_slack_callable_with_plain_fallback(
                respond, formatted_text=formatted_chunk, plain_text=plain_chunk,
            )
            if not _slack_response_ok(response) or getattr(response, "status_code", 200) >= 400:
                return
        accepted = True
        publish_approval_review(service, ingress, turn_result, accepted=accepted)
    finally:
        await reports.finish(receipts[-1] if receipts else None, accepted=accepted)


async def send_slack_update_notice(client, target: str, text: str) -> bool:
    response = await client.chat_postMessage(channel=target, text=_format_slack_reply(text))
    return bool(response.get('ok'))


async def send_owner_message(settings: NullionSettings, text: str, tips: str = "") -> bool:
    """One message to the owner's private chat, from a program that doesn't run the Slack app itself."""
    from slack_sdk.web.async_client import AsyncWebClient

    if not settings.slack.operator_user_id:
        return False
    client = AsyncWebClient(token=settings.slack.bot_token, retry_handlers=[])
    return await send_slack_update_notice(client, settings.slack.operator_user_id, "\n\n".join(filter(None, (text, tips))))


async def run_slack_app(
    *,
    checkpoint_path: str | Path = _DEFAULT_CHECKPOINT_PATH,
    env_path: str | Path | None = _DEFAULT_ENV_PATH,
    service_builder=build_messaging_runtime_service_from_settings,
) -> None:
    try:
        from slack_bolt.adapter.socket_mode.async_handler import AsyncSocketModeHandler
        from slack_bolt.async_app import AsyncApp
    except ImportError as exc:
        raise MessagingAdapterDependencyError("Install Slack support with `pip install slack-bolt`.") from exc

    settings = load_settings(env_path=env_path)
    bot_token, app_token = _require_slack_settings(settings)
    service = service_builder(checkpoint_path=checkpoint_path, env_path=env_path)
    try:
        from nullion.startup_warmup import schedule_chat_startup_warmup

        schedule_chat_startup_warmup(
            service.runtime,
            registry=getattr(service, "tool_registry", None),
            settings=settings,
            surface="slack",
            principal_ids=("telegram_chat",),
        )
    except Exception:
        logger.debug("Could not schedule Slack chat startup warmup", exc_info=True)

    app = AsyncApp(token=bot_token, signing_secret=settings.slack.signing_secret)
    _task_card_store = PlatformTaskCardStore(platform_activity_capabilities("slack"))
    _status_messages: dict[tuple[str, str], str] = {}
    _status_locks: dict[tuple[str, str], asyncio.Lock] = {}

    async def _slack_deliver_fn(conversation_id: str, text: str, **kwargs) -> bool:
        prefix, channel = messaging_target(conversation_id)
        if prefix != "slack" or not channel:
            return False
        if kwargs.get("is_status"):
            return await _deliver_slack_task_status(
                client=app.client,
                channel=channel,
                group_id=str(kwargs.get("group_id") or ""),
                text=text,
                status_kind=str(kwargs.get("status_kind") or "task_summary"),
                activity_id=str(kwargs.get("activity_id") or ""),
                activity_label=str(kwargs.get("activity_label") or ""),
                task_card_store=_task_card_store,
                status_messages=_status_messages,
                status_locks=_status_locks,
                planner_feed_enabled=task_planner_feed_enabled(),
                include_activity=activity_trace_enabled_for_chat(service.runtime, chat_id=conversation_id),
                terminal=bool(kwargs.get("terminal")),
                planner_card=kwargs.get("planner_card"),
            )
        outbound_text = f"MEDIA:{text}" if kwargs.get("is_artifact") else text
        sent = await send_slack_platform_delivery(bot_token=bot_token, channel=channel, text=outbound_text)
        if kwargs.get("is_final"):
            _task_card_store.clear(target_id=channel, group_id=str(kwargs.get("group_id") or ""))
        return sent

    if getattr(service, "agent_orchestrator", None) is not None and hasattr(service.agent_orchestrator, "set_deliver_fn"):
        service.agent_orchestrator.set_deliver_fn(_slack_deliver_fn)
        if hasattr(service.agent_orchestrator, "set_checkpoint_fn"):
            service.agent_orchestrator.set_checkpoint_fn(service.runtime.checkpoint)

    @app.event("message")
    async def _on_message(event, say, client):  # type: ignore[no-untyped-def]
        await handle_slack_message(service, settings, event=event, say=say, client=client)

    @app.command("/nullion")
    async def _on_nullion_command(ack, command, respond):  # type: ignore[no-untyped-def]
        await ack()
        await handle_slack_command(service, settings, command=command, respond=respond)

    async def _send_slack_reminder(chat_id: str, text: str) -> bool:
        prefix, channel = messaging_target(chat_id)
        if prefix != "slack" or not channel:
            return False
        return await send_slack_platform_delivery(bot_token=bot_token, channel=channel, text=text)

    logger.info("Starting Nullion Slack adapter")
    from nullion.reminder_delivery import run_reminder_delivery_loop

    reminder_task = asyncio.create_task(
        run_reminder_delivery_loop(service.runtime, send=_send_slack_reminder, settings=settings)
    )
    from nullion.update_notifications import run_update_notification_loop
    from slack_sdk.web.async_client import AsyncWebClient
    # A connection reset can follow acceptance. The shared claim policy, rather
    # than the SDK's automatic transport replay, owns retries for this notice.
    update_client = AsyncWebClient(token=bot_token, retry_handlers=[])

    async def _send_update(target, text):
        return await send_slack_update_notice(update_client, target, text)

    update_task = asyncio.create_task(run_update_notification_loop(service.runtime,
        channel='slack', target=lambda: settings.slack.operator_user_id, send=_send_update))
    recovery_task = (asyncio.create_task(service.agent_orchestrator.run_delivery_recovery(service.runtime, surface="slack"))
                     if hasattr(service.agent_orchestrator, "run_delivery_recovery") else None)
    try:
        await AsyncSocketModeHandler(app, app_token).start_async()
    finally:
        from nullion.runtime_checkpoints import drain_runtime_writes
        await drain_runtime_writes(service.runtime, update_task, reminder_task, recovery_task)


def main(
    *,
    checkpoint_path: str | Path = _DEFAULT_CHECKPOINT_PATH,
    env_path: str | Path | None = _DEFAULT_ENV_PATH,
) -> None:
    start_when_keys_open(lambda: asyncio.run(run_slack_app(checkpoint_path=checkpoint_path, env_path=env_path)),
                         checkpoint_path=checkpoint_path, env_path=env_path)


def cli() -> None:
    def _run() -> None:
        parser = argparse.ArgumentParser(description="Run the Nullion Slack adapter")
        parser.add_argument("--checkpoint", default=str(_DEFAULT_CHECKPOINT_PATH), help="Runtime checkpoint path")
        parser.add_argument("--env-file", default=str(_DEFAULT_ENV_PATH), help="Environment file path")
        args = parser.parse_args()
        return run_single_instance_entrypoint(
            "slack",
            lambda: main(checkpoint_path=args.checkpoint, env_path=args.env_file),
            wait_seconds=1.0,
            description="nullion-slack",
        )

    return run_user_facing_entrypoint(_run)


if __name__ == "__main__":
    cli()
