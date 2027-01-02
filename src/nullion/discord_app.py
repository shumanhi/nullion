"""Discord bot adapter for Nullion."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
import logging
import os
from pathlib import Path
import sys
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
    handle_messaging_ingress_result,
    principal_id_for_messaging_identity,
    require_authorized_ingress,
    retry_messaging_delivery_operation,
    sanitize_external_inline_markup,
    save_messaging_attachment,
    send_with_plain_text_fallback,
    split_reply_for_platform,
)
from nullion.messaging_runtime import build_messaging_runtime_service_from_settings
from nullion.operator_commands import is_stop_command_text
from nullion.platform_activity import (
    PlatformTaskCardStore,
    deliver_platform_status_parts,
    deliver_platform_task_status_update,
    platform_activity_capabilities,
    split_platform_status_text,
)
from nullion.chat_operator import activity_trace_enabled_for_chat
from nullion.session_stop import stop_session_async, stop_session_reply
from nullion.answer_preview import AnswerPreview
from nullion.turn_dispatch_graph import GLOBAL_TURN_DISPATCH_TRACKER
from nullion.turn_relationship_evidence import has_structured_turn_relationship_evidence
from nullion.users import load_user_registry, messaging_target, resolve_messaging_user
from nullion.version import __version__
from nullion.voice_messages import show_voice_message_text, voice_message_text


from nullion.delivery_acknowledgement import UnconfirmedDelivery, deliver_attachment_batch, deliver_text_parts

logger = logging.getLogger(__name__)


_DEFAULT_ENV_PATH = Path.home() / ".nullion" / ".env"
_DEFAULT_CHECKPOINT_PATH = Path.home() / ".nullion" / "runtime.db"
_NULLION_DISCORD_TURN_SLOW_LOG_MS = "NULLION_DISCORD_TURN_SLOW_LOG_MS"


def _optional_message_text(value: object) -> str | None:
    text = str(value or "").strip()
    return text or None


def _discord_reply_context(message, *, channel_id: str | None, bot_user_id: object) -> dict[str, object] | None:
    reference = getattr(message, "reference", None)
    reference_id = _optional_message_text(getattr(reference, "message_id", None))
    if not reference_id:
        return None
    context: dict[str, object] = {"platform": "discord", "reply_to_message_id": reference_id}
    reference_channel = _optional_message_text(getattr(reference, "channel_id", None))
    reference_type = getattr(reference, "type", None)
    if (not channel_id or reference_channel != channel_id
            or getattr(reference_type, "value", reference_type) not in (None, 0)):
        # Keep the explicit anchor so the chooser cannot fall back to an
        # unrelated pending offer in the current channel.
        return context
    replied = getattr(reference, "resolved", None) or getattr(reference, "cached_message", None)
    if _optional_message_text(getattr(replied, "id", None)) != reference_id:
        return context
    replied_channel = _optional_message_text(getattr(getattr(replied, "channel", None), "id", None))
    if replied_channel is not None and replied_channel != channel_id:
        return context
    replied_text = _optional_message_text(getattr(replied, "content", None))
    if replied_text:
        context["reply_to_text"] = replied_text
    author = getattr(replied, "author", None)
    own_bot_id = _optional_message_text(bot_user_id)
    if (own_bot_id and getattr(author, "bot", False) is True
            and _optional_message_text(getattr(author, "id", None)) == own_bot_id):
        context.update(reply_to_from_bot=True, reply_to_own_bot=True, reply_to_channel_id=channel_id)
    return context


def _require_discord_settings(settings: NullionSettings) -> str:
    if not settings.discord.enabled:
        raise MessagingAdapterConfigurationError("Set NULLION_DISCORD_ENABLED=true to run the Discord adapter.")
    if not settings.discord.bot_token:
        raise MessagingAdapterConfigurationError("NULLION_DISCORD_BOT_TOKEN is required.")
    if settings.discord.operator_user_id:
        identity = settings.discord.operator_user_id
        if not discord_user_id_valid(identity):
            raise MessagingAdapterConfigurationError("Discord operator user ID must be the numeric user ID copied from Discord, not a username or channel ID.")
    if not discord_authorized_user_configured(settings):
        raise MessagingAdapterConfigurationError(
            "Discord has no authorized user. Set your Discord user ID in Settings > Messaging "
            "(NULLION_DISCORD_OPERATOR_USER_ID), or enable multi-user mode and register a Discord member."
        )
    return settings.discord.bot_token


def discord_user_id_valid(identity: str) -> bool:
    return (isinstance(identity, str) and 1 <= len(identity) <= 20
            and identity.isascii() and identity.isdecimal()
            and not identity.startswith("0") and int(identity) < 2**64)


def discord_authorized_user_configured(settings: NullionSettings) -> bool:
    if settings.discord.operator_user_id:
        identity = settings.discord.operator_user_id
        return discord_user_id_valid(identity)
    registry = load_user_registry(settings=settings)
    return registry.multi_user_enabled and any(
        user.active and user.role == "member" and user.messaging_channel == "discord" and user.messaging_user_id
        for user in registry.users
    )


@asynccontextmanager
async def _discord_typing(channel):
    typing = getattr(channel, "typing", None)
    if typing is not None:
        context = typing()
        try:
            await context.__aenter__()
        except Exception:
            logger.debug("Discord typing indicator failed", exc_info=True)
            yield
            return
        try:
            yield
        finally:
            try:
                await context.__aexit__(None, None, None)
            except Exception:
                logger.debug("Discord typing indicator cleanup failed", exc_info=True)
        return

    trigger_typing = getattr(channel, "trigger_typing", None)
    if trigger_typing is not None:
        try:
            result = trigger_typing()
            if asyncio.iscoroutine(result):
                await result
        except Exception:
            logger.debug("Discord typing indicator failed", exc_info=True)
    yield


def _discord_file_for_path(path: Path):
    try:
        import discord

        return discord.File(str(path), filename=path.name)
    except Exception:
        return path.open("rb")


async def _send_discord_text_with_plain_fallback(channel, text: str) -> None:
    text = sanitize_external_inline_markup(text or "")
    await send_with_plain_text_fallback(
        platform="Discord",
        formatted_text=text,
        plain_text=text,
        send_formatted=channel.send,
    )


async def _edit_discord_message(message, text: str) -> bool:
    edit = getattr(message, "edit", None)
    if edit is None:
        return False
    try:
        await edit(content=sanitize_external_inline_markup(text or ""))
        return True
    except Exception:
        logger.debug("Discord task card edit failed", exc_info=True)
        return False


def _discord_status_line(text: str) -> str:
    """What a running request does, in Discord's small gray style, which holds for one line."""
    return "\n".join(f"-# {line}" if line.strip() else line for line in without_role_icon(text).splitlines())


_DISCORD_TEXT_LIMIT = 1900


def _discord_answer_preview(*, loop, send, publication_gate, **chat) -> AnswerPreview:
    async def edit(message, text):
        await publication_gate.guard(message.edit)(content=sanitize_external_inline_markup(text))

    async def remove(message):
        await message.delete()

    return AnswerPreview(loop=loop, send=lambda text: send(sanitize_external_inline_markup(text)), edit=edit, remove=remove,
                         publication_gate=publication_gate,
                         fits=lambda text: len(sanitize_external_inline_markup(text)) <= _DISCORD_TEXT_LIMIT, **chat)


async def _deliver_discord_task_status(
    *,
    channel_id: str,
    channel,
    group_id: str,
    text: str,
    status_kind: str,
    activity_id: str,
    activity_label: str,
    task_card_store: PlatformTaskCardStore,
    status_messages: dict[tuple[str, str], object],
    status_locks: dict[tuple[str, str], asyncio.Lock],
    planner_feed_enabled: bool,
    include_activity: bool,
    terminal: bool = False,
    planner_card=None,
) -> bool:
    if channel is None:
        return False

    async def _publish(rendered_text: str) -> bool:
        async def send_part(part):
            return await channel.send(part)
        async def edit_part(handle, part):
            await handle.edit(content=part)
            return True
        async def delete_part(handle):
            try:
                await handle.delete()
                return True
            except Exception as exc:
                if getattr(exc, 'status', None) == 404:
                    return True
                raise
        return await deliver_platform_status_parts(messages=status_messages, key=(channel_id, group_id),
            parts=split_platform_status_text(sanitize_external_inline_markup(rendered_text), limit=1900),
            send_part=send_part, edit_part=edit_part, delete_part=delete_part)

    async def _send_new(_target_id: str, rendered_text: str) -> object | None:
        return status_messages.get((channel_id, group_id)) if await _publish(rendered_text) else None

    async def _edit_existing(existing: object, _target_id: str, rendered_text: str) -> bool:
        return await _publish(rendered_text)

    return await deliver_platform_task_status_update(
        target_id=channel_id,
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


async def _send_discord_chunks_with_plain_fallback(channel, text: str | None, *, limit: int = 1900) -> None:
    for chunk in split_reply_for_platform(sanitize_external_inline_markup(text or ""), limit=limit):
        await _send_discord_text_with_plain_fallback(channel, chunk)


async def _send_discord_reply_files(channel, *, text: str | None, paths: tuple[Path, ...]) -> bool:
    if not paths:
        return False
    async def send_one(index, path):
        return await _send_discord_reply_file(channel, path=path, content=text if index == 0 else None)
    try:
        await deliver_attachment_batch(paths, send_one)
        return True
    except UnconfirmedDelivery as exc:
        exc.confirmed_text = bool(exc.confirmed and text)
        raise
    except Exception:
        logger.warning("Discord file send failed", exc_info=True)
        return False


async def _send_discord_reply_file(channel, *, path: Path, content: str | None) -> None:
    async def operation():
        file_obj = _discord_file_for_path(path)
        try:
            kwargs = {"file": file_obj}
            if content:
                kwargs["content"] = content
            return await channel.send(**kwargs)
        finally:
            close = getattr(file_obj, "close", None)
            if close is not None:
                try:
                    close()
                except Exception:
                    pass

    return await retry_messaging_delivery_operation(operation, replay_safe=False)


async def send_discord_platform_delivery(
    *,
    bot_token: str,
    channel_id: str,
    text: str,
    principal_id: str | None = None,
    message_only: bool = False,
    exact_artifact_paths: tuple[str, ...] | None = None,
    verified_artifact_digests: dict[str, str] | None = None,
) -> bool:
    """Send a platform delivery to Discord over REST, uploading MEDIA artifacts."""
    if not bot_token or not channel_id:
        return False
    result = None
    try:
        import httpx

        url = f"https://discord.com/api/v10/channels/{channel_id}/messages"
        # Discord may block REST clients that do not identify themselves this way.
        headers = {"Authorization": f"Bot {bot_token}",
                   "User-Agent": f"DiscordBot (https://www.nullion.ai, {__version__})"}
        async with httpx.AsyncClient(timeout=60.0) as client:
            async def _send_text(reply_text: str) -> bool:
                async def post(text):
                    response = await client.post(url, headers=headers, json={"content": text})
                    response.raise_for_status()
                    return response

                async def send_one(chunk):
                    response = await send_with_plain_text_fallback(
                        platform="Discord", formatted_text=chunk, plain_text=chunk, send_formatted=post)
                    try:
                        return response.json().get("id")
                    except (AttributeError, ValueError):
                        # The HTTP request already succeeded. An absent ID
                        # cannot justify repeating the accepted message.
                        return None

                return await deliver_text_parts(
                    split_reply_for_platform(sanitize_external_inline_markup(reply_text), limit=1900), send_one)

            async def _send_attachments(initial_text: str | None, paths: tuple[Path, ...]) -> bool:
                async def send_one(index, attachment_path):
                    content = initial_text if index == 0 else None

                    async def operation(attachment_path=attachment_path, content=content):
                        with attachment_path.open("rb") as file_obj:
                            response = await client.post(
                                url,
                                headers=headers,
                                data={"content": content or ""},
                                files={"file": (attachment_path.name, file_obj)},
                            )
                        response.raise_for_status()

                    return await retry_messaging_delivery_operation(operation, replay_safe=False)
                try:
                    await deliver_attachment_batch(paths, send_one)
                except UnconfirmedDelivery as exc:
                    exc.confirmed_text = bool(exc.confirmed and initial_text)
                    raise
                return True

            result = await execute_platform_reply_delivery(
                text,
                channel="discord",
                target_id=channel_id,
                principal_id=principal_id,
                delivery_contract=DeliveryContract.message_only() if message_only else None,
                exact_artifact_paths=exact_artifact_paths,
                verified_artifact_digests=verified_artifact_digests,
                send_text=_send_text,
                attachment_caption_limit=1900,
                send_attachments=_send_attachments,
            )
    except Exception as exc:
        if result is None:
            if isinstance(exc, (UnconfirmedDelivery, VerifiedUploadChanged)):
                raise
            logger.warning("Discord platform delivery failed", exc_info=True)
            return False
        logger.debug("Discord client cleanup failed after the delivery result was recorded", exc_info=True)
    return result.require_delivery_acknowledgement()


async def _download_discord_attachments(
    message,
    *,
    settings: NullionSettings | None = None,
) -> tuple[dict[str, str], ...]:
    raw_attachments = list(getattr(message, "attachments", []) or [])
    if not raw_attachments:
        return ()
    try:
        import httpx
    except Exception:
        return ()
    attachments: list[dict[str, str]] = []
    author = getattr(message, "author", None)
    user = resolve_messaging_user("discord", getattr(author, "id", None), settings)
    principal_id = f"user:{user.user_id}" if user.role == "member" else "telegram_chat"
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as client:
        for attachment in raw_attachments:
            media_type = str(getattr(attachment, "content_type", "") or "").strip() or None
            filename = str(getattr(attachment, "filename", "") or "discord-upload")
            if not is_supported_chat_file(filename=filename, media_type=media_type):
                continue
            url = str(getattr(attachment, "url", "") or "").strip()
            if not url:
                continue
            try:
                response = await client.get(url)
                response.raise_for_status()
            except Exception:
                logger.warning("Could not download Discord attachment", exc_info=True)
                continue
            saved = await asyncio.to_thread(save_messaging_attachment,
                filename=filename,
                data=response.content,
                media_type=media_type or response.headers.get("content-type"),
                principal_id=principal_id,
            )
            if saved is not None:
                is_voice = getattr(attachment, "is_voice_message", None)
                if callable(is_voice) and is_voice() is True:
                    saved["source_kind"] = "voice"
                attachments.append(saved)
    return tuple(attachments)


async def handle_discord_message(service, settings: NullionSettings, message, *, bot_user_id=None) -> None:
    started_at = time.perf_counter()
    timing_marks: list[str] = []
    _mark_timing = timing_recorder(timing_marks, started_at)


    def _log_turn_timing(outcome: str) -> None:
        total_ms = (time.perf_counter() - started_at) * 1000
        if total_ms < threshold_ms(_NULLION_DISCORD_TURN_SLOW_LOG_MS, default=1000.0):
            return
        channel_id = str(getattr(getattr(message, "channel", None), "id", "") or "")
        request_id = str(getattr(message, "id", "") or "")
        message_id = request_id
        logger.warning(
            "discord turn slow timing channel=%s request_id=%s message_id=%s outcome=%s total_ms=%.1f phases=%s",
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
                    surface="discord",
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
            logger.debug("Could not record Discord turn timing event", exc_info=True)

    turn_outcome = "completed"
    _mark_timing("received")
    if getattr(getattr(message, "author", None), "bot", False):
        turn_outcome = "ignored"
        _log_turn_timing(turn_outcome)
        return
    text = str(getattr(message, "content", "") or "").strip()
    user_id = str(getattr(getattr(message, "author", None), "id", "") or "").strip()
    if not user_id:
        turn_outcome = "ignored"
        _log_turn_timing(turn_outcome)
        return
    # Authorize before retrieving or saving external attachments.
    if not require_authorized_ingress(MessagingIngress(channel="discord", user_id=user_id, text=text), settings):
        await message.channel.send("This Discord user is not authorized. Ask the Nullion operator to add your Discord user ID in Settings > Users.")
        turn_outcome = "unauthorized"
        _log_turn_timing(turn_outcome)
        return
    try:
        attachments = await _download_discord_attachments(message, settings=settings)
    except TypeError:
        attachments = await _download_discord_attachments(message)
    _mark_timing("attachments_downloaded")
    if not text and not attachments:
        turn_outcome = "empty"
        _log_turn_timing(turn_outcome)
        return

    voice_words = None if text else await asyncio.to_thread(
        voice_message_text, attachments,
        registry=getattr(getattr(service, "runtime", None), "active_tool_registry", None),
        principal_id=principal_id_for_messaging_identity("discord", user_id, settings),
    )
    if voice_words:
        text, attachments = voice_words, ()
        _mark_timing("voice_transcribed")
        show_voice_message_text(
            voice_words, lambda words: _send_discord_chunks_with_plain_fallback(message.channel, words))

    channel_id = _optional_message_text(getattr(getattr(message, "channel", None), "id", None))
    reply_context = _discord_reply_context(message, channel_id=channel_id, bot_user_id=bot_user_id)
    ingress = MessagingIngress(
        channel="discord",
        user_id=user_id,
        text=text or FILES_WITHOUT_WORDS,
        attachments=attachments,
        request_id=_optional_message_text(getattr(message, "id", None)),
        message_id=_optional_message_text(getattr(message, "id", None)),
        delivery_target_id=channel_id,
        reply_context=reply_context,
        is_private=_discord_chat_is_private(message),
    )
    if is_stop_command_text(ingress.text):
        stop_result = await stop_session_async(
            conversation_id=ingress.operator_chat_id,
            runtime=getattr(service, "runtime", None),
            agent_orchestrator=getattr(service, "agent_orchestrator", None),
            turn_tracker=GLOBAL_TURN_DISPATCH_TRACKER,
        )
        await message.channel.send(stop_session_reply(stop_result))
        turn_outcome = "stop_command"
        _log_turn_timing(turn_outcome)
        return

    turn_registration = await GLOBAL_TURN_DISPATCH_TRACKER.register(
        ingress.operator_chat_id,
        ingress.text,
        turn_id=ingress.message_id or ingress.request_id,
        runtime_store=getattr(getattr(service, "runtime", None), "store", None),
        model_client=getattr(service, "model_client", None),
        active_turn_followup_evidence=has_structured_turn_relationship_evidence(
            ingress.text,
            attachments=ingress.attachments,
        ),
        attachments=ingress.attachments,
        sent_without_words=not text and bool(ingress.attachments),
        sent_at=getattr(message, "created_at", None),
    )
    _mark_timing("turn_registered")
    async def withdraw_sent(sent):
        delete = getattr(sent, "delete", None)
        if callable(delete):
            await delete()
    delivery_channel = SimpleNamespace(send=turn_registration.publication_gate.guard(
        message.channel.send, withdraw=withdraw_sent))
    preview = _discord_answer_preview(loop=asyncio.get_running_loop(), send=delivery_channel.send,
        publication_gate=turn_registration.publication_gate, service=service, chat_id=ingress.operator_chat_id)

    from nullion.request_progress import RequestProgressDelivery
    async def send_progress(text):
        return await delivery_channel.send(sanitize_external_inline_markup(_discord_status_line(text)))
    async def edit_progress(sent, text):
        return await _edit_discord_message(sent, _discord_status_line(text))
    async def remove_progress(sent):
        await sent.delete()
    progress_delivery = RequestProgressDelivery(loop=asyncio.get_running_loop(),
        send=send_progress, edit=edit_progress, remove=remove_progress,
        publication_gate=turn_registration.publication_gate,
        on_published=lambda fact: _mark_timing('progress_'+fact['operation']+'_'+fact['phase_id']))

    reports = ScheduledReportPublication("discord", ingress.delivery_target_id)
    delivery = None
    try:
        await turn_registration.wait_for_dependencies()
        _mark_timing("wait_dependencies")
        async with _discord_typing(message.channel):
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
            reply = turn_result.reply
        _mark_timing("handler_completed")
        if await turn_registration.is_superseded():
            table_state = getattr(turn_result, "table_delivery_state", None)
            if table_state is not None and table_state.extension is not None:
                from nullion.table_delivery import settle_table_delivery

                await asyncio.to_thread(settle_table_delivery, getattr(service, "runtime", None), table_state, None)
            turn_outcome = "superseded"
            _log_turn_timing(turn_outcome)
            return
        principal_id = principal_id_for_messaging_identity("discord", user_id, settings)
        reply_already_sent = bool(getattr(turn_result, "reply_already_sent", False))
        table_state = getattr(turn_result, "table_delivery_state", None)
        hard_limit_card = getattr(turn_result, "hard_limit_control", None)
        final_channel = delivery_channel
        outbound_message_id = None
        outbound_ids = []
        delivery_options = {}
        track_receipt = table_state is not None or getattr(turn_result, "access_review", None) is not None
        if hard_limit_card or track_receipt and table_state is None:
            await preview.discard()
        elif table_state is not None:
            from nullion.table_delivery import answer_for_screen

            # The preview goes after the finished answer has arrived.
            reply, table_state = answer_for_screen(reply, table_state, await preview.stop())

        if track_receipt:
            async def send_with_receipt(*args, **kwargs):
                nonlocal outbound_message_id
                sent = await delivery_channel.send(*args, **kwargs)
                outbound_message_id = _optional_message_text(getattr(sent, "id", None)) or outbound_message_id
                if outbound_message_id is not None and outbound_message_id not in outbound_ids:
                    outbound_ids.append(outbound_message_id)
                return sent

            final_channel = SimpleNamespace(send=send_with_receipt)
            delivery_options["delivered_message_id"] = lambda: outbound_message_id

        async def _send_control(text: str) -> str:
            sent = await delivery_channel.send(sanitize_external_inline_markup(text))
            control_id = _optional_message_text(getattr(sent, "id", None))
            if not control_id:
                raise UnconfirmedDelivery()
            return control_id

        async def _send_text(reply_text: str) -> bool:
            try:
                await _send_discord_chunks_with_plain_fallback(final_channel, reply_text, limit=1900)
            except UnconfirmedDelivery:
                raise
            except Exception as error:
                if outbound_message_id is not None:
                    # A later rejected chunk cannot reopen a choice whose
                    # earlier message reached Discord.
                    raise UnconfirmedDelivery(status="partial", message_ids=(outbound_message_id,)) from error
                raise
            return True

        delivery = await execute_platform_reply_delivery(
            turn_result.reply_without_hard_limit_control if hard_limit_card else reply,
            channel="discord",
            **reports.upload_options,
            tool_results=getattr(turn_result, "tool_results", ()),
            target_id=ingress.delivery_target_id,
            principal_id=principal_id,
            delivery_contract=reports.delivery_contract(turn_result.delivery_contract),
            artifact_paths=getattr(turn_result, 'artifact_paths', ()),
            request_id=ingress.request_id,
            message_id=ingress.message_id,
            hard_limit_control=hard_limit_card,
            send_control=_send_control if hard_limit_card else None,
            attachment_caption_limit=1900,
            reply_already_sent=reply_already_sent and table_state is None and not hard_limit_card,
            publication_gate=turn_registration.publication_gate,
            send_text=_send_text,
            finalize_stream=preview.finish if not track_receipt and not hard_limit_card else None,
            send_attachments=lambda initial_text, paths: _send_discord_reply_files(
                final_channel,
                text=initial_text,
                paths=paths,
            ),
            **delivery_options,
        )
        publish_approval_review(service, ingress, turn_result, delivery.publication_receipt)
        if table_state is not None:
            from nullion.table_delivery import settle_table_delivery

            from dataclasses import replace

            await asyncio.to_thread(settle_table_delivery, service.runtime, table_state,
                replace(delivery.receipt, delivery_progress={"message_ids": outbound_ids})
                if len(outbound_ids) > 1 and delivery.receipt.status == "succeeded" else delivery.receipt)
        _mark_timing("delivery_complete")
        _log_turn_timing(turn_outcome)
    finally:
        await preview.discard()
        await progress_delivery.finish()
        await turn_registration.finish()
        await reports.finish(delivery.publication_receipt if delivery is not None else None)


def _discord_chat_is_private(message) -> bool:
    # The server is also None when Discord hasn't loaded it yet, so the channel itself must be a direct message.
    kind = getattr(getattr(message, "channel", None), "type", None)
    return getattr(message, "guild", False) is None and str(kind) == "private"


async def send_discord_update_notice(client, target: str, text: str) -> bool:
    kind, _, identity = target.partition(':')
    if kind == 'channel':
        recipient = client.get_channel(int(identity)) or await client.fetch_channel(int(identity))
    elif kind == 'user':
        recipient = client.get_user(int(identity)) or await client.fetch_user(int(identity))
    else:
        raise ValueError('Unknown Discord update recipient')
    await _send_discord_chunks_with_plain_fallback(recipient, text, limit=1900)
    return True


def discord_update_notice_target(settings):
    channel = str(os.environ.get('NULLION_DISCORD_OPERATOR_CHANNEL_ID') or '').strip()
    user = str(settings.discord.operator_user_id or '').strip()
    return 'channel:' + channel if channel else ('user:' + user if user else '')


async def send_owner_message(settings: NullionSettings, text: str, tips: str = "") -> bool:
    """One message to the owner, from a program that doesn't run the Discord app itself.

    The chosen channel can have other readers, so the tips go to the private chat only."""
    import discord

    target = discord_update_notice_target(settings)
    if not target:
        return False
    async with discord.Client(intents=discord.Intents.none()) as client:
        await client.login(settings.discord.bot_token)
        return await send_discord_update_notice(
            client, target, "\n\n".join(filter(None, (text, tips if target.startswith("user:") else ""))))


async def run_discord_app(
    *,
    checkpoint_path: str | Path = _DEFAULT_CHECKPOINT_PATH,
    env_path: str | Path | None = _DEFAULT_ENV_PATH,
    service_builder=build_messaging_runtime_service_from_settings,
) -> None:
    try:
        import discord
    except ImportError as exc:
        raise MessagingAdapterDependencyError("Install Discord support with `pip install discord.py`.") from exc

    settings = load_settings(env_path=env_path)
    bot_token = _require_discord_settings(settings)
    service = service_builder(checkpoint_path=checkpoint_path, env_path=env_path)
    try:
        from nullion.startup_warmup import schedule_chat_startup_warmup

        schedule_chat_startup_warmup(
            service.runtime,
            registry=getattr(service, "tool_registry", None),
            settings=settings,
            surface="discord",
            principal_ids=("telegram_chat",),
        )
    except Exception:
        logger.debug("Could not schedule Discord chat startup warmup", exc_info=True)

    intents = discord.Intents.default()
    intents.message_content = True

    class NullionDiscordClient(discord.Client):
        async def on_ready(self) -> None:
            logger.info("Nullion Discord adapter connected as %s", self.user)
            if not hasattr(self, '_nullion_update_task'):
                from nullion.update_notifications import run_update_notification_loop

                async def _send_update(target, text):
                    return await send_discord_update_notice(self, target, text)

                self._nullion_update_task = asyncio.create_task(run_update_notification_loop(
                    service.runtime, channel='discord', target=lambda: discord_update_notice_target(settings), send=_send_update))
            if not hasattr(self, "_nullion_delivery_recovery_task") and hasattr(service.agent_orchestrator, "run_delivery_recovery"):
                self._nullion_delivery_recovery_task = asyncio.create_task(
                    service.agent_orchestrator.run_delivery_recovery(service.runtime, surface="discord"))
            if not hasattr(self, "_nullion_reminder_task"):
                from nullion.reminder_delivery import run_reminder_delivery_loop

                async def _send_discord_reminder(chat_id: str, text: str) -> bool:
                    prefix, channel_id = messaging_target(chat_id)
                    if prefix != "discord" or not channel_id:
                        return False
                    channel = self.get_channel(int(channel_id)) if str(channel_id).isdigit() else None
                    if channel is None:
                        try:
                            channel = await self.fetch_channel(int(channel_id))
                        except Exception:
                            logger.warning("Could not resolve Discord reminder channel %s", channel_id, exc_info=True)
                            return False
                    await _send_discord_chunks_with_plain_fallback(channel, text, limit=1900)
                    return True

                self._nullion_reminder_task = asyncio.create_task(
                    run_reminder_delivery_loop(service.runtime, send=_send_discord_reminder, settings=settings)
                )

        async def on_message(self, message) -> None:  # type: ignore[no-untyped-def]
            try:
                bot_user_id = getattr(getattr(self, "user", None), "id", None)
                await handle_discord_message(service, settings, message, bot_user_id=bot_user_id)
            except Exception:
                logger.exception(
                    "Unhandled error in Discord on_message (channel=%s, author=%s)",
                    getattr(getattr(message, "channel", None), "id", "?"),
                    getattr(getattr(message, "author", None), "id", "?"),
                )

    client = NullionDiscordClient(intents=intents)
    _task_card_store = PlatformTaskCardStore(platform_activity_capabilities("discord"))
    _status_messages: dict[tuple[str, str], object] = {}
    _status_locks: dict[tuple[str, str], asyncio.Lock] = {}

    async def _resolve_discord_channel(channel_id: str):
        if not channel_id:
            return None
        channel = client.get_channel(int(channel_id)) if str(channel_id).isdigit() else None
        if channel is not None:
            return channel
        try:
            return await client.fetch_channel(int(channel_id))
        except Exception:
            logger.debug("Discord task card channel fetch failed", exc_info=True)
        try:
            # A private conversation is named after the person, not after its channel.
            return client.get_user(int(channel_id)) or await client.fetch_user(int(channel_id))
        except Exception:
            logger.debug("Discord task card user fetch failed", exc_info=True)
            return None

    async def _discord_deliver_fn(conversation_id: str, text: str, **kwargs) -> bool:
        prefix, channel_id = messaging_target(conversation_id)
        if prefix != "discord" or not channel_id:
            return False
        channel = await _resolve_discord_channel(channel_id)
        if channel is None:
            return False
        if kwargs.get("is_status"):
            return await _deliver_discord_task_status(
                channel_id=channel_id,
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
        if kwargs.get("is_artifact"):
            path = Path(str(text or "")).expanduser()
            if path.exists() and path.is_file():
                await _send_discord_reply_file(channel, path=path, content="Attached the requested file.")
            else:
                return False
        else:
            await _send_discord_chunks_with_plain_fallback(channel, text, limit=1900)
        if kwargs.get("is_final"):
            _task_card_store.clear(target_id=channel_id, group_id=str(kwargs.get("group_id") or ""))
        return True

    if getattr(service, "agent_orchestrator", None) is not None and hasattr(service.agent_orchestrator, "set_deliver_fn"):
        service.agent_orchestrator.set_deliver_fn(_discord_deliver_fn)
        if hasattr(service.agent_orchestrator, "set_checkpoint_fn"):
            service.agent_orchestrator.set_checkpoint_fn(service.runtime.checkpoint)

    logger.info("Starting Nullion Discord adapter")
    try:
        async with client:
            await client.start(bot_token)
    except discord.LoginFailure as exc:
        raise MessagingAdapterConfigurationError(
            "Discord rejected the bot token. Copy the bot token from the Discord Developer Portal > Bot; "
            "an application ID, public key, or client secret cannot be used as a bot token."
        ) from exc
    except discord.PrivilegedIntentsRequired as exc:
        raise MessagingAdapterConfigurationError(
            "Discord rejected the Message Content intent. Enable Message Content Intent in "
            "Discord Developer Portal > your application > Bot > Privileged Gateway Intents, then restart Discord."
        ) from exc
    finally:
        from nullion.runtime_checkpoints import drain_runtime_writes
        await drain_runtime_writes(
            service.runtime,
            getattr(client, "_nullion_update_task", None),
            getattr(client, "_nullion_delivery_recovery_task", None),
            getattr(client, "_nullion_reminder_task", None),
        )


def main(
    *,
    checkpoint_path: str | Path = _DEFAULT_CHECKPOINT_PATH,
    env_path: str | Path | None = _DEFAULT_ENV_PATH,
) -> None:
    start_when_keys_open(lambda: asyncio.run(run_discord_app(checkpoint_path=checkpoint_path, env_path=env_path)),
                         checkpoint_path=checkpoint_path, env_path=env_path)


def cli() -> None:
    def _run() -> None:
        parser = argparse.ArgumentParser(description="Run the Nullion Discord adapter")
        parser.add_argument("--checkpoint", default=str(_DEFAULT_CHECKPOINT_PATH), help="Runtime checkpoint path")
        parser.add_argument("--env-file", default=str(_DEFAULT_ENV_PATH), help="Environment file path")
        args = parser.parse_args()
        return run_single_instance_entrypoint(
            "discord",
            lambda: main(checkpoint_path=args.checkpoint, env_path=args.env_file),
            wait_seconds=1.0,
            description="nullion-discord",
        )

    try:
        return run_user_facing_entrypoint(_run)
    except MessagingAdapterConfigurationError as exc:
        print(f"Discord setup: {exc}", file=sys.stderr)
        raise SystemExit(2) from None


if __name__ == "__main__":
    cli()
