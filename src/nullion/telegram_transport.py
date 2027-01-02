"""Telegram transport configuration shared by app and probe senders."""

from __future__ import annotations

import html
import os
from typing import Any

from nullion.chat_text import without_role_icon
from nullion.runtime_home import integer_setting
from nullion.telegram_formatting import format_telegram_text, telegram_plain_text


_DEFAULT_CONNECT_TIMEOUT_SECONDS = 20.0
_DEFAULT_READ_TIMEOUT_SECONDS = 30.0
_DEFAULT_WRITE_TIMEOUT_SECONDS = 30.0
_DEFAULT_POOL_TIMEOUT_SECONDS = 10.0
_DEFAULT_MEDIA_READ_TIMEOUT_SECONDS = 120.0
_DEFAULT_MEDIA_WRITE_TIMEOUT_SECONDS = 120.0
_DEFAULT_GET_UPDATES_READ_TIMEOUT_SECONDS = 35.0
_DEFAULT_CONNECTION_POOL_SIZE = 256


def _env_text(name: str) -> str:
    return str(os.environ.get(name) or "").strip()


def _env_bool(name: str, *, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def _float_env(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return max(1.0, value)


def telegram_request_timeout_kwargs() -> dict[str, float | int]:
    """Return conservative Telegram API timeout settings for production delivery."""

    return {
        "connect_timeout": _float_env(
            "NULLION_TELEGRAM_CONNECT_TIMEOUT_SECONDS",
            _DEFAULT_CONNECT_TIMEOUT_SECONDS,
        ),
        "read_timeout": _float_env(
            "NULLION_TELEGRAM_READ_TIMEOUT_SECONDS",
            _DEFAULT_READ_TIMEOUT_SECONDS,
        ),
        "write_timeout": _float_env(
            "NULLION_TELEGRAM_WRITE_TIMEOUT_SECONDS",
            _DEFAULT_WRITE_TIMEOUT_SECONDS,
        ),
        "pool_timeout": _float_env(
            "NULLION_TELEGRAM_POOL_TIMEOUT_SECONDS",
            _DEFAULT_POOL_TIMEOUT_SECONDS,
        ),
        "media_write_timeout": _float_env(
            "NULLION_TELEGRAM_MEDIA_WRITE_TIMEOUT_SECONDS",
            _DEFAULT_MEDIA_WRITE_TIMEOUT_SECONDS,
        ),
        "connection_pool_size": integer_setting(
            "NULLION_TELEGRAM_CONNECTION_POOL_SIZE",
            _DEFAULT_CONNECTION_POOL_SIZE,
            minimum=1,
        ),
    }


def telegram_media_read_timeout_seconds() -> float:
    return _float_env(
        "NULLION_TELEGRAM_MEDIA_READ_TIMEOUT_SECONDS",
        _DEFAULT_MEDIA_READ_TIMEOUT_SECONDS,
    )


def telegram_document_timeout_kwargs() -> dict[str, float | int]:
    timeouts = telegram_request_timeout_kwargs()
    return {"connect_timeout": timeouts["connect_timeout"], "pool_timeout": timeouts["pool_timeout"],
        "read_timeout": telegram_media_read_timeout_seconds(),
        "write_timeout": timeouts["media_write_timeout"]}


def telegram_send_error_replay_safety(exc):
    """Normalize the Telegram SDK's typed rejection contract at its adapter."""
    from nullion.delivery_acknowledgement import send_error_replay_safety
    try:
        from telegram.error import RetryAfter, BadRequest, Forbidden, InvalidToken
    except ImportError:
        return send_error_replay_safety(exc)
    if isinstance(exc, RetryAfter):
        return 'retry'
    if isinstance(exc, (BadRequest, Forbidden, InvalidToken)):
        return 'rejected'
    return send_error_replay_safety(exc)


def telegram_bot_api_endpoint_kwargs() -> dict[str, str | bool]:
    """Return Bot API endpoint overrides for hosted or local Telegram transport."""

    local_root = (
        _env_text("NULLION_TELEGRAM_LOCAL_BOT_API_URL")
        or _env_text("NULLION_TELEGRAM_BOT_API_URL")
    ).rstrip("/")
    base_url = _env_text("NULLION_TELEGRAM_BOT_API_BASE_URL").rstrip("/")
    base_file_url = _env_text("NULLION_TELEGRAM_BOT_API_FILE_BASE_URL").rstrip("/")
    if local_root:
        base_url = base_url or f"{local_root}/bot"
        base_file_url = base_file_url or f"{local_root}/file/bot"

    kwargs: dict[str, str | bool] = {}
    if base_url:
        kwargs["base_url"] = base_url
    if base_file_url:
        kwargs["base_file_url"] = base_file_url
    if _env_bool("NULLION_TELEGRAM_BOT_API_LOCAL_MODE", default=bool(local_root)):
        kwargs["local_mode"] = True
    return kwargs


def telegram_uses_local_bot_api() -> bool:
    return bool(telegram_bot_api_endpoint_kwargs().get("local_mode"))


def build_telegram_httpx_request() -> object | None:
    try:
        from telegram.request import HTTPXRequest  # type: ignore[import]
    except Exception:
        return None
    return HTTPXRequest(**telegram_request_timeout_kwargs())


def build_telegram_bot(bot_cls: type[Any], token: str):
    request = build_telegram_httpx_request()
    endpoint_kwargs = telegram_bot_api_endpoint_kwargs()
    kwargs: dict[str, object] = dict(endpoint_kwargs)
    if request is not None:
        kwargs["request"] = request
    try:
        return bot_cls(token, **kwargs)
    except TypeError:
        kwargs.pop("local_mode", None)
        try:
            return bot_cls(token, **kwargs)
        except TypeError:
            return bot_cls(token)


async def close_telegram_card(token: str, chat_id: str, message_id: str, text: str) -> bool:
    """Replace a card that was answered elsewhere, so that its buttons can't mislead. Return whether it is settled.
    Without a text the message goes."""
    from telegram import Bot
    from telegram.error import BadRequest, Forbidden

    async with build_telegram_bot(Bot, token) as bot:
        if not text:
            try:
                await bot.delete_message(chat_id=chat_id, message_id=int(message_id))
            except (BadRequest, Forbidden):
                pass  # It is gone already, or too old.
            return True
        try:
            await bot.edit_message_text(text=text, chat_id=chat_id, message_id=int(message_id), reply_markup=None)
        except Forbidden:
            return True
        except BadRequest:
            # A card on a file has no text to replace. A deleted card needs nothing.
            try:
                await bot.edit_message_reply_markup(chat_id=chat_id, message_id=int(message_id), reply_markup=None)
            except BadRequest:
                pass
    return True


class TelegramStatusLine:
    """The line that says what a running request does: small, gray and without a sound.

    Only Telegram's rich messages have a small text. If Telegram refuses one, the line is an
    ordinary message and stays one. An unclear failure is not followed by a second message.
    """

    def __init__(self, message):
        self.message = message
        self.rich = True

    async def send(self, text: str):
        from telegram import Message
        from telegram.error import BadRequest, EndPointNotFound, InvalidToken

        message = self.message
        try:
            return await message.get_bot().do_api_request("sendRichMessage", api_kwargs={
                "chat_id": message.chat.id, "rich_message": _small_gray_line(text), "disable_notification": True,
                **({"message_thread_id": message.message_thread_id} if message.is_topic_message else {}),
            }, return_type=Message)
        except (BadRequest, EndPointNotFound, InvalidToken):
            # An own Bot API server that is too old reports the unknown method as one of the last two.
            self.rich = False
        formatted, options = format_telegram_text(text)
        return await message.reply_text(
            formatted, do_quote=False, disable_web_page_preview=True, disable_notification=True, **options)

    async def edit(self, sent, text: str) -> bool:
        if self.rich:
            await sent.edit_text(None, api_kwargs={"rich_message": _small_gray_line(text)})
        else:
            formatted, options = format_telegram_text(text)
            await sent.edit_text(formatted, disable_web_page_preview=True, **options)
        return True

    async def remove(self, sent) -> None:
        await sent.delete()


def _small_gray_line(text: str) -> dict[str, object]:
    """A footer is gray and smaller than normal text. The subscript in it is the smallest text Telegram has."""
    words = html.escape(telegram_plain_text(without_role_icon(text)), quote=False).replace("\n", "<br>")
    return {"html": f"<footer><sub>{words}</sub></footer>", "skip_entity_detection": True}


def build_telegram_polling_bot(token: str):
    """Keep the polling and sending request pools separate, as PTB does."""
    from telegram.ext import ExtBot
    from telegram.request import HTTPXRequest
    from nullion.health_probes import ProbeResult

    class PollingBot(ExtBot):
        __slots__ = ("_poll_observation",)

        @property
        def last_poll_observation(self):
            return getattr(self, "_poll_observation", None)

        async def get_updates(self, *args, **kwargs):
            try:
                updates = await super().get_updates(*args, **kwargs)
            except Exception as exc:
                self._poll_observation = ProbeResult(
                    "telegram_bot", False, error=type(exc).__name__, details={"phase": "poll"},
                )
                raise
            self._poll_observation = ProbeResult("telegram_bot", True)
            return updates

    configured = telegram_request_timeout_kwargs()
    timeouts = {key: configured[key] for key in ("connect_timeout", "read_timeout", "write_timeout", "pool_timeout")}
    request = HTTPXRequest(**timeouts)
    timeouts["read_timeout"] = _float_env(
        "NULLION_TELEGRAM_GET_UPDATES_READ_TIMEOUT_SECONDS",
        _DEFAULT_GET_UPDATES_READ_TIMEOUT_SECONDS,
    )
    return PollingBot(
        token,
        request=request,
        get_updates_request=HTTPXRequest(connection_pool_size=1, **timeouts),
        **telegram_bot_api_endpoint_kwargs(),
    )


__all__ = [
    "TelegramStatusLine",
    "build_telegram_bot",
    "build_telegram_httpx_request",
    "build_telegram_polling_bot",
    "telegram_bot_api_endpoint_kwargs",
    "telegram_media_read_timeout_seconds",
    "telegram_uses_local_bot_api",
    "telegram_request_timeout_kwargs",
]
