"""Observe service attempts at their adapters and isolate recovery probes."""
from __future__ import annotations

import logging
import json
import re
import time
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import lru_cache, wraps
from pathlib import Path
from typing import Awaitable, Callable


@dataclass(slots=True)
class ProbeResult:
    service_id: str          # e.g. "model_api", "telegram_bot", "plugin:gmail"
    ok: bool
    latency_ms: float | None = None
    error: str | None = None
    details: dict | None = None


ProbeFunc = Callable[[], ProbeResult | None | Awaitable[ProbeResult | None]]


@dataclass(slots=True)
class ModelHealthSource:
    """Only the latest completed attempt, local to this client and never cloned."""

    last_model_observation: ProbeResult | None = field(default=None, init=False, repr=False, compare=False)
    _health_scope: object = field(default_factory=object, init=False, repr=False, compare=False)


@dataclass(slots=True)
class ModelRecovery:
    checked_at: datetime | None = None
    recovered_at: datetime | None = None
    refused: bool = False  # The provider answered, but not with this model.

    covered: ProbeResult | None = None

    def recovered(self, checked_at: datetime | None = None, *, covered: ProbeResult | None = None) -> None:
        self.checked_at = None
        self.refused = False
        self.covered = covered
        self.recovered_at = checked_at or datetime.now(UTC)


@lru_cache
def _recovery_for_scope(runtime_key, client_scope) -> ModelRecovery:
    return ModelRecovery()


def model_recovery(runtime, client) -> ModelRecovery:
    """Share a recovery with the same runtime and client without retaining either."""
    path = getattr(runtime, "checkpoint_path", None)
    try:
        key = Path(path).resolve() if path else id(runtime)
    except (OSError, TypeError, ValueError):
        key = id(runtime)
    # External adapters without observation support retain their runtime-wide throttle.
    scope = client._health_scope if isinstance(client, ModelHealthSource) else None
    return _recovery_for_scope(key, scope)


_confirming_model = ContextVar("confirming_model", default=False)

logger = logging.getLogger(__name__)

_AUTH_ERROR_CODE_RE = re.compile(r'"code"\s*:\s*"([^"]+)"')
_ERROR_TYPE_RE = re.compile(r'"type"\s*:\s*"([^"]+)"')
_HTTP_STATUS_RE = re.compile(r"\bHTTP\s+(\d{3})\b|\"status\"\s*:\s*(\d{3})")
_RESETS_IN_SECONDS_RE = re.compile(r'"resets_in_seconds"\s*:\s*(\d+)')
_RESETS_AT_RE = re.compile(r'"resets_at"\s*:\s*(\d+)')
_TERMINAL_AUTH_CODES = {"token_invalidated", "token_revoked", "invalid_api_key", "invalid_token"}
_TERMINAL_QUOTA_TYPES = {"usage_limit_reached", "insufficient_quota"}


def recorded_model_error_details(record: dict[str, object]) -> dict[str, object]:
    """Read provider diagnostics without inspecting a recorded user's message."""
    details = record.get("details")
    service = details.get("service_id") if isinstance(details, dict) else None
    if service and service != "model_api":
        return {}
    if isinstance(details, dict) and details.get("category") in ("quota", "auth", "model"):
        return {key: details[key] for key in ("category", "terminal", "http_status", "provider_code", "error_type", "retry_after_seconds", "resets_at") if key in details}
    from nullion.remediation import model_failure_category

    category = model_failure_category(record.get("recommendation_code"))
    if category:
        return {"category": category, "terminal": True}
    diagnostic = record.get("error") or ""
    reason = str(record.get("reason") or record.get("source_reason") or "")
    offset = 0
    for part in reason.split(";"):
        key, separator, value = part.partition("=")
        if key.strip() == "message_text":
            reason = reason[:offset]
            break
        if not diagnostic and separator and key.strip() in ("error", "detail", "backend_detail"):
            diagnostic = value.strip()
            # A JSON error message may contain semicolons. Consume that complete
            # object before the legacy envelope's later user-message fields.
            remainder = reason[offset + len(key) + 1:]
            if "{" in remainder:
                start = remainder.index("{")
                try:
                    if start >= len(remainder.split(";message_text=", 1)[0]):
                        break
                    body, _ = json.JSONDecoder().raw_decode(remainder[start:])
                    diagnostic = remainder[:start] + json.dumps(body)
                except ValueError:
                    pass
            break
        offset += len(part) + 1
    facts = _model_probe_error_details(RuntimeError(str(diagnostic)))
    if "category" not in facts:
        # Older Doctor records predate distinct auth and quota recommendations.
        # The legacy error envelope ends before any saved message text.
        envelope = reason.partition(";message_text=")[0].lower()
        legacy = str(diagnostic or envelope).lower()
        if "token_invalidated" in legacy or "token_revoked" in legacy:
            facts["category"] = "auth"
        elif (record.get("recommendation_code") == "model_api_unreachable"
              or service == "model_api" or "service_id=model_api" in envelope.split(";")
              or "codex responses request failed" in legacy):
            facts["category"] = "connectivity"
    return facts


def _model_probe_error_details(exc: Exception) -> dict[str, object]:
    """Extract structured provider facts from model probe exceptions."""
    text = str(exc)
    status_code = getattr(exc, "status_code", None)
    if status_code is None:
        status_code = getattr(getattr(exc, "response", None), "status_code", None)
    provider_code = getattr(exc, "code", None)
    error_type = None
    if provider_code is None:
        match = _AUTH_ERROR_CODE_RE.search(text)
        if match:
            provider_code = match.group(1)
    match = _ERROR_TYPE_RE.search(text)
    if match:
        error_type = match.group(1)
    if status_code is None:
        match = _HTTP_STATUS_RE.search(text)
        if match:
            status_code = int(next(group for group in match.groups() if group))
    lowered = text.lower()
    terminal_auth = (
        status_code == 401
        and (
            str(provider_code or "") in _TERMINAL_AUTH_CODES
            or "token has been invalidated" in lowered
            or "invalidated oauth token" in lowered
            or "token_revoked" in lowered
            or "token_invalidated" in lowered
        )
    )
    details: dict[str, object] = {}
    if exc.__cause__ is not None:
        from nullion.model_clients import _httpx_transient_exception_types

        if isinstance(exc.__cause__, _httpx_transient_exception_types()):
            # Store the transport category without request URLs or response text.
            details["transport_error"] = type(exc.__cause__).__name__
    if isinstance(status_code, int):
        details["http_status"] = status_code
    if provider_code:
        details["provider_code"] = str(provider_code)
    if error_type:
        details["error_type"] = str(error_type)
    if terminal_auth:
        details["category"] = "auth"
        details["terminal"] = True
    quota_exhausted = (
        status_code == 429
        and (
            str(error_type or "") in _TERMINAL_QUOTA_TYPES
            or "usage_limit_reached" in lowered
            or "insufficient_quota" in lowered
            or "exceeded your current quota" in lowered
        )
    )
    if quota_exhausted:
        details["category"] = "quota"
        details["terminal"] = True
        match = _RESETS_IN_SECONDS_RE.search(text)
        if match:
            details["retry_after_seconds"] = int(match.group(1))
        if match := _RESETS_AT_RE.search(text):
            details["resets_at"] = int(match.group(1))
    return details


def _refuses_model(exc: Exception, model: object, status: object) -> bool:
    """The provider turns down even a minimal request and names the model in its answer."""
    text = str(exc)
    setting = getattr(exc, "param", None) or next(iter(re.findall(r'"param"\s*:\s*"([^"]+)"', text)), "model")
    return (status in (400, 404) and setting == "model" and bool(model)
            and re.search(rf"(?<![\w.-]){re.escape(str(model))}(?![\w-])", text, re.IGNORECASE) is not None)


def _model_failure(exc: Exception) -> ProbeResult:
    try:
        facts = _model_probe_error_details(exc)
        details = {key: facts[key] for key in ("category", "terminal", "http_status", "retry_after_seconds", "resets_at")
                   if key in facts}
        if facts.get("provider_code") in _TERMINAL_AUTH_CODES:
            details["provider_code"] = facts["provider_code"]
        if facts.get("error_type") in _TERMINAL_QUOTA_TYPES:
            details["error_type"] = facts["error_type"]
    except Exception:
        # A diagnostic must not replace a provider exception.
        details = {}
    return ProbeResult("model_api", False, error=type(exc).__name__, details=details)


def observe_model_call(create):
    """Record the outcome without retaining inputs, response bodies or exceptions."""
    @wraps(create)
    def observed(client, *args, **kwargs):
        if _confirming_model.get():
            return create(client, *args, **kwargs)
        try:
            reply = create(client, *args, **kwargs)
        except Exception as exc:
            client.last_model_observation = _model_failure(exc)
            raise
        client.last_model_observation = ProbeResult("model_api", True)
        return reply
    return observed


def confirm_model_health(client, *, timeout: float | None = None) -> ProbeResult:
    """A background verification cannot overwrite a concurrent real call."""
    token = _confirming_model.set(True)
    try:
        return make_model_api_probe(client, timeout=timeout)() if timeout else make_model_api_probe(client)()
    finally:
        _confirming_model.reset(token)


def make_model_api_probe(model_client, *, timeout: float | None = None) -> Callable[[], ProbeResult]:
    """Probe model connectivity with a small, valid completion budget."""

    def _probe() -> ProbeResult:
        try:
            t0 = time.monotonic()
            # Pass only the arguments every model client supports.
            # Keep clients without an explicit completion budget compatible.
            create_kwargs: dict = {
                "messages": [{"role": "user", "content": [{"type": "text", "text": "ping"}]}],
                "tools": [],
            }
            import inspect as _inspect
            if "max_tokens" in _inspect.signature(model_client.create).parameters:
                create_kwargs["max_tokens"] = 16
            if timeout and "timeout" in _inspect.signature(model_client.create).parameters:
                create_kwargs["timeout"] = timeout
            model_client.create(**create_kwargs)
            return ProbeResult(
                service_id="model_api",
                ok=True,
                latency_ms=(time.monotonic() - t0) * 1000,
            )
        except Exception as exc:
            failed = _model_failure(exc)
            details = failed.details or {}
            if "category" not in details and _refuses_model(exc, getattr(model_client, "model", None), details.get("http_status")):
                failed.details = {**details, "category": "model"}
            return failed

    setattr(_probe, "service_id", "model_api")
    return _probe


def make_telegram_probe(bot_application) -> ProbeFunc:
    """Prefer the last completed poll, including empty updates, over a separate request."""
    consumed = None

    async def _probe() -> ProbeResult | None:
        nonlocal consumed
        bot = getattr(bot_application, "bot", None)
        sample = getattr(bot, "last_poll_observation", None)
        if sample is not None:
            if sample is not consumed:
                consumed = sample
                return sample
            if not sample.ok:
                # A successful identity check cannot resolve a failed poll.
                return None

        # No recent poll (startup, stalled polling, or an external application).
        # Initialize an isolated bot on this loop. PTB initialization calls get_me.
        try:
            from telegram import Bot
            from nullion.telegram_transport import build_telegram_bot

            token = getattr(bot, "token", None)
            if not isinstance(token, str) or not token:
                raise RuntimeError("Telegram bot token unavailable for probe")
            started = time.monotonic()
            async with build_telegram_bot(Bot, token):
                pass
            result = ProbeResult("telegram_bot", True, latency_ms=(time.monotonic() - started) * 1000)
        except Exception as exc:
            result = ProbeResult("telegram_bot", False, error=type(exc).__name__)
        if bot is getattr(bot_application, "bot", None) and sample is getattr(bot, "last_poll_observation", None):
            return result
        return None

    _probe.service_id = "telegram_bot"
    return _probe


__all__ = ["ProbeResult", "make_model_api_probe", "make_telegram_probe"]
