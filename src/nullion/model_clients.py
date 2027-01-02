"""Provider-backed model client adapters for Nullion."""

from __future__ import annotations

import base64
from contextlib import contextmanager
from contextvars import ContextVar
from uuid import NAMESPACE_URL, uuid5
from dataclasses import dataclass, field
from datetime import UTC, datetime
import hashlib
import json
import math
import logging
import os
import re
from pathlib import Path
import tempfile
import threading
import time as _time
from typing import Any, Callable, ClassVar, Iterator

from tenacity import Retrying, retry_if_exception, stop_after_attempt

from nullion import request_start
from nullion.credential_store import (
    MODEL_SETUP_ERRORS, chatgpt_account_id as _extract_chatgpt_account_id, openai_key_error,
)
from nullion.health_probes import ModelHealthSource, observe_model_call
from nullion.http_transport import SharedHttpClient, http_pool_limits
from nullion.secure_storage import KeyStorageError
from nullion.turn_performance import measure_model_usage

try:  # pragma: no cover - import guard
    from openai import OpenAI
    from openai import APITimeoutError as _OpenAIAPITimeoutError
except Exception:  # pragma: no cover - import guard
    OpenAI = None
    _OpenAIAPITimeoutError = None  # type: ignore[assignment]

try:  # pragma: no cover - import guard
    import anthropic as _anthropic
except Exception:  # pragma: no cover - import guard
    _anthropic = None  # type: ignore[assignment]

try:  # pragma: no cover - import guard
    import httpx as _httpx
except Exception:  # pragma: no cover - import guard
    _httpx = None  # type: ignore[assignment]

try:  # The provider libraries moved to it. Its errors are not those of httpx.
    import httpx2 as _httpx2
except Exception:  # pragma: no cover - import guard
    _httpx2 = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

_CODEX_REFRESH_THREAD_LOCK = threading.Lock()


@dataclass(frozen=True, slots=True)
class CodexTokenRefresh:
    access_token: str
    refresh_token: str | None = None


def _image_block_data_url(block: dict[str, Any]) -> str | None:
    source = block.get("source")
    if not isinstance(source, dict):
        return None
    if source.get("type") != "base64":
        return None
    media_type = str(source.get("media_type") or "image/png")
    data = source.get("data")
    if not isinstance(data, str) or not data:
        return None
    return f"data:{media_type};base64,{data}"


def _jwt_is_expired(token: str, *, leeway_seconds: int = 60) -> bool:
    """Check if a JWT's `exp` claim has passed (plus a small leeway).

    No signature verification — we only inspect the payload to decide if a
    refresh is worth trying before sending a doomed request.
    Returns False on any parse error so we don't refresh unnecessarily.
    """
    try:
        import time as _time
        parts = token.split(".")
        if len(parts) < 2:
            return False
        payload_b64 = parts[1]
        padding = (4 - len(payload_b64) % 4) % 4
        payload = json.loads(base64.urlsafe_b64decode(payload_b64 + "=" * padding))
        exp = payload.get("exp")
        if not isinstance(exp, (int, float)):
            return False
        return _time.time() >= (float(exp) - leeway_seconds)
    except Exception:
        return False


def _refresh_codex_access_token(refresh_token: str) -> CodexTokenRefresh:
    """Exchange a Codex OAuth refresh token for fresh OAuth credentials."""
    if _httpx is None:  # pragma: no cover
        raise ModelClientConfigurationError("httpx package is not installed")
    try:
        response = _httpx.post(
            "https://auth.openai.com/oauth/token",
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": "app_EMoamEEZ73f0CkXaXp7hrann",
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=15.0,
        )
    except Exception as exc:
        raise ModelClientConfigurationError(f"Could not refresh Codex OAuth token: {exc}") from exc
    if response.status_code != 200:
        detail = response.text[:500] if hasattr(response, "text") else ""
        raise ModelClientConfigurationError(
            f"Could not refresh Codex OAuth token: HTTP {response.status_code}. {detail}".strip()
        )
    payload = response.json()
    access_token = payload.get("access_token")
    if not isinstance(access_token, str) or not access_token.strip():
        raise ModelClientConfigurationError("Codex OAuth refresh did not return an access token.")
    rotated_refresh = payload.get("refresh_token")
    return CodexTokenRefresh(
        access_token=access_token.strip(),
        refresh_token=rotated_refresh.strip() if isinstance(rotated_refresh, str) and rotated_refresh.strip() else None,
    )


def _codex_auth_json_paths() -> tuple[Path, ...]:
    paths: list[Path] = []
    configured_path = os.environ.get("NULLION_CODEX_AUTH_JSON", "")
    if configured_path.strip():
        paths.append(Path(configured_path).expanduser())
    configured_home = os.environ.get("CODEX_HOME", "")
    if configured_home.strip():
        paths.append(Path(configured_home).expanduser() / "auth.json")
    paths.append(Path.home() / ".codex" / "auth.json")

    deduped: list[Path] = []
    seen: set[str] = set()
    for path in paths:
        try:
            key = str(path.resolve())
        except Exception:
            key = str(path)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(path)
    return tuple(deduped)


def _load_codex_auth_json_tokens() -> CodexTokenRefresh | None:
    for path in _codex_auth_json_paths():
        try:
            raw = path.read_text(encoding="utf-8")
            data = json.loads(raw)
        except Exception:
            continue
        tokens = data.get("tokens") if isinstance(data, dict) else None
        if not isinstance(tokens, dict):
            continue
        access_token = tokens.get("access_token")
        refresh_token = tokens.get("refresh_token")
        access_token = access_token.strip() if isinstance(access_token, str) else ""
        refresh_token = refresh_token.strip() if isinstance(refresh_token, str) else ""
        if access_token or refresh_token:
            return CodexTokenRefresh(
                access_token=access_token,
                refresh_token=refresh_token or None,
            )
    return None


def _borrowed_codex_home() -> Path | None:
    """Another Nullion on this computer whose ChatGPT sign-in this one uses.

    A refresh token works once, so two installs that both renew sign each other out. Only the owner renews.
    This one reads the owner's current access token and never saves, renews or falls back to a sign-in of its own.
    """
    if not (configured := os.environ.get("NULLION_CODEX_SIGN_IN_HOME", "").strip()):
        return None
    from nullion.credential_store import _credentials_db_path

    home = Path(configured).expanduser()
    # Its own folder means its own sign-in, or nobody would renew it anymore.
    return None if home.resolve() == _credentials_db_path().parent.resolve() else home


def _load_borrowed_codex_tokens(home: Path) -> CodexTokenRefresh | None:
    from nullion.credential_store import read_other_install_credentials

    creds = read_other_install_credentials(home) or {}
    keys = creds.get("keys") if isinstance(creds.get("keys"), dict) else {}
    for token in (keys.get("codex"), creds.get("api_key")):
        if isinstance(token, str) and _extract_chatgpt_account_id(token.strip()):
            return CodexTokenRefresh(access_token=token.strip(), refresh_token=None)
    return None


def _load_persisted_codex_tokens() -> CodexTokenRefresh | None:
    """Load the most recently persisted Codex token pair, if available.

    Older installers recorded browser OAuth with ``provider=openai``.  The
    dedicated ``keys.codex`` entry is therefore authoritative when present;
    the top-level key is accepted only when it is recognizably a Codex JWT.
    """
    try:
        from nullion.credential_store import load_encrypted_credentials

        creds = load_encrypted_credentials() or {}
    except Exception:
        return None
    keys = creds.get("keys")
    if not isinstance(keys, dict):
        keys = {}
    access_token = keys.get("codex")
    if not isinstance(access_token, str) or not access_token.strip():
        candidate = creds.get("api_key")
        access_token = candidate if isinstance(candidate, str) and _extract_chatgpt_account_id(candidate) else ""
    refresh_token = creds.get("refresh_token")
    access_token = access_token.strip() if isinstance(access_token, str) else ""
    refresh_token = refresh_token.strip() if isinstance(refresh_token, str) else ""
    if not access_token and not refresh_token:
        return None
    return CodexTokenRefresh(access_token=access_token, refresh_token=refresh_token or None)


def _codex_tokens_are_usable(tokens: CodexTokenRefresh | None, *, expected_account_id: str | None) -> bool:
    if tokens is None or not tokens.access_token or _jwt_is_expired(tokens.access_token):
        return False
    account_id = _extract_chatgpt_account_id(tokens.access_token)
    if not account_id:
        return False
    return expected_account_id is None or account_id == expected_account_id


def _shared_codex_token_sources(*, own_refresh: bool) -> tuple[CodexTokenRefresh, ...]:
    """Nullion's saved sign-in, or the Codex app's while Nullion has none of its own.

    Refresh tokens are single-use. Renewing the app's would sign the app out, so
    only its current access token is ever used, and never its refresh token.
    """
    if home := _borrowed_codex_home():
        borrowed = _load_borrowed_codex_tokens(home)
        return (borrowed,) if borrowed else ()
    if saved := _load_persisted_codex_tokens():
        return (saved,)
    app = None if own_refresh else _load_codex_auth_json_tokens()
    return (CodexTokenRefresh(app.access_token),) if app is not None and app.access_token else ()


def _latest_usable_shared_codex_tokens(
    current_access_token: str, *, own_refresh: bool,
) -> CodexTokenRefresh | None:
    expected_account_id = _extract_chatgpt_account_id(current_access_token) or None
    for candidate in _shared_codex_token_sources(own_refresh=own_refresh):
        if (
            candidate.access_token != current_access_token
            and _codex_tokens_are_usable(candidate, expected_account_id=expected_account_id)
        ):
            return candidate
    return None


def _codex_refresh_lock_path() -> Path:
    identity = "|".join(
        (
            str(Path.home()),
            os.environ.get("NULLION_CODEX_AUTH_JSON", ""),
            os.environ.get("CODEX_HOME", ""),
        )
    )
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
    return Path(tempfile.gettempdir()) / f"nullion-codex-oauth-{digest}.lock"


@contextmanager
def _codex_refresh_guard() -> Iterator[None]:
    """Serialize rotating OAuth refreshes across threads and processes."""
    with _CODEX_REFRESH_THREAD_LOCK:
        lock_path = _codex_refresh_lock_path()
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with lock_path.open("a+b") as handle:
            if os.name == "nt":  # pragma: no cover - exercised by Windows installer E2E
                import msvcrt

                handle.seek(0, os.SEEK_END)
                if handle.tell() == 0:
                    handle.write(b"\0")
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
                try:
                    yield
                finally:
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _codex_token_refreshable_response(detail: str) -> bool:
    """Recover only authentication errors identified by the provider schema."""
    try:
        payload = json.loads(detail)
    except (TypeError, ValueError):
        return False
    error = payload.get("error") if isinstance(payload, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    return isinstance(code, str) and code in {"token_expired", "token_invalidated"}


def _persist_codex_oauth_tokens(access_token: str, refresh_token: str | None = None) -> None:
    """Save a renewed sign-in. The old refresh token no longer works, so a failure must be visible."""
    from nullion.credential_store import _credentials_db_path, _merge_encrypted_row

    def change(creds):
        provider = str(creds.get("provider") or "").strip().lower()
        current_api_key = creds.get("api_key")
        if (
            provider == "codex"
            or not isinstance(current_api_key, str)
            or not current_api_key.strip()
            or _extract_chatgpt_account_id(current_api_key) is not None
        ):
            creds["api_key"] = access_token
        if not provider:
            creds["provider"] = "codex"
        if isinstance(refresh_token, str) and refresh_token.strip():
            creds["refresh_token"] = refresh_token.strip()
        keys = creds.get("keys")
        if not isinstance(keys, dict):
            keys = {}
        keys["codex"] = access_token
        creds["keys"] = keys
        return creds

    try:
        _merge_encrypted_row(_credentials_db_path(), change)
    except Exception:
        logger.exception("The renewed Codex sign-in could not be saved. After a restart, a new sign-in may be needed.")


def _refresh_codex_oauth_with_recovery(
    current_access_token: str,
    refresh_tokens: tuple[str, ...] | list[str],
) -> CodexTokenRefresh:
    """Refresh once while allowing peer processes to publish the rotation.

    Refresh tokens are commonly single-use.  The inter-process guard plus the
    shared-state reread prevents web, Telegram, and scheduler workers from
    racing the same token.  Encrypted Nullion storage remains a fallback source,
    so a stale environment variable cannot pin the runtime to an
    already-consumed credential.
    """
    if _borrowed_codex_home():
        refresh_tokens = ()
    own_refresh = any(isinstance(token, str) and token.strip() for token in refresh_tokens)
    expected_account_id = _extract_chatgpt_account_id(current_access_token) or None
    with _codex_refresh_guard():
        shared = _latest_usable_shared_codex_tokens(current_access_token, own_refresh=own_refresh)
        if shared is not None:
            return shared

        # A refresh token usually works once. Without its row, the renewed one could not be saved.
        try:
            from nullion.credential_store import require_readable_credentials

            require_readable_credentials()
        except KeyStorageError as exc:
            raise ModelClientConfigurationError(f"The Codex sign-in was not renewed. {exc}") from exc

        shared_sources = _shared_codex_token_sources(own_refresh=own_refresh)
        candidates = tuple(
            dict.fromkeys(
                token.strip()
                for token in (
                    *(source.refresh_token or "" for source in shared_sources),
                    *refresh_tokens,
                )
                if isinstance(token, str) and token.strip()
            )
        )
        last_error: ModelClientConfigurationError | None = None
        for candidate_refresh_token in candidates:
            try:
                refreshed = _refresh_codex_access_token(candidate_refresh_token)
            except ModelClientConfigurationError as exc:
                last_error = exc
                # A peer may have completed the one-time rotation immediately
                # before this request was rejected.  Re-read shared state before
                # trying another candidate or surfacing the failure.
                shared = _latest_usable_shared_codex_tokens(current_access_token, own_refresh=own_refresh)
                if shared is not None:
                    return shared
                continue
            refreshed_account_id = _extract_chatgpt_account_id(refreshed.access_token)
            if expected_account_id is not None and refreshed_account_id != expected_account_id:
                last_error = ModelClientConfigurationError(
                    "Codex OAuth refresh returned credentials for a different account."
                )
                continue
            _persist_codex_oauth_tokens(refreshed.access_token, refreshed.refresh_token)
            return refreshed
        if last_error is not None:
            raise last_error
        raise ModelClientConfigurationError("Codex OAuth has no refresh token available.")


class ModelClientConfigurationError(RuntimeError):
    """Raised when model client configuration cannot be resolved."""


class CodexSignInError(ModelClientConfigurationError):
    """The saved Codex sign-in was refused or cannot be used."""


class ModelUsageLimitError(ModelClientConfigurationError):
    """The ChatGPT plan's allowance is used up. Another call before the reset fails too."""

    def __init__(self, resets_at: float | None = None):
        self.resets_at = resets_at
        error: dict[str, Any] = {"type": "usage_limit_reached"}
        if resets_at is not None:
            error.update(resets_at=int(resets_at), resets_in_seconds=max(0, int(resets_at - _time.time())))
        super().__init__(f"Codex Responses request failed with HTTP 429: {json.dumps({'error': error})}")


def _codex_usage_limit(detail: str) -> ModelUsageLimitError | None:
    """Read the provider's error schema. A short rate limit is not a used-up plan."""
    try:
        error = json.loads(detail)["error"]
        if error["type"] != "usage_limit_reached":
            return None
    except (KeyError, TypeError, ValueError):
        return None
    now = _time.time()
    for key, start in (("resets_at", 0.0), ("resets_in_seconds", now)):
        value = error.get(key)
        # A year is far beyond any plan window. Never show a past date or one from a malformed value.
        if type(value) in (int, float) and now <= start + value <= now + 366 * 86_400:
            return ModelUsageLimitError(start + value)
    return ModelUsageLimitError()


def _used_allowance(headers) -> dict[str, float]:
    """How much of the plan's limits is used, if the reply says so. Only these numbers are kept, for the timing record."""
    used = {}
    for limit in ("primary", "secondary"):
        for field in ("used_percent", "window_minutes"):
            try:
                value = float(headers.get(f"x-codex-{limit}-{field.replace('_', '-')}"))
            except (TypeError, ValueError):
                continue
            if math.isfinite(value):
                used[f"{limit}_{field}"] = value
    return used


def usage_limit_notice(resets_at: float | None) -> str:
    if resets_at is None:
        return "Your ChatGPT plan's limit is used up, and OpenAI didn't say when it resets."
    from nullion.preferences import format_user_datetime

    when = format_user_datetime(datetime.fromtimestamp(resets_at, UTC))
    return f"Your ChatGPT plan's limit is used up. Nullion can answer again on {when}."


def model_failure_notice(exc: BaseException | None) -> str | None:
    """The sentence for a failure that only the person or time can fix."""
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:
        if isinstance(exc, ModelUsageLimitError):
            return usage_limit_notice(exc.resets_at)
        if isinstance(exc, CodexSignInError):
            return MODEL_SETUP_ERRORS["codex_sign_in_failed"]
        seen.add(id(exc))
        exc = exc.__cause__
    return None


class ModelClientTimeoutError(ModelClientConfigurationError):
    """Raised when a provider call exceeds the caller's explicit time budget."""


class ModelClientResponseError(ModelClientConfigurationError):
    """A provider explicitly failed instead of producing an assistant answer."""

    def __init__(self, code: str, *, retryable: bool = False):
        self.code = code
        self.retryable = retryable
        super().__init__(f"The model response failed ({code}).")


def is_model_timeout_error(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, ModelClientTimeoutError)):
        return True
    if _OpenAIAPITimeoutError is not None and isinstance(exc, _OpenAIAPITimeoutError):
        return True
    if any(isinstance(exc, library.TimeoutException) for library in (_httpx, _httpx2) if library is not None):
        return True
    anthropic_timeout = getattr(_anthropic, "APITimeoutError", None)
    return anthropic_timeout is not None and isinstance(exc, anthropic_timeout)


_DEFAULT_CHAT_COMPLETIONS_INPUT_BUDGET_CHARS = 700_000
_TRIMMED_TEXT_MARKER = "\n...[context trimmed]...\n"


def _json_size(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False, default=str))


# Set after the endpoint's first refusal, so later calls don't pay for a refused request again.
_codex_refuses_token_limit = False


def _codex_max_output_tokens_unsupported(detail: str) -> bool:
    lowered = (detail or "").lower()
    return "unsupported parameter" in lowered and "max_output_tokens" in lowered


def _httpx_timeout_exception_types() -> tuple[type[BaseException], ...]:
    if _httpx is None:
        return ()
    exceptions: list[type[BaseException]] = []
    for name in ("TimeoutException", "ReadTimeout", "ConnectTimeout", "WriteTimeout", "PoolTimeout"):
        candidate = getattr(_httpx, name, None)
        if isinstance(candidate, type) and issubclass(candidate, BaseException):
            exceptions.append(candidate)
    return tuple(dict.fromkeys(exceptions))


def _httpx_transient_exception_types() -> tuple[type[BaseException], ...]:
    if _httpx is None:
        return ()
    exceptions: list[type[BaseException]] = list(_httpx_timeout_exception_types())
    for name in ("TransportError", "NetworkError", "RemoteProtocolError", "ConnectError"):
        candidate = getattr(_httpx, name, None)
        if isinstance(candidate, type) and issubclass(candidate, BaseException):
            exceptions.append(candidate)
    return tuple(dict.fromkeys(exceptions))


_STREAM_LINE = re.compile(r"[^\r\n]+(?:\r\n|\r|\n)?|\r\n|\r|\n")


def _deadline_response_lines(response: object, deadline: float) -> Iterator[str]:
    """Check the streaming budget before buffering a complete provider line.

    A peer can keep an HTTP read alive by sending chunks without a newline.
    Checking only iter_lines would never observe those chunks or the deadline.
    Only CR and LF end a line. str.splitlines would also cut an event at the
    other separators that page text can hold, such as U+2028, and lose it.
    """
    def check_budget() -> None:
        if _time.monotonic() >= deadline:
            raise ModelClientTimeoutError(
                "Codex Responses request exceeded timeout budget while streaming."
            )

    iter_text = getattr(response, "iter_text", None)
    if not callable(iter_text):
        for line in response.iter_lines():
            check_budget()
            yield line
        return
    pending = ""
    for chunk in iter_text():
        check_budget()
        pending += chunk
        lines = _STREAM_LINE.findall(pending)
        pending = ""
        for index, line in enumerate(lines):
            # Retain an unfinished line and a trailing CR until its next chunk.
            if index == len(lines) - 1 and not line.endswith("\n"):
                pending = line
            else:
                yield line.rstrip("\r\n")
    check_budget()
    if pending:
        yield pending.rstrip("\r\n")


def _chat_completions_input_budget_chars() -> int:
    raw_value = os.environ.get("NULLION_CHAT_COMPLETIONS_INPUT_BUDGET_CHARS")
    if raw_value is None:
        return _DEFAULT_CHAT_COMPLETIONS_INPUT_BUDGET_CHARS
    try:
        return int(raw_value)
    except ValueError:
        return _DEFAULT_CHAT_COMPLETIONS_INPUT_BUDGET_CHARS


def _trim_text_to_budget(text: str, max_chars: int) -> str:
    """Fit the serialized value, including escapes, into the transport limit."""
    from bisect import bisect_right
    if _json_size(text) - 2 <= max_chars:
        return text
    marker = _TRIMMED_TEXT_MARKER if max_chars >= _json_size(_TRIMMED_TEXT_MARKER) else ""

    def window(length):
        half = length // 2
        return text[:length - half] + marker + (text[-half:] if half else "")

    count = bisect_right(range(min(len(text), max_chars) + 1), max_chars,
                         key=lambda n: _json_size(window(n)) - 2) - 1
    return window(max(0, count))


def select_history_rows(rows, *, max_chars, strategy="last"):
    """LangChain selects complete rows. Never deserialize or edit the retained originals."""
    if not rows or max_chars <= 0:
        return []
    if _json_size(rows) <= max_chars:
        return rows
    from langchain_core.messages import HumanMessage, trim_messages

    # A row can be an entire tool exchange, including parallel results.
    # Count its serialized cost once, including the JSON array separator.
    weights = [_json_size(row) + 2 for row in rows]
    markers = [HumanMessage(content="", id=str(i)) for i in range(len(rows))]
    chosen = trim_messages(markers, strategy=strategy, max_tokens=max_chars,
                           token_counter=lambda batch: sum(weights[int(m.id)] for m in batch))
    return [rows[int(marker.id)] for marker in chosen]


@dataclass(frozen=True, slots=True, repr=False)
class _PromptBinding:
    owner: str
    profile: dict | None
    completed_history: tuple[dict, ...] | None
    request_start: Any = None


_prompt_context: ContextVar[_PromptBinding | None] = ContextVar("nullion_prompt", default=None)
# How long a streamed answer may stay silent before the call counts as stuck. None leaves only the time of the whole call.
_silence_limit: ContextVar[float | None] = ContextVar("nullion_model_silence", default=None)
_profile_secret = os.urandom(32)


@contextmanager
def model_prompt_context(principal, *, workspace=None, profile=None, completed_history=None, request_start=None):
    """Scope run-local diagnostics and history. The routing key contains only owner identity."""
    from nullion.runtime_home import nullion_runtime_home
    from nullion.users import prompt_owner

    parent = _prompt_context.get()
    owner = json.dumps([str(nullion_runtime_home()), str(workspace or ""), prompt_owner(principal),
                        parent.owner if parent else ""], ensure_ascii=True) if principal else ""
    token = _prompt_context.set(_PromptBinding(owner, profile, completed_history, request_start) if owner else None)
    try:
        yield
    finally:
        _prompt_context.reset(token)


@contextmanager
def model_silence_limit(seconds):
    """End a call that sends nothing for this long, and let one that is still writing use its whole time."""
    token = _silence_limit.set(seconds)
    try:
        yield
    finally:
        _silence_limit.reset(token)


# Reads the arguments of a tool while a connection still writes them. A connection that gets them in one piece ignores it.
_argument_reader: ContextVar[object | None] = ContextVar("nullion_argument_reader", default=None)


@contextmanager
def follow_tool_arguments(reader):
    """Tell ``reader`` about each start of an answer, each new piece of a tool's arguments and each piece of plain text.

    Plain text comes with None as its name. A connection that gets its answer in one piece tells nothing."""
    token = _argument_reader.set(reader)
    try:
        yield
    finally:
        _argument_reader.reset(token)


def _tell_argument_reader(event, *values):
    """A display that fails never touches the answer itself."""
    if (reader := _argument_reader.get()) is not None:
        try:
            getattr(reader, event)(*values)
        except Exception:
            logger.debug("Could not follow the tool arguments", exc_info=True)


def _in_pieces(client, endpoint, request, assemble, *, extra, failures, model, timeout):
    """Send a request whose answer somebody follows. Every other request goes out as before, in one piece."""
    from nullion.answer_stream import TOO_MANY, answer_in_pieces

    call, reader = endpoint(client), _argument_reader.get()
    if reader is None or failures.get(model, 0) >= TOO_MANY:
        return call(**request)
    # The normal request has the library's own retries. Pieces don't add any to them.
    once = endpoint(client.with_options(max_retries=0)) if hasattr(client, "with_options") else call
    return answer_in_pieces(once, call, request, assemble, tell=_tell_argument_reader, extra=extra, failures=failures, model=model,
                            timeout=timeout, abandoned=lambda: getattr(reader, "closed", False))


_ROOT_RULES = ("oneOf", "anyOf", "allOf", "enum", "const", "not")


def _root_rules_in_description(tool: dict[str, Any]) -> dict[str, Any]:
    """Anthropic and some OpenAI models refuse the whole request for one of these at a schema's root.

    Nested ones are accepted. The description keeps the rule for the model, and the tool still
    checks its own arguments. The given tool is not changed, because tools check against it.
    """
    schema = tool.get("input_schema")
    rules = {key: schema[key] for key in _ROOT_RULES if key in schema} if isinstance(schema, dict) else {}
    if not rules:
        return tool
    description = tool.get("description")
    text = description if isinstance(description, str) else ""
    return {
        **tool,
        "description": f"{text}\n\nThe arguments must also match this JSON Schema rule: "
                       f"{json.dumps(rules, ensure_ascii=False, separators=(',', ':'))}".strip(),
        "input_schema": {"type": "object", **{key: value for key, value in schema.items() if key not in rules}},
    }


def _prompt_profile(provider, model, system, tools, *, account=None):
    """Measure the provider projection. Only usage returned by the provider proves a cache hit."""
    bound = _prompt_context.get()
    if bound is None:
        return None
    owner, profile = bound.owner, bound.profile
    if profile is not None:
        def digest(data):
            return hashlib.blake2s(data, key=_profile_secret, digest_size=12).hexdigest()

        instructions = (system or "").encode("utf-8", errors="replace")
        schema = json.dumps(tools, ensure_ascii=False, separators=(",", ":"), default=str).encode(
            "utf-8", errors="replace")
        profile.update(provider=provider, model=model, system_bytes=len(instructions),
                       system_head=digest(instructions[:4096]), system_digest=digest(instructions),
                       tool_bytes=len(schema), tool_digest=digest(schema))
    if account is not None:
        # This is a routing hint. The provider still matches exact input prefixes.
        return str(uuid5(NAMESPACE_URL, json.dumps([owner, provider, model, account])))


TOOL_NOT_IN_STEP = "tool_not_available_in_this_step"
# Parts of a steady request that a model's service refused, so later steps don't try them again.
_refused_start: dict[tuple[str, str], frozenset[str]] = {}


class _SteadyStartRefused(Exception):
    """The service named a part of the steady start. Ask again without it."""


class _SteadyRequest:
    """Arrange one Responses request so that its start stays the same during a question.

    Every part is optional. After a refusal the step is asked again with the plain request.
    """

    def __init__(self, provider: str, model: str, rules: list[str], items: list[dict[str, Any]],
                 tools: list[dict[str, Any]], *, plain_rules: str) -> None:
        bound = _prompt_context.get()
        start = bound.request_start if bound is not None else None
        self._key, self._items, self._tools, self._plain_rules = (provider, model), items, tools, plain_rules
        self._start, self._refused, self._repeated = start, set(), False
        self.offered = {tool["name"] for tool in tools}
        self.parts, self._listed, self._first, self._last, self._restricted = set(), tools, [], [], False
        self.unused = ("switched_off" if not request_start.enabled() else "not_for_this_step" if start is None
                       else "refused" if start.plain else None)
        if self.unused is None:
            self._listed, self._first, self._last = start.arrange(tools, rules)
            known = _refused_start.get(self._key, frozenset())
            if tools and "tools" not in known:
                self.parts.add("tools")
            self._restricted = "tools" in self.parts and len(self._listed) != len(tools)
            if self._first and "rules" not in known:
                self.parts.add("rules")
            if not self.parts:
                self.unused = "refused" if known else "nothing_to_keep"

    def fields(self) -> dict[str, Any]:
        listed = self._listed if "tools" in self.parts else self._tools
        items = list(self._items)
        fields: dict[str, Any] = {}
        if "rules" in self.parts:
            items.insert(0, {"role": "developer", "content": "\n\n".join(self._first)})
            if self._last:
                # Some models read top-level instructions before the conversation, others after it.
                items.append({"role": "developer", "content": "Also for this step:\n\n" + "\n\n".join(self._last)})
        elif self._plain_rules:
            fields["instructions"] = self._plain_rules
        fields["input"] = items
        if listed:
            fields["tools"] = listed
            fields["tool_choice"] = "auto" if not self._restricted or listed is self._tools else {
                "type": "allowed_tools", "mode": "auto",
                "tools": [{"type": "function", "name": tool["name"]} for tool in self._tools]}
        return fields

    def leave_out(self, message: str, *, named_only: bool = False) -> bool:
        """Go back to the plain request after a refusal. False when this one was plain already."""
        lowered = message.lower()
        changed = {*(("tools",) if self._restricted else ()), *(self.parts & {"rules"})} if self.parts else set()
        named = {part for part, words in (("tools", ("allowed_tools", "tool_choice")),
                                          ("rules", ("instructions", "developer")))
                 if part in changed and any(word in lowered for word in words)}
        if not changed or named_only and not named:
            return False
        self._refused, self._repeated, self.parts, self.unused = named, True, set(), "refused"
        logger.warning("Model %s refused a steady request start (%s); asking again with the plain request",
                    self._key[1], ", ".join(sorted(named)) or "no part named")
        return True

    def accepted(self) -> None:
        """Remember a refusal only once the plain request worked.

        The rest of the question stays plain, so a question repeats at most one request for this.
        Later questions leave out only a part that the service named: another refusal, such as
        a too long conversation, can also go away with the shorter plain request.
        """
        if self._repeated:
            self._start.plain = True
        if self._refused:
            _refused_start[self._key] = _refused_start.get(self._key, frozenset()) | self._refused

    def mark_calls(self, blocks: list[dict[str, Any]]) -> None:
        """The provider enforces the restriction. Never run a tool that this step left out."""
        listed = {tool["name"] for tool in self._listed}
        for block in blocks:
            if block.get("type") == "tool_use" and block.get("name") in listed - self.offered:
                block["input_error"] = {"code": TOOL_NOT_IN_STEP}


def _profile_start(steady: _SteadyRequest) -> None:
    """Record which parts were sent, or why none was, without any content."""
    bound = _prompt_context.get()
    if bound is not None and bound.profile is not None:
        bound.profile["steady_start"] = steady.unused or sorted(steady.parts)


def _profile_payload(payload):
    """SDK adapters own final serialization. Report only an estimate there."""
    bound = _prompt_context.get()
    if bound and bound.profile is not None:
        bound.profile["estimated_payload_bytes"] = len(json.dumps(
            payload, ensure_ascii=False, separators=(",", ":"), default=str
        ).encode("utf-8", errors="replace"))


def _starts_exchange(row, previous):
    if row.get("role") != "user":
        return False
    content = row.get("content")
    if isinstance(content, str):
        return True
    # A typed user turn after a completed assistant response starts a new
    # exchange. Never separate tool receipts, captured evidence or follow-up
    # instructions from the action that requested them.
    if not isinstance(content, list) or not content or previous.get("role") != "assistant":
        return False
    if previous.get("tool_calls") or previous.get("function_call"):
        return False
    response = previous.get("content")
    if isinstance(response, list) and any(isinstance(b, dict) and b.get("type") == "tool_use" for b in response):
        return False
    return bool(response) and all(isinstance(b, dict) and b.get("type") in
                                  {"text", "image", "image_url", "document", "input_text", "input_image"}
                                  for b in content)


def _model_history(messages, *, max_chars=_DEFAULT_CHAT_COMPLETIONS_INPUT_BUDGET_CHARS,
                   hard_text_limit=False, serialize=list):
    """Trim complete older exchanges only. Repairs and continuations belong to the live request."""
    messages = serialize(messages)
    if max_chars <= 0 or _json_size(messages) <= max_chars:
        return messages
    system = [row for row in messages if row.get("role") in ("system", "developer")]
    history = [row for row in messages if row.get("role") not in ("system", "developer")]
    bound = _prompt_context.get()
    completed = bound.completed_history if bound else None
    if completed is not None:
        # The provider projection may expand a tool block into several rows.
        # Never apply an old offset to a focused or rebuilt prompt.
        previous = serialize(completed)
        cut = len(previous) if len(previous) < len(history) and history[:len(previous)] == previous else 0
        history, current = history[:cut], history[cut:]
    groups = []
    for row in history:
        if not groups or _starts_exchange(row, groups[-1][-1]):
            groups.append([])
        groups[-1].append(row)
    if completed is None:
        current = groups.pop() if groups else []
    if (hard_text_limit and _json_size(system + current) > max_chars and len(current) == 1
            and current[0].get("role") == "user"
            and all(isinstance(m.get("content"), str) for m in system + current)):
        # Preserve the explicit text-only Chat Completions transport setting.
        rows = system + current
        space = max(0, max_chars - _json_size([{**m, "content": ""} for m in rows]))
        share = space // len(rows)
        return [{**m, "content": _trim_text_to_budget(m["content"], share)} for m in rows]
    older = select_history_rows(groups, max_chars=max_chars - _json_size(system + current))
    return [*system, *(row for group in older for row in group), *current]


def _coerce_tool_input(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    return {"arguments": value}


def _normalize_reasoning_effort(value: str | None) -> str | None:
    effort = (value or "").strip().lower()
    return effort if effort in {"low", "medium", "high"} else None


def _chat_reasoning_kwargs(provider: str | None, model: str, effort: str | None) -> dict[str, Any]:
    effort = _normalize_reasoning_effort(effort)
    if effort is None:
        return {}
    provider_key = (provider or "").strip().lower()
    model_key = model.strip().lower()

    if provider_key in {"openrouter", "openrouter-key"}:
        # OpenRouter normalizes this object for each upstream model.
        return {"extra_body": {"reasoning": {"effort": effort}}}
    if provider_key == "xai" and model_key.startswith(("grok-4.3", "grok-4.5", "grok-4.6", "grok-4.7")):
        # grok-4.3 documents medium as its highest level.
        return {"reasoning_effort": "medium" if effort == "high" and model_key.startswith("grok-4.3") else effort}
    if provider_key in {"openai", "gemini", "ollama"}:
        return {"reasoning_effort": effort}
    if provider_key == "groq" and model_key in {
        "openai/gpt-oss-20b", "openai/gpt-oss-120b", "qwen/qwen3.8-27b", "meta-models/muse-spark-open",
    }:
        return {"reasoning_effort": effort}
    if provider_key == "together" and (
        model_key.startswith("openai/gpt-oss-")
        or model_key in {"deepseek-ai/deepseek-v4-pro", "zai-org/glm-5.3"}
    ):
        return {"reasoning_effort": effort}
    if provider_key == "deepseek" and model_key in {
        "deepseek-flash", "deepseek-v4-flash", "deepseek-v4-pro",
    }:
        return {"reasoning_effort": effort}
    if provider_key == "mistral" and model_key in {"mistral-small-latest", "mistral-medium-3-5"}:
        return {"reasoning_effort": effort}
    return {}


# Reasoning is billed against the output cap on hosted models. A cap sized for
# the visible answer alone can be used up before any answer is written.
_REASONING_OUTPUT_FLOOR = 4096
_HOSTED_REASONING_PROVIDERS = frozenset({
    "openai", "openrouter", "openrouter-key", "gemini", "groq", "deepseek", "xai", "together",
})
_COMPLETION_TOKEN_PROVIDERS = frozenset({"openai", "xai", "groq"})


def _output_token_limit(provider: str | None, limit: Any) -> int | None:
    if not isinstance(limit, int) or limit <= 0:
        return None
    if (provider or "").strip().lower() in _HOSTED_REASONING_PROVIDERS:
        return max(limit, _REASONING_OUTPUT_FLOOR)
    return limit


def _provider_error_fields(exc: BaseException) -> tuple[str, str, str]:
    """Return the parameter, code and message of a structured provider error."""
    body = getattr(exc, "body", None)
    if isinstance(body, list) and body:
        body = body[0]
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        body = body["error"]
    body = body if isinstance(body, dict) else {}
    return (str(body.get("param") or ""), str(body.get("code") or ""),
            str(body.get("message") or body.get("detail") or exc))


def _rejected_parameter(exc: BaseException, sent: Any) -> str | None:
    """Name the parameter that a provider refused as unsupported, if it was sent.

    A value that is only out of range is a real error and is never hidden.
    """
    if getattr(exc, "status_code", None) not in {400, 422}:
        return None
    param, code, message = _provider_error_fields(exc)
    lowered = message.lower()
    # Prompt reuse only saves money, so any refusal that names it is enough to leave it out.
    if "cache_control" in sent and (param.startswith("cache_control") or "cache_control" in lowered):
        return "cache_control"
    unsupported = code in {"unsupported_parameter", "unsupported_value", "unknown_parameter"} or any(
        marker in lowered for marker in (
            "unsupported", "not supported", "not support", "unknown parameter", "unknown name",
            "unrecognized", "extra inputs are not permitted", "extra_forbidden", "must be passed back"))
    if not unsupported:
        return None
    param = param.split(".", 1)[0]
    if param:
        return param if param in sent else None
    # The refused name comes first. A suggested replacement follows it.
    named = [(position, -len(name), name) for name in sent if (position := lowered.find(name)) >= 0]
    return min(named)[2] if named else None


_LEGACY_THINKING_MODELS = (
    "claude-3", "haiku-4-5", "sonnet-4-5", "opus-4-5", "opus-4-1", "opus-4-0", "opus-4-2025",
    "sonnet-4-0", "sonnet-4-2025",
)


def _anthropic_uses_legacy_thinking(model: str) -> bool:
    return any(name in model.strip().lower() for name in _LEGACY_THINKING_MODELS)


def _anthropic_default_max_tokens(model: str) -> int:
    """Room for thinking and the answer together, within what the SDK sends without streaming."""
    if "claude-3" in model.strip().lower():
        return 4096
    return 8192 if _anthropic_uses_legacy_thinking(model) else 16000


def _anthropic_thinking_kwargs(effort: str | None, max_tokens: int, model: str = "") -> dict[str, Any]:
    effort = _normalize_reasoning_effort(effort)
    if effort is None:
        return {}
    if not _anthropic_uses_legacy_thinking(model):
        return {"thinking": {"type": "adaptive"}, "output_config": {"effort": effort}}
    budget = {"low": 1024, "medium": 2048, "high": 3072}[effort]
    if max_tokens <= budget:
        budget = max(1024, max_tokens - 512)
    if budget < 1024 or max_tokens <= budget:
        return {}
    return {"thinking": {"type": "enabled", "budget_tokens": budget}}


class ToolArgumentsDecodeError(ValueError):
    """Safe protocol diagnostics; raw arguments never become executable input."""

    def __init__(self, code: str, arguments: Any, *, offset: int | None = None):
        import hashlib
        self.diagnostic = {"code": code}
        if isinstance(arguments, str):
            self.diagnostic.update(argument_chars=len(arguments),
                argument_digest=hashlib.sha256(arguments.encode()).hexdigest())
        if offset is not None:
            self.diagnostic["offset"] = offset
        super().__init__(code)


def parse_tool_arguments(arguments: Any) -> dict[str, Any]:
    if isinstance(arguments, dict):
        return dict(arguments)
    if not isinstance(arguments, str):
        raise ToolArgumentsDecodeError("expected_object", arguments)
    try:
        parsed = json.loads(arguments or "{}")
    except json.JSONDecodeError as exc:
        raise ToolArgumentsDecodeError("invalid_json", arguments, offset=exc.pos) from None
    if not isinstance(parsed, dict):
        raise ToolArgumentsDecodeError("expected_object", arguments)
    return parsed


def _tool_use_block(call_id: str, name: str, arguments: Any) -> dict[str, Any]:
    try:
        return {"type": "tool_use", "id": call_id, "name": name,
                "input": parse_tool_arguments(arguments)}
    except ToolArgumentsDecodeError as exc:
        return {"type": "tool_use", "id": call_id, "name": name,
                "input": {}, "input_error": exc.diagnostic}


def _joined_text(parts: Any) -> str:
    return "".join(str(part.get("text") or "") for part in parts or ()
                   if isinstance(part, dict) and part.get("type") == "text")


@dataclass(slots=True)
class OpenAIChatCompletionsModelClient(ModelHealthSource):
    """OpenAI chat-completions adapter that speaks the internal orchestrator protocol."""

    client: Any
    model: str
    provider: str | None = None
    max_tokens: int | None = None
    reasoning_effort: str | None = None
    # Parameters each model refused, shared by every clone of this connection.
    _refused: dict[str, frozenset[str]] = field(default_factory=dict, repr=False, compare=False)
    # How often in a row a model failed to send an answer form in pieces, shared the same way.
    _piece_failures: dict[str, int] = field(default_factory=dict, repr=False, compare=False)

    @staticmethod
    def _serialize_text_content(content: Any) -> str:
        if content is None:
            return ""
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts: list[str] = []
            for block in content:
                if not isinstance(block, dict):
                    continue
                block_type = block.get("type")
                if block_type == "text":
                    text = block.get("text")
                    if isinstance(text, str):
                        parts.append(text)
                elif block_type == "tool_result":
                    result_content = block.get("content")
                    if isinstance(result_content, list):
                        parts.append(OpenAIChatCompletionsModelClient._serialize_text_content(result_content))
                    elif isinstance(result_content, str):
                        parts.append(result_content)
                    else:
                        parts.append(json.dumps(result_content, ensure_ascii=False, default=str))
            return "".join(parts)
        return str(content)

    @staticmethod
    def _serialize_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        system_parts: list[str] = []
        serialized: list[dict[str, Any]] = []
        for message in messages:
            role = message.get("role")
            content = message.get("content")
            if role in {"system", "developer"}:
                text = OpenAIChatCompletionsModelClient._serialize_text_content(content).strip()
                if text:
                    system_parts.append(text)
                continue
            if role == "user":
                if isinstance(content, list):
                    content_parts: list[dict[str, Any]] = []
                    for block in content:
                        if not isinstance(block, dict):
                            continue
                        if block.get("type") == "text":
                            text = block.get("text")
                            if isinstance(text, str):
                                content_parts.append({"type": "text", "text": text})
                        elif block.get("type") == "image":
                            data_url = _image_block_data_url(block)
                            if data_url:
                                content_parts.append({"type": "image_url", "image_url": {"url": data_url}})
                        elif block.get("type") == "tool_result":
                            tool_call_id = block.get("tool_use_id")
                            if not isinstance(tool_call_id, str) or not tool_call_id:
                                continue
                            result_content = block.get("content")
                            serialized.append(
                                {
                                    "role": "tool",
                                    "tool_call_id": tool_call_id,
                                    "content": OpenAIChatCompletionsModelClient._serialize_text_content(result_content),
                                }
                            )
                    if content_parts:
                        serialized.append({"role": "user", "content": content_parts})
                else:
                    serialized.append({"role": "user", "content": OpenAIChatCompletionsModelClient._serialize_text_content(content)})
                continue
            if role == "assistant":
                tool_calls: list[dict[str, Any]] = []
                text_parts: list[str] = []
                native_reasoning: list[str] = []
                if isinstance(content, list):
                    for block in content:
                        if not isinstance(block, dict):
                            continue
                        block_type = block.get("type")
                        if block_type == "text":
                            text = block.get("text")
                            if isinstance(text, str):
                                text_parts.append(text)
                        elif block_type == "thinking" and block.get("provider_field") == "reasoning_content":
                            text = block.get("text")
                            if isinstance(text, str):
                                native_reasoning.append(text)
                        elif block_type == "tool_use":
                            tool_name = block.get("name")
                            tool_use_id = block.get("id")
                            tool_input = block.get("input")
                            if not isinstance(tool_name, str) or not isinstance(tool_use_id, str):
                                continue
                            tool_calls.append(
                                {
                                    "id": tool_use_id,
                                    "type": "function",
                                    "function": {
                                        "name": tool_name,
                                        "arguments": json.dumps(tool_input or {}, ensure_ascii=False, default=str),
                                    },
                                    **({"extra_content": block["extra_content"]}
                                       if isinstance(block.get("extra_content"), dict) else {}),
                                }
                            )
                else:
                    text_content = OpenAIChatCompletionsModelClient._serialize_text_content(content)
                    if text_content:
                        text_parts.append(text_content)
                assistant_message: dict[str, Any] = {"role": "assistant"}
                if text_parts:
                    assistant_message["content"] = "".join(text_parts)
                elif not tool_calls:
                    assistant_message["content"] = ""
                if tool_calls:
                    assistant_message["tool_calls"] = tool_calls
                    if native_reasoning:
                        assistant_message["reasoning_content"] = "".join(native_reasoning)
                serialized.append(assistant_message)
                continue
            if role == "tool":
                serialized.append(
                    {
                        "role": "tool",
                        "tool_call_id": message.get("tool_call_id"),
                        "content": OpenAIChatCompletionsModelClient._serialize_text_content(content),
                    }
                )
                continue
            serialized.append({"role": role, "content": OpenAIChatCompletionsModelClient._serialize_text_content(content)})
        system_messages = [{"role": "system", "content": "\n\n".join(system_parts)}] if system_parts else []
        return [*system_messages, *serialized]

    @staticmethod
    def _serialize_tool_definitions(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
        serialized_tools: list[dict[str, Any]] = []
        for tool in tools:
            if not isinstance(tool, dict):
                continue
            name = tool.get("name")
            if not isinstance(name, str) or not name:
                continue
            tool = _root_rules_in_description(tool)
            description = tool.get("description")
            input_schema = tool.get("input_schema")
            if not isinstance(input_schema, dict):
                input_schema = {"type": "object", "properties": {}, "additionalProperties": True}
            serialized_tools.append(
                {
                    "type": "function",
                    "function": {
                        "name": name,
                        "description": description if isinstance(description, str) else "",
                        "parameters": input_schema,
                    },
                }
            )
        return serialized_tools

    @staticmethod
    def _content_blocks_from_choice(choice: Any) -> tuple[str, list[dict[str, Any]]]:
        message = getattr(choice, "message", None)
        finish_reason = getattr(choice, "finish_reason", None)
        tool_calls = getattr(message, "tool_calls", None) or []
        native_reasoning = getattr(message, "reasoning_content", None)
        text = getattr(message, "content", None)
        # A thinking Mistral model answers with a list of parts instead of a text.
        parts = [part for part in text if isinstance(part, dict)] if isinstance(text, list) else []
        thinking_text = native_reasoning if isinstance(native_reasoning, str) else (
            getattr(message, "reasoning", None) or getattr(message, "thinking", None)
            or "".join(_joined_text(part.get("thinking")) for part in parts if part.get("type") == "thinking"))
        thinking_blocks = (
            [{"type": "thinking", "text": thinking_text,
              **({"provider_field": "reasoning_content"} if isinstance(native_reasoning, str) else {})}]
            if isinstance(thinking_text, str) and (thinking_text.strip() or (tool_calls and isinstance(native_reasoning, str)))
            else []
        )
        if tool_calls:
            blocks: list[dict[str, Any]] = [*thinking_blocks]
            for tool_call in tool_calls:
                function = getattr(tool_call, "function", None)
                if function is None:
                    continue
                name = getattr(function, "name", None)
                call_id = getattr(tool_call, "id", None)
                arguments = getattr(function, "arguments", "{}")
                if not isinstance(name, str) or not isinstance(call_id, str):
                    continue
                tool_block = _tool_use_block(call_id, name, arguments)
                # Gemini signs its calls here and requires the signature back.
                extra_content = getattr(tool_call, "extra_content", None)
                if isinstance(extra_content, dict) and extra_content:
                    tool_block["extra_content"] = extra_content
                blocks.append(tool_block)
            if blocks:
                return "tool_use", blocks
        text_value = _joined_text(parts) if isinstance(text, list) else "" if text is None else str(text)
        text_blocks = [{"type": "text", "text": text_value}] if text_value else []
        return "end_turn", [*thinking_blocks, *text_blocks]

    def _provider_messages(self, rows: list[dict[str, Any]], *, has_tools: bool) -> list[dict[str, Any]]:
        """Apply the history rules that only one provider has."""
        provider = (self.provider or "").strip().lower()
        gemini = provider == "gemini"
        # Gemini 3 and later refuse a call from another model unless it is marked.
        mark_unsigned = gemini and not self.model.strip().lower().removeprefix("models/").startswith("gemini-2")
        projected = []
        for row in rows:
            if row.get("role") == "assistant":
                row = dict(row)
                if row.get("tool_calls"):
                    calls = [dict(call) for call in row["tool_calls"]]
                    if not gemini:
                        for call in calls:
                            call.pop("extra_content", None)
                    elif mark_unsigned and "extra_content" not in calls[0]:
                        calls[0]["extra_content"] = {
                            "google": {"thought_signature": "skip_thought_signature_validator"}}
                    row["tool_calls"] = calls
                if provider == "deepseek" and has_tools:
                    # DeepSeek needs this field on every earlier reply once tools are offered.
                    row.setdefault("reasoning_content", "")
            projected.append(row)
        return projected

    def _send(self, call: Callable[..., Any], kwargs: dict[str, Any]) -> Any:
        """Send once, and adapt only when the provider refuses an optional parameter."""
        def adapt(request: dict[str, Any], name: str) -> dict[str, Any] | None:
            request = dict(request)
            if name == "reasoning_content":
                request.pop("reasoning_effort", None)
                return {**request, "extra_body": {"thinking": {"type": "disabled"}}}
            if name not in request:
                return None
            value = request.pop(name)
            swap = {"max_tokens": "max_completion_tokens", "max_completion_tokens": "max_tokens"}.get(name)
            if swap and swap not in refused:
                request[swap] = value
            return request

        optional = {"max_tokens", "max_completion_tokens", "max_output_tokens", "reasoning_effort",
                    "reasoning", "extra_body", "tool_choice", "parallel_tool_calls", "prompt_cache_key"}
        known = self._refused.get(self.model, frozenset())
        refused: set[str] = set(known)
        for name in sorted(known):
            kwargs = adapt(kwargs, name) or kwargs
        while True:
            try:
                response = call(**kwargs)
            except Exception as exc:
                sent = optional.intersection(kwargs)
                if "reasoning" in (kwargs.get("extra_body") or {}):
                    sent.add("reasoning")
                if any("reasoning_content" in row for row in kwargs.get("messages") or ()):
                    sent.add("reasoning_content")
                name = _rejected_parameter(exc, sent)
                if name == "reasoning" and "reasoning" not in kwargs:
                    name = "extra_body"
                if name is None or name in refused:
                    raise
                refused.add(name)
                adapted = adapt(kwargs, name)
                if adapted is None:
                    raise
                logger.info("Provider refused optional parameter %s for model %s; retrying without it",
                            name, self.model)
                kwargs = adapted
                continue
            learned = frozenset(refused - {"reasoning_content"})
            if learned != known:
                self._refused[self.model] = learned
            return response

    def _create_response(self, client: Any, *, rows: list[dict[str, Any]], tools: list[dict[str, Any]],
                         limit: int | None, timeout: float | None = None) -> dict[str, Any]:
        """Call OpenAI's Responses API.

        Chat Completions refuses function tools together with reasoning on
        current GPT models. Responses accepts both.
        """
        rules = list(filter(None, (
            self._serialize_text_content(row.get("content")).strip()
            for row in rows if row.get("role") in {"system", "developer"})))
        converted = CodexResponsesModelClient._to_tools([_root_rules_in_description(tool) for tool in tools if isinstance(tool, dict)])
        steady = _SteadyRequest(self.provider or "openai", self.model, rules, CodexResponsesModelClient._to_input(
            [row for row in rows if row.get("role") not in {"system", "developer"}]), converted,
            plain_rules="\n\n".join(rules))
        kwargs: dict[str, Any] = {"model": self.model, "store": False, **steady.fields()}
        if limit:
            kwargs["max_output_tokens"] = limit
        if effort := _normalize_reasoning_effort(self.reasoning_effort):
            kwargs["reasoning"] = {"effort": effort}
        if converted:
            kwargs["parallel_tool_calls"] = True
        key = _prompt_profile(self.provider, self.model, "\n\n".join(rules), kwargs.get("tools") or [], account=[
            getattr(self.client, "organization", None), getattr(self.client, "project", None)])
        if key:
            kwargs["prompt_cache_key"] = key
        _profile_payload(kwargs)

        def refused(exc: BaseException, **options: Any) -> bool:
            return (getattr(exc, "status_code", None) in {400, 422}
                    and steady.leave_out(_provider_error_fields(exc)[2] + " " + _provider_error_fields(exc)[0], **options))

        def rebuilt() -> dict[str, Any]:
            request = {**{name: value for name, value in kwargs.items()
                          if name not in {"instructions", "input", "tools", "tool_choice"}}, **steady.fields()}
            _profile_payload(request)
            return request

        def call(**request: Any) -> Any:
            from nullion.answer_stream import responses_api

            try:
                return _in_pieces(client, lambda used: used.responses.create, request, responses_api, extra={},
                                  failures=self._piece_failures, model=self.model, timeout=timeout)
            except Exception as exc:
                if refused(exc, named_only=True):
                    raise _SteadyStartRefused() from exc
                raise

        while True:
            try:
                response = self._send(call, kwargs)
                break
            except _SteadyStartRefused:
                kwargs = rebuilt()
            except Exception as exc:
                if not refused(exc):
                    raise
                kwargs = rebuilt()
        steady.accepted()
        _profile_start(steady)
        data = response if isinstance(response, dict) else response.model_dump(mode="json")
        result = CodexResponsesModelClient._parse(data)
        steady.mark_calls(result["content"])
        completion = result["completion"]
        if completion.get("status") in {"failed", "cancelled"}:
            raise ModelClientResponseError(str(completion.get("error_code") or completion["status"]))
        if completion.get("status") == "incomplete":
            for block in result["content"]:
                if block.get("type") == "tool_use":
                    block.setdefault("input_error", {"code": "incomplete_response",
                        "completion_reason": completion.get("reason")})
        if usage := completion.get("usage"):
            result["usage"] = usage
        return result

    @observe_model_call
    @measure_model_usage
    def create(
        self,
        *,
        messages,
        tools,
        max_tokens: int | None = None,
        system: str | None = None,
        timeout: float | None = None,
        text_delta_callback: Callable[[str], None] | None = None,
    ):
        if text_delta_callback is not None:
            logger.debug("streaming_unavailable provider=openai_chat_completions model=%s", self.model)
        final_max_tokens = _output_token_limit(self.provider, self.max_tokens if max_tokens is None else max_tokens)
        client = self.client.with_options(timeout=timeout) if timeout and hasattr(self.client, "with_options") else self.client
        direct = getattr(getattr(self.client, "base_url", None), "host", None) == "api.openai.com"
        # Only attach `tools` / `tool_choice` when we actually have tools.
        # OpenRouter's provider routing treats `tool_choice="auto"` as a
        # required-feature signal — sending it with an empty tool list makes
        # it filter out providers that don't support function calling, which
        # surfaces as a confusing 404 "No allowed providers are available
        # for the selected model" for any model whose only providers happen
        # to lack tool support (e.g. mistralai/mistral-nemo on free tiers).
        messages_list = list(messages)
        if system:
            messages_list.insert(0, {"role": "system", "content": system})
        if direct and (self.provider or "").strip().lower() == "openai":
            return self._create_response(client, rows=_model_history(messages_list,
                max_chars=_chat_completions_input_budget_chars()), tools=list(tools), limit=final_max_tokens,
                timeout=timeout)
        serialized_messages = _model_history(messages_list, serialize=self._serialize_messages,
            max_chars=_chat_completions_input_budget_chars(), hard_text_limit=True)
        serialized_tools = self._serialize_tool_definitions(list(tools))
        serialized_messages = self._provider_messages(serialized_messages, has_tools=bool(serialized_tools))
        kwargs: dict[str, Any] = {
            "model": self.model,
            "messages": serialized_messages,
        }
        if final_max_tokens:
            kwargs["max_completion_tokens" if (self.provider or "").strip().lower() in _COMPLETION_TOKEN_PROVIDERS
                   else "max_tokens"] = final_max_tokens
        kwargs.update(_chat_reasoning_kwargs(self.provider, self.model, self.reasoning_effort))
        if serialized_tools:
            kwargs["tools"] = serialized_tools
            kwargs["tool_choice"] = "auto"
        key = _prompt_profile(self.provider or "chat_completions", self.model,
            "\n".join(str(m["content"]) for m in serialized_messages if m["role"] == "system"),
            serialized_tools, account=[getattr(self.client, "organization", None), getattr(self.client, "project", None)]
            if direct else None)
        if key:
            kwargs["prompt_cache_key"] = key
        _profile_payload(kwargs)

        def call(**request: Any) -> Any:
            from nullion.answer_stream import chat_completions

            return _in_pieces(client, lambda used: used.chat.completions.create, request, chat_completions,
                              extra={"stream_options": {"include_usage": True}}, failures=self._piece_failures,
                              model=self.model, timeout=timeout)

        response = self._send(call, kwargs)
        choice = response.choices[0]
        stop_reason, content = self._content_blocks_from_choice(choice)
        result = {"stop_reason": stop_reason, "content": content}
        if usage := getattr(response, "usage", None):
            details = getattr(usage, "prompt_tokens_details", None)
            result["usage"] = {
                "input_tokens": getattr(usage, "prompt_tokens", None),
                "output_tokens": getattr(usage, "completion_tokens", None),
                "total_tokens": getattr(usage, "total_tokens", None),
                "cached_input_tokens": getattr(details, "cached_tokens", None),
            }
        if getattr(choice, "finish_reason", None) == "length":
            result["completion"] = {"status": "incomplete", "reason": "max_output_tokens"}
        return result


@dataclass(slots=True)
class AnthropicMessagesModelClient(ModelHealthSource):
    """Anthropic Messages API adapter that speaks the internal orchestrator protocol."""

    provider: ClassVar[str] = "anthropic"

    client: Any
    model: str
    max_tokens: int | None = None
    reasoning_effort: str | None = None
    # Models that refused text reuse, shared by every clone of this connection.
    _without_reuse: set[str] = field(default_factory=set, repr=False, compare=False)
    # How often in a row a model failed to send an answer form in pieces, shared the same way.
    _piece_failures: dict[str, int] = field(default_factory=dict, repr=False, compare=False)

    @staticmethod
    def _text_from_content(content: Any) -> str:
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts = [
                block.get("text", "")
                for block in content
                if isinstance(block, dict) and block.get("type") == "text"
            ]
            return "\n".join(part for part in parts if part)
        return str(content or "")

    @staticmethod
    def _serialize_messages(messages: list[dict[str, Any]]) -> tuple[str | None, list[dict[str, Any]]]:
        system_parts: list[str] = []
        serialized: list[dict[str, Any]] = []
        for message in messages:
            role = message.get("role")
            content = message.get("content")
            if role == "system":
                text = AnthropicMessagesModelClient._text_from_content(content)
                if text:
                    system_parts.append(text)
                continue
            if role not in {"user", "assistant"}:
                continue
            if isinstance(content, list):
                # Reasoning is stored without its signature, and Anthropic only
                # accepts signed blocks. Omitting them all is allowed.
                content = [
                    {key: block[key] for key in ("type", "id", "name", "input", "cache_control") if key in block}
                    if isinstance(block, dict) and block.get("type") == "tool_use" else block
                    for block in content
                    if not (isinstance(block, dict) and block.get("type") in {"thinking", "redacted_thinking"})
                ]
            serialized.append({"role": role, "content": content if isinstance(content, list) else AnthropicMessagesModelClient._text_from_content(content)})
        system = "\n\n".join(system_parts) if system_parts else None
        return system, serialized

    @staticmethod
    def _serialize_tool_definitions(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
        serialized_tools: list[dict[str, Any]] = []
        for tool in tools:
            if not isinstance(tool, dict):
                continue
            name = tool.get("name")
            if not isinstance(name, str) or not name:
                continue
            tool = _root_rules_in_description(tool)
            input_schema = tool.get("input_schema")
            if not isinstance(input_schema, dict):
                input_schema = {"type": "object", "properties": {}}
            serialized_tools.append(
                {
                    "name": name,
                    "description": tool.get("description", "") if isinstance(tool.get("description"), str) else "",
                    "input_schema": input_schema,
                }
            )
        return serialized_tools

    @staticmethod
    def _parse_response(response: Any) -> dict[str, Any]:
        content_blocks: list[dict[str, Any]] = []
        for block in getattr(response, "content", []) or []:
            block_type = getattr(block, "type", None)
            if block_type == "text":
                content_blocks.append({"type": "text", "text": getattr(block, "text", "")})
            elif block_type in {"thinking", "redacted_thinking"}:
                text = getattr(block, "thinking", None) or getattr(block, "text", None)
                if isinstance(text, str) and text.strip():
                    content_blocks.append({"type": "thinking", "text": text})
            elif block_type == "tool_use":
                content_blocks.append(
                    {
                        "type": "tool_use",
                        "id": getattr(block, "id", ""),
                        "name": getattr(block, "name", ""),
                        "input": _coerce_tool_input(getattr(block, "input", {}) or {}),
                    }
                )
        result = {
            "stop_reason": "tool_use" if getattr(response, "stop_reason", None) == "tool_use" else "end_turn",
            "content": content_blocks,
        }
        if getattr(response, "stop_reason", None) == "max_tokens":
            result["completion"] = {"status": "incomplete", "reason": "max_output_tokens"}
        if usage := getattr(response, "usage", None):
            # The provider reports fresh input, reads and writes separately.
            # An absent counter does not establish a zero cache hit count.
            counts = {target: count for target, attr in (
                ("input_tokens", "input_tokens"), ("output_tokens", "output_tokens"),
                ("cached_input_tokens", "cache_read_input_tokens"),
                ("cache_write_tokens", "cache_creation_input_tokens"),
            ) if type(count := getattr(usage, attr, None)) is int and count >= 0}
            if "input_tokens" in counts:
                counts["input_tokens"] += counts.get("cached_input_tokens", 0) + counts.get("cache_write_tokens", 0)
                if "output_tokens" in counts:
                    counts["total_tokens"] = counts["input_tokens"] + counts["output_tokens"]
            result["usage"] = counts
        return result

    @observe_model_call
    @measure_model_usage
    def create(
        self,
        *,
        messages,
        tools,
        max_tokens: int | None = None,
        system: str | None = None,
        timeout: float | None = None,
        text_delta_callback: Callable[[str], None] | None = None,
    ):
        if text_delta_callback is not None:
            logger.debug("streaming_unavailable provider=anthropic_messages model=%s", self.model)
        extracted_system, serialized_messages = self._serialize_messages(_model_history(messages))
        system_text = "\n\n".join(dict.fromkeys(text for text in (system, extracted_system) if text))
        final_max_tokens = self.max_tokens if max_tokens is None else max_tokens
        effective_max_tokens = (max(final_max_tokens, 0) if isinstance(final_max_tokens, int)
                                else _anthropic_default_max_tokens(self.model))
        if effective_max_tokens and not _anthropic_uses_legacy_thinking(self.model):
            effective_max_tokens = max(effective_max_tokens, _REASONING_OUTPUT_FLOOR)
        kwargs: dict[str, Any] = {
            "model": self.model,
            "messages": serialized_messages,
            "max_tokens": effective_max_tokens,
        }
        kwargs.update(_anthropic_thinking_kwargs(self.reasoning_effort, effective_max_tokens, self.model))
        if system_text:
            kwargs["system"] = system_text
        serialized_tools = self._serialize_tool_definitions(list(tools))
        if serialized_tools:
            kwargs["tools"] = serialized_tools
            # Tool work sends the same growing history again. Claude only reuses it when asked.
            # A call without tools is usually the last one, and storing it costs extra.
            # extra_body also works with SDK versions that don't know the field yet.
            if self.model not in self._without_reuse:
                kwargs["extra_body"] = {"cache_control": {"type": "ephemeral"}}
        client = self.client.with_options(timeout=timeout) if timeout and hasattr(self.client, "with_options") else self.client
        _prompt_profile(self.provider, self.model, system_text, serialized_tools)
        _profile_payload(kwargs)
        from nullion.answer_stream import anthropic_messages

        while True:
            try:
                response = _in_pieces(client, lambda used: used.messages.create, kwargs, anthropic_messages, failures=self._piece_failures,
                    model=self.model, timeout=timeout, extra={"tools": [
                        {**tool, "eager_input_streaming": True} for tool in serialized_tools]} if serialized_tools else {})
                break
            except Exception as exc:
                reasoning = {"thinking", "output_config"}.intersection(kwargs)
                optional = reasoning | set(kwargs.get("extra_body") or ())
                refused = _rejected_parameter(exc, optional | ({"effort"} if reasoning else set()))
                if refused is None:
                    raise
                dropped = {"extra_body"} if refused == "cache_control" else reasoning
                if refused == "cache_control":
                    self._without_reuse.add(self.model)
                logger.info("Anthropic refused %s for model %s; retrying without it", refused, self.model)
                kwargs = {key: value for key, value in kwargs.items() if key not in dropped}
        return self._parse_response(response)


@dataclass(slots=True)
class CodexResponsesModelClient(ModelHealthSource):
    """Model client for ChatGPT Codex OAuth.

    Calls chatgpt.com/backend-api/codex/responses using a Codex OAuth JWT.
    Uses ChatGPT Plus/Pro quota instead of OpenAI API billing credits.
    """

    provider: ClassVar[str] = "codex"
    ends_when_silent: ClassVar[bool] = True  # Follows model_silence_limit.

    api_key: str          # Codex OAuth JWT
    account_id: str       # chatgpt_account_id from the JWT
    model: str            # Required — caller must pass an explicit model name.
    #                       (Removed the implicit "gpt-5.5" default so the
    #                       runtime never silently picks a vendor model.)

    _ENDPOINT: str = "https://chatgpt.com/backend-api/codex/responses"
    max_tokens: int | None = None
    reasoning_effort: str | None = None
    refresh_token: str | None = None
    _http: SharedHttpClient = field(default_factory=SharedHttpClient, repr=False, compare=False)

    def close(self) -> None:
        """Close the pool shared by this client and its model variants."""
        self._http.close()

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.api_key}",
            "ChatGPT-Account-Id": self.account_id,
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0",
        }

    def _refresh_access_token_after_401(self) -> bool:
        refresh_token = self.refresh_token.strip() if isinstance(self.refresh_token, str) else ""
        try:
            refreshed = _refresh_codex_oauth_with_recovery(
                self.api_key,
                (refresh_token,) if refresh_token else (),
            )
        except ModelClientConfigurationError as exc:
            if not refresh_token:
                return False
            raise CodexSignInError(str(exc)) from exc
        account_id = _extract_chatgpt_account_id(refreshed.access_token)
        if not account_id:
            raise CodexSignInError(
                "Codex OAuth refresh returned an access token without a ChatGPT account claim. "
                "Re-run `nullion-auth` to sign in again."
            )
        self.api_key = refreshed.access_token
        self.account_id = account_id
        if refreshed.refresh_token:
            self.refresh_token = refreshed.refresh_token
        return True

    def _renew_or_raise(self, resp, *, may_renew: bool) -> None:
        """Return after renewing an expired sign-in, so the request can be sent again. Raise any other refusal."""
        detail = " ".join(resp.read().decode("utf-8", errors="replace").split())
        if (resp.status_code == 401 and may_renew and _codex_token_refreshable_response(detail)
                and self._refresh_access_token_after_401()):
            logger.info("Recovered Codex OAuth credentials after an authentication error; retrying request once")
            return
        if resp.status_code == 429 and (used_up := _codex_usage_limit(detail)):
            raise used_up
        if len(detail) > 500:
            detail = detail[:497].rstrip() + "..."
        error_type = CodexSignInError if resp.status_code == 401 else ModelClientConfigurationError
        error = error_type(f"Codex Responses request failed with HTTP {resp.status_code}: {detail or resp.reason_phrase}")
        error.status_code = resp.status_code
        raise error

    @measure_model_usage
    def create_image(self, *, messages: list[dict[str, Any]], size: str | None = None, output_format: str = "png",
                     timeout: float = 110.0) -> dict[str, Any]:
        """Make one picture with the plan's own image tool. The chat model only passes the request on.

        Nothing is sent twice, because every picture uses up part of the plan. Only an expired sign-in,
        which OpenAI turns down before any work, is renewed and asked again.
        """
        if _httpx is None:  # pragma: no cover
            raise ModelClientConfigurationError("httpx package is not installed")
        tool = {"type": "image_generation", "output_format": output_format, **({"size": size} if size else {})}
        body = {"model": self.model, "store": False, "stream": True, "tools": [tool],
                "tool_choice": {"type": "image_generation"}, "input": self._to_input(messages),
                "instructions": "Make exactly the picture the person describes, or the change they ask for."}
        deadline = _time.monotonic() + timeout
        for attempt in range(2):
            client = self._http.get(lambda: _httpx.Client(timeout=timeout, limits=http_pool_limits()))
            with client.stream("POST", self._ENDPOINT, json=body, headers=self._headers(),
                               timeout=max(0.1, deadline - _time.monotonic())) as resp:
                if resp.status_code >= 400:
                    self._renew_or_raise(resp, may_renew=attempt == 0)
                    continue
                return self._read_image(_deadline_response_lines(resp, deadline))
        raise ModelClientResponseError("empty_response")  # pragma: no cover - the second pass returns or raises

    def _read_image(self, lines: Iterator[str]) -> dict[str, Any]:
        image, texts, final = None, [], {}

        def keep(item) -> None:
            nonlocal image
            if item.get("type") == "image_generation_call" and item.get("result"):
                image = item["result"]
            elif item.get("type") == "message":
                texts.extend(part["text"] for part in item.get("content") or () if part.get("text"))

        for line in lines:
            if not line.startswith("data:") or (data := line[5:].strip()) == "[DONE]":
                continue
            try:
                event = json.loads(data)
            except ValueError:
                continue
            kind = event.get("type")
            if kind == "response.output_item.done":
                keep(event.get("item") or {})
            elif kind == "error":
                final = {"status": "failed", "error": event}
            elif kind in {"response.completed", "response.incomplete", "response.failed", "response.cancelled"}:
                final = {"status": kind.split(".", 1)[1], **(event.get("response") or {})}
            if final:
                break
        if image is None and (output := final.get("output")):
            # Some streams bring the finished items only with their last event. It repeats any sentence before it.
            texts.clear()
            for item in output:
                keep(item)
        completion = self._completion_metadata(final)
        if image is None:
            code = str(completion.get("error_code") or "")
            if code == "usage_limit_reached":
                raise ModelUsageLimitError()
            error = final.get("error")
            told = error.get("message") if isinstance(error, dict) else None
            if reason := " ".join(" ".join(texts or [str(told or "")]).split())[:300]:
                raise ModelClientConfigurationError(f"OpenAI made no picture: {reason}")
            raise ModelClientResponseError(code or "no_image")
        usage = completion.setdefault("usage", {})
        drawn = ((final.get("tool_usage") or {}).get("image_gen") or {})
        for key in ("input_tokens", "output_tokens", "total_tokens"):
            # The picture's own tokens are reported apart from the chat model's.
            if type(usage.get(key)) is int and type(drawn.get(key)) is int:
                usage[key] += drawn[key]
        return {"image": base64.b64decode(image), "completion": completion}

    @staticmethod
    def _to_input(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Convert orchestrator messages → Responses API input.

        The ChatGPT/Codex Responses endpoint accepts prior tool calls and tool
        outputs as top-level input items, not as nested assistant/user message
        content blocks. See the OpenAI Responses tool-calling flow where callers
        append `response.output` items and then `function_call_output` items back
        into the next `input` list.
        """
        tool_result_ids: set[str] = set()
        for msg in messages:
            content = msg.get("content")
            if msg.get("role") != "user" or not isinstance(content, list):
                continue
            for block in content:
                if not isinstance(block, dict) or block.get("type") != "tool_result":
                    continue
                tool_call_id = block.get("tool_use_id")
                if isinstance(tool_call_id, str) and tool_call_id:
                    tool_result_ids.add(tool_call_id)

        out: list[dict[str, Any]] = []
        for msg in messages:
            role = msg.get("role")
            content = msg.get("content")
            if role == "user":
                if isinstance(content, list):
                    text_parts: list[str] = []
                    def flush_user_text() -> None:
                        text = "".join(text_parts)
                        if text:
                            out.append({"role": "user", "content": text})
                        text_parts.clear()

                    for block in content:
                        if not isinstance(block, dict):
                            continue
                        if block.get("type") == "text":
                            text_parts.append(str(block.get("text", "") or ""))
                        elif block.get("type") == "image":
                            flush_user_text()
                            data_url = _image_block_data_url(block)
                            if data_url:
                                out.append(
                                    {
                                        "role": "user",
                                        "content": [{"type": "input_image", "image_url": data_url}],
                                    }
                                )
                        elif block.get("type") == "tool_result":
                            flush_user_text()
                            raw = block.get("content", "")
                            text_val = raw if isinstance(raw, str) else (
                                " ".join(b.get("text", "") for b in raw if isinstance(b, dict)) if isinstance(raw, list) else str(raw)
                            )
                            call_id = block.get("tool_use_id", "")
                            if call_id:
                                out.append({
                                    "type": "function_call_output",
                                    "call_id": call_id,
                                    "output": text_val,
                                })
                    flush_user_text()
                else:
                    out.append({"role": "user", "content": str(content or "")})
            elif role == "assistant":
                if isinstance(content, list):
                    text_parts: list[str] = []
                    has_tool_use = any(isinstance(block, dict) and block.get("type") == "tool_use" for block in content)

                    def flush_assistant_text(*, before_tool_use: bool = False) -> None:
                        text = "".join(text_parts)
                        if text and (not has_tool_use or before_tool_use):
                            out.append({"role": "assistant", "content": text})
                        text_parts.clear()

                    for block in content:
                        if not isinstance(block, dict):
                            continue
                        if block.get("type") == "text":
                            text_parts.append(str(block.get("text", "") or ""))
                        elif block.get("type") == "tool_use":
                            flush_assistant_text(before_tool_use=True)
                            call_id = block.get("id", "")
                            # Approval resumes can carry an assistant tool call
                            # that was intentionally paused before a tool
                            # output existed. The Responses API rejects that
                            # history shape, so only replay tool calls that
                            # have a matching function_call_output.
                            if call_id and call_id in tool_result_ids:
                                out.append({
                                    "type": "function_call",
                                    "call_id": call_id,
                                    "name": block.get("name", ""),
                                    "arguments": json.dumps(block.get("input") or {}),
                                })
                    flush_assistant_text()
                else:
                    out.append({"role": "assistant", "content": str(content or "")})
        return out

    @staticmethod
    def _to_tools(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for t in tools:
            if not isinstance(t, dict):
                continue
            name = t.get("name")
            if not isinstance(name, str) or not name:
                continue
            schema = t.get("input_schema") or {"type": "object", "properties": {}}
            out.append({
                "type": "function",
                "name": name,
                "description": t.get("description", ""),
                "strict": False,
                "parameters": schema,
            })
        # Registry iteration order can change across requests. Keep the
        # provider's tool prefix deterministic without modifying any schema.
        return sorted(out, key=lambda tool: tool["name"])

    @staticmethod
    def _parse(data: dict[str, Any]) -> dict[str, Any]:
        """Parse Responses API output → orchestrator format."""
        content_blocks: list[dict[str, Any]] = []
        has_tool = False
        for item in data.get("output", []):
            itype = item.get("type")
            if itype == "message":
                for block in item.get("content", []):
                    if block.get("type") == "output_text":
                        content_blocks.append({"type": "text", "text": block.get("text", "")})
            elif itype in {"reasoning", "thinking"}:
                summary_parts: list[str] = []
                for block in item.get("summary", []) or item.get("content", []):
                    if not isinstance(block, dict):
                        continue
                    text = block.get("text") or block.get("summary")
                    if isinstance(text, str) and text.strip():
                        summary_parts.append(text.strip())
                if summary_parts:
                    content_blocks.append({"type": "thinking", "text": "\n".join(summary_parts)})
            elif itype == "function_call":
                has_tool = True
                call_id = item.get("call_id") or item.get("id", "")
                args = item.get("arguments", "{}")
                content_blocks.append(_tool_use_block(call_id, item.get("name", ""), args))
        stop_reason = "tool_use" if has_tool else "end_turn"
        return {"stop_reason": stop_reason, "content": content_blocks,
                "completion": CodexResponsesModelClient._completion_metadata(data)}

    @staticmethod
    def _completion_metadata(data: dict[str, Any]) -> dict[str, Any]:
        status = data.get("status")
        details = data.get("incomplete_details")
        usage = data.get("usage")
        metadata: dict[str, Any] = {}
        if status in {"completed", "incomplete", "failed", "cancelled"}:
            metadata["status"] = status
        error = data.get("error")
        code = error.get("code") if isinstance(error, dict) else None
        if isinstance(code, str) and code.isascii() and len(code) <= 100 and code.replace("_", "").isalnum():
            # Record the protocol code, never a provider payload or request text.
            metadata["error_code"] = code
        if isinstance(details, dict) and details.get("reason") in {"max_output_tokens", "content_filter"}:
            metadata["reason"] = details["reason"]
        if isinstance(usage, dict):
            metadata["usage"] = {key: usage[key] for key in ("input_tokens", "output_tokens", "total_tokens")
                                 if isinstance(usage.get(key), int)}
            input_details = usage.get("input_tokens_details")
            if isinstance(input_details, dict):
                # Provider cache writes are included in input, never add them to the total.
                for source, target in (("cached_tokens", "cached_input_tokens"),
                                       ("cache_write_tokens", "cache_write_tokens")):
                    count = input_details.get(source)
                    if type(count) is int and count >= 0:
                        metadata["usage"][target] = count
            output_details = usage.get("output_tokens_details")
            if isinstance(output_details, dict) and isinstance(output_details.get("reasoning_tokens"), int):
                metadata["usage"]["reasoning_tokens"] = output_details["reasoning_tokens"]
        return metadata

    @observe_model_call
    @measure_model_usage
    def create(
        self,
        *,
        messages: Any,
        tools: Any,
        max_tokens: int | None = None,
        system: str | None = None,
        timeout: float | None = None,
        text_delta_callback: Callable[[str], None] | None = None,
    ) -> dict[str, Any]:
        final_max_tokens = self.max_tokens if max_tokens is None else max_tokens
        if _httpx is None:  # pragma: no cover
            raise ModelClientConfigurationError("httpx package is not installed")

        # Extract system message → instructions; pass the rest as input
        messages_list = _model_history(messages)
        instructions_parts: list[str] = []
        if system:
            instructions_parts.append(system)
        non_system: list[dict[str, Any]] = []
        for msg in messages_list:
            if msg.get("role") == "system":
                c = msg.get("content", "")
                if isinstance(c, str):
                    instructions_parts.append(c)
                elif isinstance(c, list):
                    instructions_parts.append(
                        " ".join(b.get("text", "") for b in c if isinstance(b, dict) and b.get("type") == "text")
                    )
                else:
                    instructions_parts.append(str(c or ""))
            else:
                non_system.append(msg)
        rules = [text for part in instructions_parts if (text := part.strip())] or ["You are a helpful assistant."]
        converted_tools = self._to_tools(list(tools))
        steady = _SteadyRequest(self.provider, self.model, rules, self._to_input(non_system), converted_tools,
                                plain_rules=" ".join(instructions_parts).strip() or "You are a helpful assistant.")

        global _codex_refuses_token_limit
        body: dict[str, Any] = {
            "model": self.model,
            "store": False,
            "stream": True,
            "tool_choice": "auto",
            "parallel_tool_calls": True,
        }
        if isinstance(final_max_tokens, int) and final_max_tokens > 0 and not _codex_refuses_token_limit:
            body["max_output_tokens"] = final_max_tokens
        effort = _normalize_reasoning_effort(self.reasoning_effort)
        if effort:
            body["reasoning"] = {"effort": effort}
        # The default HTTP timeout also bounds the whole call, including retries.
        # A read timeout alone restarts after each incoming chunk.
        timeout_budget = float(timeout) if timeout and timeout > 0 else 120.0
        request_deadline = _time.monotonic() + timeout_budget

        def remaining_budget() -> float:
            remaining = request_deadline - _time.monotonic()
            if remaining <= 0:
                raise ModelClientTimeoutError("Codex Responses request exceeded timeout budget.")
            return remaining

        received_output = False
        silence = _silence_limit.get()

        def read_timeout():
            remaining = remaining_budget()
            return remaining if silence is None else _httpx.Timeout(remaining, read=min(silence, remaining))

        def _invoke(payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal received_output
            for attempt in range(2):
                text_parts: list[str] = []
                thinking_parts: list[str] = []
                tool_blocks: list[dict[str, Any]] = []
                completion: dict[str, Any] = {}
                terminal_content: list[dict[str, Any]] | None = None
                first_output_ms = None
                # track in-progress function call by item index
                fn_calls: dict[int, dict[str, Any]] = {}
                client = self._http.get(lambda: _httpx.Client(timeout=remaining_budget(), limits=http_pool_limits()))
                request_started = _time.monotonic()
                headers = self._headers()
                key = _prompt_profile(self.provider, self.model, " ".join(rules), payload.get("tools") or [],
                                      account=headers["ChatGPT-Account-Id"])
                if key:
                    headers["session-id"] = key
                    payload = {**payload, "prompt_cache_key": key}
                with client.stream("POST", self._ENDPOINT, json=payload, headers=headers, timeout=read_timeout()) as resp:
                    bound = _prompt_context.get()
                    if bound and bound.profile is not None:
                        length = getattr(getattr(resp, "request", None), "headers", {}).get("content-length")
                        if isinstance(length, str) and length.isdecimal():
                            bound.profile["payload_bytes"] = int(length)
                        if used := _used_allowance(getattr(resp, "headers", {})):
                            bound.profile["allowance"] = used
                    if resp.status_code >= 400:
                        self._renew_or_raise(resp, may_renew=attempt == 0)
                        continue
                    resp.raise_for_status()
                    _tell_argument_reader("start")
                    last_event = _time.monotonic()
                    for raw_line in _deadline_response_lines(resp, request_deadline):
                        line = raw_line.strip() if isinstance(raw_line, str) else raw_line.decode().strip()
                        if silence is not None and _time.monotonic() - last_event >= silence:
                            raise ModelClientTimeoutError("Codex Responses request sent nothing for too long.")
                        if not line.startswith("data:"):
                            continue
                        data_str = line[5:].lstrip()
                        if data_str == "[DONE]":
                            break
                        try:
                            ev = json.loads(data_str)
                        except Exception:
                            continue

                        etype = ev.get("type", "")
                        if etype.startswith("response."):
                            last_event = _time.monotonic()  # A sign that the connection is open is no progress.
                        if (first_output_ms is None and etype in {
                                "response.output_text.delta", "response.function_call_arguments.delta",
                        } and isinstance(ev.get("delta"), str) and ev["delta"]):
                            first_output_ms = round((_time.monotonic() - request_started) * 1000, 1)
                        if etype == "error":
                            completion = self._completion_metadata({"status": "failed", "error": ev})
                            break
                        if etype in {"response.completed", "response.incomplete", "response.failed", "response.cancelled"}:
                            terminal = ev.get("response")
                            terminal = dict(terminal) if isinstance(terminal, dict) else {}
                            terminal.setdefault("status", etype.split(".", 1)[1])
                            completion = self._completion_metadata(terminal)
                            if isinstance(terminal.get("output"), list) and terminal["output"]:
                                terminal_content = self._parse(terminal)["content"]
                            break

                        if etype == "response.output_text.delta":
                            delta = ev.get("delta", "")
                            text_parts.append(delta)
                            received_output |= bool(delta)
                            _tell_argument_reader("feed", None, delta)
                            if text_delta_callback is not None and delta:
                                try:
                                    text_delta_callback(delta)
                                except Exception:
                                    logger.debug("Codex Responses text delta callback failed", exc_info=True)
                        elif etype in {
                            "response.reasoning_summary_text.delta",
                            "response.reasoning_text.delta",
                        }:
                            thinking_parts.append(ev.get("delta", ""))

                        elif etype == "response.output_item.added":
                            item = ev.get("item", {})
                            if item.get("type") == "function_call":
                                received_output = True
                                idx = ev.get("output_index", len(fn_calls))
                                fn_calls[idx] = {
                                    "id": item.get("call_id") or item.get("id", ""),
                                    "name": item.get("name", ""),
                                    "arguments": item.get("arguments", ""),
                                }
                            elif item.get("type") in {"reasoning", "thinking"}:
                                for block in item.get("summary", []) or item.get("content", []):
                                    if isinstance(block, dict) and isinstance(block.get("text"), str):
                                        thinking_parts.append(block["text"])

                        elif etype == "response.function_call_arguments.delta":
                            idx = ev.get("output_index", -1)
                            if idx in fn_calls:
                                fn_calls[idx]["arguments"] += ev.get("delta", "")
                                if idx == min(fn_calls):
                                    # Only the first call. Two finished answers in one response count as none.
                                    _tell_argument_reader("feed", fn_calls[idx]["name"], ev.get("delta", ""))

                        elif etype == "response.output_item.done":
                            item = ev.get("item", {})
                            if item.get("type") == "function_call":
                                received_output = True
                                call_id = item.get("call_id") or item.get("id", "")
                                args_str = item.get("arguments", "{}")
                                tool_blocks.append(_tool_use_block(call_id, item.get("name", ""), args_str))
                if completion.get("status") in {"failed", "cancelled"}:
                    code = str(completion.get("error_code") or completion["status"])
                    if code == "usage_limit_reached":
                        raise ModelUsageLimitError()
                    retryable = (
                        code in {"failed", "server_error", "temporarily_unavailable", "overloaded_error"}
                        and not received_output and not terminal_content
                    )
                    if retryable and attempt == 0:
                        logger.warning("Model stream failed before output; retrying once (code=%s)", code)
                        continue
                    raise ModelClientResponseError(code, retryable=retryable)
                meaningful_content = terminal_content if terminal_content is not None else (
                    [{"type": "text"}] if any(text_parts) else tool_blocks
                )
                if completion.get("status") == "completed" and not any(
                    block.get("type") in {"text", "tool_use"} for block in meaningful_content
                ) and not fn_calls:
                    if attempt == 0:
                        logger.warning("Model completed without an answer; retrying once")
                        continue
                    raise ModelClientResponseError("empty_response")
                break

            # Also flush any fn_calls that didn't get an output_item.done
            seen_ids = {b["id"] for b in tool_blocks}
            for fc in fn_calls.values():
                if fc["id"] not in seen_ids:
                    args_str = fc.get("arguments", "{}")
                    block = _tool_use_block(fc["id"], fc["name"], args_str)
                    # A valid-looking prefix is still not a completed call.
                    if completion.get("status") != "completed":
                        block["input_error"] = {"code": "unfinished_tool_call"}
                    tool_blocks.append(block)

            content_blocks: list[dict[str, Any]] = []
            full_thinking = "".join(thinking_parts).strip()
            if full_thinking:
                content_blocks.append({"type": "thinking", "text": full_thinking})
            full_text = "".join(text_parts)
            if full_text:
                content_blocks.append({"type": "text", "text": full_text})
            content_blocks.extend(tool_blocks)

            if terminal_content is not None:
                # The terminal snapshot is authoritative. Some streams include
                # completed items without deltas; do not lose or duplicate them.
                content_blocks = terminal_content
                tool_blocks = [block for block in content_blocks if block.get("type") == "tool_use"]

            if completion.get("status") == "incomplete":
                for block in tool_blocks:
                    block.setdefault("input_error", {"code": "incomplete_response",
                        "completion_reason": completion.get("reason")})
            stop_reason = "tool_use" if tool_blocks else "end_turn"
            return {
                "stop_reason": stop_reason, "content": content_blocks, "completion": completion,
                **({"time_to_first_output_ms": first_output_ms} if first_output_ms is not None else {}),
            }

        transient = _httpx_transient_exception_types()

        def went_silent(exc):
            return silence is not None and isinstance(exc, _httpx.ReadTimeout)

        def retry_before_output(exc):
            return (isinstance(exc, transient) and not received_output and not went_silent(exc)
                    and _time.monotonic() < request_deadline)

        def send(request):
            try:
                return Retrying(
                    reraise=True,
                    retry=retry_if_exception(retry_before_output),
                    stop=stop_after_attempt(2),
                    before_sleep=lambda _: logger.warning(
                        "Codex Responses transport failed before output; retrying once"),
                )(_invoke, request)
            except transient as exc:
                # Tenacity will not start another attempt after the deadline.
                # Keep an exhausted deadline distinct from a transport failure.
                remaining_budget()
                if went_silent(exc):
                    raise ModelClientTimeoutError("Codex Responses request sent nothing for too long.") from exc
                raise ModelClientConfigurationError(
                    "Codex Responses request failed while waiting for model response."
                ) from exc

        # Every pass leaves out something optional that was refused, so this ends.
        while True:
            try:
                result = send({**body, **steady.fields()})
                break
            except (ModelClientConfigurationError, ModelClientResponseError) as exc:
                if received_output:
                    # Part of the answer already went out. A repeat would send it twice.
                    raise
                if "max_output_tokens" in body and _codex_max_output_tokens_unsupported(str(exc)):
                    _codex_refuses_token_limit = True
                    logger.warning("Codex Responses refuses max_output_tokens; leaving it out from now on")
                    body.pop("max_output_tokens")
                elif not ((getattr(exc, "status_code", None) in {400, 422}
                           or str(getattr(exc, "code", "")).startswith("invalid")) and steady.leave_out(str(exc))):
                    raise
        steady.accepted()
        _profile_start(steady)
        steady.mark_calls(result["content"])
        return result


def build_model_client_from_settings(
    settings: object,
) -> "OpenAIChatCompletionsModelClient | AnthropicMessagesModelClient | CodexResponsesModelClient":
    """Build a model client from NullionSettings.

    Resolution order:
      1. provider=anthropic → Anthropic Messages API client
      2. provider=codex → ChatGPT Codex Responses client
      3. everything else with an API key → OpenAI-compatible chat client
    """
    model_cfg = getattr(settings, "model", None)
    api_key = getattr(model_cfg, "openai_api_key", None) if model_cfg is not None else None
    provider = getattr(model_cfg, "provider", None) if model_cfg is not None else None
    provider = provider.strip().lower() if isinstance(provider, str) else None

    if provider == "codex":
        raw_codex_token = api_key.strip() if isinstance(api_key, str) and api_key.strip() else ""
        # OPENAI_API_KEY / NULLION_OPENAI_API_KEY may hold a platform API key
        # even when the selected provider is Codex. A platform key is not a
        # Codex OAuth token. Never substitute one provider for the other.
        codex_token = "" if raw_codex_token.startswith("sk-") else raw_codex_token
        refresh_token = getattr(model_cfg, "codex_refresh_token", None) if model_cfg is not None else None
        refresh_token = refresh_token.strip() if isinstance(refresh_token, str) else ""
        if home := _borrowed_codex_home():
            # A sign-in or key of this install is never used beside the borrowed one.
            borrowed = _load_borrowed_codex_tokens(home)
            raw_codex_token = codex_token = borrowed.access_token if borrowed else ""
            refresh_token = ""
            if not borrowed:
                raise ModelClientConfigurationError(
                    "This Nullion uses the ChatGPT sign-in of another Nullion, which has none it can read. "
                    "Sign in again in the other Nullion.")
        if raw_codex_token.startswith("sk-") and not refresh_token:
            raise ModelClientConfigurationError(
                "Codex OAuth is selected, but no Codex OAuth access or refresh token is configured. "
                "Run `nullion-auth` and choose ChatGPT / OpenAI Codex."
            )

        # Attempt a token refresh up front when the saved access token is
        # absent, expired, or missing the chatgpt_account_id claim. The old
        # behaviour only refreshed when the access token was *missing*, so a
        # stale-but-parseable token would land at the misleading
        # "missing chatgpt_account_id" error even though the real fix was a
        # refresh.
        def _needs_refresh(tok: str) -> bool:
            if not tok:
                return True
            if _jwt_is_expired(tok):
                return True
            if not _extract_chatgpt_account_id(tok):
                return True
            return False

        refresh_error: str | None = None
        if _needs_refresh(codex_token):
            try:
                refreshed = _refresh_codex_oauth_with_recovery(
                    codex_token,
                    (refresh_token,) if refresh_token else (),
                )
                codex_token = refreshed.access_token
                if refreshed.refresh_token:
                    refresh_token = refreshed.refresh_token
            except ModelClientConfigurationError as exc:
                refresh_error = str(exc)

        if not codex_token:
            hint = f" Refresh attempt failed: {refresh_error}" if refresh_error else ""
            raise ModelClientConfigurationError(
                "Codex OAuth is selected, but no Codex OAuth access or refresh token is configured. "
                f"Run `nullion-auth` and choose ChatGPT / OpenAI Codex.{hint}"
            )
        account_id = _extract_chatgpt_account_id(codex_token)
        if not account_id:
            # We refreshed (if possible) and the token STILL lacks the
            # ChatGPT account claim — surface a more accurate diagnosis.
            if refresh_error:
                raise ModelClientConfigurationError(
                    f"Could not refresh Codex OAuth token: {refresh_error} "
                    "Re-run `nullion-auth` to sign in again."
                )
            if not refresh_token:
                raise ModelClientConfigurationError(
                    "Codex OAuth access token has no chatgpt_account_id claim "
                    "and no refresh token is saved. Re-run `nullion-auth` to "
                    "sign in with a ChatGPT account."
                )
            raise ModelClientConfigurationError(
                "Codex OAuth token is missing the ChatGPT account claim even "
                "after refresh. This usually means the linked OpenAI account "
                "doesn't have a ChatGPT subscription. Re-run `nullion-auth` "
                "to sign in with a ChatGPT account."
            )
        model_name = (getattr(model_cfg, "openai_model", None) or "").strip()
        if not model_name:
            raise ModelClientConfigurationError(
                "Codex provider has no model configured. Set NULLION_MODEL "
                "(or fill in the Model field under Settings → Model) before "
                "starting Nullion."
            )
        return CodexResponsesModelClient(
            api_key=codex_token,
            account_id=account_id,
            model=model_name,
            reasoning_effort=getattr(model_cfg, "reasoning_effort", None),
            refresh_token=refresh_token,
        )

    if provider == "anthropic":
        anthropic_key = getattr(model_cfg, "anthropic_api_key", None) if model_cfg is not None else None
        if not (isinstance(anthropic_key, str) and anthropic_key.strip()):
            anthropic_key = api_key
        if isinstance(anthropic_key, str) and anthropic_key.strip():
            if _anthropic is None:  # pragma: no cover
                raise ModelClientConfigurationError("anthropic package is not installed")
            model_name = (
                getattr(model_cfg, "anthropic_model", None)
                or getattr(model_cfg, "openai_model", None)
                or ""
            ).strip()
            if not model_name:
                raise ModelClientConfigurationError(
                    "Anthropic provider has no model configured. Set "
                    "NULLION_MODEL (or fill in the Model field under "
                    "Settings → Model) before starting Nullion."
                )
            return AnthropicMessagesModelClient(
                client=_anthropic.Anthropic(api_key=anthropic_key.strip()),
                model=model_name,
                reasoning_effort=getattr(model_cfg, "reasoning_effort", None),
            )

    if provider == "custom" and not (isinstance(api_key, str) and api_key.strip()):
        api_key = "local"  # A self-hosted endpoint often needs no key, but the SDK asks for one.
    if isinstance(api_key, str) and api_key.strip():
        api_key = api_key.strip()

        # Standard OpenAI-compatible provider
        if OpenAI is None:  # pragma: no cover
            raise ModelClientConfigurationError("openai package is not installed")
        base_url = getattr(model_cfg, "openai_base_url", None)
        base_url = base_url.strip() if isinstance(base_url, str) and base_url.strip() else None
        key_error = openai_key_error(provider, api_key, base_url)
        if key_error:
            raise ModelClientConfigurationError(key_error)
        if base_url is None and provider == "custom":
            raise ModelClientConfigurationError(
                "The custom provider has no endpoint configured. Fill in the Base URL "
                "under Settings → Model."
            )
        if base_url is None and provider == "openai":
            # The SDK would otherwise read an endpoint left in OPENAI_BASE_URL.
            base_url = "https://api.openai.com/v1"
        model_name = (getattr(model_cfg, "openai_model", None) or "").strip()
        if not model_name:
            raise ModelClientConfigurationError(
                "OpenAI-compatible provider has no model configured. Set "
                "NULLION_MODEL (or fill in the Model field under Settings → "
                "Model) before starting Nullion. The runtime is "
                "vendor-agnostic — it won't pick a default for you."
            )
        client = OpenAI(
            api_key=api_key,
            base_url=base_url,
        )
        return OpenAIChatCompletionsModelClient(
            client=client,
            model=model_name,
            provider=provider,
            reasoning_effort=getattr(model_cfg, "reasoning_effort", None),
        )

    if provider is None:
        from nullion.credential_store import require_readable_credentials

        try:
            require_readable_credentials()
        except KeyStorageError as exc:
            raise ModelClientConfigurationError(str(exc)) from exc
    raise ModelClientConfigurationError(
        "No LLM provider configured. Run `nullion-auth` to set one up."
    )


def clone_model_client_with_model(client: object, model_name: str) -> object:
    """Return a copy of *client* with the ``model`` field replaced by *model_name*.

    Works for any dataclass-based model client that has a ``model`` field
    (both ``OpenAIChatCompletionsModelClient`` and ``CodexResponsesModelClient``
    qualify).  The underlying API connection (``client`` field, credentials,
    base_url) is reused — only the model name changes.

    Raises:
        ValueError: if the client is not a dataclass or has no ``model`` field.
    """
    from dataclasses import fields, replace as _dc_replace

    try:
        field_names = {f.name for f in fields(client)}  # type: ignore[arg-type]
    except TypeError:
        raise ValueError(
            f"Cannot swap model on {type(client).__name__}: not a dataclass"
        )
    if "model" not in field_names:
        raise ValueError(
            f"Cannot swap model on {type(client).__name__}: no 'model' field"
        )
    return _dc_replace(client, model=model_name)  # type: ignore[arg-type]


__all__ = [
    "CodexSignInError",
    "ModelUsageLimitError",
    "model_failure_notice",
    "usage_limit_notice",
    "ModelClientConfigurationError",
    "AnthropicMessagesModelClient",
    "OpenAIChatCompletionsModelClient",
    "CodexResponsesModelClient",
    "build_model_client_from_settings",
    "clone_model_client_with_model",
]
