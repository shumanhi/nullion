"""The model connection of a running Nullion: how a new choice is checked, saved, noticed and used.

Web, chat services and jobs run in separate processes. Each one compares the saved settings before
its next question, so no process needs a restart. A question that is running keeps its connection.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from urllib.parse import urlsplit

# Everything in the settings file that decides which model answers, and with which key and address.
MODEL_ENV_NAMES = (
    "NULLION_MODEL_PROVIDER", "NULLION_MODEL", "NULLION_OPENAI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY",
    "NULLION_OPENAI_BASE_URL", "OPENAI_BASE_URL", "NULLION_REASONING_EFFORT",
)
_CHECK_SECONDS = 15.0
logger = logging.getLogger(__name__)
_running: ContextVar[tuple[object, object] | None] = ContextVar("nullion_running_model", default=None)


@contextmanager
def keep_model_while_running(orchestrator):
    """One question uses one connection from its first step to its answer, whatever is saved meanwhile."""
    client = getattr(orchestrator, "model_client", None)
    if client is None or _running.get() is not None:
        yield
        return
    token = _running.set((orchestrator, client))
    try:
        yield
    finally:
        _running.reset(token)


def one_model(method):
    """Run an orchestrator method with the connection it starts with."""
    @wraps(method)
    def run(self, *args, **kwargs):
        with keep_model_while_running(self):
            return method(self, *args, **kwargs)
    return run


def running_model(orchestrator, current):
    """The connection of the question that is running on this orchestrator, else the current one."""
    running = _running.get()
    return running[1] if running is not None and running[0] is orchestrator else current


def tool_model(current):
    """The connection for a tool that is not given one, such as the browser."""
    running = _running.get()
    return running[1] if running is not None else current


def keep_active_key(credentials) -> None:
    """Store the key in the shared variables under its provider's name before another choice replaces it.

    They show the key that was really in use, so for the active provider they win over an older stored one.
    With the Codex sign-in they can still hold an unused OpenAI key, which is kept if none is stored.
    """
    from nullion.credential_store import chatgpt_account_id, openai_key_error

    provider = str(os.environ.get("NULLION_MODEL_PROVIDER") or credentials.get("provider") or "").strip().lower()
    names = ("ANTHROPIC_API_KEY",) if provider == "anthropic" else ("NULLION_OPENAI_API_KEY", "OPENAI_API_KEY")
    values = [value for name in names if (value := (os.environ.get(name) or "").strip()) and value != "none"]
    keys = credentials.get("keys")
    keys = dict(keys) if isinstance(keys, dict) else {}
    if provider in {"openai", "codex"}:
        # Older installations can hold the sign-in here. It is never an OpenAI key.
        if tokens := [value for value in values if chatgpt_account_id(value)]:
            keys.setdefault("codex", tokens[0])
        values = [value for value in values if value not in tokens]
    if provider == "codex":
        # Only a key that fits OpenAI's own service. The address says whose key it is.
        address = os.environ.get("NULLION_OPENAI_BASE_URL") or os.environ.get("OPENAI_BASE_URL") or ""
        host = urlsplit(address.strip()).hostname if address.strip() else "api.openai.com"
        if values := [value for value in values if value.startswith("sk-") and host == "api.openai.com"]:
            keys.setdefault("openai", values[0])
    elif provider and values and not openai_key_error(
            provider, values[0], os.environ.get("NULLION_OPENAI_BASE_URL") or os.environ.get("OPENAI_BASE_URL")):
        keys[provider] = values[0]
    if keys:
        credentials["keys"] = keys


def key_variables(provider: str, key: str | None, *, switched: bool) -> dict[str, str]:
    """The shared key variables for the chosen provider. An empty value clears one.

    The Codex sign-in stays in the encrypted store, which also renews it. A copy here would be used first
    and go stale. Without a new provider or key, the variables keep what they have.
    """
    key = "" if provider == "codex" else key or ""
    if not key:
        return {"NULLION_OPENAI_API_KEY": "", "OPENAI_API_KEY": ""} if switched else {}
    return {"NULLION_OPENAI_API_KEY": key, "ANTHROPIC_API_KEY" if provider == "anthropic" else "OPENAI_API_KEY": key}


def cannot_use(provider, model, *, api_key=None, stored=None) -> str | None:
    """Why this choice cannot answer yet, or None. The provider is asked once whether it accepts the model.

    Being offline, a used-up allowance or no answer in time is no reason against a model.
    """
    from nullion.auth import load_stored_credentials
    from nullion.config import load_settings, provider_environment
    from nullion.credential_store import model_setup_error
    from nullion.health_probes import confirm_model_health
    from nullion.model_clients import build_model_client_from_settings

    settings = None
    try:
        stored = dict(load_stored_credentials() or {} if stored is None else stored)
        keep_active_key(stored)
        settings = load_settings(env=provider_environment(provider, model, api_key=api_key, stored=stored))
        client = build_model_client_from_settings(settings)
    except Exception:
        known = model_setup_error(settings.model) if settings is not None else None
        return known or (
            "The Codex sign-in is missing. Use Re-authenticate under Settings → Model first." if provider == "codex" else
            f"{provider} can't be used yet. Check its API key and model under Settings → Model.")
    if hasattr(getattr(client, "client", None), "with_options"):
        client.client = client.client.with_options(max_retries=0)  # Someone waits for this answer.
    if (confirm_model_health(client, timeout=_CHECK_SECONDS).details or {}).get("category") == "model":
        return f"{provider} does not accept the model {model or client.model} with this sign-in or key. Choose another one."
    return None


def save_active_model(provider: str, model: str, *, models) -> None:
    """Save the choice in both stores together, so that every process reads the same one."""
    from nullion.admin_settings import env_path, write_env_updates
    from nullion.config import OPENAI_COMPAT_PROVIDER_BASE_URLS
    from nullion.credential_store import stored_provider_base_url, stored_provider_value
    from nullion.runtime_config import _credentials_path, update_model_credentials

    chosen = {}

    def choose(credentials):
        keep_active_key(credentials)
        previous = str(credentials.get("provider") or "")
        active = str(os.environ.get("NULLION_MODEL_PROVIDER") or previous).strip().lower()
        addresses = credentials.get("base_urls")
        addresses = dict(addresses) if isinstance(addresses, dict) else {}
        if previous and (address := stored_provider_base_url(credentials, previous)):
            addresses.setdefault(previous, address)
        key = stored_provider_value(credentials, provider, "keys", "api_key")
        address = OPENAI_COMPAT_PROVIDER_BASE_URLS.get(provider) or stored_provider_base_url(credentials, provider)
        saved = credentials.get("models")
        saved = dict(saved) if isinstance(saved, dict) else {}
        saved[provider] = models(saved.get(provider, ""))
        credentials.update(provider=provider, model=model, models=saved)
        for name, value in (("base_urls", addresses), ("api_key", key), ("base_url", address)):
            if value:
                credentials[name] = value
            else:
                credentials.pop(name, None)
        chosen.update(key=key or "", address=address or "", same_provider=active == provider)

    update_model_credentials(_credentials_path(), choose)
    updates = {"NULLION_MODEL_PROVIDER": provider, "NULLION_MODEL": model,
               **key_variables(provider, chosen["key"], switched=not chosen["same_provider"])}
    if chosen["address"] or not chosen["same_provider"]:
        # Another model of the same provider keeps an address that only the settings file has.
        updates.update(NULLION_OPENAI_BASE_URL=chosen["address"], OPENAI_BASE_URL="")
    write_env_updates(env_path(), updates)
    _apply(updates)


def _apply(values) -> None:
    for name, value in values.items():
        if value:
            os.environ[name] = value
        else:
            os.environ.pop(name, None)


class SavedModelWatch:
    """Notice a model that another process saved. An unchanged file costs one file check."""

    def __init__(self):
        self._lock = threading.Lock()
        self._stamp = self._values = self._retry_at = None
        self._read_again_at = 0.0
        self.seen()

    def _read(self):
        from nullion.admin_settings import env_path
        from nullion.config import _read_env_lines
        from nullion.env_secrets import load_secrets

        path = env_path()
        try:
            stat = path.stat()
        except OSError:
            return None, None
        stamp = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
        if stamp == self._stamp:
            return stamp, self._values
        # Not opened is not the same as cleared, so this raises instead of leaving the secrets out.
        secrets = load_secrets(path)
        saved = {**secrets, **{name: value for name, value in _read_env_lines(path).items()
                               if value or name not in secrets}}
        return stamp, {name: saved.get(name, "").strip() for name in MODEL_ENV_NAMES}

    def seen(self) -> None:
        """This process saved or loaded the settings itself."""
        with self._lock:
            self._retry_at = None
            try:
                self._stamp, self._values = self._read()
            except Exception:
                self._stamp = self._values = None

    def try_again(self) -> None:
        """The new connection could not be built, for example while offline."""
        with self._lock:
            self._retry_at = time.monotonic() + 60

    def changed(self) -> bool:
        """Take over a new choice. True once for each change, and the caller then connects to it."""
        from nullion.env_secrets import SecretsUnavailable

        with self._lock:
            if time.monotonic() < self._read_again_at:
                return False
            try:
                stamp, values = self._read()
            except SecretsUnavailable as exc:
                self._read_again_at = time.monotonic() + 60
                logger.error("%s This process keeps its keys and tries again in a minute.", exc)
                return False
            before, self._stamp, self._values = self._values, stamp, values
            if values is None or before is None or values == before:
                if self._retry_at is None or time.monotonic() < self._retry_at:
                    return False
                self._retry_at = None
                return True
            self._retry_at = None
            _apply({name: value for name, value in values.items() if value != before.get(name)})
            return True
