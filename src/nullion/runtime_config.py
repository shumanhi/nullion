"""Runtime configuration helpers shared by chat surfaces."""

from __future__ import annotations

from nullion.runtime_home import default_credentials_path as _default_credentials_path
import os
from copy import deepcopy
from threading import RLock
from dataclasses import dataclass
from pathlib import Path

from nullion import __version__
from nullion import runtime_cache
from nullion.settings import Settings



def workspace_plugin_kwargs_from_settings(
    settings,
    *,
    default_workspace_root: str | Path | None = None,
) -> dict[str, object]:
    def normalize_root(raw_root: object) -> str:
        if not isinstance(raw_root, str) or not raw_root:
            raise ValueError("workspace plugin roots must be absolute paths")
        candidate = Path(raw_root).expanduser()
        if not candidate.is_absolute():
            raise ValueError("workspace plugin roots must be absolute paths")
        resolved = candidate.resolve()
        if resolved == Path("/"):
            raise ValueError("workspace plugin roots must not be filesystem root")
        if not resolved.exists():
            raise ValueError("workspace plugin roots must exist")
        if not resolved.is_dir():
            raise ValueError("workspace plugin roots must be directories")
        return str(resolved)

    kwargs: dict[str, object] = {}
    if getattr(settings, "workspace_root", None):
        kwargs["workspace_root"] = normalize_root(settings.workspace_root)
    if getattr(settings, "allowed_roots", ()):
        kwargs["allowed_roots"] = tuple(normalize_root(root) for root in settings.allowed_roots)
    if not kwargs and default_workspace_root is not None:
        kwargs["workspace_root"] = normalize_root(str(default_workspace_root))
    if not kwargs:
        raise ValueError("workspace_plugin requires workspace_root or allowed_roots")
    return kwargs


def refresh_access_tool_registry(registry, settings, *, runtime, messaging: bool = False) -> None:
    """Rebind access-controlled tools after saving settings, with the same scope as startup."""
    from nullion.artifacts import ensure_artifact_root
    from nullion.messaging_adapters import messaging_file_allowed_roots
    from nullion.providers import resolve_plugin_provider_kwargs
    from nullion.tools import (ToolRegistry, _connector_access_enabled, register_connector_plugin, register_search_plugin,
                               register_web_fetch_tool, register_workspace_plugin)
    from nullion.web_research_policy import configured_search_provider, direct_web_fetch_enabled, should_register_search_plugin

    if not isinstance(registry, ToolRegistry) or settings is None:
        return
    build = registry._access_builder
    if messaging and build is None:
        return  # An embedded operator may supply its own intentionally restricted registry.
    workspace = getattr(settings, "workspace_root", None)
    root = Path(workspace).expanduser() if workspace else None
    if messaging and root is None:
        root = Path(runtime.checkpoint_path).parent
    artifact = ensure_artifact_root(runtime)
    roots = messaging_file_allowed_roots(
        *((root, artifact) if messaging else (artifact, root)),
        *(Path(item).expanduser() for item in getattr(settings, "allowed_roots", ()) if item),
    )
    plugins = registry._plugin_registration_allowed
    replacement = ToolRegistry(plugin_registration_allowed=plugins, filesystem_allowed_roots=roots)
    try:
        direct = direct_web_fetch_enabled(settings)
        if build is not None:
            build(replacement, workspace_root=None, allowed_roots=roots, direct_web_fetch_enabled=direct)
            if (plugins and "workspace_plugin" in getattr(settings, "enabled_plugins", ())
                    and (messaging or workspace or getattr(settings, "allowed_roots", ()))):
                register_workspace_plugin(replacement, **workspace_plugin_kwargs_from_settings(
                    settings, default_workspace_root=Path(__file__).resolve().parents[2] if messaging else None,
                ))
        elif direct:
            register_web_fetch_tool(replacement)
        if (plugins and "search_plugin" in getattr(settings, "enabled_plugins", ())
                and should_register_search_plugin(settings)):
            provider = configured_search_provider(settings)
            if provider:
                register_search_plugin(replacement, **resolve_plugin_provider_kwargs(
                    plugin_name="search_plugin", provider_name=provider,
                ))
    finally:
        # A broken provider binding must not leave previously granted access live.
        registry.replace_tool_group(
            replacement, cleanup_group="runtime_access",
            plugin_names=("search_plugin", "workspace_plugin") if build else ("search_plugin",),
        )
        registry.set_filesystem_allowed_roots(roots)
    if messaging and plugins and _connector_access_enabled():
        register_connector_plugin(registry)  # The first connection may have been added while this service was running.


def media_configuration_signature(settings: object) -> str:
    """Fingerprint only media configuration; ordinary chat never rebuilds tools."""
    import hashlib
    import json

    values = {key: value for key, value in os.environ.items()
        if key.startswith(("NULLION_MEDIA_", "NULLION_IMAGE_", "NULLION_AUDIO_", "NULLION_VIDEO_"))}
    values["plugin_enabled"] = "media_plugin" in getattr(settings, "enabled_plugins", ())
    values["provider_bindings"] = [binding.provider for binding in getattr(settings, "provider_bindings", ())
        if binding.capability == "media_plugin"]
    return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()


def refresh_media_tool_registry(registry: object, settings: object) -> bool:
    """Rebind configured media adapters after a settings change across surfaces."""
    if registry is None or not callable(getattr(registry, "unregister", None)):
        return False
    from nullion.providers import resolve_plugin_provider_kwargs
    from nullion.tools import register_media_plugin

    bindings = {binding.capability: binding.provider for binding in getattr(settings, "provider_bindings", ())}
    kwargs = resolve_plugin_provider_kwargs(plugin_name="media_plugin",
        provider_name=bindings.get("media_plugin", "local_media_provider"))
    # Resolve the new binding before removing the working registration.
    for name in ("audio_transcribe", "image_extract_text", "image_generate"):
        registry.unregister(name)
    unmark = getattr(registry, "unmark_plugin_installed", None)
    if callable(unmark):
        unmark("media_plugin")
    register_media_plugin(registry, **kwargs)
    return True


_CREDENTIALS_PATH = _default_credentials_path()
_DEFAULT_CREDENTIALS_PATH = _CREDENTIALS_PATH
_CREDENTIALS_CACHE_KEY: tuple | None = None
_CREDENTIALS_CACHE_VALUE: dict[str, object] | None = None


def _file_signature(path: Path) -> tuple[int, ...] | None:
    try:
        stat = path.stat()
    except OSError:
        return None
    return (stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size)


_credential_lock = RLock()


def _credential_cache_key(path):
    from nullion.credential_store import _credentials_key_path
    from nullion.secure_storage import KEY_STORAGE_ENV

    db_path = path.with_name("runtime.db")
    secret_key = _credentials_key_path(db_path)
    owner = (str(path), _file_signature(path), str(secret_key), _file_signature(secret_key),
             os.environ.get(KEY_STORAGE_ENV), _file_signature(path.with_name(".env")))
    return owner, (_file_signature(db_path), _file_signature(db_path.with_name("runtime.db-wal")))


def _credentials_path() -> Path:
    if _CREDENTIALS_PATH != _DEFAULT_CREDENTIALS_PATH:
        return _CREDENTIALS_PATH
    return _default_credentials_path()


@dataclass(frozen=True, slots=True)
class RuntimeConfigSnapshot:
    provider: str
    model: str
    admin_forced_model: str | None
    admin_forced_provider: str | None
    checkpoint: str
    data_dir: str
    operator_name: str
    telegram_configured: bool
    web_access: bool
    browser_enabled: bool
    file_access: bool
    terminal_enabled: bool
    memory_enabled: bool
    doctor_enabled: bool
    task_decomposition_enabled: bool
    multi_agent_enabled: bool


def _env_enabled(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def _load_credentials(path: Path | None = None, *, strict: bool = False) -> dict[str, object]:
    """The saved credentials. With ``strict``, a key that can't be read is an error instead of "none saved"."""
    global _CREDENTIALS_CACHE_KEY, _CREDENTIALS_CACHE_VALUE
    path = path or _credentials_path()
    with _credential_lock:
        from nullion.credential_store import CredentialsUnreadable, encrypted_credential_row, migrate_credentials_json_to_db
        from nullion.secure_storage import KeyStorageError

        owner, signature = _credential_cache_key(path)
        cached = _CREDENTIALS_CACHE_KEY
        same_owner = cached and cached[0] == owner and _CREDENTIALS_CACHE_VALUE is not None
        if same_owner and cached[1] == signature:
            return deepcopy(_CREDENTIALS_CACHE_VALUE)
        target = path.with_name("runtime.db")
        row = None
        try:
            if path.exists():
                payload = migrate_credentials_json_to_db(path, db_path=target)
            else:
                row = encrypted_credential_row(target)
                # Most WAL writes belong to conversation activity. Decrypt
                # the exact row we compared only when its contents change.
                if row is not None and same_owner and row == cached[2]:
                    _CREDENTIALS_CACHE_KEY = owner, signature, row
                    return deepcopy(_CREDENTIALS_CACHE_VALUE)
                payload = row.decrypt() if row is not None else None
        except KeyStorageError as error:
            if strict:
                raise
            if same_owner and isinstance(error, CredentialsUnreadable):
                return deepcopy(_CREDENTIALS_CACHE_VALUE)  # A busy database says nothing about the keys.
            payload = None
        except Exception:
            payload = None
        if not isinstance(payload, dict):
            _CREDENTIALS_CACHE_KEY = _CREDENTIALS_CACHE_VALUE = None
            return {}
        _CREDENTIALS_CACHE_VALUE = deepcopy(payload)
        _CREDENTIALS_CACHE_KEY = owner, signature, row
        return payload


def forget_loaded_credentials() -> None:
    """After a save here. Two saves within one clock tick leave the same file time and size."""
    global _CREDENTIALS_CACHE_KEY, _CREDENTIALS_CACHE_VALUE
    with _credential_lock:
        _CREDENTIALS_CACHE_KEY = _CREDENTIALS_CACHE_VALUE = None


def update_model_credentials(path: Path, change) -> None:
    from nullion.credential_store import update_credentials

    with _credential_lock:
        update_credentials(path, change)
        forget_loaded_credentials()
    runtime_cache.invalidate_prefix("stable_context")


def _first_model_entry(value: object) -> str:
    return next((part.strip() for part in str(value or "").split(",") if part.strip()), "")


def current_runtime_config(
    *, model_client: object | None = None, status_read: bool = False,
) -> RuntimeConfigSnapshot:
    if status_read:
        settings = Settings(load_credentials=False)
        # A status summary only needs cached model labels. It must not
        # refresh credentials or initialize key storage.
        creds = {}
        if _credential_lock.acquire(blocking=False):
            try:
                if _CREDENTIALS_CACHE_KEY and _CREDENTIALS_CACHE_KEY[0][0] == str(_credentials_path()):
                    creds = _CREDENTIALS_CACHE_VALUE or {}
            finally:
                _credential_lock.release()
    else:
        creds = _load_credentials()
        settings = Settings(credential_snapshot=creds)
    model_cfg = settings.model
    provider = (
        os.environ.get("NULLION_MODEL_PROVIDER")
        or str(creds.get("provider") or "")
        or model_cfg.provider
        or str(getattr(model_client, "provider", "") or "")
        or "unknown"
    )
    model = (
        _first_model_entry(os.environ.get("NULLION_MODEL"))
        or _first_model_entry(creds.get("model"))
        or _first_model_entry(model_cfg.openai_model)
        or _first_model_entry(model_cfg.anthropic_model)
        or str(getattr(model_client, "model", "") or "")
        or "unknown"
    )
    # Admin-forced model: pushed to all sessions as a broadcast default.
    # Takes priority over the global configured model, but session users can
    # override it with their own per-session preference.
    admin_forced_raw = (
        os.environ.get("NULLION_ADMIN_FORCED_MODEL")
        or str(creds.get("admin_forced_model") or "")
    )
    admin_forced_model: str | None = admin_forced_raw.strip() or None
    admin_forced_provider_raw = (
        os.environ.get("NULLION_ADMIN_FORCED_PROVIDER")
        or str(creds.get("admin_forced_provider") or "")
    )
    admin_forced_provider: str | None = admin_forced_provider_raw.strip() or None
    data_dir = os.environ.get("NULLION_DATA_DIR") or settings.data_dir
    return RuntimeConfigSnapshot(
        provider=provider,
        model=model,
        admin_forced_model=admin_forced_model,
        admin_forced_provider=admin_forced_provider,
        checkpoint=str(settings.checkpoint_path),
        data_dir=data_dir or str(settings.checkpoint_path.parent),
        operator_name=os.environ.get("NULLION_OPERATOR_NAME") or settings.operator_name or "operator",
        telegram_configured=bool(
            os.environ.get("NULLION_TELEGRAM_BOT_TOKEN")
            and os.environ.get("NULLION_TELEGRAM_OPERATOR_CHAT_ID")
        ),
        web_access=_env_enabled("NULLION_WEB_ACCESS_ENABLED", True),
        browser_enabled=_env_enabled("NULLION_BROWSER_ENABLED", True),
        file_access=_env_enabled("NULLION_FILE_ACCESS_ENABLED", True),
        terminal_enabled=_env_enabled("NULLION_TERMINAL_ENABLED", True),
        memory_enabled=_env_enabled("NULLION_MEMORY_ENABLED", True),
        doctor_enabled=_env_enabled("NULLION_DOCTOR_ENABLED", True),
        task_decomposition_enabled=_env_enabled("NULLION_TASK_DECOMPOSITION_ENABLED", True),
        multi_agent_enabled=_env_enabled("NULLION_MULTI_AGENT_ENABLED", True),
    )


def format_runtime_config_for_prompt(*, model_client: object | None = None) -> str:
    cfg = current_runtime_config(model_client=model_client)
    enabled = []
    disabled = []
    for label, value in [
        ("web access", cfg.web_access),
        ("browser", cfg.browser_enabled),
        ("files", cfg.file_access),
        ("terminal", cfg.terminal_enabled),
        ("memory", cfg.memory_enabled),
        ("Doctor", cfg.doctor_enabled),
        ("task decomposition", cfg.task_decomposition_enabled),
        ("multi-agent delegation", cfg.multi_agent_enabled),
    ]:
        (enabled if value else disabled).append(label)
    lines = [
        "Runtime configuration:",
        f"- Nullion version: {__version__}",
        f"- Active model provider: {cfg.provider}",
        f"- Active model name: {cfg.model}",
        *(
            [
                "- Admin-forced model (broadcast default): "
                f"{cfg.admin_forced_provider + ' · ' if cfg.admin_forced_provider else ''}{cfg.admin_forced_model}"
            ]
            if cfg.admin_forced_model
            else []
        ),
        f"- Operator name: {cfg.operator_name}",
        f"- Data directory: {cfg.data_dir}",
        f"- Runtime database/checkpoint: {cfg.checkpoint}",
        f"- Telegram configured: {'yes' if cfg.telegram_configured else 'no'}",
        f"- Enabled capabilities: {', '.join(enabled) if enabled else 'none'}",
        f"- Disabled capabilities: {', '.join(disabled) if disabled else 'none'}",
        "",
        "If the user asks what model or provider is being used, answer from this runtime configuration.",
        "If the user asks to change model/provider/settings, only say it changed after an authorized command or config update confirms it.",
    ]
    return "\n".join(lines)


def persist_model_name(model_name: str) -> None:
    normalized = model_name.strip()
    if not normalized:
        raise ValueError("model name is required")
    update_model_credentials(_credentials_path(), lambda creds: creds.update(model=normalized))
    os.environ["NULLION_MODEL"] = normalized


def persist_admin_forced_model(model_name: str) -> None:
    """Set the admin-forced model broadcast to all sessions.

    This becomes the effective model for any session that has not set its own
    per-session preference via ``/model``.  Session users can still override it.
    """
    normalized = model_name.strip()
    if not normalized:
        raise ValueError("model name is required")
    update_model_credentials(_credentials_path(), lambda creds: creds.update(admin_forced_model=normalized))
    os.environ["NULLION_ADMIN_FORCED_MODEL"] = normalized


def clear_admin_forced_model() -> None:
    """Remove the admin-forced model so sessions fall back to the global default."""
    update_model_credentials(_credentials_path(), lambda creds: creds.pop("admin_forced_model", None))
    os.environ.pop("NULLION_ADMIN_FORCED_MODEL", None)


__all__ = [
    "RuntimeConfigSnapshot",
    "current_runtime_config",
    "persist_admin_forced_model",
    "clear_admin_forced_model",
    "format_runtime_config_for_prompt",
    "persist_model_name",
]
